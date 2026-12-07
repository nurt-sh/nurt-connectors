//! Binary `COPY` to Arrow: the tuples `COPY … TO STDOUT (FORMAT binary)` writes, read into
//! batches of each column's own Arrow type.
//!
//! The bytes come from a server, so each length is checked before it is used and none decides an
//! allocation: a field longer than 1 GiB, a value of a fixed width of another length or a numeric
//! longer than its precision needs, a tuple of another number of fields than the table's, or a
//! stream that ends inside a tuple is an `Internal` error. A value is refused at its length, before
//! its bytes are waited for, so what the decoder holds is bounded by the bytes of a batch.
//!
//! A value Postgres writes that its column's Arrow type does not hold, a special value of the
//! column's type, is a `Data` error, coded `value_unrepresentable`, and so is a row whose values
//! take more bytes than a batch may hold, coded `limit_exceeded`. Each names its column and the
//! row by its key, never the value.
mod builder;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use bytes::{Buf as _, Bytes, BytesMut};
use nurt_connector::arrow_array::{ArrayRef, RecordBatch};
use nurt_connector::arrow_schema::{Field, Schema, SchemaRef};
use nurt_connector::{ConnectorError, Result};

use super::encode::VALUE_UNREPRESENTABLE;
use super::read::Special;
use super::{COPY_HEADER, COPY_TRAILER, Native};
use builder::Builder;

/// The longest field read: Postgres stores no value longer.
const MAX_FIELD: usize = 1 << 30;

/// The code of a row whose values take more bytes than a batch may hold: the engine's for a value
/// past a limit.
///
/// It is a copy until `nurt_connector` offers the code, with an `exceeds` that names its subject,
/// at the engine's commit this workspace builds against.
pub(crate) const LIMIT_EXCEEDED: &str = "limit_exceeded";

/// The most characters of a key's field an error shows.
const KEY_CHARACTERS: usize = 64;

/// A column binary `COPY` data holds.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Column {
    /// The field of the batches' column, of the Arrow type `native` is read into, its metadata
    /// naming the extension type it is, if any.
    pub field: Field,
    /// The type whose binary form the values come in.
    pub native: Native,
    /// The special values of that type the field's does not hold, refused as `Data` where they
    /// are met.
    ///
    /// A column of none refuses them as any value its builder does not take, as `Internal`: what
    /// the destination reads back are values it wrote, and none of them is one.
    pub special: Option<Special>,
}

/// What a batch the decoder answers holds at most.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BatchLimits {
    /// Its rows.
    pub rows: usize,
    /// The bytes its values take: a value of text or bytes its bytes and the four of its offset,
    /// and any other value, or a null, the bytes of its Arrow type's slot, a boolean one.
    pub bytes: usize,
}

/// Reads binary COPY data, with its header, into batches within its [`BatchLimits`].
///
/// A batch is answered as soon as it fills, or as soon as the next row would take its values past
/// the bytes a batch may hold; where a chunk holds rows past it, they wait, and
/// [`push`](Self::push) answers the next batch of them when given an empty chunk. Pushing empty
/// chunks until one answers none leaves only the last batch for [`finish`](Self::finish).
///
/// After an error the decoder is to be dropped: the row it failed in may be half built.
#[derive(Debug)]
pub(crate) struct Decoder {
    schema: SchemaRef,
    builders: Vec<Builder>,
    specials: Vec<Option<Special>>,
    /// The fields that hold the row's key, as text, which name a refused row.
    key: Vec<usize>,
    /// What a batch holds at most, its bytes never more than an Arrow array of text or bytes
    /// counts with its 32-bit offsets.
    limits: BatchLimits,
    /// The rows the builders hold.
    built: usize,
    /// The bytes the values of the rows the builders hold take.
    held: usize,
    /// The bytes of the stream not yet read: a tuple not yet whole, and any after it.
    pending: BytesMut,
    stage: Stage,
}

/// Where the stream is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    /// Before its header.
    Header,
    /// Among its tuples.
    Tuples,
    /// Past its trailer, a field count of -1.
    Ended,
}

/// The tuple at the start of what is pending.
enum Tuple {
    /// A row, of `length` bytes, whose values take `weight` bytes once read.
    Row { length: usize, weight: usize },
    /// The trailer.
    Trailer,
}

impl Decoder {
    /// A decoder of tuples of `columns`, into batches within `limits`, naming a refused row by
    /// the fields `key` lists, its key's text.
    ///
    /// Each field's Arrow type is its type's own, and each field `key` lists is one of text: a
    /// debug build asserts both.
    pub(crate) fn new(columns: Vec<Column>, limits: BatchLimits, key: Vec<usize>) -> Self {
        debug_assert!(
            key.iter().all(|index| {
                columns
                    .get(*index)
                    .is_some_and(|column| column.native == Native::Text)
            }),
            "a key's fields are read as text: {key:?} of {columns:?}"
        );
        let offsets = usize::try_from(i32::MAX).expect("a 32-bit offset fits a usize");
        let mut fields = Vec::with_capacity(columns.len());
        let mut builders = Vec::with_capacity(columns.len());
        let mut specials = Vec::with_capacity(columns.len());
        for column in columns {
            debug_assert_eq!(
                column.field.data_type(),
                &column.native.data_type(),
                "column {:?} is read into another Arrow type than its own",
                column.field.name(),
            );
            fields.push(column.field);
            builders.push(Builder::new(column.native));
            specials.push(column.special);
        }
        Self {
            schema: Arc::new(Schema::new(fields)),
            builders,
            specials,
            key,
            limits: BatchLimits {
                bytes: limits.bytes.min(offsets),
                ..limits
            },
            built: 0,
            held: 0,
            pending: BytesMut::new(),
            stage: Stage::Header,
        }
    }

    /// Takes the next chunk of the stream; answers a batch each time one fills.
    pub(crate) fn push(&mut self, chunk: Bytes) -> Result<Option<RecordBatch>> {
        self.pending.extend([chunk]);
        self.read()
    }

    /// The last batch, once the stream ended; an error where it ended inside a tuple.
    pub(crate) fn finish(mut self) -> Result<Option<RecordBatch>> {
        if self.read()?.is_some() {
            return Err(ConnectorError::internal(
                "binary COPY data held rows past a batch no push answered",
            ));
        }
        if self.stage != Stage::Ended {
            return Err(ConnectorError::internal(
                "binary COPY data ended before its trailer",
            ));
        }
        (self.built > 0).then(|| self.batch()).transpose()
    }

    /// Reads what is pending until a batch fills, which it answers, or until no whole tuple is.
    fn read(&mut self) -> Result<Option<RecordBatch>> {
        if self.limits.rows == 0 {
            return Err(ConnectorError::internal(
                "binary COPY data is read into batches of no rows",
            ));
        }
        if self.stage == Stage::Header {
            if self.pending.len() < COPY_HEADER.len() {
                return Ok(None);
            }
            if !self.pending.starts_with(COPY_HEADER) {
                return Err(ConnectorError::internal(
                    "the data read does not start as binary COPY data from Postgres does",
                ));
            }
            self.pending.advance(COPY_HEADER.len());
            self.stage = Stage::Tuples;
        }
        while self.stage == Stage::Tuples {
            match self.tuple()? {
                None => return Ok(None),
                Some(Tuple::Trailer) => {
                    self.pending.advance(COPY_TRAILER.len());
                    self.stage = Stage::Ended;
                }
                Some(Tuple::Row { length, weight }) => {
                    // A row alone takes no more than a batch holds, so the batch holds some.
                    if self.held + weight > self.limits.bytes {
                        return self.batch().map(Some);
                    }
                    self.append(length)?;
                    self.held += weight;
                    self.built += 1;
                    if self.built == self.limits.rows {
                        return self.batch().map(Some);
                    }
                }
            }
        }
        if self.pending.is_empty() {
            Ok(None)
        } else {
            Err(ConnectorError::internal(
                "binary COPY data goes on past its trailer",
            ))
        }
    }

    /// The tuple at the start of what is pending, once all of it is; an error where its field
    /// count is not the table's, a field's length is not one Postgres writes of its type, or its
    /// values take more bytes than a batch holds, each told at the length that shows it, before
    /// the bytes it counts are waited for.
    fn tuple(&self) -> Result<Option<Tuple>> {
        let Some(count) = self.pending.get(..2) else {
            return Ok(None);
        };
        let count = i16::from_be_bytes(count.try_into().expect("two bytes"));
        if count == -1 {
            return Ok(Some(Tuple::Trailer));
        }
        if usize::try_from(count).ok() != Some(self.builders.len()) {
            return Err(ConnectorError::internal(format!(
                "a tuple of binary COPY data has {count} fields, where its table has {}",
                self.builders.len()
            )));
        }
        let mut at = 2;
        let mut weight = 0;
        // The value that takes the most bytes so far: its width, its field and its size.
        let mut largest = (0, 0, 0);
        for (index, builder) in self.builders.iter().enumerate() {
            let Some(length) = self.pending.get(at..at + 4) else {
                return Ok(None);
            };
            let length = i32::from_be_bytes(length.try_into().expect("four bytes"));
            let size = field(length).map_err(|error| self.in_column(index, &error.to_string()))?;
            if let Some(size) = size
                && !builder.takes(size)
            {
                return Err(self.in_column(
                    index,
                    &format!(
                        "binary COPY data holds a value of {size} bytes, which no value of its \
                         type takes"
                    ),
                ));
            }
            let width = builder.width(size);
            weight += width;
            if width > largest.0 {
                largest = (width, index, size.unwrap_or_default());
            }
            if weight > self.limits.bytes {
                let (_, index, size) = largest;
                return Err(self.too_long(index, size, at));
            }
            at += 4 + size.unwrap_or_default();
        }
        Ok((self.pending.len() >= at).then_some(Tuple::Row { length: at, weight }))
    }

    /// The `Internal` error `error` is, of column `index`.
    fn in_column(&self, index: usize, error: &str) -> ConnectorError {
        let name = self.schema.field(index).name();
        ConnectorError::internal(format!("column {name:?}: {error}"))
    }

    /// The `Data` error refusing the row at the start of what is pending, whose values take more
    /// bytes than a batch holds, field `index`'s the most, of `size` bytes, and whose field
    /// whose length starts at `at` takes it past.
    fn too_long(&self, index: usize, size: usize, at: usize) -> ConnectorError {
        ConnectorError::data(format!(
            "{} holds {size} bytes, which take its row past the {} bytes a batch may hold",
            place(&self.schema, &self.key, index, &self.pending[..at]),
            self.limits.bytes,
        ))
        .with_code(LIMIT_EXCEEDED)
    }

    /// Appends the row of `length` bytes at the start of what is pending to the builders; a
    /// `Data` error where a value is a special one its column refuses.
    fn append(&mut self, length: usize) -> Result<()> {
        let fields = Fields::of(&self.pending[..length]);
        for (index, (builder, raw)) in self.builders.iter_mut().zip(fields).enumerate() {
            let raw = raw?;
            if let (Some(special), Some(value)) = (self.specials[index], raw)
                && let Some(what) = builder.special(special, value)
            {
                let field = self.schema.field(index);
                return Err(ConnectorError::data(format!(
                    "{} {what}, which `{}` does not hold: list the column in its table's \
                     `as_text` to read it as its text",
                    place(&self.schema, &self.key, index, &self.pending[..length]),
                    logical(field),
                ))
                .with_code(VALUE_UNREPRESENTABLE));
            }
            builder.append(raw).map_err(|error| {
                let name = self.schema.field(index).name();
                ConnectorError::internal(format!("column {name:?}: {error}"))
            })?;
        }
        self.pending.advance(length);
        Ok(())
    }

    /// The rows built so far, as a batch of the schema.
    fn batch(&mut self) -> Result<RecordBatch> {
        self.built = 0;
        self.held = 0;
        let columns: Vec<ArrayRef> = self.builders.iter_mut().map(Builder::finish).collect();
        RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(|error| {
            ConnectorError::internal(format!(
                "the rows read do not make a batch of the schema they are read in: {error}"
            ))
        })
    }
}

/// Column `index` of `schema`, of the row whose fields `tuple` starts with, named by the fields
/// `key` lists, each of which `tuple` holds or is shown as `?`.
fn place(schema: &Schema, key: &[usize], index: usize, tuple: &[u8]) -> String {
    let name = schema.field(index).name();
    if key.is_empty() {
        return format!("column {name:?} of a row");
    }
    let fields: Vec<Option<&[u8]>> = Fields::of(tuple).map_while(Result::ok).collect();
    let mut shown = Vec::with_capacity(key.len());
    for field in key {
        shown.push(match fields.get(*field) {
            Some(Some(raw)) => key_text(raw),
            Some(None) => "null".to_owned(),
            None => "?".to_owned(),
        });
    }
    format!("column {name:?} of the row keyed ({})", shown.join(", "))
}

/// The text of a key's field, quoted and escaped, its first [`KEY_CHARACTERS`] characters alone
/// where it has more.
fn key_text(raw: &[u8]) -> String {
    let text = String::from_utf8_lossy(raw);
    let mut characters = text.chars();
    let kept: String = characters.by_ref().take(KEY_CHARACTERS).collect();
    let cut = if characters.next().is_some() {
        "…"
    } else {
        ""
    };
    format!("\"{}\"{cut}", kept.escape_debug())
}

/// The logical type `field` lands as, as the engine names it, or its Arrow type where it has none.
fn logical(field: &Field) -> String {
    nurt_connector::Field::from_arrow(field).map_or_else(
        |_| field.data_type().to_string(),
        |landed| landed.logical_type().to_string(),
    )
}

/// The length of the field binary COPY data gives as `length`: none where it is null, and an
/// error where it is one Postgres does not write.
fn field(length: i32) -> Result<Option<usize>> {
    if length == -1 {
        return Ok(None);
    }
    match usize::try_from(length) {
        Ok(length) if length <= MAX_FIELD => Ok(Some(length)),
        _ => Err(ConnectorError::internal(format!(
            "binary COPY data holds a field of {length} bytes, which no field of Postgres has"
        ))),
    }
}

/// The fields of a tuple, each its bytes or none where it is null, as far as they are whole.
struct Fields<'a> {
    tuple: &'a [u8],
    at: usize,
}

impl<'a> Fields<'a> {
    /// The fields of `tuple`, past its field count.
    fn of(tuple: &'a [u8]) -> Self {
        Self { tuple, at: 2 }
    }
}

impl<'a> Iterator for Fields<'a> {
    type Item = Result<Option<&'a [u8]>>;

    fn next(&mut self) -> Option<Self::Item> {
        let length = self.tuple.get(self.at..self.at + 4)?;
        self.at += 4;
        let size = match field(i32::from_be_bytes(length.try_into().expect("four bytes"))) {
            Ok(size) => size,
            Err(error) => return Some(Err(error)),
        };
        let Some(size) = size else {
            return Some(Ok(None));
        };
        let raw = self.tuple.get(self.at..self.at + size)?;
        self.at += size;
        Some(Ok(Some(raw)))
    }
}
