//! Binary `COPY` to Arrow: the tuples `COPY … TO STDOUT (FORMAT binary)` writes, read into
//! batches of each column's own Arrow type.
//!
//! The bytes come from a server, so each length is checked before it is used and none decides an
//! allocation: a field longer than 1 GiB, a value of a fixed width of another length or a numeric
//! longer than its precision needs, a tuple of another number of fields than the table's, or a
//! stream that ends inside a tuple is an `Internal` error. A value is refused at its length, before
//! its bytes are waited for, so what the decoder holds is bounded by the bytes of a batch and a row.
//!
//! A value Postgres writes that its column's Arrow type does not hold, a special value of the
//! column's type, is a `Data` error, coded [`VALUE_UNREPRESENTABLE`], and so is a row whose values
//! take more bytes than a row may, coded [`LIMIT_EXCEEDED`](nurt_connector::LIMIT_EXCEEDED)
//! with the limit: the SDK's codes of refused values. Each names its column and the row by its
//! key, never the value.
mod builder;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use bytes::{Buf as _, Bytes, BytesMut};
use nurt_connector::arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use nurt_connector::arrow_schema::{Field, Schema, SchemaRef};
use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::text;
use nurt_connector::{ConnectorError, LimitExceeded, Result, VALUE_UNREPRESENTABLE};

use super::read::Special;
use super::{COPY_HEADER, COPY_TRAILER, Native, ROW_BYTES};
use builder::Builder;

/// The longest field read: Postgres stores no value longer.
const MAX_FIELD: usize = 1 << 30;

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

/// What a batch the decoder answers holds, by its rows and by the bytes its values take: a value
/// of text or bytes its bytes and the four of its offset, and any other value, or a null, the
/// bytes of its Arrow type's slot, a boolean one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BatchLimits {
    /// The most rows it holds.
    pub rows: usize,
    /// The bytes it is ended at: a batch that holds a row ends before a row that would take its
    /// values past them, so a row alone may take more.
    pub aim: usize,
    /// The most bytes the values one row pushes take, its hidden ones left out: a row past them is
    /// refused, a `Data` error coded `limit_exceeded`.
    pub row_bytes: usize,
}

/// Reads binary COPY data, with its header, into batches within its [`BatchLimits`].
///
/// A batch is answered as soon as it fills, or as soon as the next row would take its values past
/// the bytes it aims at; where a chunk holds rows past it, they wait, and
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
    /// How many of the first fields are hidden: read, and dropped before a row is pushed.
    hidden: usize,
    /// What a batch holds, its bytes, and a row's, never more than an Arrow array of text or
    /// bytes counts with its 32-bit offsets.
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
            hidden: 0,
            limits: BatchLimits {
                aim: addressable(limits.aim),
                row_bytes: addressable(limits.row_bytes),
                ..limits
            },
            built: 0,
            held: 0,
            pending: BytesMut::new(),
            stage: Stage::Header,
        }
    }

    /// The decoder, its first `hidden` fields read and dropped before a row is pushed: they count
    /// toward the batch it holds, and not toward the bytes a row may take, which bound what is
    /// pushed.
    #[must_use]
    pub(crate) fn hiding(mut self, hidden: usize) -> Self {
        self.hidden = hidden;
        self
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
                    // A row past the aim goes alone, in a batch of its own.
                    if self.built > 0 && self.held + weight > self.limits.aim {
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
    /// count is not the table's, a field's length is not one Postgres writes of its type, or the
    /// values it pushes take more bytes than a row may, each told at the length that shows it,
    /// before the bytes it counts are waited for.
    ///
    /// Its weight is of every field, the hidden ones among them, which the batch holds.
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
        // The bytes the values pushed take, and the largest of those values so far: its width and
        // its field.
        let mut pushed = 0;
        let mut largest = (0, 0);
        for (index, builder) in self.builders.iter().enumerate() {
            let Some(length) = self.pending.get(at..at + 4) else {
                return Ok(None);
            };
            let length = i32::from_be_bytes(length.try_into().expect("four bytes"));
            let size = field(length).map_err(|error| error.context(column(&self.schema, index)))?;
            if let Some(size) = size
                && !builder.takes(size)
            {
                return Err(ConnectorError::internal(format!(
                    "binary COPY data holds a value of {size} bytes, which no value of its type \
                     takes"
                ))
                .context(column(&self.schema, index)));
            }
            let width = builder.width(size);
            weight += width;
            if index >= self.hidden {
                pushed += width;
                if width > largest.0 {
                    largest = (width, index);
                }
                if pushed > self.limits.row_bytes {
                    return Err(self.too_long(largest.1, pushed, at));
                }
            }
            at += 4 + size.unwrap_or_default();
        }
        Ok((self.pending.len() >= at).then_some(Tuple::Row { length: at, weight }))
    }

    /// The `Data` error refusing the row at the start of what is pending, whose pushed values,
    /// field `index`'s the most, take `weight` bytes as far as the field whose length starts at
    /// `at`, more than a row may: past the limit, named by that field and the row's key.
    fn too_long(&self, index: usize, weight: usize, at: usize) -> ConnectorError {
        let exceeded = LimitExceeded {
            name: ROW_BYTES,
            limit: u64::try_from(self.limits.row_bytes).unwrap_or(u64::MAX),
            actual: u64::try_from(weight).unwrap_or(u64::MAX),
        };
        ConnectorError::exceeds(exceeded).context(place(
            &self.schema,
            &self.key,
            index,
            &self.pending[..at],
        ))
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
                ConnectorError::internal(error.to_string()).context(column(&self.schema, index))
            })?;
        }
        self.pending.advance(length);
        Ok(())
    }

    /// The rows built so far, as a batch of the schema: of their count, which a schema of no
    /// column keeps too.
    fn batch(&mut self) -> Result<RecordBatch> {
        let rows = RecordBatchOptions::new().with_row_count(Some(self.built));
        self.built = 0;
        self.held = 0;
        let columns: Vec<ArrayRef> = self.builders.iter_mut().map(Builder::finish).collect();
        RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &rows).map_err(
            |error| {
                ConnectorError::internal(format!(
                    "the rows read do not make a batch of the schema they are read in: {error}"
                ))
            },
        )
    }
}

/// The most of `bytes` a batch's values may take: what an Arrow array of text or bytes addresses
/// with its 32-bit offsets, whatever more a batch is given.
fn addressable(bytes: usize) -> usize {
    let offsets = usize::try_from(i32::MAX).expect("a 32-bit offset fits a usize");
    bytes.min(offsets)
}

/// Column `index` of `schema`, of the row whose fields `tuple` starts with, named by the fields
/// `key` lists, each of which `tuple` holds, as its text quoted as the SDK quotes a value, or is
/// shown as `?`.
fn place(schema: &Schema, key: &[usize], index: usize, tuple: &[u8]) -> String {
    let column = column(schema, index);
    if key.is_empty() {
        return format!("{column} of a row");
    }
    let fields: Vec<Option<&[u8]>> = Fields::of(tuple).map_while(Result::ok).collect();
    let mut shown = Vec::with_capacity(key.len());
    for field in key {
        shown.push(match fields.get(*field) {
            Some(Some(raw)) => text::quoted(String::from_utf8_lossy(raw), QUOTED_BYTES),
            Some(None) => "null".to_owned(),
            None => "?".to_owned(),
        });
    }
    format!("{column} of the row keyed ({})", shown.join(", "))
}

/// Column `index` of `schema`, as an error names it: its name quoted as the SDK quotes a name.
fn column(schema: &Schema, index: usize) -> String {
    format!(
        "column {}",
        text::quoted(schema.field(index).name(), QUOTED_BYTES)
    )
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
