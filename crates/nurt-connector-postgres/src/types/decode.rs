//! Binary `COPY` to Arrow: the tuples `COPY … TO STDOUT (FORMAT binary)` writes, read into
//! batches of each column's own Arrow type.
//!
//! The bytes come from a server, so each length is checked before it is used and none decides an
//! allocation: a field longer than 1 GiB, a tuple of another number of fields than the table's, or
//! a stream that ends inside a tuple is an `Internal` error.
mod builder;
#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use bytes::{Buf as _, Bytes, BytesMut};
use nurt_connector::{ConnectorError, Result};

use super::{COPY_HEADER, COPY_TRAILER, Native};
use builder::Builder;

/// The longest field read: Postgres stores no value longer.
const MAX_FIELD: usize = 1 << 30;

/// Reads binary COPY data, with its header, into batches of at most `rows` rows.
///
/// A batch is answered as soon as it fills, or as soon as the next row would take a column of
/// text or bytes past what an Arrow array of it holds; where a chunk holds rows past it, they wait,
/// and [`push`](Self::push) answers the next batch of them when given an empty chunk. Pushing
/// empty chunks until one answers none leaves only the last batch for [`finish`](Self::finish).
///
/// After an error the decoder is to be dropped: the row it failed in may be half built.
#[derive(Debug)]
pub(crate) struct Decoder {
    schema: SchemaRef,
    builders: Vec<Builder>,
    rows: usize,
    /// The rows the builders hold.
    built: usize,
    /// The bytes of the stream not yet read: a tuple not yet whole, and any after it.
    pending: BytesMut,
    stage: Stage,
    /// The most bytes a column of text or bytes holds in one batch: what an Arrow array of it
    /// counts with its 32-bit offsets.
    bytes: usize,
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
    /// A row, of this many bytes.
    Row(usize),
    /// The trailer.
    Trailer,
}

impl Decoder {
    /// A decoder of tuples of `columns`, into batches of `schema`, whose types are the columns'
    /// own: those [`Builder::new`] builds.
    pub(crate) fn new(schema: SchemaRef, columns: Vec<Native>, rows: usize) -> Self {
        Self {
            schema,
            builders: columns.into_iter().map(Builder::new).collect(),
            rows,
            built: 0,
            pending: BytesMut::new(),
            stage: Stage::Header,
            bytes: usize::try_from(i32::MAX).expect("a 32-bit offset fits a usize"),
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
        if self.rows == 0 {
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
                Some(Tuple::Row(length)) => {
                    if !self.fits(length)? {
                        if self.built == 0 {
                            return Err(ConnectorError::internal(
                                "a row of binary COPY data holds more bytes in a column than an \
                                 Arrow array of it holds",
                            ));
                        }
                        return self.batch().map(Some);
                    }
                    self.append(length)?;
                    self.built += 1;
                    if self.built == self.rows {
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
    /// count is not the table's or a field's length is not one Postgres writes.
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
        for _ in 0..self.builders.len() {
            let Some(length) = self.pending.get(at..at + 4) else {
                return Ok(None);
            };
            at += 4 + field(i32::from_be_bytes(length.try_into().expect("four bytes")))?
                .unwrap_or_default();
        }
        Ok((self.pending.len() >= at).then_some(Tuple::Row(at)))
    }

    /// Whether the row of `length` bytes at the start of what is pending fits the builders.
    fn fits(&self, length: usize) -> Result<bool> {
        let fields = Fields::of(&self.pending[..length]);
        for (builder, raw) in self.builders.iter().zip(fields) {
            if !builder.fits(raw?, self.bytes) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Appends the row of `length` bytes at the start of what is pending to the builders.
    fn append(&mut self, length: usize) -> Result<()> {
        let Self {
            pending, builders, ..
        } = self;
        let fields = Fields::of(&pending[..length]);
        for (index, (builder, raw)) in builders.iter_mut().zip(fields).enumerate() {
            builder.append(raw?).map_err(|error| {
                ConnectorError::internal(format!(
                    "field {index} of a tuple of binary COPY data: {error}"
                ))
            })?;
        }
        pending.advance(length);
        Ok(())
    }

    /// The rows built so far, as a batch of the schema.
    fn batch(&mut self) -> Result<RecordBatch> {
        self.built = 0;
        let columns: Vec<ArrayRef> = self.builders.iter_mut().map(Builder::finish).collect();
        RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(|error| {
            ConnectorError::internal(format!(
                "the rows read do not make a batch of the schema they are read in: {error}"
            ))
        })
    }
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

/// The fields of a whole tuple, each its bytes or none where it is null.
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
        Some(Ok(size.map(|size| {
            let raw = &self.tuple[self.at..self.at + size];
            self.at += size;
            raw
        })))
    }
}
