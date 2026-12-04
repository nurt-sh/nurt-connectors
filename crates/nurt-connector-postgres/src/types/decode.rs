//! Binary `COPY` to Arrow: the tuples `COPY … TO STDOUT (FORMAT binary)` writes, read into
//! batches of each column's own Arrow type.
//!
//! The bytes come from a server, so each length is checked before it is used and none decides an
//! allocation: a field longer than 1 GiB, a tuple of another number of fields than the table's, or
//! a stream that ends inside a tuple is an `Internal` error.

#[cfg(test)]
mod tests;

use std::error::Error;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Decimal256Builder,
    FixedSizeBinaryBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::i256;
use arrow_schema::SchemaRef;
use bytes::{Buf as _, Bytes, BytesMut};
use nurt_connector::{ConnectorError, Result};
use postgres_protocol::types as binary;

use super::encode::{COPY_HEADER, COPY_TRAILER, JSONB_VERSION};
use super::{
    DAY_MICROS, FIRST_DAY, FIRST_MICROS, LAST_DAY, NUMERIC_NEGATIVE, Native, POSTGRES_EPOCH_DAYS,
    POSTGRES_EPOCH_MICROS,
};

/// The longest field read: Postgres stores no value longer.
const MAX_FIELD: usize = 1 << 30;

/// The widest decimal Arrow's 128-bit decimals hold.
const NARROW_PRECISION: u8 = 38;

/// A value's error, which names no value.
type Refused = Box<dyn Error + Send + Sync>;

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

/// A column's values as they are read, into the Arrow type of its own.
#[derive(Debug)]
enum Builder {
    Boolean(BooleanBuilder),
    SmallInt(Int16Builder),
    Integer(Int32Builder),
    BigInt(Int64Builder),
    Real(Float32Builder),
    Double(Float64Builder),
    Numeric {
        builder: Decimals,
        scale: u8,
        /// What every value's magnitude is below: ten to the column's precision.
        bound: i256,
    },
    /// `text` and `json`, whose binary forms are their text.
    Text(StringBuilder),
    Jsonb(StringBuilder),
    Bytea(BinaryBuilder),
    Uuid(FixedSizeBinaryBuilder),
    Date(Date32Builder),
    Time(Time64MicrosecondBuilder),
    Timestamp(TimestampMicrosecondBuilder),
}

/// Decimals of the Arrow width of their precision.
#[derive(Debug)]
enum Decimals {
    Narrow(Decimal128Builder),
    Wide(Decimal256Builder),
}

impl Builder {
    /// The values of a column of `native`, into its own Arrow type: an integer, a float, a
    /// boolean, a date or text of its own, a decimal of its precision and scale, 128 bits wide up
    /// to 38 digits and 256 beyond, bytes, 16 fixed bytes for a UUID, a time of day in
    /// microseconds, and an instant in microseconds, `UTC` where it has a zone.
    fn new(native: Native) -> Self {
        match native {
            Native::Boolean => Self::Boolean(BooleanBuilder::new()),
            Native::SmallInt => Self::SmallInt(Int16Builder::new()),
            Native::Integer => Self::Integer(Int32Builder::new()),
            Native::BigInt => Self::BigInt(Int64Builder::new()),
            Native::Real => Self::Real(Float32Builder::new()),
            Native::Double => Self::Double(Float64Builder::new()),
            Native::Numeric { precision, scale } => {
                let arrow_scale = i8::try_from(scale).expect("a numeric's scale is at most 76");
                let builder = if precision <= NARROW_PRECISION {
                    Decimals::Narrow(
                        Decimal128Builder::new()
                            .with_precision_and_scale(precision, arrow_scale)
                            .expect("a declared numeric is an Arrow decimal"),
                    )
                } else {
                    Decimals::Wide(
                        Decimal256Builder::new()
                            .with_precision_and_scale(precision, arrow_scale)
                            .expect("a declared numeric is an Arrow decimal"),
                    )
                };
                Self::Numeric {
                    builder,
                    scale,
                    bound: i256::from_i128(10)
                        .checked_pow(u32::from(precision))
                        .expect("ten to a numeric's precision fits 256 bits"),
                }
            }
            Native::Text | Native::Json => Self::Text(StringBuilder::new()),
            Native::Jsonb => Self::Jsonb(StringBuilder::new()),
            Native::Bytea => Self::Bytea(BinaryBuilder::new()),
            Native::Uuid => Self::Uuid(FixedSizeBinaryBuilder::new(16)),
            Native::Date => Self::Date(Date32Builder::new()),
            Native::Time => Self::Time(Time64MicrosecondBuilder::new()),
            Native::Timestamp => Self::Timestamp(TimestampMicrosecondBuilder::new()),
            Native::TimestampTz => {
                Self::Timestamp(TimestampMicrosecondBuilder::new().with_timezone("UTC"))
            }
        }
    }

    /// Whether appending the value `raw` is the binary form of keeps the bytes the column holds
    /// within `bytes`.
    fn fits(&self, raw: Option<&[u8]>, bytes: usize) -> bool {
        let size = raw.map_or(0, <[u8]>::len);
        let (held, adding) = match self {
            Self::Text(builder) => (builder.values_slice().len(), size),
            // A jsonb value's version byte is not kept.
            Self::Jsonb(builder) => (builder.values_slice().len(), size.saturating_sub(1)),
            Self::Bytea(builder) => (builder.values_slice().len(), size),
            Self::Boolean(_)
            | Self::SmallInt(_)
            | Self::Integer(_)
            | Self::BigInt(_)
            | Self::Real(_)
            | Self::Double(_)
            | Self::Numeric { .. }
            | Self::Uuid(_)
            | Self::Date(_)
            | Self::Time(_)
            | Self::Timestamp(_) => return true,
        };
        held + adding <= bytes
    }

    /// Appends the value `raw` is the binary form of, or a null where it is none.
    fn append(&mut self, raw: Option<&[u8]>) -> Result<(), Refused> {
        let Some(raw) = raw else {
            self.append_null();
            return Ok(());
        };
        match self {
            Self::Boolean(builder) => builder.append_value(binary::bool_from_sql(raw)?),
            Self::SmallInt(builder) => builder.append_value(binary::int2_from_sql(raw)?),
            Self::Integer(builder) => builder.append_value(binary::int4_from_sql(raw)?),
            Self::BigInt(builder) => builder.append_value(binary::int8_from_sql(raw)?),
            Self::Real(builder) => builder.append_value(binary::float4_from_sql(raw)?),
            Self::Double(builder) => builder.append_value(binary::float8_from_sql(raw)?),
            Self::Numeric {
                builder,
                scale,
                bound,
            } => {
                let value = numeric_from_sql(raw, *scale)?;
                if !(value < *bound && value > -*bound) {
                    return Err("a numeric has more digits than its column".into());
                }
                match builder {
                    Decimals::Narrow(builder) => builder.append_value(
                        value
                            .to_i128()
                            .ok_or("a numeric has more digits than its column")?,
                    ),
                    Decimals::Wide(builder) => builder.append_value(value),
                }
            }
            Self::Text(builder) => builder.append_value(binary::text_from_sql(raw)?),
            Self::Jsonb(builder) => match raw.split_first() {
                Some((&JSONB_VERSION, text)) => builder.append_value(binary::text_from_sql(text)?),
                _ => return Err("a jsonb value is not of the version read".into()),
            },
            Self::Bytea(builder) => builder.append_value(binary::bytea_from_sql(raw)),
            Self::Uuid(builder) => builder.append_value(binary::uuid_from_sql(raw)?)?,
            Self::Date(builder) => builder.append_value(date(binary::date_from_sql(raw)?)?),
            Self::Time(builder) => builder.append_value(time(binary::time_from_sql(raw)?)?),
            Self::Timestamp(builder) => {
                builder.append_value(timestamp(binary::timestamp_from_sql(raw)?)?);
            }
        }
        Ok(())
    }

    fn append_null(&mut self) {
        match self {
            Self::Boolean(builder) => builder.append_null(),
            Self::SmallInt(builder) => builder.append_null(),
            Self::Integer(builder) => builder.append_null(),
            Self::BigInt(builder) => builder.append_null(),
            Self::Real(builder) => builder.append_null(),
            Self::Double(builder) => builder.append_null(),
            Self::Numeric {
                builder: Decimals::Narrow(builder),
                ..
            } => builder.append_null(),
            Self::Numeric {
                builder: Decimals::Wide(builder),
                ..
            } => builder.append_null(),
            Self::Text(builder) | Self::Jsonb(builder) => builder.append_null(),
            Self::Bytea(builder) => builder.append_null(),
            Self::Uuid(builder) => builder.append_null(),
            Self::Date(builder) => builder.append_null(),
            Self::Time(builder) => builder.append_null(),
            Self::Timestamp(builder) => builder.append_null(),
        }
    }

    /// The values appended so far, as an array; the builder starts again empty.
    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Boolean(builder) => Arc::new(builder.finish()),
            Self::SmallInt(builder) => Arc::new(builder.finish()),
            Self::Integer(builder) => Arc::new(builder.finish()),
            Self::BigInt(builder) => Arc::new(builder.finish()),
            Self::Real(builder) => Arc::new(builder.finish()),
            Self::Double(builder) => Arc::new(builder.finish()),
            Self::Numeric {
                builder: Decimals::Narrow(builder),
                ..
            } => Arc::new(builder.finish()),
            Self::Numeric {
                builder: Decimals::Wide(builder),
                ..
            } => Arc::new(builder.finish()),
            Self::Text(builder) | Self::Jsonb(builder) => Arc::new(builder.finish()),
            Self::Bytea(builder) => Arc::new(builder.finish()),
            Self::Uuid(builder) => Arc::new(builder.finish()),
            Self::Date(builder) => Arc::new(builder.finish()),
            Self::Time(builder) => Arc::new(builder.finish()),
            Self::Timestamp(builder) => Arc::new(builder.finish()),
        }
    }
}

/// The days since 1970-01-01 of `days` since 2000-01-01, a day of Postgres's calendar; an error
/// for anything else, as an infinity.
fn date(days: i32) -> Result<i32, Refused> {
    let first = FIRST_DAY - POSTGRES_EPOCH_DAYS;
    let last = LAST_DAY - POSTGRES_EPOCH_DAYS;
    if (first..=last).contains(&days) {
        Ok(days + POSTGRES_EPOCH_DAYS)
    } else {
        Err("a date is not a day of Postgres's calendar".into())
    }
}

/// `micros` since midnight, a time of day; an error for any other.
fn time(micros: i64) -> Result<i64, Refused> {
    if (0..=DAY_MICROS).contains(&micros) {
        Ok(micros)
    } else {
        Err("a time is not a time of day".into())
    }
}

/// The microseconds since 1970-01-01 of `micros` since 2000-01-01, an instant of Postgres's
/// calendar that 64 bits of microseconds since 1970 hold; an error for anything else, as an
/// infinity.
fn timestamp(micros: i64) -> Result<i64, Refused> {
    if micros == i64::MAX || micros < FIRST_MICROS - POSTGRES_EPOCH_MICROS {
        return Err("a timestamp is not an instant of Postgres's calendar".into());
    }
    micros.checked_add(POSTGRES_EPOCH_MICROS).ok_or_else(|| {
        "a timestamp lies past 294247, which Arrow's 64 bits of microseconds do not reach".into()
    })
}

/// The value of the binary numeric `raw` as an integer of `scale` digits after the point; an
/// error where it is not a finite number, has a digit finer than `scale`, or exceeds 256 bits.
pub(crate) fn numeric_from_sql(raw: &[u8], scale: u8) -> Result<i256, Refused> {
    let field = |at: usize| -> Result<[u8; 2], Refused> {
        raw.get(at..at + 2)
            .and_then(|field| field.try_into().ok())
            .ok_or_else(|| "a numeric is cut short".into())
    };
    let count = usize::from(u16::from_be_bytes(field(0)?));
    let weight = i64::from(i16::from_be_bytes(field(2)?));
    let negative = match u16::from_be_bytes(field(4)?) {
        0 => false,
        NUMERIC_NEGATIVE => true,
        _ => return Err("a numeric is not a finite number".into()),
    };
    if raw.len() != 8 + 2 * count {
        return Err("a numeric's length does not fit its digits".into());
    }
    let ten = i256::from_i128(10);
    let mut total = i256::ZERO;
    for position in 0..count {
        let digit = u16::from_be_bytes(field(8 + 2 * position)?);
        if digit >= 10_000 {
            return Err("a numeric has a digit past its base".into());
        }
        if digit == 0 {
            continue;
        }
        // The power of ten one of this digit counts, in units of the scale.
        let power = 4 * (weight - i64::try_from(position)?) + i64::from(scale);
        let part = if let Ok(power) = u32::try_from(power) {
            ten.checked_pow(power)
                .and_then(|place| place.checked_mul(i256::from(i32::from(digit))))
                .ok_or("a numeric exceeds 256 bits")?
        } else {
            let divisor = u32::try_from(-power)
                .ok()
                .and_then(|exponent| 10_u32.checked_pow(exponent))
                .filter(|divisor| u32::from(digit) % divisor == 0)
                .ok_or("a numeric has a digit finer than its scale")?;
            i256::from(i64::from(u32::from(digit) / divisor))
        };
        total = total
            .checked_add(part)
            .ok_or("a numeric exceeds 256 bits")?;
    }
    Ok(if negative { -total } else { total })
}
