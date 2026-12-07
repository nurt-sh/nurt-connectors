//! A column's values as its table's column takes them: which Arrow types it holds, what of
//! them Postgres stores, and each value's binary form.

use bytes::{BufMut as _, BytesMut};
use nurt_connector::LogicalType;
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type,
};
use nurt_connector::arrow_array::{Array, BooleanArray, FixedSizeBinaryArray};
use nurt_connector::arrow_buffer::ScalarBuffer;
use nurt_connector::arrow_schema::DataType;
use postgres_protocol::types as binary;

use super::Refusal;
use super::arrays::{Blobs, Decimals, Floats, Integers, Numerics, Texts, Ticks};
use super::jsonb::jsonb;
use crate::types::numeric::Numeric;
use crate::types::{
    DAY_MICROS, FIRST_DAY, FIRST_MICROS, JSONB_VERSION, LAST_DAY, Native, POSTGRES_EPOCH_DAYS,
    POSTGRES_EPOCH_MICROS,
};

/// A column's values, whatever Arrow type carries them, as its table's column takes them.
pub(super) enum Values<'a> {
    Boolean(&'a BooleanArray),
    SmallInt(Integers<'a>),
    Integer(Integers<'a>),
    BigInt(Integers<'a>),
    Real(&'a ScalarBuffer<f32>),
    Double(Floats<'a>),
    Numeric(Numerics<'a>),
    /// `text` and `json`, whose binary forms are their text.
    Text(Texts<'a>),
    Jsonb(Texts<'a>),
    Bytea(Blobs<'a>),
    Uuid(&'a FixedSizeBinaryArray),
    Date(&'a ScalarBuffer<i32>),
    Time(Ticks<'a>),
    Timestamp(Ticks<'a>),
}

impl<'a> Values<'a> {
    /// `array`'s values, of the extension type `extension` names, as a column of `native` takes
    /// them; none where that column does not hold their type.
    pub(super) fn new(
        native: Native,
        array: &'a dyn Array,
        extension: Option<&LogicalType>,
    ) -> Option<Self> {
        use DataType as D;
        use Native as N;
        let json = extension == Some(&LogicalType::Json);
        let uuid = extension == Some(&LogicalType::Uuid);
        Some(match (native, array.data_type()) {
            (N::Boolean, D::Boolean) => Self::Boolean(array.as_boolean()),
            (N::SmallInt, D::Int8 | D::Int16) => Self::SmallInt(Integers::new(array)?),
            (N::Integer, D::Int8 | D::Int16 | D::Int32) => Self::Integer(Integers::new(array)?),
            (N::BigInt, D::Int8 | D::Int16 | D::Int32 | D::Int64) => {
                Self::BigInt(Integers::new(array)?)
            }
            (N::Real, D::Float32) => Self::Real(array.as_primitive::<Float32Type>().values()),
            (N::Double, D::Float32) => {
                Self::Double(Floats::Single(array.as_primitive::<Float32Type>().values()))
            }
            (N::Double, D::Float64) => {
                Self::Double(Floats::Double(array.as_primitive::<Float64Type>().values()))
            }
            (N::Numeric { precision, scale }, D::Decimal128(held, held_scale)) => {
                let values = Decimals::Narrow(array.as_primitive::<Decimal128Type>().values());
                Self::Numeric(Numerics::new(
                    (precision, scale),
                    (*held, *held_scale),
                    values,
                )?)
            }
            (N::Numeric { precision, scale }, D::Decimal256(held, held_scale)) => {
                let values = Decimals::Wide(array.as_primitive::<Decimal256Type>().values());
                Self::Numeric(Numerics::new(
                    (precision, scale),
                    (*held, *held_scale),
                    values,
                )?)
            }
            (N::Text, D::Utf8 | D::LargeUtf8 | D::Utf8View) if !json => {
                Self::Text(Texts::new(array)?)
            }
            (N::Json, D::Utf8 | D::LargeUtf8 | D::Utf8View) if json => {
                Self::Text(Texts::new(array)?)
            }
            (N::Jsonb, D::Utf8 | D::LargeUtf8 | D::Utf8View) if json => {
                Self::Jsonb(Texts::new(array)?)
            }
            (N::Bytea, D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_))
                if !uuid =>
            {
                Self::Bytea(Blobs::new(array)?)
            }
            (N::Uuid, D::FixedSizeBinary(16)) if uuid => Self::Uuid(array.as_fixed_size_binary()),
            (N::Date, D::Date32) => Self::Date(array.as_primitive::<Date32Type>().values()),
            (N::Time, D::Time32(_) | D::Time64(_)) => Self::Time(Ticks::new(array)?),
            (N::Timestamp, D::Timestamp(_, None)) => Self::Timestamp(Ticks::new(array)?),
            (N::TimestampTz, D::Timestamp(_, Some(zone))) if zone.as_ref() == "UTC" => {
                Self::Timestamp(Ticks::new(array)?)
            }
            _ => return None,
        })
    }

    /// Whether the column stores its value at `index`.
    pub(super) fn check(&self, index: usize) -> Result<(), Refusal> {
        match self {
            Self::Boolean(_)
            | Self::SmallInt(_)
            | Self::Integer(_)
            | Self::BigInt(_)
            | Self::Real(_)
            | Self::Double(_)
            | Self::Bytea(_)
            | Self::Uuid(_) => Ok(()),
            Self::Numeric(numerics) => numerics.check(index),
            Self::Text(texts) => without_nul(texts.value(index)),
            Self::Jsonb(texts) => {
                let text = texts.value(index);
                without_nul(text)?;
                jsonb(text.as_bytes())
            }
            Self::Date(days) => date(days[index]).map(drop),
            Self::Time(ticks) => time(ticks.micros(index)?).map(drop),
            Self::Timestamp(ticks) => timestamp(ticks.micros(index)?).map(drop),
        }
    }

    /// The bytes of text or bytes the value at `index` holds; none for a value of fixed width.
    pub(super) fn bytes(&self, index: usize) -> usize {
        match self {
            Self::Text(texts) | Self::Jsonb(texts) => texts.value(index).len(),
            Self::Bytea(blobs) => blobs.value(index).len(),
            Self::Boolean(_)
            | Self::SmallInt(_)
            | Self::Integer(_)
            | Self::BigInt(_)
            | Self::Real(_)
            | Self::Double(_)
            | Self::Numeric(_)
            | Self::Uuid(_)
            | Self::Date(_)
            | Self::Time(_)
            | Self::Timestamp(_) => 0,
        }
    }

    /// Writes the value at `index` as a field: its length, then its binary form.
    pub(super) fn write(&self, index: usize, out: &mut BytesMut) -> Result<(), Refusal> {
        match self {
            Self::Boolean(values) => field(out, 1, values.value(index), binary::bool_to_sql),
            Self::SmallInt(integers) => {
                let value = i16::try_from(integers.value(index))
                    .expect("a smallint column takes integers of 16 bits at most");
                field(out, 2, value, binary::int2_to_sql);
            }
            Self::Integer(integers) => {
                let value = i32::try_from(integers.value(index))
                    .expect("an integer column takes integers of 32 bits at most");
                field(out, 4, value, binary::int4_to_sql);
            }
            Self::BigInt(integers) => field(out, 8, integers.value(index), binary::int8_to_sql),
            Self::Real(values) => field(out, 4, values[index], binary::float4_to_sql),
            Self::Double(floats) => field(out, 8, floats.value(index), binary::float8_to_sql),
            Self::Numeric(numerics) => {
                let numeric = Numeric::new(numerics.values.value(index), numerics.scale);
                field(out, numeric.length(), numerics.dscale, |dscale, out| {
                    numeric.put(dscale, out);
                });
            }
            Self::Text(texts) => {
                let text = texts.value(index);
                field(out, length(text.len())?, text, binary::text_to_sql);
            }
            Self::Jsonb(texts) => {
                let text = texts.value(index);
                field(out, length(text.len() + 1)?, text, |text, out| {
                    out.put_u8(JSONB_VERSION);
                    binary::text_to_sql(text, out);
                });
            }
            Self::Bytea(blobs) => {
                let bytes = blobs.value(index);
                field(out, length(bytes.len())?, bytes, binary::bytea_to_sql);
            }
            Self::Uuid(values) => {
                let bytes = values.value(index).try_into();
                let bytes = bytes.expect("a uuid column's values are 16 bytes");
                field(out, 16, bytes, binary::uuid_to_sql);
            }
            Self::Date(days) => field(out, 4, date(days[index])?, binary::date_to_sql),
            Self::Time(ticks) => field(out, 8, time(ticks.micros(index)?)?, binary::time_to_sql),
            Self::Timestamp(ticks) => {
                let micros = timestamp(ticks.micros(index)?)?;
                field(out, 8, micros, binary::timestamp_to_sql);
            }
        }
        Ok(())
    }
}

/// Writes a field of `length` bytes, which `put` writes of `value`.
fn field<T>(out: &mut BytesMut, length: i32, value: T, put: impl FnOnce(T, &mut BytesMut)) {
    out.put_i32(length);
    put(value, out);
}

/// The days since 2000-01-01 of `days` since 1970-01-01, where Postgres's calendar holds the day:
/// past it, Postgres reads a day as an infinity or refuses it.
fn date(days: i32) -> Result<i32, Refusal> {
    if (FIRST_DAY..=LAST_DAY).contains(&days) {
        Ok(days - POSTGRES_EPOCH_DAYS)
    } else {
        Err(Refusal::OutOfRange)
    }
}

/// `micros` since midnight, where they are within a day.
fn time(micros: i64) -> Result<i64, Refusal> {
    if (0..=DAY_MICROS).contains(&micros) {
        Ok(micros)
    } else {
        Err(Refusal::OutOfRange)
    }
}

/// The microseconds since 2000-01-01 of `micros` since 1970-01-01, where Postgres's calendar holds
/// the instant: before it, Postgres reads one as an infinity or refuses it.
fn timestamp(micros: i64) -> Result<i64, Refusal> {
    if micros < FIRST_MICROS {
        return Err(Refusal::OutOfRange);
    }
    Ok(micros - POSTGRES_EPOCH_MICROS)
}

/// `length` bytes as a field's length, where a field holds them.
pub(super) fn length(length: usize) -> Result<i32, Refusal> {
    i32::try_from(length).map_err(|_| Refusal::OutOfRange)
}

/// Refuses `text` where it holds a NUL.
fn without_nul(text: &str) -> Result<(), Refusal> {
    if text.as_bytes().contains(&0) {
        Err(Refusal::Nul)
    } else {
        Ok(())
    }
}
