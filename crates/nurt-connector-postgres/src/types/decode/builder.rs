//! A column's values read into the Arrow type of its own, each checked as Postgres writes it.

use std::error::Error;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Decimal256Builder,
    FixedSizeBinaryBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
};
use arrow_buffer::i256;
use arrow_schema::{DataType, TimeUnit};
use postgres_protocol::types as binary;

use crate::types::numeric::numeric_from_sql;
use crate::types::read::Special;
use crate::types::{
    DAY_MICROS, FIRST_DAY, FIRST_MICROS, JSONB_VERSION, LAST_DAY, Native, POSTGRES_EPOCH_DAYS,
    POSTGRES_EPOCH_MICROS,
};

/// The widest decimal Arrow's 128-bit decimals hold.
const NARROW_PRECISION: u8 = 38;

/// The bytes of a value's offset in an Arrow array of text or bytes.
const OFFSET: usize = 4;

/// A value's error, which names no value.
type Refused = Box<dyn Error + Send + Sync>;

/// A column's values as they are read, into the Arrow type of its own.
#[derive(Debug)]
pub(super) enum Builder {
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
pub(super) enum Decimals {
    Narrow(Decimal128Builder),
    Wide(Decimal256Builder),
}

impl Native {
    /// The Arrow type a column of this type is read into, as [`Builder::new`] builds it.
    pub(crate) fn data_type(self) -> DataType {
        match self {
            Self::Boolean => DataType::Boolean,
            Self::SmallInt => DataType::Int16,
            Self::Integer => DataType::Int32,
            Self::BigInt => DataType::Int64,
            Self::Real => DataType::Float32,
            Self::Double => DataType::Float64,
            Self::Numeric { precision, scale } => {
                let scale = i8::try_from(scale).expect("a numeric's scale is at most 76");
                if precision <= NARROW_PRECISION {
                    DataType::Decimal128(precision, scale)
                } else {
                    DataType::Decimal256(precision, scale)
                }
            }
            Self::Text | Self::Json | Self::Jsonb => DataType::Utf8,
            Self::Bytea => DataType::Binary,
            Self::Uuid => DataType::FixedSizeBinary(16),
            Self::Date => DataType::Date32,
            Self::Time => DataType::Time64(TimeUnit::Microsecond),
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::TimestampTz => DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        }
    }
}

impl Builder {
    /// The values of a column of `native`, into its own Arrow type: an integer, a float, a
    /// boolean, a date or text of its own, a decimal of its precision and scale, 128 bits wide up
    /// to 38 digits and 256 beyond, bytes, 16 fixed bytes for a UUID, a time of day in
    /// microseconds, and an instant in microseconds, `UTC` where it has a zone.
    pub(super) fn new(native: Native) -> Self {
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

    /// The bytes a value of `size` bytes of binary form, or a null where it is none, takes once
    /// appended: a value of text or bytes its own and the four of its offset, any other the
    /// bytes of its Arrow type's slot, a boolean one.
    pub(super) fn width(&self, size: Option<usize>) -> usize {
        match self {
            Self::Text(_) | Self::Bytea(_) => OFFSET + size.unwrap_or_default(),
            // A jsonb value's version byte is not kept.
            Self::Jsonb(_) => OFFSET + size.unwrap_or_default().saturating_sub(1),
            Self::Boolean(_) => 1,
            Self::SmallInt(_) => 2,
            Self::Integer(_) | Self::Real(_) | Self::Date(_) => 4,
            Self::BigInt(_) | Self::Double(_) | Self::Time(_) | Self::Timestamp(_) => 8,
            Self::Numeric {
                builder: Decimals::Narrow(_),
                ..
            }
            | Self::Uuid(_) => 16,
            Self::Numeric {
                builder: Decimals::Wide(_),
                ..
            } => 32,
        }
    }

    /// Whether `raw` is the binary form of a value of `special`, which the column's Arrow type
    /// does not hold: an infinite date, an infinite timestamp or one past Arrow's microseconds,
    /// a numeric's `NaN` or infinity, or the JSON string an array whose lower bound is not 1 is
    /// selected as, where its JSON would be an array.
    pub(super) fn special(&self, special: Special, raw: &[u8]) -> bool {
        match (self, special) {
            (Self::Date(_), Special::Infinite) => {
                raw == i32::MAX.to_be_bytes() || raw == i32::MIN.to_be_bytes()
            }
            (Self::Timestamp(_), Special::Infinite) => {
                <[u8; 8]>::try_from(raw).is_ok_and(|bytes| {
                    let micros = i64::from_be_bytes(bytes);
                    micros == i64::MIN || micros > i64::MAX - POSTGRES_EPOCH_MICROS
                })
            }
            (Self::Numeric { .. }, Special::NotANumber) => {
                matches!(raw.get(4..6), Some([0xc0 | 0xd0 | 0xf0, 0]))
            }
            (Self::Text(_), Special::LowerBound | Special::NestedLowerBound) => {
                raw.first() == Some(&b'"')
            }
            _ => false,
        }
    }

    /// Appends the value `raw` is the binary form of, or a null where it is none.
    pub(super) fn append(&mut self, raw: Option<&[u8]>) -> Result<(), Refused> {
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
    pub(super) fn finish(&mut self) -> ArrayRef {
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
