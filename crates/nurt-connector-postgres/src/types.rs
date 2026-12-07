//! The native type table: the column types the destination declares, one table both directions of
//! the connector read.
//!
//! A type is named as Postgres's `format_type` prints it, so what a catalog query reads back and
//! what the dialect declares compare like with like.
//!
//! Values cross binary `COPY` both ways: [`encode()`] writes a batch's rows as the tuples Postgres
//! reads, once [`storable`] found every value one its column stores, and [`Decoder`] reads the
//! tuples Postgres writes back into batches.

#[cfg_attr(
    not(any(test, feature = "certify", feature = "fuzzing")),
    expect(
        dead_code,
        reason = "only the read-back, behind `certify`, and the fuzz targets read tables yet"
    )
)]
mod decode;
mod encode;
mod numeric;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the source, which reads tables by it, comes next")
)]
mod read;
#[cfg(test)]
mod tests;

use std::fmt;
use std::sync::Arc;

use nurt_connector::{DecimalType, LogicalType, TimeUnit};
use schemars::JsonSchema;
use serde::Deserialize;

#[cfg_attr(
    not(any(test, feature = "certify", feature = "fuzzing")),
    expect(
        unused_imports,
        reason = "only the read-back, behind `certify`, and the fuzz targets read tables yet"
    )
)]
pub(crate) use decode::{BatchLimits, Column, Decoder};
pub(crate) use encode::{TYPE_UNSTORABLE, encode, storable};
pub(crate) use numeric::{numeric_from_sql, numeric_to_sql};
#[cfg_attr(
    not(test),
    expect(
        unused_imports,
        reason = "the source, which reads tables by them, comes next"
    )
)]
pub(crate) use read::{CatalogColumn, Reading, Selected, Special, Tree, reading, selected};

/// What binary `COPY` data starts with: its signature, no flags and no header extension.
pub(crate) const COPY_HEADER: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";

/// What binary `COPY` data ends with: a field count of -1.
pub(crate) const COPY_TRAILER: &[u8] = &[0xff, 0xff];

/// The version byte a `jsonb` value's binary form starts with.
const JSONB_VERSION: u8 = 1;

/// Days from 1970-01-01, which Arrow counts dates from, to 2000-01-01, which Postgres does.
const POSTGRES_EPOCH_DAYS: i32 = 10_957;

/// Microseconds from 1970-01-01, which Arrow counts instants from, to 2000-01-01, which Postgres
/// does.
const POSTGRES_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// Microseconds in a day: a time of day is at most this, `24:00:00`.
const DAY_MICROS: i64 = 86_400_000_000;

/// The first day Postgres's calendar holds, 4714-11-24 BC, in days since 1970-01-01.
const FIRST_DAY: i32 = -2_440_588;

/// The last day Postgres's calendar holds, 5874897-12-31, in days since 1970-01-01.
const LAST_DAY: i32 = 2_145_042_905;

/// The first instant Postgres's calendar holds, 4714-11-24 BC at midnight, in microseconds since
/// 1970-01-01; its last, before 294277-01-01, lies past every `i64` of them.
const FIRST_MICROS: i64 = -210_866_803_200_000_000;

/// The column type a JSON value is stored in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum JsonColumn {
    /// `jsonb`: parsed and normalized, so two texts of one meaning are stored alike.
    #[default]
    Jsonb,
    /// `json`: the text exactly as given.
    Json,
}

/// A column type Postgres stores, with the parameters binary `COPY` needs to know about it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Native {
    /// `boolean`.
    Boolean,
    /// `smallint`.
    SmallInt,
    /// `integer`.
    Integer,
    /// `bigint`.
    BigInt,
    /// `real`.
    Real,
    /// `double precision`.
    Double,
    /// `numeric(precision,scale)`.
    Numeric {
        /// The digits the column holds.
        precision: u8,
        /// The digits after the point.
        scale: u8,
    },
    /// `text`.
    Text,
    /// `bytea`.
    Bytea,
    /// `date`.
    Date,
    /// `time without time zone`: microseconds since midnight.
    Time,
    /// `timestamp without time zone`: microseconds since 2000-01-01.
    Timestamp,
    /// `timestamp with time zone`: microseconds since 2000-01-01 UTC.
    TimestampTz,
    /// `uuid`.
    Uuid,
    /// `json`.
    Json,
    /// `jsonb`.
    Jsonb,
}

/// The types that take no parameter, each as `format_type` prints it.
const NAMED: [(Native, &str); 15] = [
    (Native::Boolean, "boolean"),
    (Native::SmallInt, "smallint"),
    (Native::Integer, "integer"),
    (Native::BigInt, "bigint"),
    (Native::Real, "real"),
    (Native::Double, "double precision"),
    (Native::Text, "text"),
    (Native::Bytea, "bytea"),
    (Native::Date, "date"),
    (Native::Time, "time without time zone"),
    (Native::Timestamp, "timestamp without time zone"),
    (Native::TimestampTz, "timestamp with time zone"),
    (Native::Uuid, "uuid"),
    (Native::Json, "json"),
    (Native::Jsonb, "jsonb"),
];

/// What a numeric's name starts with.
const NUMERIC_OPEN: &str = "numeric(";
/// What a numeric's name ends with.
const NUMERIC_CLOSE: &str = ")";

impl Native {
    /// Whether a column of this type holds every value of a column of `wanted`: a type holds
    /// itself, an integer the narrower ones, `double precision` a `real`, a numeric the numerics
    /// that need no more digits on either side of the point, and either JSON type the other's
    /// values, which are JSON.
    pub(crate) fn holds(self, wanted: Self) -> bool {
        match (self, wanted) {
            (Self::Integer, Self::SmallInt)
            | (Self::BigInt, Self::SmallInt | Self::Integer)
            | (Self::Double, Self::Real)
            | (Self::Json | Self::Jsonb, Self::Json | Self::Jsonb) => true,
            (
                Self::Numeric { precision, scale },
                Self::Numeric {
                    precision: wanted_precision,
                    scale: wanted_scale,
                },
            ) => {
                scale >= wanted_scale
                    && precision.saturating_sub(scale)
                        >= wanted_precision.saturating_sub(wanted_scale)
            }
            (held, wanted) => held == wanted,
        }
    }
}

impl fmt::Display for Native {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Numeric { precision, scale } => {
                write!(
                    formatter,
                    "{NUMERIC_OPEN}{precision},{scale}{NUMERIC_CLOSE}"
                )
            }
            named => {
                let (_, name) = NAMED
                    .iter()
                    .find(|(native, _)| native == named)
                    .expect("every type without a parameter is in the table");
                formatter.write_str(name)
            }
        }
    }
}

impl Native {
    #[cfg_attr(
        not(any(test, feature = "certify", feature = "fuzzing")),
        expect(
            dead_code,
            reason = "only the read-back, behind `certify`, and the fuzz targets read tables yet"
        )
    )]
    /// The logical type a column of this type lands as, read: the inverse of [`native`], and the
    /// type whose Arrow type the decoder reads the column into.
    pub(crate) fn logical(self) -> LogicalType {
        match self {
            Self::Boolean => LogicalType::Bool,
            Self::SmallInt => LogicalType::Int16,
            Self::Integer => LogicalType::Int32,
            Self::BigInt => LogicalType::Int64,
            Self::Real => LogicalType::Float32,
            Self::Double => LogicalType::Float64,
            Self::Numeric { precision, scale } => LogicalType::Decimal(
                DecimalType::new(precision, scale).expect("a numeric of the table is a decimal"),
            ),
            Self::Text => LogicalType::Utf8,
            Self::Bytea => LogicalType::Binary,
            Self::Date => LogicalType::Date,
            Self::Time => LogicalType::Time(TimeUnit::Microsecond),
            Self::Timestamp => LogicalType::Timestamp(TimeUnit::Microsecond, None),
            Self::TimestampTz => {
                LogicalType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
            }
            Self::Uuid => LogicalType::Uuid,
            Self::Json | Self::Jsonb => LogicalType::Json,
        }
    }
}

/// The type a column storing `logical` is declared with, where Postgres stores its values.
///
/// Time and timestamps of any unit are native: a value exact to the microsecond is stored as
/// itself, and a finer one is refused where it is written. A timestamp with a zone is native only
/// for `UTC`, since the column would lose any other.
pub(crate) fn native(logical: &LogicalType, json: JsonColumn) -> Option<Native> {
    Some(match logical {
        LogicalType::Bool => Native::Boolean,
        LogicalType::Int8 | LogicalType::Int16 => Native::SmallInt,
        LogicalType::Int32 => Native::Integer,
        LogicalType::Int64 => Native::BigInt,
        LogicalType::Float32 => Native::Real,
        LogicalType::Float64 => Native::Double,
        LogicalType::Decimal(decimal) => Native::Numeric {
            precision: decimal.precision(),
            scale: decimal.scale(),
        },
        LogicalType::Utf8 => Native::Text,
        LogicalType::Binary => Native::Bytea,
        LogicalType::Date => Native::Date,
        LogicalType::Time(_) => Native::Time,
        LogicalType::Timestamp(_, zone) => match zone.as_deref() {
            None => Native::Timestamp,
            Some("UTC") => Native::TimestampTz,
            Some(_) => return None,
        },
        LogicalType::Uuid => Native::Uuid,
        LogicalType::Json => match json {
            JsonColumn::Jsonb => Native::Jsonb,
            JsonColumn::Json => Native::Json,
        },
        LogicalType::Null
        | LogicalType::Duration(_)
        | LogicalType::Struct(_)
        | LogicalType::List(_) => return None,
    })
}

/// The native type `format_type` printed as `text`, parameters included; none for a type the
/// table does not declare, or for any other text that names one.
pub(crate) fn declared(text: &str) -> Option<Native> {
    if let Some((native, _)) = NAMED.iter().find(|(_, name)| *name == text) {
        return Some(*native);
    }
    let parameters = text
        .strip_prefix(NUMERIC_OPEN)?
        .strip_suffix(NUMERIC_CLOSE)?;
    let (precision, scale) = parameters.split_once(',')?;
    let (precision, scale) = (precision.parse().ok()?, scale.parse().ok()?);
    let decimal = DecimalType::new(precision, scale).ok()?;
    let native = Native::Numeric {
        precision: decimal.precision(),
        scale: decimal.scale(),
    };
    // `parse` takes text `format_type` never prints, as a sign or leading zeros.
    (native.to_string() == text).then_some(native)
}
