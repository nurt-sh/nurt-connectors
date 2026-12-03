//! The native type table: the column types the destination declares, one table both directions of
//! the connector read.
//!
//! A type is named as Postgres's `format_type` prints it, so what a catalog query reads back and
//! what the dialect declares compare like with like.

#[cfg(test)]
mod tests;

use std::fmt;

use nurt_connector::{DecimalType, LogicalType, TimeUnit};
use schemars::JsonSchema;
use serde::Deserialize;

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

/// The prefix of a numeric's name, and its end.
const NUMERIC: (&str, &str) = ("numeric(", ")");

impl fmt::Display for Native {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Numeric { precision, scale } => {
                write!(formatter, "{}{precision},{scale}{}", NUMERIC.0, NUMERIC.1)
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

/// The type a column storing `logical` is declared with, where Postgres stores every value of it.
///
/// Time and timestamps are native at microseconds or coarser, and a timestamp with a zone only
/// for `UTC`, since the column would lose any other.
pub(crate) fn native(logical: &LogicalType, json: JsonColumn) -> Option<Native> {
    let coarse = |unit: &TimeUnit| !matches!(unit, TimeUnit::Nanosecond);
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
        LogicalType::Time(unit) if coarse(unit) => Native::Time,
        LogicalType::Timestamp(unit, zone) if coarse(unit) => match zone.as_deref() {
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
        | LogicalType::List(_)
        | LogicalType::Time(_)
        | LogicalType::Timestamp(..) => return None,
    })
}

/// The native type `format_type` printed as `text`, parameters included; none for a type the
/// table does not declare, or for any other text that names one.
pub(crate) fn declared(text: &str) -> Option<Native> {
    if let Some((native, _)) = NAMED.iter().find(|(_, name)| *name == text) {
        return Some(*native);
    }
    let parameters = text.strip_prefix(NUMERIC.0)?.strip_suffix(NUMERIC.1)?;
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
