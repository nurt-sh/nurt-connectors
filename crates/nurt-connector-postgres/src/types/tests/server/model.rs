//! What a value is expected to show as, or be refused with, worked out from the calendar and
//! the value, not from the encoder.

use std::sync::Arc;

use nurt_connector::codes::{TEXT_UNSTORABLE, VALUE_OUT_OF_RANGE, VALUE_UNREPRESENTABLE};
use nurt_connector::{LogicalType, TimeUnit};
use nurt_testkit::canon::{self, Canon};
use nurt_testkit::drawn::{Encoding, Scalar, Shape};
use serde_json::Value;

use super::{decimal, leaf};
use crate::types::Native;

/// Microseconds in a day.
const DAY: i128 = 86_400_000_000;

/// The code `storable` refuses a value with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Code(pub(super) &'static str);

/// What the server shows a value as.
#[derive(Debug)]
pub(super) enum Expected {
    Null,
    Text(String),
    /// A `real`, shown in the shortest text that reads back as it: compared by what it reads
    /// back as, which is as strict.
    Single(f32),
    /// A `double precision`, likewise.
    Double(f64),
    /// JSON `jsonb` shows normalized: compared by what it means.
    Json(Canon),
}

impl Expected {
    /// Whether `shown`, the text the server showed, is this.
    pub(super) fn shows(&self, shown: Option<&str>) -> bool {
        match (self, shown) {
            (Self::Null, None) => true,
            (Self::Text(text), Some(shown)) => text == shown,
            (Self::Single(value), Some(shown)) => shown.parse::<f32>().is_ok_and(|read| {
                read.to_bits() == value.to_bits() || read.is_nan() && value.is_nan()
            }),
            (Self::Double(value), Some(shown)) => shown.parse::<f64>().is_ok_and(|read| {
                read.to_bits() == value.to_bits() || read.is_nan() && value.is_nan()
            }),
            (Self::Json(meaning), Some(shown)) => serde_json::from_str::<Value>(shown)
                .is_ok_and(|read| canon::json(&read) == *meaning),
            _ => false,
        }
    }
}

/// What a column of `native` shows `value`, of `shape`, as; the code it is refused with where it
/// is not stored.
///
/// Worked out from the calendar and the value, not from the encoder.
pub(super) fn expected(native: Native, shape: &Shape, value: &Scalar) -> Result<Expected, Code> {
    Ok(match (value, native, &shape.logical) {
        (Scalar::Null, ..) => Expected::Null,
        (Scalar::Bool(value), ..) => Expected::Text(value.to_string()),
        (Scalar::Int(value), ..) => Expected::Text(value.to_string()),
        (Scalar::Float32(value), Native::Real, _) => Expected::Single(*value),
        (Scalar::Float32(value), ..) => Expected::Double(f64::from(*value)),
        (Scalar::Float64(value), ..) => Expected::Double(*value),
        (Scalar::Decimal(digits), Native::Numeric { scale, .. }, LogicalType::Decimal(held)) => {
            Expected::Text(numeric_text(digits, held.scale(), scale))
        }
        (Scalar::Utf8(text), ..) if text.contains('\0') => return Err(Code(TEXT_UNSTORABLE)),
        (Scalar::Utf8(text), ..) => Expected::Text(text.clone()),
        (Scalar::Json(json), Native::Jsonb, _) if escapes_nul(json) => {
            return Err(Code(TEXT_UNSTORABLE));
        }
        (Scalar::Json(json), Native::Jsonb, _) => Expected::Json(canon::json(json)),
        (Scalar::Json(json), ..) => Expected::Text(json.to_string()),
        (Scalar::Binary(bytes), ..) => Expected::Text(format!("\\x{}", canon::hex(bytes))),
        (Scalar::Uuid(bytes), ..) => Expected::Text(canon::uuid(bytes)),
        (Scalar::Date(days), ..) => {
            let (first, last) = (first_day(), civil_days(5_874_897, 12, 31));
            if !(i64::from(first)..=i64::from(last)).contains(days) {
                return Err(Code(VALUE_OUT_OF_RANGE));
            }
            Expected::Text(day(i32::try_from(*days).expect("a day of the calendar")))
        }
        (Scalar::Temporal(value), _, LogicalType::Time(unit)) => {
            let micros = micros(*value, *unit)?;
            if !(0..=DAY).contains(&micros) {
                return Err(Code(VALUE_OUT_OF_RANGE));
            }
            Expected::Text(time_of_day(micros))
        }
        (Scalar::Temporal(value), _, LogicalType::Timestamp(unit, zone)) => {
            let micros = micros(*value, *unit)?;
            let first = i128::from(first_day()) * DAY;
            let end = i128::from(civil_days(294_277, 1, 1)) * DAY;
            if micros < first || micros >= end || i64::try_from(micros).is_err() {
                return Err(Code(VALUE_OUT_OF_RANGE));
            }
            let days = i64::try_from(micros.div_euclid(DAY)).expect("a day of the calendar");
            let (year, month, day) = civil(days);
            let zone = if zone.is_some() { "+00" } else { "" };
            let time = time_of_day(micros.rem_euclid(DAY));
            let (shown, era) = (shown_year(year), era(year));
            Expected::Text(format!("{shown:04}-{month:02}-{day:02} {time}{zone}{era}"))
        }
        (value, native, logical) => panic!("no {value:?} of {logical} is drawn for {native}"),
    })
}

/// Whether a string of `json`, or a key of it, holds a NUL, which JSON text escapes.
fn escapes_nul(json: &Value) -> bool {
    match json {
        Value::String(text) => text.contains('\0'),
        Value::Array(items) => items.iter().any(escapes_nul),
        Value::Object(members) => members
            .iter()
            .any(|(key, member)| key.contains('\0') || escapes_nul(member)),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}

/// `value`, in `unit`, in microseconds; refused where it is finer.
fn micros(value: i64, unit: TimeUnit) -> Result<i128, Code> {
    let nanos = i128::from(value) * canon::nanos(unit);
    if nanos % 1_000 == 0 {
        Ok(nanos / 1_000)
    } else {
        Err(Code(VALUE_UNREPRESENTABLE))
    }
}

/// The unscaled `digits` of `scale` digits after the point, as a numeric of `column_scale` shows
/// them.
fn numeric_text(digits: &str, scale: u8, column_scale: u8) -> String {
    let (negative, digits) = match digits.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, digits),
    };
    let digits = digits.trim_start_matches('0');
    let (scale, column_scale) = (usize::from(scale), usize::from(column_scale));
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    let sign = if negative && !digits.is_empty() {
        "-"
    } else {
        ""
    };
    if column_scale == 0 {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fraction:0<column_scale$}")
    }
}

/// The days since 1970-01-01 of a day of the proleptic Gregorian calendar, the year 0 being 1 BC.
pub(super) fn civil_days(year: i64, month: i64, day: i64) -> i32 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year.rem_euclid(400);
    let shifted = if month > 2 { month - 3 } else { month + 9 };
    let of_year = (153 * shifted + 2) / 5 + day - 1;
    let of_cycle = of_era * 365 + of_era / 4 - of_era / 100 + of_year;
    i32::try_from(era * 146_097 + of_cycle - 719_468).expect("a day of Postgres's calendar")
}

/// The year, month and day of `days` since 1970-01-01.
fn civil(days: i64) -> (i64, i64, i64) {
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let of_cycle = shifted.rem_euclid(146_097);
    let of_era = (of_cycle - of_cycle / 1_460 + of_cycle / 36_524 - of_cycle / 146_096) / 365;
    let of_year = of_cycle - (365 * of_era + of_era / 4 - of_era / 100);
    let month = (5 * of_year + 2) / 153;
    let day = of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// Postgres's first day, 4714-11-24 BC.
pub(super) fn first_day() -> i32 {
    civil_days(-4_713, 11, 24)
}

/// The year Postgres shows: counted back from 1 BC before the year 1.
fn shown_year(year: i64) -> i64 {
    if year <= 0 { 1 - year } else { year }
}

fn era(year: i64) -> &'static str {
    if year <= 0 { " BC" } else { "" }
}

/// `days` since 1970-01-01 as Postgres shows the date.
fn day(days: i32) -> String {
    let (year, month, day) = civil(i64::from(days));
    format!("{:04}-{month:02}-{day:02}{}", shown_year(year), era(year))
}

/// `micros` since midnight as Postgres shows the time of day: its fraction without trailing
/// zeros.
fn time_of_day(micros: i128) -> String {
    let seconds = micros / 1_000_000;
    let fraction = micros % 1_000_000;
    let shown = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60
    );
    if fraction == 0 {
        shown
    } else {
        let fraction = format!("{fraction:06}");
        format!("{shown}.{}", fraction.trim_end_matches('0'))
    }
}

/// The column type values of `native` read back as, and each of `values`, of `shape`, as it.
pub(super) fn own(native: Native, shape: &Shape, values: &[Scalar]) -> (Shape, Vec<Scalar>) {
    use LogicalType as T;
    let micro = TimeUnit::Microsecond;
    let logical = match native {
        Native::Boolean => T::Bool,
        Native::SmallInt => T::Int16,
        Native::Integer => T::Int32,
        Native::BigInt => T::Int64,
        Native::Real => T::Float32,
        Native::Double => T::Float64,
        Native::Numeric { precision, scale } => decimal(precision, scale),
        Native::Text => T::Utf8,
        Native::Bytea => T::Binary,
        Native::Uuid => T::Uuid,
        Native::Date => T::Date,
        Native::Time => T::Time(micro),
        Native::Timestamp => T::Timestamp(micro, None),
        Native::TimestampTz => T::Timestamp(micro, Some(Arc::from("UTC"))),
        Native::Json | Native::Jsonb => T::Json,
    };
    let owned = values
        .iter()
        .map(|value| match (value, &shape.logical, &logical) {
            (Scalar::Float32(value), _, T::Float64) => Scalar::Float64(f64::from(*value)),
            (Scalar::Decimal(digits), T::Decimal(held), T::Decimal(column)) => {
                let zeros = usize::from(column.scale() - held.scale());
                Scalar::Decimal(format!("{digits}{}", "0".repeat(zeros)))
            }
            (Scalar::Temporal(value), T::Time(unit) | T::Timestamp(unit, _), _) => {
                let micros = micros(*value, *unit).expect("a stored value is exact");
                Scalar::Temporal(i64::try_from(micros).expect("a stored value"))
            }
            (value, ..) => value.clone(),
        })
        .collect();
    (leaf(logical, Encoding::Plain), owned)
}
