//! The read direction of the type table: how a column of each Postgres type is selected, and what
//! it lands as.
//!
//! A type whose every value an Arrow type holds is read as itself, in its binary form, and so is
//! one whose ordinary values fit and which holds a few special values that do not: a date or a
//! timestamp, which holds `infinity`, and a numeric of a precision, which holds `NaN`. The decoder
//! refuses a special value as it meets one, and a column read as text, which the configuration
//! names, lands as its text, special values included. Every other type lands as its text, and an
//! array or a composite as JSON.
//!
//! A column is told by its type's `typtype` and `typcategory` first, then by its name as
//! `format_type` prints it, so a type of another schema that bears a name of the table's is read
//! as its text, never as the type it shares a name with.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use nurt_connector::{DecimalType, Field, LogicalType, TimeUnit};

use super::Native;
use super::decode::Column;

/// The `typtype` of a composite type.
const COMPOSITE: u8 = b'c';

/// The `typtype` of a base type, which an array's type is too.
const BASE: u8 = b'b';

/// The `typcategory` of an array, and of the catalog's vectors.
const ARRAY: u8 = b'A';

/// What every dimension of an array counted from 1 shows in `array_dims`.
const ONE_BASED: &str = r"^(\[1:[0-9]+\])+$";

/// What discovery knows of a column, as the catalog states it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CatalogColumn {
    /// The column's name.
    pub name: String,
    /// `format_type(atttypid, atttypmod)` of the column, a domain resolved to its base type.
    pub declared: String,
    /// The resolved type's `typtype`: `b` for a base type, `c` composite, `d` domain, `e` enum, `m`
    /// multirange, `p` pseudo-type, `r` range.
    pub typtype: u8,
    /// The resolved type's `typcategory`, `A` for an array.
    pub category: u8,
    /// Whether the column holds no nulls.
    pub not_null: bool,
}

/// How a column is read and what it lands as.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Reading {
    /// The column as it lands: its name, logical type and whether it holds nulls.
    pub field: Field,
    /// The expression the column is selected by, and the binary form of what it selects.
    pub selected: Selected,
    /// The special values the column's type holds that the field's does not, which a read
    /// refuses.
    pub special: Option<Special>,
}

/// The expression a column is selected by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Selected {
    /// The column as it is, in the binary form of the type.
    Native(Native),
    /// The column as a `bigint`: an `oid`, whose binary form is unsigned.
    BigInt,
    /// The column's text, `::text`.
    Text,
    /// The text of the number a `money` value is, `::numeric::text`: the text of `money` itself
    /// follows the server's `lc_monetary`.
    Number,
    /// The column as JSON, `to_json`: a composite.
    Json,
    /// An array as JSON, `to_json`, or as the JSON text of its dimensions where a lower bound is
    /// not 1, which JSON's arrays do not keep and the decoder refuses.
    Array,
}

/// The special values of a column's type that the type it lands as does not hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Special {
    /// `infinity` and `-infinity`, of a date or a timestamp, and an instant after
    /// 294247-01-10 04:00:54.775807, past the microseconds since 1970 that Arrow counts in 64
    /// bits.
    Infinite,
    /// `NaN`, `Infinity` and `-Infinity`, of a numeric.
    NotANumber,
    /// An array whose lower bound is not 1 in some dimension.
    LowerBound,
}

impl Selected {
    /// The type whose binary form the selected values come in.
    pub(crate) fn native(self) -> Native {
        match self {
            Self::Native(native) => native,
            Self::BigInt => Native::BigInt,
            Self::Text | Self::Number => Native::Text,
            Self::Json | Self::Array => Native::Json,
        }
    }

    /// The logical type the selected values land as.
    fn logical(self) -> LogicalType {
        match self {
            Self::Native(native) => native.logical(),
            Self::BigInt => LogicalType::Int64,
            Self::Text | Self::Number => LogicalType::Utf8,
            Self::Json | Self::Array => LogicalType::Json,
        }
    }

    /// The special values the selected values may hold that their logical type does not.
    fn special(self) -> Option<Special> {
        match self {
            Self::Native(Native::Date | Native::Timestamp | Native::TimestampTz) => {
                Some(Special::Infinite)
            }
            Self::Native(Native::Numeric { .. }) => Some(Special::NotANumber),
            Self::Array => Some(Special::LowerBound),
            Self::Native(_) | Self::BigInt | Self::Text | Self::Number | Self::Json => None,
        }
    }
}

impl Reading {
    /// The column the decoder reads into the field this reading lands as, its extension type's
    /// name and all.
    pub(crate) fn column(&self) -> Column {
        Column {
            field: self.field.to_arrow(),
            native: self.selected.native(),
            special: self.special,
        }
    }
}

impl Native {
    /// The logical type a column of this type lands as, whose Arrow type is what the decoder
    /// reads it into.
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

/// How `column` is read: as `as_text` says, as its exact text, or as the type table reads its
/// type.
pub(crate) fn reading(column: &CatalogColumn, as_text: bool) -> Reading {
    let selected = if as_text {
        text(&column.declared)
    } else {
        chosen(column)
    };
    let special = if as_text { None } else { selected.special() };
    Reading {
        field: Field::new(column.name.as_str(), selected.logical(), !column.not_null),
        selected,
        special,
    }
}

/// The select-list expression of a column whose name is `quoted`, a quoted identifier, read as
/// `reading` says.
pub(crate) fn selected(quoted: &str, reading: &Reading) -> String {
    match reading.selected {
        Selected::Native(_) => quoted.to_owned(),
        Selected::BigInt => format!("{quoted}::bigint"),
        Selected::Text => format!("{quoted}::text"),
        Selected::Number => format!("{quoted}::numeric::text"),
        Selected::Json => format!("to_json({quoted})"),
        Selected::Array => format!(
            "CASE WHEN array_dims({quoted}) COLLATE \"C\" !~ '{ONE_BASED}' \
             THEN to_json(array_dims({quoted})) ELSE to_json({quoted}) END"
        ),
    }
}

/// How a column of `declared` is read as its text: as itself where its binary form is its text,
/// since `::text` cuts a `character`'s padding, a `money` as its number, whose text no locale
/// shapes, and by `::text` otherwise.
fn text(declared: &str) -> Selected {
    if textual(declared) {
        Selected::Native(Native::Text)
    } else if declared == "money" {
        Selected::Number
    } else {
        Selected::Text
    }
}

/// How the type table reads `column`: by its type's kind and category, then its name.
fn chosen(column: &CatalogColumn) -> Selected {
    let declared = column.declared.as_str();
    match (column.typtype, column.category) {
        // The catalog's vectors count from 0.
        (_, ARRAY) if matches!(declared, "int2vector" | "oidvector") => Selected::Text,
        (_, ARRAY) => Selected::Array,
        (COMPOSITE, _) => Selected::Json,
        (BASE, _) => named(declared),
        _ => Selected::Text,
    }
}

/// How the base type `declared` is read.
fn named(declared: &str) -> Selected {
    if let Some(native) = super::declared(declared) {
        return Selected::Native(native);
    }
    let timed = [
        ("time", " without time zone", Native::Time),
        ("timestamp", " without time zone", Native::Timestamp),
        ("timestamp", " with time zone", Native::TimestampTz),
    ];
    for (head, tail, native) in timed {
        if precise(declared, head, tail) {
            return Selected::Native(native);
        }
    }
    if declared == "oid" {
        Selected::BigInt
    } else {
        text(declared)
    }
}

/// Whether the binary form of `declared` is its text: text of any kind but `"char"`, whose
/// binary form is a byte.
fn textual(declared: &str) -> bool {
    matches!(declared, "text" | "name" | "bpchar")
        || precise(declared, "character", "")
        || precise(declared, "character varying", "")
}

/// Whether `declared` is `head`, then a precision or none, then `tail`, as `format_type` prints
/// `time(3) without time zone` or `character varying`.
fn precise(declared: &str, head: &str, tail: &str) -> bool {
    let Some(rest) = declared.strip_prefix(head) else {
        return false;
    };
    let rest = match rest.strip_prefix('(') {
        Some(inner) => {
            let Some((digits, rest)) = inner.split_once(')') else {
                return false;
            };
            if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                return false;
            }
            rest
        }
        None => rest,
    };
    rest == tail
}
