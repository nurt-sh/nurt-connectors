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
//! A value is read as its text by its type's output function, never by a cast a user may have
//! made, and as JSON by `to_json` only where no type in it has a function cast to JSON, which
//! `to_json` would call. A column is told by its type's kind first, then by its name as
//! `format_type` prints it, so a type of another schema that bears a name of the table's is read
//! as its text, never as the type it shares a name with.

#[cfg(test)]
mod tests;

use std::fmt::Write as _;

use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{Field, LogicalType, text};

use super::Native;
use super::decode::Column;

/// The `typtype` of a composite type.
const COMPOSITE: u8 = b'c';

/// The `typtype` of a base type, which an array's type is too.
const BASE: u8 = b'b';

/// What every dimension of an array counted from 1 shows in `array_dims`.
const ONE_BASED: &str = r"^(\[1:[0-9]+\])+$";

/// What the text of an array, or of any value holding one, shows where a lower bound is not 1:
/// the decoration of its dimensions, which `array_out` writes then, and which neither it nor
/// `record_out` escapes, however deep the array lies.
const DECORATED: &str = r"\[-?[0-9]+:-?[0-9]+\](\[-?[0-9]+:-?[0-9]+\])*=";

/// What an array or a composite is selected as in place of a value that holds an array whose
/// lower bound is not 1: a JSON string, which the JSON of neither is.
const REFUSED: &str = r#"'""'::json"#;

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
    /// Whether the resolved type is an array: its `typelem` is set and its `typsubscript` is
    /// `array_subscript_handler`.
    pub array: bool,
    /// What the resolved type holds below it.
    pub tree: Tree,
    /// Whether the column holds no nulls.
    pub not_null: bool,
    /// Whether the column's own type is a domain, before it is resolved to the type it is over:
    /// a row populated over a null runs a domain's input with a null, which it may refuse.
    pub domain: bool,
    /// The column's collation: a domain's where the column names none of its own; none for a type
    /// that takes no collation.
    pub collation: Option<Collation>,
    /// The column's type, its domains resolved, as the catalog holds it, not as it renders it.
    pub typed: Typed,
}

/// A column's type, its domains resolved, as the catalog holds it: by what no setting of a
/// session, and no keyword a release adds, renders otherwise.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Typed {
    /// The schema the type is in, its `nspname`.
    pub schema: String,
    /// The type's own name, its `typname`.
    pub name: String,
    /// The typmod its innermost domain, or the column, gives it, as `atttypmod` holds it: `-1`
    /// for none.
    pub typmod: i32,
}

/// A column's collation: its name, as a message names it, and what orders by it, as the catalog
/// holds that, which its name does not tell.
///
/// The collation `default` orders as its database's locale says, which `pg_database` holds; any
/// other as `pg_collation` holds it. Each field is as the server's columns of this major hold it,
/// the locale of an ICU or a builtin provider in one field however the major names its column, and
/// a field a major lacks, or leaves null, empty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Collation {
    /// Its schema and its name, each quoted where an identifier needs it, as `pg_catalog."C"`.
    pub name: String,
    /// Its provider: `c` for libc, `i` for ICU, `b` for builtin.
    pub provider: String,
    /// Whether it holds values equal only where they are the same bytes.
    pub deterministic: bool,
    /// Its `LC_COLLATE`, of libc.
    pub collate: String,
    /// Its `LC_CTYPE`, of libc.
    pub ctype: String,
    /// Its locale, of ICU or of the builtin provider.
    pub locale: String,
    /// Its ICU rules, from Postgres 16.
    pub rules: String,
}

impl Collation {
    /// The name of the database's default collation, as the catalog's columns render it.
    pub(crate) const DEFAULT: &str = "pg_catalog.\"default\"";

    /// The collation as a message names it with what orders it beside its name: its provider and
    /// its locale, as `pg_catalog."default" (libc "en_US.utf8")`; of libc's its `LC_CTYPE` too
    /// where that is not its `LC_COLLATE`; and, where they are not the default, that it is
    /// nondeterministic and its ICU rules.
    pub(crate) fn described(&self) -> String {
        let (provider, locale) = match self.provider.as_str() {
            "c" => ("libc", &self.collate),
            "i" => ("icu", &self.locale),
            "b" => ("builtin", &self.locale),
            other => (other, &self.locale),
        };
        let mut named = format!(
            "{} ({provider} {}",
            self.name,
            text::quoted(locale, QUOTED_BYTES)
        );
        if provider == "libc" && self.ctype != self.collate {
            let ctype = text::quoted(&self.ctype, QUOTED_BYTES);
            write!(named, ", LC_CTYPE {ctype}").expect("writing to a string");
        }
        if !self.deterministic {
            named.push_str(", nondeterministic");
        }
        if !self.rules.is_empty() {
            let rules = text::quoted(&self.rules, QUOTED_BYTES);
            write!(named, ", rules {rules}").expect("writing to a string");
        }
        named.push(')');
        named
    }

    /// Whether `self` orders values as `other` does, whatever either is named: every field but the
    /// name is the same.
    pub(crate) fn orders_as(&self, other: &Self) -> bool {
        (
            &self.provider,
            self.deterministic,
            &self.collate,
            &self.ctype,
            &self.locale,
            &self.rules,
        ) == (
            &other.provider,
            other.deterministic,
            &other.collate,
            &other.ctype,
            &other.locale,
            &other.rules,
        )
    }
}

/// What a column's type holds, found by walking its tree: a domain's base, an array's element
/// and a composite's attributes, each in turn, however deep; and, for its order, a range's subtype
/// and a multirange's range too.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Tree {
    /// Whether an array lies below the top of the type: in a composite's attribute, as an
    /// array's element, or as the base of a domain that is either.
    pub nests_array: bool,
    /// Whether the type, or any type below it, has a cast to `json` or `jsonb` by a function,
    /// which `to_json` calls in place of the type's text.
    pub casts_to_json: bool,
    /// Whether an array whose output function is not `array_out` lies below the top of the
    /// type, as `int2vector` and `oidvector` do: each counts from 0, which `to_json` drops and
    /// its text never shows.
    pub nests_vector: bool,
    /// Whether the source orders the column by its type, or why not.
    pub order: Order,
}

/// Whether the source orders a column by its type, which a partition's id then holds the tag of,
/// or why not.
///
/// Where the types of its tree give several causes, it takes the cause given last here. A key the
/// source does not order is read whole, and a cursor it does not order is refused.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Order {
    /// Ordered: every type in its tree orders by its values alone, and by its own collation where
    /// it is collatable, which the column's collation names and the tag holds.
    Held,
    /// A type in its tree of `pg_catalog` that the source does not know the order of, as one a
    /// later major adds; and a tree built without the walk of the column's types, as a synthetic
    /// column's, which is so never ordered.
    #[default]
    Unknown,
    /// A type in its tree of the server's own internals, as `pg_node_tree` and the planner's
    /// statistics, whose form is the server's own.
    Internal,
    /// A type in its tree whose own definition orders it, which can change under its name and
    /// which the tag does not hold: a composite, an enum, a range or a multirange outside
    /// `pg_catalog`, or another type outside `pg_catalog` but `citext`.
    Defined,
    /// A type in its tree whose text follows the server's `lc_monetary`, which no stream's state
    /// holds, and under another locale of the same symbol reads back as another value: `money`.
    Monetary,
    /// A collatable type inside it, below a range's subtype, a multirange's range or a composite's
    /// attribute, as in a range over `text`, whose collation the column's own does not carry.
    CollationInside,
    /// `citext` at its top, of a column of another collation than the database's default:
    /// `citext` lower-cases its strings by that default, whatever the column's, which the
    /// column's collation does not name.
    DefaultFolding,
    /// A type in its tree that compares its strings by the database's default collation, whatever
    /// the column's, which no column's collation names: `jsonb`.
    DefaultCollation,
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
    /// The column's text, as its type's output function writes it: `format('%s', …)`, a null
    /// kept a null.
    Text,
    /// The text of the number a `money` value is, `::numeric::text`: the places of the number,
    /// and the text of `money` itself, follow the server's `lc_monetary`.
    Number,
    /// The column as JSON, `to_json`: a composite that holds no array.
    Json,
    /// An array that holds no other as JSON, `to_json`, or as a JSON string where a lower bound
    /// is not 1, which JSON's arrays do not keep and the decoder refuses.
    Array,
    /// An array or a composite that holds an array below its top as JSON, `to_json`, or as a
    /// JSON string where its text shows a lower bound that is not 1, which the decoder refuses.
    Nested,
}

/// The special values of a column's type that the type it lands as does not hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Special {
    /// A date or a timestamp outside the range of its logical type: `infinity` and `-infinity`,
    /// and an instant after 294247-01-10 04:00:54.775807, past the microseconds since 1970 that
    /// 64 bits count.
    OutOfRange,
    /// `NaN`, `Infinity` and `-Infinity`, of a numeric.
    NotANumber,
    /// An array whose lower bound is not 1 in some dimension.
    LowerBound,
    /// A value holding an array whose lower bound is not 1, or holding text that reads as the
    /// decoration of one.
    NestedLowerBound,
}

impl Selected {
    /// The type whose binary form the selected values come in.
    pub(crate) fn native(self) -> Native {
        match self {
            Self::Native(native) => native,
            Self::BigInt => Native::BigInt,
            Self::Text | Self::Number => Native::Text,
            Self::Json | Self::Array | Self::Nested => Native::Json,
        }
    }

    /// The logical type the selected values land as.
    fn logical(self) -> LogicalType {
        match self {
            Self::Native(native) => native.logical(),
            Self::BigInt => LogicalType::Int64,
            Self::Text | Self::Number => LogicalType::Utf8,
            Self::Json | Self::Array | Self::Nested => LogicalType::Json,
        }
    }

    /// The special values the selected values may hold that their logical type does not.
    fn special(self) -> Option<Special> {
        match self {
            Self::Native(Native::Date | Native::Timestamp | Native::TimestampTz) => {
                Some(Special::OutOfRange)
            }
            Self::Native(Native::Numeric { .. }) => Some(Special::NotANumber),
            Self::Array => Some(Special::LowerBound),
            Self::Nested => Some(Special::NestedLowerBound),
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

/// How `column` is read: as `as_text` says, as its exact text, or as the type table reads its
/// type.
///
/// Read as text, a column is its type's own text, which its input function reads back: the text
/// a key or a cursor is read as.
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
        Selected::Text => format!(
            "CASE WHEN {quoted} IS NOT DISTINCT FROM NULL THEN NULL ELSE format('%s', {quoted}) END"
        ),
        Selected::Number => format!("{quoted}::numeric::text"),
        Selected::Json => format!("to_json({quoted})"),
        Selected::Array => format!(
            "CASE WHEN array_dims({quoted}) COLLATE \"C\" !~ '{ONE_BASED}' \
             THEN {REFUSED} ELSE to_json({quoted}) END"
        ),
        Selected::Nested => format!(
            "CASE WHEN format('%s', {quoted}) COLLATE \"C\" ~ '{DECORATED}' \
             THEN {REFUSED} ELSE to_json({quoted}) END"
        ),
    }
}

/// How a column of `declared` is read as its text: as itself where its binary form is its text,
/// since `::text` cuts a `character`'s padding, and by its output function otherwise.
fn text(declared: &str) -> Selected {
    if textual(declared) {
        Selected::Native(Native::Text)
    } else {
        Selected::Text
    }
}

/// How the type table reads `column`: by its type's kind, then its name.
fn chosen(column: &CatalogColumn) -> Selected {
    let declared = column.declared.as_str();
    if column.array || column.typtype == COMPOSITE {
        let vectors = matches!(declared, "int2vector" | "oidvector") || column.tree.nests_vector;
        return if vectors || column.tree.casts_to_json {
            // The catalog's vectors count from 0, at the top or below it, and `to_json` calls a
            // cast to JSON in place of a type's text.
            Selected::Text
        } else if column.tree.nests_array {
            Selected::Nested
        } else if column.array {
            Selected::Array
        } else {
            Selected::Json
        };
    }
    if column.typtype == BASE {
        named(declared)
    } else {
        Selected::Text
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
    match declared {
        "oid" => Selected::BigInt,
        "money" => Selected::Number,
        _ => text(declared),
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
