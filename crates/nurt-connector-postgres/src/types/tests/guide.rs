//! The user's guide shows the type table and the refusals of values as this crate has them.

use std::fmt::Write as _;
use std::num::NonZeroU16;
use std::path::Path;
use std::sync::Arc;

use nurt_connector::{DecimalType, Field, Fields, LogicalType, TimeUnit};

use crate::destination::capabilities;
use crate::types::decode::LIMIT_EXCEEDED;
use crate::types::encode::{
    TEXT_UNSTORABLE, TYPE_UNSTORABLE, VALUE_OUT_OF_RANGE, VALUE_UNREPRESENTABLE,
};
use crate::types::{self, CatalogColumn, JsonColumn, Native, Selected, Special, reading};

/// The guide's page of types, from the crate's directory.
const GUIDE: &str = "../../docs/connectors/postgres/types.md";

/// The header row of the type table.
const TYPES: &str = "| Logical type | Column type | Values |";

/// The header row of the table of refused values.
const REFUSALS: &str = "| A value | Refused as |";

/// The header row of the table of how each Postgres type is read.
const READS: &str = "| Postgres type | Lands as | Read by | Refused |";

/// The header row of the table of values a read refuses.
const READ_REFUSALS: &str = "| A value read | Refused as |";

/// What the configuration's `json` names, the default first.
const JSON: [JsonColumn; 2] = [JsonColumn::Jsonb, JsonColumn::Json];

/// The units a time, a timestamp and a duration take, the unit the table shows first.
const UNITS: [TimeUnit; 4] = [
    TimeUnit::Microsecond,
    TimeUnit::Second,
    TimeUnit::Millisecond,
    TimeUnit::Nanosecond,
];

/// How the values of a logical type land.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Landing {
    /// In a column of the type table's, as themselves.
    Native(Native),
    /// As JSON the engine writes, in the column JSON lands in.
    Json(Native),
    /// As text the engine writes, in the column text lands in.
    Text(Native),
    /// In no column of their own: each is a null, of a column another type made.
    Nulls,
    /// Nowhere: the pipeline is refused before any row.
    Refused,
}

/// A timestamp of `unit` in `zone`.
fn zoned(unit: TimeUnit, zone: &str) -> LogicalType {
    LogicalType::Timestamp(unit, Some(Arc::from(zone)))
}

/// A decimal of `precision` digits, `scale` after the point.
fn decimal(precision: u8, scale: u8) -> LogicalType {
    LogicalType::Decimal(DecimalType::new(precision, scale).expect("a valid decimal"))
}

/// One type of each kind the engine knows, in the order the guide lists them: a time, a
/// timestamp and a duration in microseconds, and a timestamp in `UTC` and in another zone.
fn shown_types() -> Vec<LogicalType> {
    use LogicalType as T;
    let micro = TimeUnit::Microsecond;
    let id = Field::new("id", T::Int64, false);
    vec![
        T::Null,
        T::Bool,
        T::Int8,
        T::Int16,
        T::Int32,
        T::Int64,
        T::Float32,
        T::Float64,
        decimal(10, 2),
        T::Utf8,
        T::Binary,
        T::Uuid,
        T::Json,
        T::Date,
        T::Time(micro),
        T::Timestamp(micro, None),
        zoned(micro, "UTC"),
        zoned(micro, "Europe/Warsaw"),
        T::Duration(micro),
        T::Struct(Fields::new(vec![id]).expect("one field")),
        T::List(Box::new(Field::new("item", T::Int64, true))),
    ]
}

/// How a column of `logical` lands where the configuration's `json` is `json`.
///
/// A type the type table declares lands in its column. Any other is the engine's to lower, as
/// the destination's capabilities have it: a struct or a list to JSON, since the destination
/// stores nested values as JSON alone, and a type of a kind the destination does not store to its
/// text. A type of a kind it stores that the table does not declare, a timestamp in a zone other
/// than `UTC`, is refused.
fn lands(logical: &LogicalType, json: JsonColumn) -> Landing {
    let declared = capabilities(json, writers());
    let column = |lowered: &LogicalType| {
        types::native(lowered, json).expect("the engine lowers to a type the table declares")
    };
    if let Some(native) = types::native(logical, json) {
        return Landing::Native(native);
    }
    match logical {
        LogicalType::Null => Landing::Nulls,
        LogicalType::Struct(_) | LogicalType::List(_) => {
            assert!(
                !declared.nested.structs && !declared.nested.lists && declared.nested.json,
                "the destination stores nested values as JSON alone"
            );
            Landing::Json(column(&LogicalType::Json))
        }
        other if !declared.types.contains(&other.kind()) => {
            Landing::Text(column(&LogicalType::Utf8))
        }
        _ => Landing::Refused,
    }
}

/// The most table writers, which the type table does not depend on.
fn writers() -> NonZeroU16 {
    NonZeroU16::new(8).expect("8 is non-zero")
}

impl Landing {
    /// The column the values land in, none where they land in no column of their own.
    fn column(self) -> Option<Native> {
        match self {
            Self::Native(native) | Self::Json(native) | Self::Text(native) => Some(native),
            Self::Nulls | Self::Refused => None,
        }
    }

    /// What lands in the column, as the guide's cell says it.
    fn values(self) -> &'static str {
        match self {
            Self::Native(_) => "Themselves",
            Self::Json(_) => "Each as the JSON the engine writes of it",
            Self::Text(_) => "Each as the text the engine writes of it",
            Self::Nulls => "Nulls, in a column another type made",
            Self::Refused => "None: the pipeline is refused before any row, as `Unsupported`",
        }
    }
}

/// The type table as the guide shows it: each type, the column it lands in under the default
/// `json` and under `json: json` where that differs, and what lands there.
fn rendered_types() -> String {
    let mut table = format!("{TYPES}\n|---|---|---|\n");
    for logical in shown_types() {
        let [default, other] = JSON.map(|json| lands(&logical, json));
        assert_eq!(default.values(), other.values(), "{logical}");
        let column = match (default.column(), other.column()) {
            (Some(default), Some(other)) if default != other => {
                format!("`{default}`, or `{other}` where `json` is `json`")
            }
            (Some(column), _) => format!("`{column}`"),
            (None, _) => "None".to_owned(),
        };
        let values = default.values();
        writeln!(table, "| `{logical}` | {column} | {values} |").expect("a string takes text");
    }
    table
}

/// The refusals of values as the guide shows them: what is refused, as this test keeps it, then
/// its kind and its code, as the code names it.
fn rendered_refusals() -> String {
    let refusals = [
        (
            "Text holding a NUL, or JSON escaping one as `\\u0000`",
            TEXT_UNSTORABLE,
        ),
        (
            "A date before 4714-11-24 BC or after 5874897-12-31, or a timestamp before \
             4714-11-24 BC",
            VALUE_OUT_OF_RANGE,
        ),
        (
            "A timestamp in seconds or milliseconds after 294247-01-10 04:00:54.775807, past \
             the microseconds a 64-bit integer counts",
            VALUE_OUT_OF_RANGE,
        ),
        (
            "A time of day before `00:00:00` or past `24:00:00`",
            VALUE_OUT_OF_RANGE,
        ),
        (
            "A decimal of more digits than its column holds",
            VALUE_OUT_OF_RANGE,
        ),
        (
            "A JSON number past the range of `numeric`, in a `jsonb` column",
            VALUE_OUT_OF_RANGE,
        ),
        (
            "A row of more than 1,000,000,000 bytes of text and bytes",
            VALUE_OUT_OF_RANGE,
        ),
        (
            "A time or a timestamp finer than a microsecond",
            VALUE_UNREPRESENTABLE,
        ),
        (
            "A column of an Arrow type its table's column does not hold",
            TYPE_UNSTORABLE,
        ),
    ];
    let mut table = format!("{REFUSALS}\n|---|---|\n");
    for (value, code) in refusals {
        writeln!(table, "| {value} | `Data`, `{code}` |").expect("a string takes text");
    }
    table
}

/// A column of `declared`, its type's `typtype` and `typcategory`, as discovery states it.
fn stated(declared: &str, typtype: u8, category: u8) -> CatalogColumn {
    CatalogColumn {
        name: "c".to_owned(),
        declared: declared.to_owned(),
        typtype,
        category,
        not_null: false,
    }
}

/// A type the guide shows the read direction of: as the guide names it, as `format_type`
/// prints it, its `typtype` and `typcategory`, and whether it is read as text.
type ReadType = (&'static str, &'static str, u8, u8, bool);

/// The types the guide shows the read direction of, in the order it lists them; a type the
/// guide names by its own name is named as `format_type` prints it.
const READ_TYPES: &[ReadType] = &[
    ("boolean", "boolean", b'b', b'B', false),
    ("smallint", "smallint", b'b', b'N', false),
    ("integer", "integer", b'b', b'N', false),
    ("bigint", "bigint", b'b', b'N', false),
    ("real", "real", b'b', b'N', false),
    ("double precision", "double precision", b'b', b'N', false),
    ("oid", "oid", b'b', b'N', false),
    ("numeric(10,2)", "numeric(10,2)", b'b', b'N', false),
    ("numeric", "numeric", b'b', b'N', false),
    ("numeric(80,2)", "numeric(80,2)", b'b', b'N', false),
    ("money", "money", b'b', b'N', false),
    ("text", "text", b'b', b'S', false),
    (
        "character varying(10)",
        "character varying(10)",
        b'b',
        b'S',
        false,
    ),
    ("character(5)", "character(5)", b'b', b'S', false),
    ("name", "name", b'b', b'S', false),
    ("\"char\"", "\"char\"", b'b', b'Z', false),
    ("bytea", "bytea", b'b', b'U', false),
    ("uuid", "uuid", b'b', b'U', false),
    ("json", "json", b'b', b'U', false),
    ("jsonb", "jsonb", b'b', b'U', false),
    ("date", "date", b'b', b'D', false),
    (
        "time without time zone",
        "time without time zone",
        b'b',
        b'D',
        false,
    ),
    (
        "time(3) without time zone",
        "time(3) without time zone",
        b'b',
        b'D',
        false,
    ),
    (
        "timestamp without time zone",
        "timestamp without time zone",
        b'b',
        b'D',
        false,
    ),
    (
        "timestamp with time zone",
        "timestamp with time zone",
        b'b',
        b'D',
        false,
    ),
    (
        "time with time zone",
        "time with time zone",
        b'b',
        b'D',
        false,
    ),
    ("interval", "interval", b'b', b'T', false),
    ("bit(3)", "bit(3)", b'b', b'V', false),
    ("bit varying", "bit varying", b'b', b'V', false),
    ("inet", "inet", b'b', b'I', false),
    ("cidr", "cidr", b'b', b'I', false),
    ("macaddr", "macaddr", b'b', b'U', false),
    ("macaddr8", "macaddr8", b'b', b'U', false),
    ("point", "point", b'b', b'G', false),
    ("line", "line", b'b', b'G', false),
    ("lseg", "lseg", b'b', b'G', false),
    ("box", "box", b'b', b'G', false),
    ("path", "path", b'b', b'G', false),
    ("polygon", "polygon", b'b', b'G', false),
    ("circle", "circle", b'b', b'G', false),
    ("tsvector", "tsvector", b'b', b'U', false),
    ("tsquery", "tsquery", b'b', b'U', false),
    ("xml", "xml", b'b', b'U', false),
    ("pg_lsn", "pg_lsn", b'b', b'U', false),
    ("regclass", "regclass", b'b', b'N', false),
    ("xid8", "xid8", b'b', b'U', false),
    ("An enum", "mood", b'e', b'E', false),
    ("A range, as `int4range`", "int4range", b'r', b'R', false),
    (
        "A multirange, as `int4multirange`",
        "int4multirange",
        b'm',
        b'R',
        false,
    ),
    (
        "A type of an extension, as `hstore`, `ltree`, `citext` or PostGIS's `geometry`",
        "hstore",
        b'b',
        b'U',
        false,
    ),
    (
        "An array of any type and dimension, as `integer[]`",
        "integer[]",
        b'b',
        b'A',
        false,
    ),
    ("int2vector", "int2vector", b'b', b'A', false),
    ("oidvector", "oidvector", b'b', b'A', false),
    ("A composite type", "pair", b'c', b'C', false),
    ("Any column `as_text` lists", "date", b'b', b'D', true),
];

/// The expression the guide says a column is read by.
fn read_by(selected: Selected) -> &'static str {
    match selected {
        Selected::Native(_) => "Its binary form",
        Selected::BigInt => "`::bigint`",
        Selected::Text => "`::text`",
        Selected::Number => "`::numeric::text`",
        Selected::Json | Selected::Array => "`to_json`",
    }
}

/// The special values the guide says a read of a column landing as `logical` refuses.
fn refused(special: Option<Special>, logical: &LogicalType) -> &'static str {
    match (special, logical) {
        (None, _) => "None",
        (Some(Special::Infinite), LogicalType::Date) => "`infinity`, `-infinity`",
        (Some(Special::Infinite), _) => {
            "`infinity`, `-infinity`, and an instant after 294247-01-10 04:00:54.775807"
        }
        (Some(Special::NotANumber), _) => "`NaN`",
        (Some(Special::LowerBound), _) => "An array whose lower bound is not 1",
    }
}

/// The read direction of the type table as the guide shows it: each type, the logical type it
/// lands as, the expression it is read by and the values a read refuses, each from
/// [`reading`].
fn rendered_reads() -> String {
    let mut table = format!("{READS}\n|---|---|---|---|\n");
    for &(shown, declared, typtype, category, as_text) in READ_TYPES {
        let read = reading(&stated(declared, typtype, category), as_text);
        let logical = read.field.logical_type();
        let named = if shown.starts_with(char::is_uppercase) {
            shown.to_owned()
        } else {
            format!("`{shown}`")
        };
        let by = read_by(read.selected);
        let refused = refused(read.special, logical);
        writeln!(table, "| {named} | `{logical}` | {by} | {refused} |")
            .expect("a string takes text");
    }
    table
}

/// The refusals of values read as the guide shows them: what is refused, as this test keeps it,
/// then its kind and its code, as the code names it.
fn rendered_read_refusals() -> String {
    let refusals = [
        (
            "`infinity` or `-infinity`, of a `date` or a timestamp",
            VALUE_UNREPRESENTABLE,
        ),
        (
            "A timestamp after 294247-01-10 04:00:54.775807, past the microseconds since 1970 \
             a 64-bit integer counts",
            VALUE_UNREPRESENTABLE,
        ),
        (
            "`NaN`, of a `numeric` of a precision",
            VALUE_UNREPRESENTABLE,
        ),
        (
            "An array whose lower bound is not 1, in any dimension",
            VALUE_UNREPRESENTABLE,
        ),
        (
            "A row whose values take more bytes than a batch may hold",
            LIMIT_EXCEEDED,
        ),
    ];
    let mut table = format!("{READ_REFUSALS}\n|---|---|\n");
    for (value, code) in refusals {
        writeln!(table, "| {value} | `Data`, `{code}` |").expect("a string takes text");
    }
    table
}

/// The table of `text` whose header row is `header`: that row and every row after it.
fn shown(text: &str, header: &str) -> String {
    let rows = text
        .lines()
        .skip_while(|line| *line != header)
        .take_while(|line| line.starts_with('|'));
    let mut table = String::new();
    for row in rows {
        table.push_str(row);
        table.push('\n');
    }
    table
}

/// The guide's type table is rendered from this crate's type table, and its table of refused
/// values is the text [`rendered_refusals`] keeps, with the codes this crate refuses with.
///
/// A row of a type the destination stores is rendered from the type table itself. The others,
/// which the engine lowers, are rendered by [`lands`] with a copy of the engine's lowering rule
/// over the destination's capabilities, since the engine offers the rule on no public surface: a
/// change of this crate's capabilities fails the test, but a change of the engine's rule does not.
#[test]
fn the_type_table_in_the_guide_is_the_code_s() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(GUIDE);
    let guide = std::fs::read_to_string(&path).expect("the guide's page of types");
    let place = path.display();
    assert_eq!(shown(&guide, TYPES), rendered_types(), "{place}");
    assert_eq!(shown(&guide, REFUSALS), rendered_refusals(), "{place}");
}

/// The guide's table of how each Postgres type is read is rendered from [`reading`], and its
/// table of the values a read refuses is the text [`rendered_read_refusals`] keeps, with the
/// codes the decoder refuses with.
#[test]
fn the_read_table_in_the_guide_is_the_code_s() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(GUIDE);
    let guide = std::fs::read_to_string(&path).expect("the guide's page of types");
    let place = path.display();
    assert_eq!(shown(&guide, READS), rendered_reads(), "{place}");
    assert_eq!(
        shown(&guide, READ_REFUSALS),
        rendered_read_refusals(),
        "{place}"
    );
}

#[test]
fn a_type_the_table_shows_lands_alike_in_every_unit_and_scale() {
    use LogicalType as T;
    let alike = [
        UNITS.map(T::Time),
        UNITS.map(|unit| T::Timestamp(unit, None)),
        UNITS.map(|unit| zoned(unit, "UTC")),
        UNITS.map(|unit| zoned(unit, "Europe/Warsaw")),
        UNITS.map(T::Duration),
    ];
    for json in JSON {
        for kind in &alike {
            let [shown, others @ ..] = kind;
            for other in others {
                assert_eq!(lands(other, json), lands(shown, json), "{other}");
            }
        }
        for (precision, scale) in [(1, 0), (38, 9), (76, 0), (76, 76)] {
            let native = Native::Numeric { precision, scale };
            assert_eq!(
                lands(&decimal(precision, scale), json),
                Landing::Native(native)
            );
        }
    }
}
