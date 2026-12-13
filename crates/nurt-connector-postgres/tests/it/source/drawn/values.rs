//! Values drawn of every type the source reads, inserted as SQL literals, read by the source, and
//! each held to what Postgres says it is, in a session set as the source's: the text of its type's
//! output, as `format('%s', …)` calls it, of a column read in its binary form or by its output;
//! `to_json`'s, of one read as JSON; the number of a `money`, as `::numeric::text` writes it; and,
//! of a date, a time or a timestamp read as itself, its days or microseconds since 1970, as the
//! server counts them; and of a float, the float its text reads back as.
//!
//! Each case of the values fills a table of a column of each way the type table reads one, keyed by
//! `k`, with one to four rows of drawn values, nulls among them: the binary path, natives and text
//! of each kind, collated text and domains over natives among it; the text path, ranges,
//! intervals, an enum, a domain over a range, `money`, and types of an extension and of the
//! system; the JSON path, arrays and composites, a composite holding an array among them; and
//! columns `as_text` lists, which hold the special values a read of their type refuses,
//! `infinity`, `-infinity`, `NaN`, an instant past Arrow's and an array counting from another
//! bound, each landing as its text. A case costs a statement that fills the table, its read and
//! the server's answers.
//!
//! Each case of the refusals fills a table of each kind of special value the type table refuses
//! with drawn values and one special value at a drawn row, and a read of each is refused as the
//! type table says, `Data` coded `value_unrepresentable`, naming the column and the row's key,
//! before it pushes anything. A refused read ends its connection, so a case costs eight
//! connections besides its reads, and the property draws fewer cases at night
//! ([`MOST_REFUSALS`]).

use std::collections::BTreeMap;
use std::fmt::{Debug, Write as _};
use std::net::{Ipv4Addr, Ipv6Addr};

use connectors_testkit::{Database, Postgres};
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Time64MicrosecondType, TimestampMicrosecondType,
};
use nurt_connector::arrow_array::{Array, ArrayRef};
use nurt_connector::arrow_schema::{DataType, TimeUnit};
use nurt_connector::codes::VALUE_UNREPRESENTABLE;
use nurt_connector::testing::Drain;
use nurt_connector::{ConnectorErrorKind, Partition, PartitionId, ReadRequest, Source};
use proptest::prelude::*;
use serde_json::{Value, json};
use tokio_postgres::Client;

use super::{SESSION, answered, capped, executed, literal, property, runtime};
use crate::source::{arrow_and_checkpoints, connected, planned_ids, stream};

/// Cases the property of the values draws where `PROPTEST_CASES` names no other number.
const CASES: u32 = 32;

/// Cases the property of the refusals draws where `PROPTEST_CASES` names no other number.
const REFUSAL_CASES: u32 = 8;

/// The most cases the property of the refusals draws, below the server cases the night gives the
/// package's properties: 4,000 refused reads, as many as the night's server cases.
///
/// A refused read ends the connection its `COPY` ran on, which the source does not keep, so each
/// of a case's eight reads dials and logs in anew, and a case cost 0.54 s on CI's runner beside
/// the night's other properties: 4,000 of them would take 36 minutes, past the 25 a test may.
const MOST_REFUSALS: u32 = 500;

/// Why the property of the refusals draws no more than [`MOST_REFUSALS`] cases.
const REFUSALS_HELD: &str = "each of a case's eight refused reads ends its connection, which the \
    next dials anew, so 500 cases are its night's 4,000 refusals, within the minutes a test may take";

/// The schema of the tables the property reads, the source's only one.
const SCHEMA: &str = "drawn";

/// The table of a column of each way the type table reads one.
const EVERY: &str = "every";

/// Microseconds in a day.
const DAY: i64 = 86_400_000_000;

/// The first day of Postgres's calendar, 4714-11-24 BC, as days since 1970.
const FIRST_DAY: i64 = -2_440_588;

/// The last day a `date` holds, 5874897-12-31, as days since 1970.
const LAST_DATE: i64 = 2_145_042_905;

/// The last day a timestamp holds, 294276-12-31, as days since 1970.
const LAST_TIMESTAMP_DAY: i64 = 106_762_939;

/// The day of the last instant Arrow's 64 bits of microseconds since 1970 hold, 294247-01-10.
const ARROW_LAST_DAY: i64 = i64::MAX / DAY;

/// The time of day of that instant, 04:00:54.775807, in microseconds.
const ARROW_LAST_TIME: i64 = i64::MAX % DAY;

/// The largest unscaled value of a `numeric` of 38 digits.
const NINES_38: i128 = 10_i128.pow(38) - 1;

/// The labels of [`SCHEMA`]'s enum, `mood`, among them a quote of each kind, a comma, a brace and
/// characters past ASCII.
const MOODS: [&str; 8] = [
    "happy",
    "sad",
    "Mixed Case",
    "it's",
    "\"quoted\"",
    "a,b",
    "\u{e9}t\u{e9}",
    "{}",
];

/// The hint of a refused special value: the way out the type table gives.
const AS_TEXT: &str = "list the column in its table's `as_text` to read it as its text";

/// How a column's text is answered by the server and shown of what the source read.
#[derive(Clone, Copy, Debug)]
enum Form {
    /// Its type's output, `format('%s', …)`, a null kept a null: of a column read by its output,
    /// or of a native, which the source's value shows as itself.
    Output,
    /// A float's output, compared by the float it reads back as.
    Float,
    /// `to_json`'s: an array or a composite.
    Json,
    /// The text of its number, `::numeric::text`: a `money`.
    Number,
    /// Its days since 1970: a date.
    Days,
    /// Its microseconds since midnight: a time of day.
    Micros,
    /// Its microseconds since 1970, counted from its day and its time of day in `UTC`, as
    /// `extract`'s epoch is not exact near the end of the calendar: a timestamp.
    Instant,
}

impl Form {
    /// The expression the server answers a value of the column `name` of a table aliased `t` by.
    fn answer(self, name: &str) -> String {
        match self {
            Self::Output | Self::Float => format!(
                "CASE WHEN t.{name} IS NOT DISTINCT FROM NULL THEN NULL \
                 ELSE format('%s', t.{name}) END"
            ),
            Self::Json => format!("to_json(t.{name})::text"),
            Self::Number => format!("t.{name}::numeric::text"),
            Self::Days => format!("(t.{name} - DATE '1970-01-01')::text"),
            Self::Micros => format!("(extract(epoch FROM t.{name}) * 1000000)::bigint::text"),
            Self::Instant => format!(
                "((t.{name}::date - DATE '1970-01-01')::bigint * 86400000000 \
                 + (extract(epoch FROM t.{name}::time) * 1000000)::bigint)::text"
            ),
        }
    }
}

/// A column of the table of every type: its name, its type, how a value of it is drawn as SQL,
/// and how its text is answered.
struct Column {
    name: &'static str,
    declared: &'static str,
    drawn: fn() -> BoxedStrategy<String>,
    form: Form,
}

const fn column(
    name: &'static str,
    declared: &'static str,
    drawn: fn() -> BoxedStrategy<String>,
    form: Form,
) -> Column {
    Column {
        name,
        declared,
        drawn,
        form,
    }
}

/// A column of each way the type table reads one, then those `as_text` lists, [`TEXTS`].
const COLUMNS: [Column; 50] = [
    column("c_boolean", "boolean", booleans, Form::Output),
    column("c_smallint", "smallint", smallints, Form::Output),
    column("c_integer", "integer", integers, Form::Output),
    column("c_bigint", "bigint", bigints, Form::Output),
    column("c_real", "real", reals, Form::Float),
    column("c_double", "double precision", doubles, Form::Float),
    column("c_oid", "oid", oids, Form::Output),
    column("c_decimal", "numeric(10,2)", decimals, Form::Output),
    column("c_fraction", "numeric(38,38)", fractions, Form::Output),
    column("c_wide", "numeric(50,10)", wides, Form::Output),
    column("c_text", "text", texts, Form::Output),
    column("c_varchar", "character varying(8)", varchars, Form::Output),
    column("c_character", "character(5)", characters, Form::Output),
    column("c_name", "name", texts, Form::Output),
    column("c_collated", "text COLLATE \"C\"", texts, Form::Output),
    column("c_loose", "text COLLATE drawn.loose", texts, Form::Output),
    column("c_bytea", "bytea", byteas, Form::Output),
    column("c_uuid", "uuid", uuids, Form::Output),
    column("c_json", "json", jsons, Form::Output),
    column("c_jsonb", "jsonb", jsons, Form::Output),
    column("c_date", "date", dates, Form::Days),
    column("c_time", "time", times, Form::Micros),
    column("c_time_3", "time(3)", times, Form::Micros),
    column("c_timestamp", "timestamp", timestamps, Form::Instant),
    column(
        "c_timestamptz",
        "timestamp with time zone",
        timestamptzs,
        Form::Instant,
    ),
    column("c_numeric", "numeric", numerics, Form::Output),
    column("c_money", "money", moneys, Form::Number),
    column("c_char", "\"char\"", chars, Form::Output),
    column("c_interval", "interval", intervals, Form::Output),
    column("c_timetz", "time with time zone", timetzs, Form::Output),
    column("c_span", "int4range", spans, Form::Output),
    column("c_tstzspan", "tstzrange", tstzspans, Form::Output),
    column("c_mood", "drawn.mood", moods, Form::Output),
    column("c_label", "drawn.label", texts, Form::Output),
    column("c_cents", "drawn.cents", decimals, Form::Output),
    column("c_spanned", "drawn.spanned", spans, Form::Output),
    column("c_citext", "drawn.citext", texts, Form::Output),
    column("c_varbit", "bit varying", varbits, Form::Output),
    column("c_inet", "inet", inets, Form::Output),
    column("c_macaddr", "macaddr", macaddrs, Form::Output),
    column("c_int2vector", "int2vector", int2vectors, Form::Output),
    column("c_integers", "integer[]", integer_arrays, Form::Json),
    column("c_texts", "text[]", text_arrays, Form::Json),
    column("c_pair", "drawn.pair", pairs, Form::Json),
    column("c_holder", "drawn.holder", holders, Form::Json),
    column("c_holders", "drawn.holder[]", holder_arrays, Form::Json),
    column("t_date", "date", dates_or_infinite, Form::Output),
    column("t_timestamp", "timestamp", any_timestamps, Form::Output),
    column("t_decimal", "numeric(10,2)", decimals_or_nan, Form::Output),
    column("t_integers", "integer[]", any_integer_arrays, Form::Output),
];

/// The columns of [`EVERY`] that `as_text` lists, which hold the special values a read of their
/// type refuses.
const TEXTS: [&str; 4] = ["t_date", "t_timestamp", "t_decimal", "t_integers"];

/// A table of a kind of special value the type table refuses, `v` its column: its name, the type
/// of `v`, how an ordinary value of it is drawn, and how a special one, which a read refuses, is.
struct Special {
    table: &'static str,
    declared: &'static str,
    ordinary: fn() -> BoxedStrategy<String>,
    refused: fn() -> BoxedStrategy<String>,
}

/// A table of each kind of special value the type table refuses: an infinite date, an infinite or
/// far timestamp of each kind, a `NaN` of a numeric of a precision and of a domain over one, an
/// array counting from another bound, a composite holding one, and a composite holding text
/// written as one's bounds.
const SPECIALS: [Special; 8] = [
    Special {
        table: "special_date",
        declared: "date",
        ordinary: dates,
        refused: infinite,
    },
    Special {
        table: "special_timestamp",
        declared: "timestamp",
        ordinary: timestamps,
        refused: far_timestamps,
    },
    Special {
        table: "special_timestamptz",
        declared: "timestamp with time zone",
        ordinary: timestamptzs,
        refused: far_timestamptzs,
    },
    Special {
        table: "special_decimal",
        declared: "numeric(10,2)",
        ordinary: decimals,
        refused: not_a_number,
    },
    Special {
        table: "special_cents",
        declared: "drawn.cents",
        ordinary: decimals,
        refused: not_a_number,
    },
    Special {
        table: "special_integers",
        declared: "integer[]",
        ordinary: integer_arrays,
        refused: shifted_arrays,
    },
    Special {
        table: "special_holder",
        declared: "drawn.holder",
        ordinary: holders,
        refused: shifted_holders,
    },
    Special {
        table: "special_labelled",
        declared: "drawn.labelled",
        ordinary: labelled,
        refused: labelled_as_bounds,
    },
];

/// A value's SQL as `value` draws it, or `NULL` one time in eight.
fn nullable(value: impl Strategy<Value = String> + 'static) -> BoxedStrategy<String> {
    prop_oneof![1 => Just("NULL".to_owned()), 7 => value].boxed()
}

/// A character of text: most often one SQL, JSON or the text of an array escapes or reads apart,
/// a quote of each kind, a backslash, a brace, a comma or white space, or one past ASCII; else any
/// but a NUL, which no text of Postgres's holds, and `[`, so no drawn text reads as the bounds of
/// an array.
fn character() -> impl Strategy<Value = char> {
    let turning = vec![
        '\'',
        '"',
        '\\',
        '{',
        '}',
        ',',
        ' ',
        '\t',
        '\n',
        'a',
        'Z',
        '\u{e9}',
        '\u{4e2d}',
        '\u{1f642}',
    ];
    prop_oneof![
        3 => prop::sample::select(turning),
        1 => any::<char>().prop_map(|character| match character {
            '\0' | '[' => 'a',
            other => other,
        }),
    ]
}

/// A text of up to `most` characters, as [`character`] draws each.
fn text(most: usize) -> impl Strategy<Value = String> {
    prop::collection::vec(character(), 0..=most)
        .prop_map(|characters| characters.into_iter().collect())
}

/// `bytes` in hex, as Postgres writes them.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut hex, byte| {
        write!(hex, "{byte:02x}").expect("a string takes text");
        hex
    })
}

/// A UUID's 16 bytes as Postgres writes it.
fn uuid(bytes: &[u8]) -> String {
    let hex = hex(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// The decimal of the ASCII `digits`, `scale` of them after the point, negative where `negative`
/// says, as SQL writes a number.
fn decimal_text(negative: bool, digits: &str, scale: usize) -> String {
    let mut written = digits.to_owned();
    if written.len() <= scale {
        written.insert_str(0, &"0".repeat(scale + 1 - written.len()));
    }
    if scale > 0 {
        written.insert(written.len() - scale, '.');
    }
    if negative {
        written.insert(0, '-');
    }
    written
}

/// The decimal of `unscaled`, `scale` of its digits after the point.
fn decimal(unscaled: i128, scale: usize) -> String {
    decimal_text(unscaled < 0, &unscaled.unsigned_abs().to_string(), scale)
}

/// `micros` since midnight as a time of day: hours, minutes, seconds and six digits of fraction,
/// `24:00:00.000000` at the end of the day.
fn clock(micros: i64) -> String {
    let (seconds, fraction) = (micros / 1_000_000, micros % 1_000_000);
    format!(
        "{:02}:{:02}:{:02}.{fraction:06}",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60
    )
}

/// The timestamp at `micros` of the day `days` since 1970, as the server makes it.
fn instant(days: i64, micros: i64) -> String {
    format!("((DATE '1970-01-01' + {days}) + TIME '{}')", clock(micros))
}

/// The timestamp `micros` since 1970, as the server makes it.
fn instant_of(micros: i64) -> String {
    instant(micros.div_euclid(DAY), micros.rem_euclid(DAY))
}

/// `timestamp`, an instant's SQL of a timestamp without a time zone, as the instant it is in
/// `UTC`.
fn in_utc(timestamp: &str) -> String {
    format!("({timestamp} AT TIME ZONE 'UTC')")
}

/// A float as SQL: the shortest text that reads back as it, or the name of a special one.
fn float_literal(nan: bool, infinite: Option<bool>, shortest: &str) -> String {
    match (nan, infinite) {
        (true, _) => "'NaN'".to_owned(),
        (false, Some(true)) => "'Infinity'".to_owned(),
        (false, Some(false)) => "'-Infinity'".to_owned(),
        (false, None) => format!("'{shortest}'"),
    }
}

fn booleans() -> BoxedStrategy<String> {
    nullable(any::<bool>().prop_map(|value| value.to_string()))
}

fn smallints() -> BoxedStrategy<String> {
    nullable(any::<i16>().prop_map(|value| value.to_string()))
}

fn integers() -> BoxedStrategy<String> {
    nullable(any::<i32>().prop_map(|value| value.to_string()))
}

fn bigints() -> BoxedStrategy<String> {
    nullable(any::<i64>().prop_map(|value| value.to_string()))
}

/// A `real`, any of them: special, subnormal, zero of either sign, and the largest.
fn reals() -> BoxedStrategy<String> {
    nullable(any::<f32>().prop_map(|value| {
        let infinite = value.is_infinite().then_some(value.is_sign_positive());
        float_literal(value.is_nan(), infinite, &format!("{value:?}"))
    }))
}

/// A `double precision`, any of them, as [`reals`] draws a `real`.
fn doubles() -> BoxedStrategy<String> {
    nullable(any::<f64>().prop_map(|value| {
        let infinite = value.is_infinite().then_some(value.is_sign_positive());
        float_literal(value.is_nan(), infinite, &format!("{value:?}"))
    }))
}

fn oids() -> BoxedStrategy<String> {
    nullable(any::<u32>().prop_map(|value| format!("'{value}'")))
}

/// A value of a `numeric(10,2)`, its edges among them.
fn decimals() -> BoxedStrategy<String> {
    let most = 9_999_999_999_i128;
    let unscaled = prop_oneof![1 => Just(most), 1 => Just(-most), 6 => -most..=most];
    nullable(unscaled.prop_map(|unscaled| decimal(unscaled, 2)))
}

/// A value of a `numeric(38,38)`, its edges among them.
fn fractions() -> BoxedStrategy<String> {
    let unscaled =
        prop_oneof![1 => Just(NINES_38), 1 => Just(-NINES_38), 6 => -NINES_38..=NINES_38];
    nullable(unscaled.prop_map(|unscaled| decimal(unscaled, 38)))
}

/// A value of a `numeric(50,10)`, which Arrow holds in 256 bits: up to 50 digits.
fn wides() -> BoxedStrategy<String> {
    let digits = prop::collection::vec(0_u8..10, 1..=50);
    nullable((any::<bool>(), digits).prop_map(|(negative, digits)| {
        let digits: String = digits
            .iter()
            .map(|digit| char::from(b'0' + digit))
            .collect();
        decimal_text(negative, &digits, 10)
    }))
}

fn texts() -> BoxedStrategy<String> {
    nullable(text(12).prop_map(|text| literal(&text)))
}

fn varchars() -> BoxedStrategy<String> {
    nullable(text(8).prop_map(|text| literal(&text)))
}

fn characters() -> BoxedStrategy<String> {
    nullable(text(5).prop_map(|text| literal(&text)))
}

fn byteas() -> BoxedStrategy<String> {
    let bytes = prop::collection::vec(any::<u8>(), 0..12);
    nullable(bytes.prop_map(|bytes| format!("'\\x{}'", hex(&bytes))))
}

fn uuids() -> BoxedStrategy<String> {
    nullable(any::<[u8; 16]>().prop_map(|bytes| format!("'{}'", uuid(&bytes))))
}

/// A JSON value nested up to two levels: null, a boolean, an integer, a float, a text of drawn
/// characters, and arrays and objects of them.
fn json() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        any::<f64>().prop_map(Value::from),
        text(6).prop_map(Value::from),
    ];
    leaf.prop_recursive(2, 12, 3, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..3).prop_map(Value::from),
            prop::collection::btree_map(text(4), inner, 0..3)
                .prop_map(|members| Value::Object(members.into_iter().collect())),
        ]
    })
}

/// A JSON text of a drawn value, compact or spread over lines, as a `json` keeps it and a `jsonb`
/// reads it.
fn jsons() -> BoxedStrategy<String> {
    nullable((json(), any::<bool>()).prop_map(|(value, spread)| {
        let text = if spread {
            serde_json::to_string_pretty(&value)
        } else {
            serde_json::to_string(&value)
        };
        literal(&text.expect("a JSON value is written"))
    }))
}

/// A day of a `date`, its first and last among them, as days since 1970.
fn days() -> impl Strategy<Value = i64> {
    prop_oneof![
        1 => Just(FIRST_DAY),
        1 => Just(LAST_DATE),
        6 => FIRST_DAY..=LAST_DATE,
    ]
}

fn dates() -> BoxedStrategy<String> {
    nullable(days().prop_map(|days| format!("(DATE '1970-01-01' + {days})")))
}

/// A time of day, its start and its end among them.
fn times() -> BoxedStrategy<String> {
    let micros = prop_oneof![1 => Just(0_i64), 1 => Just(DAY), 6 => 0..=DAY];
    nullable(micros.prop_map(|micros| format!("TIME '{}'", clock(micros))))
}

/// An instant a timestamp holds that Arrow's microseconds since 1970 hold too, the first and the
/// last among them.
fn micros() -> impl Strategy<Value = i64> {
    let first = FIRST_DAY * DAY;
    prop_oneof![
        1 => Just(first),
        1 => Just(i64::MAX),
        6 => first..=i64::MAX,
    ]
}

fn timestamps() -> BoxedStrategy<String> {
    nullable(micros().prop_map(instant_of))
}

fn timestamptzs() -> BoxedStrategy<String> {
    nullable(micros().prop_map(|micros| in_utc(&instant_of(micros))))
}

/// A `numeric` of no precision: up to 30 digits, up to 12 of them after the point, and its
/// special values.
fn numerics() -> BoxedStrategy<String> {
    let number = (
        any::<bool>(),
        prop::collection::vec(0_u8..10, 1..=30),
        0_usize..=12,
    )
        .prop_map(|(negative, digits, scale)| {
            let digits: String = digits
                .iter()
                .map(|digit| char::from(b'0' + digit))
                .collect();
            literal(&decimal_text(negative, &digits, scale))
        });
    let special = prop::sample::select(vec!["NaN", "Infinity", "-Infinity"]).prop_map(literal);
    nullable(prop_oneof![6 => number, 1 => special])
}

/// A `money`, any amount it holds, made from its number of cents.
fn moneys() -> BoxedStrategy<String> {
    nullable(any::<i64>().prop_map(|cents| format!("(({cents})::numeric / 100)::money")))
}

/// A `"char"`, a byte of printable ASCII.
fn chars() -> BoxedStrategy<String> {
    nullable(
        (0x20_u8..=0x7e)
            .prop_map(|byte| format!("{}::\"char\"", literal(&char::from(byte).to_string()))),
    )
}

/// An interval of months, days and microseconds, each of either sign.
fn intervals() -> BoxedStrategy<String> {
    let parts = (
        -1_200_i32..=1_200,
        -10_000_i32..=10_000,
        -1_000_000_000_000_i64..=1_000_000_000_000,
    );
    nullable(parts.prop_map(|(months, days, micros)| {
        format!(
            "(make_interval(months => {months}, days => {days}) \
             + ({micros}) * INTERVAL '1 microsecond')"
        )
    }))
}

/// A `time with time zone`, at an offset of up to 14 hours either way.
fn timetzs() -> BoxedStrategy<String> {
    nullable((0..=DAY, -840_i64..=840).prop_map(|(micros, minutes)| {
        let sign = if minutes < 0 { '-' } else { '+' };
        let minutes = minutes.abs();
        format!(
            "'{}{sign}{:02}:{:02}'",
            clock(micros),
            minutes / 60,
            minutes % 60
        )
    }))
}

/// The bounds of a range: each, or none where the range is unbounded there, the lower no greater
/// than the upper, and which of them it holds.
fn bounds<T: PartialOrd + Debug>(
    bound: impl Strategy<Value = T> + Clone,
) -> impl Strategy<Value = (Option<T>, Option<T>, &'static str)> {
    let held = prop::sample::select(vec!["[)", "[]", "(]", "()"]);
    (
        prop::option::of(bound.clone()),
        prop::option::of(bound),
        held,
    )
        .prop_map(|(low, high, held)| match (low, high) {
            (Some(low), Some(high)) if low > high => (Some(high), Some(low), held),
            (low, high) => (low, high, held),
        })
}

/// `bound`'s SQL, or `NULL` where the range is unbounded there.
fn bound_sql<T>(bound: Option<T>, written: impl Fn(T) -> String) -> String {
    bound.map_or_else(|| "NULL".to_owned(), written)
}

/// An `int4range`, empty or of any bounds.
fn spans() -> BoxedStrategy<String> {
    let bounded = bounds(-1_000_000_i32..=1_000_000).prop_map(|(low, high, held)| {
        let [low, high] = [low, high].map(|bound| bound_sql(bound, |value| value.to_string()));
        format!("int4range({low}, {high}, '{held}')")
    });
    nullable(prop_oneof![1 => Just("'empty'".to_owned()), 6 => bounded])
}

/// A `tstzrange` of instants within some thirty years of 1970.
fn tstzspans() -> BoxedStrategy<String> {
    let micros = -1_000_000_000_000_000_i64..=1_000_000_000_000_000;
    nullable(bounds(micros).prop_map(|(low, high, held)| {
        let instant =
            |micros: i64| format!("(TIMESTAMPTZ 'epoch' + ({micros}) * INTERVAL '1 microsecond')");
        let [low, high] = [low, high].map(|bound| bound_sql(bound, instant));
        format!("tstzrange({low}, {high}, '{held}')")
    }))
}

fn moods() -> BoxedStrategy<String> {
    nullable(prop::sample::select(MOODS.to_vec()).prop_map(literal))
}

/// A `bit varying` of up to eleven bits.
fn varbits() -> BoxedStrategy<String> {
    nullable(
        prop::collection::vec(any::<bool>(), 0..12).prop_map(|bits| {
            let bits: String = bits
                .iter()
                .map(|&bit| if bit { '1' } else { '0' })
                .collect();
            format!("B'{bits}'")
        }),
    )
}

/// An `inet` of either family, of any mask.
fn inets() -> BoxedStrategy<String> {
    let four = (any::<[u8; 4]>(), 0_u8..=32)
        .prop_map(|(octets, mask)| format!("'{}/{mask}'", Ipv4Addr::from(octets)));
    let six = (any::<[u16; 8]>(), 0_u8..=128)
        .prop_map(|(groups, mask)| format!("'{}/{mask}'", Ipv6Addr::from(groups)));
    nullable(prop_oneof![four, six])
}

fn macaddrs() -> BoxedStrategy<String> {
    nullable(any::<[u8; 6]>().prop_map(|bytes| {
        let groups: Vec<String> = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        format!("'{}'", groups.join(":"))
    }))
}

fn int2vectors() -> BoxedStrategy<String> {
    nullable(
        prop::collection::vec(any::<i16>(), 0..4).prop_map(|values| {
            let values: Vec<String> = values.iter().map(ToString::to_string).collect();
            format!("'{}'::int2vector", values.join(" "))
        }),
    )
}

/// An element of an `integer[]`'s text: an integer or `NULL`.
fn element() -> impl Strategy<Value = String> {
    prop::option::of(any::<i32>()).prop_map(|value| bound_sql(value, |value| value.to_string()))
}

/// The text of an `integer[]` counting from 1: of one dimension, empty or not, or of two, every
/// row of one length.
fn array_text() -> impl Strategy<Value = String> {
    let flat = prop::collection::vec(element(), 0..5)
        .prop_map(|elements| format!("{{{}}}", elements.join(",")));
    let square = (1_usize..=3, 1_usize..=3)
        .prop_flat_map(|(rows, columns)| {
            prop::collection::vec(prop::collection::vec(element(), columns), rows)
        })
        .prop_map(|rows| {
            let rows: Vec<String> = rows
                .iter()
                .map(|row| format!("{{{}}}", row.join(",")))
                .collect();
            format!("{{{}}}", rows.join(","))
        });
    prop_oneof![flat, square]
}

fn integer_arrays() -> BoxedStrategy<String> {
    nullable(array_text().prop_map(|text| format!("{}::integer[]", literal(&text))))
}

/// An `integer[]` counting from a bound other than 1, which JSON's arrays do not keep.
fn shifted_array() -> impl Strategy<Value = String> {
    let low = prop_oneof![-5_i32..=0, 2_i32..=5];
    (low, prop::collection::vec(element(), 1..4)).prop_map(|(low, elements)| {
        let count = i32::try_from(elements.len()).expect("a short array");
        let high = low + count - 1;
        format!("'[{low}:{high}]={{{}}}'::integer[]", elements.join(","))
    })
}

fn shifted_arrays() -> BoxedStrategy<String> {
    shifted_array().boxed()
}

/// A `text[]` of drawn texts and nulls, empty or not.
fn text_arrays() -> BoxedStrategy<String> {
    nullable(
        prop::collection::vec(prop::option::of(text(6)), 0..4).prop_map(|elements| {
            if elements.is_empty() {
                return "'{}'::text[]".to_owned();
            }
            let elements: Vec<String> = elements
                .iter()
                .map(|element| {
                    element
                        .as_deref()
                        .map_or_else(|| "NULL".to_owned(), literal)
                })
                .collect();
            format!("ARRAY[{}]::text[]", elements.join(", "))
        }),
    )
}

/// A composite of [`SCHEMA`]'s `pair`, either field null or not.
fn pairs() -> BoxedStrategy<String> {
    let fields = (prop::option::of(any::<i32>()), prop::option::of(text(6)));
    nullable(fields.prop_map(|(a, b)| {
        let a = bound_sql(a, |a| a.to_string());
        let b = b.as_deref().map_or_else(|| "NULL".to_owned(), literal);
        format!("ROW({a}, {b})::{SCHEMA}.pair")
    }))
}

/// A composite of [`SCHEMA`]'s `holder`, holding an `integer[]` counting from 1, or a null.
fn holder() -> impl Strategy<Value = String> {
    prop::option::of(array_text()).prop_map(|text| {
        let held = text.as_deref().map_or_else(|| "NULL".to_owned(), literal);
        format!("ROW({held}::integer[])::{SCHEMA}.holder")
    })
}

fn holders() -> BoxedStrategy<String> {
    nullable(holder())
}

/// A `holder` holding an array counting from another bound than 1.
fn shifted_holders() -> BoxedStrategy<String> {
    shifted_array()
        .prop_map(|held| format!("ROW({held})::{SCHEMA}.holder"))
        .boxed()
}

/// An array of `holder`s and nulls, empty or not.
fn holder_arrays() -> BoxedStrategy<String> {
    nullable(
        prop::collection::vec(prop::option::of(holder()), 0..3).prop_map(|holders| {
            if holders.is_empty() {
                return format!("'{{}}'::{SCHEMA}.holder[]");
            }
            let holders: Vec<String> = holders
                .into_iter()
                .map(|holder| holder.unwrap_or_else(|| "NULL".to_owned()))
                .collect();
            format!("ARRAY[{}]::{SCHEMA}.holder[]", holders.join(", "))
        }),
    )
}

/// A composite of [`SCHEMA`]'s `labelled`, a text beside an `integer[]`: drawn text, which
/// [`character`] never writes as an array's bounds, and an array counting from 1.
fn labelled() -> BoxedStrategy<String> {
    let fields = (text(6), array_text());
    nullable(fields.prop_map(|(label, held)| {
        format!(
            "ROW({}, {}::integer[])::{SCHEMA}.labelled",
            literal(&label),
            literal(&held)
        )
    }))
}

/// A `labelled` whose text holds what an array's bounds are written as, `[<low>:<high>]=`.
fn labelled_as_bounds() -> BoxedStrategy<String> {
    let fields = (text(3), -9_i32..=9, -9_i32..=9, text(3), array_text());
    fields
        .prop_map(|(before, low, high, after, held)| {
            let label = format!("{before}[{low}:{high}]={after}");
            format!(
                "ROW({}, {}::integer[])::{SCHEMA}.labelled",
                literal(&label),
                literal(&held)
            )
        })
        .boxed()
}

/// `infinity` or `-infinity`.
fn infinite() -> BoxedStrategy<String> {
    prop::sample::select(vec!["'infinity'", "'-infinity'"])
        .prop_map(str::to_owned)
        .boxed()
}

/// An instant a timestamp holds past the last Arrow's microseconds since 1970 hold: a
/// microsecond past it, or any instant of a later day.
fn far() -> impl Strategy<Value = String> {
    prop_oneof![
        Just(instant(ARROW_LAST_DAY, ARROW_LAST_TIME + 1)),
        (ARROW_LAST_DAY + 1..=LAST_TIMESTAMP_DAY, 0..DAY)
            .prop_map(|(days, micros)| instant(days, micros)),
    ]
}

/// A timestamp a read refuses: infinite or far.
fn far_timestamps() -> BoxedStrategy<String> {
    prop_oneof![infinite(), far()].boxed()
}

/// A timestamp with a time zone a read refuses: infinite or far.
fn far_timestamptzs() -> BoxedStrategy<String> {
    prop_oneof![infinite(), far().prop_map(|far| in_utc(&far))].boxed()
}

fn not_a_number() -> BoxedStrategy<String> {
    Just("'NaN'".to_owned()).boxed()
}

/// A date, or `infinity` or `-infinity`, which a column `as_text` lists reads as its text.
fn dates_or_infinite() -> BoxedStrategy<String> {
    prop_oneof![6 => dates(), 1 => infinite()].boxed()
}

/// Any timestamp: one Arrow holds, one past it, or an infinity.
fn any_timestamps() -> BoxedStrategy<String> {
    prop_oneof![4 => timestamps(), 2 => far(), 1 => infinite()].boxed()
}

/// A value of a `numeric(10,2)`, or `NaN`.
fn decimals_or_nan() -> BoxedStrategy<String> {
    prop_oneof![6 => decimals(), 1 => not_a_number()].boxed()
}

/// An `integer[]` counting from 1, or from another bound.
fn any_integer_arrays() -> BoxedStrategy<String> {
    prop_oneof![4 => integer_arrays(), 2 => shifted_arrays()].boxed()
}

/// The rows a case fills a table of a special value with: drawn values, and the special one at
/// its place among them.
#[derive(Debug)]
struct Filled {
    /// The SQL of each row's `v`, in the order of its key from 1.
    rows: Vec<String>,
    /// Where the special value is among `rows`.
    special: usize,
}

/// The rows of a table of `special`: up to three drawn values, and a special value at a drawn
/// place among them.
fn filled(special: &Special) -> BoxedStrategy<Filled> {
    let rows = prop::collection::vec((special.ordinary)(), 0..=3);
    (rows, (special.refused)(), any::<prop::sample::Index>())
        .prop_map(|(mut rows, value, place)| {
            let special = place.index(rows.len() + 1);
            rows.insert(special, value);
            Filled { rows, special }
        })
        .boxed()
}

/// A case of the values: one to four rows of [`EVERY`], each the SQL of each column's value in
/// the order of [`COLUMNS`], keyed from 1.
fn rows() -> impl Strategy<Value = Vec<Vec<String>>> {
    let row: Vec<BoxedStrategy<String>> = COLUMNS.iter().map(|column| (column.drawn)()).collect();
    prop::collection::vec(row, 1..=4)
}

/// A case of the refusals: the rows of each table of [`SPECIALS`], in its order.
fn specials() -> impl Strategy<Value = Vec<Filled>> {
    let specials: Vec<BoxedStrategy<Filled>> = SPECIALS.iter().map(filled).collect();
    specials
}

/// What the property reads: its database, a client of it set as the source's sessions are, the
/// source, and the partition a plan of each table names, by the table's name.
struct Tables {
    database: Database,
    admin: Client,
    source: Box<dyn Source>,
    partitions: BTreeMap<String, String>,
}

/// What makes the types of [`COLUMNS`] and [`SPECIALS`] in [`SCHEMA`], which the superuser makes:
/// `citext`, an enum, three composites, two of which hold an array, a domain over text, over a
/// numeric of a precision and over a range, and a nondeterministic collation.
fn types() -> String {
    let moods: Vec<String> = MOODS.iter().map(|mood| literal(mood)).collect();
    format!(
        "CREATE EXTENSION citext SCHEMA {SCHEMA}; \
         CREATE TYPE {SCHEMA}.mood AS ENUM ({}); \
         CREATE TYPE {SCHEMA}.pair AS (a integer, b text); \
         CREATE TYPE {SCHEMA}.holder AS (xs integer[]); \
         CREATE TYPE {SCHEMA}.labelled AS (t text, xs integer[]); \
         CREATE DOMAIN {SCHEMA}.label AS text; \
         CREATE DOMAIN {SCHEMA}.cents AS numeric(10,2); \
         CREATE DOMAIN {SCHEMA}.spanned AS int4range; \
         CREATE COLLATION {SCHEMA}.loose \
             (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
        moods.join(", ")
    )
}

/// Makes [`SCHEMA`], the role's, its types, [`EVERY`] and the tables of [`SPECIALS`], each the
/// role's; connects the source, which reads [`SCHEMA`] with the columns of [`TEXTS`] as their
/// text; and plans each table.
async fn made(postgres: &Postgres) -> Tables {
    let database = postgres.database().await;
    database.schema(SCHEMA).await;
    database.execute(&types()).await;
    let mut tables = String::new();
    let mut every = format!("CREATE TABLE {SCHEMA}.{EVERY} (k integer PRIMARY KEY");
    for column in &COLUMNS {
        write!(every, ", {} {}", column.name, column.declared).expect("writing to a string");
    }
    every.push(')');
    tables.push_str(&every);
    let mut names = vec![EVERY];
    for special in &SPECIALS {
        write!(
            tables,
            "; CREATE TABLE {SCHEMA}.{} (k integer PRIMARY KEY, v {})",
            special.table, special.declared
        )
        .expect("writing to a string");
        names.push(special.table);
    }
    for name in &names {
        write!(
            tables,
            "; ALTER TABLE {SCHEMA}.{name} OWNER TO \"{}\"",
            database.user
        )
        .expect("writing to a string");
    }
    database.execute(&tables).await;
    let admin = database.admin().await;
    let set = admin.batch_execute(SESSION).await;
    set.unwrap_or_else(|error| panic!("setting the session: {}", database.said(&error)));
    let settings = json!({
        "schemas": [SCHEMA],
        "tables": { SCHEMA: { EVERY: { "as_text": TEXTS } } },
    });
    let source = connected(&database, settings).await;
    let mut partitions = BTreeMap::new();
    for name in names {
        let ids = planned_ids(&*source, SCHEMA, name).await;
        let [id] = ids.as_slice() else {
            panic!("one partition of {name}: {ids:?}");
        };
        partitions.insert(name.to_owned(), id.clone());
    }
    Tables {
        database,
        admin,
        source,
        partitions,
    }
}

/// What the server answers of each row of [`EVERY`], in order of its key: the key, then each
/// column of [`COLUMNS`] as its form answers it.
fn answers() -> String {
    let mut sql = String::from("SELECT t.k");
    for column in &COLUMNS {
        write!(sql, ", {}", column.form.answer(column.name)).expect("writing to a string");
    }
    write!(sql, " FROM {SCHEMA}.{EVERY} t ORDER BY t.k").expect("writing to a string");
    sql
}

/// The value at `row` of `array`, a column the source read, shown as its form's answer shows
/// it: a native's number, a decimal, a day since 1970, microseconds since midnight or since 1970,
/// text, `\x` and the hex of bytes, a UUID as Postgres writes it, or a float as the shortest text
/// Rust reads back as it; a null as none.
fn shown(array: &ArrayRef, row: usize) -> Option<String> {
    if array.is_null(row) {
        return None;
    }
    Some(match array.data_type() {
        DataType::Boolean => (if array.as_boolean().value(row) {
            "t"
        } else {
            "f"
        })
        .to_owned(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).to_string(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Float32 => format!("{:?}", array.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => format!("{:?}", array.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(..) => array.as_primitive::<Decimal128Type>().value_as_string(row),
        DataType::Decimal256(..) => array.as_primitive::<Decimal256Type>().value_as_string(row),
        DataType::Utf8 => array.as_string::<i32>().value(row).to_owned(),
        DataType::Binary => format!("\\x{}", hex(array.as_binary::<i32>().value(row))),
        DataType::FixedSizeBinary(16) => uuid(array.as_fixed_size_binary().value(row)),
        DataType::Date32 => array.as_primitive::<Date32Type>().value(row).to_string(),
        DataType::Time64(TimeUnit::Microsecond) => array
            .as_primitive::<Time64MicrosecondType>()
            .value(row)
            .to_string(),
        DataType::Timestamp(TimeUnit::Microsecond, _) => array
            .as_primitive::<TimestampMicrosecondType>()
            .value(row)
            .to_string(),
        other => format!("a value of {other}, which no column of the type table lands as"),
    })
}

/// What the source's value of a column of `form`, read into `array`, must show as, where the
/// server answered `answer` of it: a float's answer as the float it reads back as, shown as
/// [`shown`] shows one; any other answer as itself.
fn expected(form: Form, array: &ArrayRef, answer: Option<&str>) -> Option<String> {
    let answer = answer?;
    let float = match (form, array.data_type()) {
        (Form::Float, DataType::Float32) => {
            answer.parse::<f32>().ok().map(|read| format!("{read:?}"))
        }
        (Form::Float, DataType::Float64) => {
            answer.parse::<f64>().ok().map(|read| format!("{read:?}"))
        }
        _ => None,
    };
    Some(float.unwrap_or_else(|| answer.to_owned()))
}

impl Tables {
    /// A read of the table `name` from its start, as the partition a plan of it names.
    fn request(&self, name: &str) -> ReadRequest {
        let id = PartitionId::parse(&self.partitions[name]).expect("a partition id");
        ReadRequest::new(stream(SCHEMA, name), Partition::new(id), None)
    }

    /// Empties [`EVERY`] and fills it with `rows`, each a row's values in the order of
    /// [`COLUMNS`], keyed from 1.
    async fn fill_every(&self, rows: &[Vec<String>]) -> Result<(), TestCaseError> {
        let columns: Vec<&str> = COLUMNS.iter().map(|column| column.name).collect();
        let rows: Vec<String> = rows
            .iter()
            .enumerate()
            .map(|(place, row)| format!("({}, {})", place + 1, row.join(", ")))
            .collect();
        let sql = format!(
            "TRUNCATE {SCHEMA}.{EVERY}; INSERT INTO {SCHEMA}.{EVERY} (k, {}) VALUES {}",
            columns.join(", "),
            rows.join(", ")
        );
        executed(&self.admin, &self.database, &sql).await
    }

    /// Empties each table of [`SPECIALS`] and fills it with its rows of `specials`.
    async fn fill_specials(&self, specials: &[Filled]) -> Result<(), TestCaseError> {
        let tables: Vec<String> = SPECIALS
            .iter()
            .map(|special| format!("{SCHEMA}.{}", special.table))
            .collect();
        let mut sql = format!("TRUNCATE {}", tables.join(", "));
        for (special, filled) in SPECIALS.iter().zip(specials) {
            let rows: Vec<String> = filled
                .rows
                .iter()
                .enumerate()
                .map(|(place, value)| format!("({}, {value})", place + 1))
                .collect();
            write!(
                sql,
                "; INSERT INTO {SCHEMA}.{} (k, v) VALUES {}",
                special.table,
                rows.join(", ")
            )
            .expect("writing to a string");
        }
        executed(&self.admin, &self.database, &sql).await
    }

    /// Fills [`EVERY`] with `rows`, and holds the source's read of it to what the server answers
    /// of each of its values.
    async fn every(&self, rows: &[Vec<String>]) -> Result<(), TestCaseError> {
        self.fill_every(rows).await?;
        let drained = Drain::new(self.request(EVERY)).run(&*self.source).await;
        if let Err(error) = &drained.ended {
            return Err(TestCaseError::fail(format!("the read of {EVERY}: {error}")));
        }
        arrow_and_checkpoints(&drained);
        let emitted = drained.emitted::<Value>(1);
        let answers = answered(&self.admin, &self.database, &answers()).await?;
        prop_assert_eq!(answers.len(), rows.len(), "the rows of {}", EVERY);
        let mut row = 0;
        for batch in emitted.batches() {
            for at in 0..batch.num_rows() {
                let answer = &answers[row];
                for (place, column) in COLUMNS.iter().enumerate() {
                    let Some(array) = batch.column_by_name(column.name) else {
                        return Err(TestCaseError::fail(format!("no column {}", column.name)));
                    };
                    prop_assert_eq!(
                        shown(array, at),
                        expected(column.form, array, answer[place + 1].as_deref()),
                        "{} ({}) of the row keyed {:?}, drawn as {}",
                        column.name,
                        column.declared,
                        answer[0],
                        rows[row][place]
                    );
                }
                row += 1;
            }
        }
        prop_assert_eq!(row, rows.len(), "the rows read of {}", EVERY);
        Ok(())
    }

    /// Holds the source's read of the table of `special`, filled as `filled` says, to the type
    /// table's refusal of its special value: `Data` coded `value_unrepresentable`, naming the
    /// column and the special row's key, its hint the way out, before any push.
    async fn refused(&self, special: &Special, filled: &Filled) -> Result<(), TestCaseError> {
        let drained = Drain::new(self.request(special.table))
            .run(&*self.source)
            .await;
        let table = special.table;
        let Err(error) = &drained.ended else {
            let value = &filled.rows[filled.special];
            return Err(TestCaseError::fail(format!("{table}: {value} was read")));
        };
        prop_assert!(
            drained.events.is_empty(),
            "{}: sent {:?} before its refusal",
            table,
            drained.events
        );
        prop_assert_eq!(
            error.kind(),
            ConnectorErrorKind::Data,
            "{}: {}",
            table,
            error
        );
        prop_assert_eq!(
            error.code(),
            Some(VALUE_UNREPRESENTABLE),
            "{}: {}",
            table,
            error
        );
        let message = error.to_string();
        let named = format!("column \"v\" of the row keyed (\"{}\")", filled.special + 1);
        prop_assert!(
            message.contains(&named),
            "{}: {} in {}",
            table,
            named,
            message
        );
        prop_assert_eq!(error.hint(), Some(AS_TEXT), "{}: {}", table, message);
        Ok(())
    }

    /// Fills the tables of [`SPECIALS`] with `specials`, and holds the source's read of each to the
    /// type table's refusal of its special value.
    async fn refusals(&self, specials: &[Filled]) -> Result<(), TestCaseError> {
        self.fill_specials(specials).await?;
        for (special, filled) in SPECIALS.iter().zip(specials) {
            self.refused(special, filled).await?;
        }
        Ok(())
    }
}

/// The source reads a value of every type it reads as Postgres shows it, as this module says.
#[test]
fn every_read_type_reads_drawn_values_as_postgres_shows_them() {
    let runtime = runtime();
    let Some(postgres) = runtime.block_on(Postgres::shared()) else {
        return;
    };
    let tables = runtime.block_on(made(postgres));
    let cases = nurt_testkit::cases(CASES);
    property(cases, &rows(), |rows| runtime.block_on(tables.every(&rows)));
}

/// The source refuses each special value a read of its type refuses as the type table says, as
/// this module says.
#[test]
fn every_special_value_a_read_refuses_is_refused_as_the_type_table_says() {
    let runtime = runtime();
    let Some(postgres) = runtime.block_on(Postgres::shared()) else {
        return;
    };
    let tables = runtime.block_on(made(postgres));
    let name = "the refusals of special values";
    let cases = capped(REFUSAL_CASES, MOST_REFUSALS, name, REFUSALS_HELD);
    property(cases, &specials(), |specials| {
        runtime.block_on(tables.refusals(&specials))
    });
}
