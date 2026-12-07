//! The read direction against a server, the testkit's, which these skip where none can run: a
//! column of each type, read as [`reading`] says by binary `COPY` of what [`selected`] selects,
//! lands as what the server answers of it, each answer an expression written here.

use std::fmt::Write as _;
use std::mem;
use std::pin::pin;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Time64MicrosecondType, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use connectors_testkit::{Database, Postgres as Server};
use futures_util::StreamExt as _;
use nurt_connector::{ConnectorError, ConnectorErrorKind, LogicalType};
use tokio_postgres::{Client, SimpleQueryMessage};

use crate::connect::tests::server::connected;
use crate::types::decode::LIMIT_EXCEEDED;
use crate::types::encode::VALUE_UNREPRESENTABLE;
use crate::types::{CatalogColumn, Decoder, Reading, reading, selected};

/// The catalog's view of a column of `t`, named by `$1`, as discovery reads it: its type as
/// `format_type` prints it, a domain resolved through its bases to the first type that is none,
/// with the precision the innermost domain gives it, that type's `typtype` and `typcategory`, and
/// whether the column holds no nulls.
const COLUMN: &str = "\
    WITH RECURSIVE resolved(type, typmod, depth) AS ( \
        SELECT a.atttypid, a.atttypmod, 0 FROM pg_attribute a \
        WHERE a.attrelid = 't'::regclass AND a.attname = $1 \
        UNION ALL \
        SELECT d.typbasetype, d.typtypmod, r.depth + 1 FROM resolved r \
        JOIN pg_type d ON d.oid = r.type WHERE d.typtype = 'd' \
    ) \
    SELECT format_type(r.type, r.typmod), b.typtype::text, b.typcategory::text, a.attnotnull \
    FROM resolved r JOIN pg_type b ON b.oid = r.type \
    JOIN pg_attribute a ON a.attrelid = 't'::regclass AND a.attname = $1 \
    ORDER BY r.depth DESC LIMIT 1";

/// The most rows of the batches a case is read in, more than any case holds.
const ROWS: usize = 1_000;

/// A connection of a fresh database's destination role, whose session is set as a source's is,
/// and the database, which goes as it does.
async fn client() -> Option<(Client, Database)> {
    let server = Server::shared().await?;
    let database = server.database().await;
    let client = connected(&database).await;
    Some((client, database))
}

/// Makes `t (k integer PRIMARY KEY, v <declared>)` anew, holding `values`, each the SQL of a
/// `v`, keyed 1 up.
async fn table(client: &Client, declared: &str, values: &[&str]) {
    client
        .batch_execute(&format!(
            "DROP TABLE IF EXISTS t; CREATE TABLE t (k integer PRIMARY KEY, v {declared})"
        ))
        .await
        .unwrap_or_else(|error| panic!("a table of {declared}: {error}"));
    for (index, value) in values.iter().enumerate() {
        let k = index + 1;
        client
            .batch_execute(&format!("INSERT INTO t VALUES ({k}, {value})"))
            .await
            .unwrap_or_else(|error| panic!("{value} as {declared}: {error}"));
    }
}

/// Column `name` of `t`, as the catalog states it.
async fn catalog(client: &Client, name: &str) -> CatalogColumn {
    let row = client
        .query_one(COLUMN, &[&name])
        .await
        .expect("the column's type");
    let byte = |index: usize| {
        let text: String = row.get(index);
        text.as_bytes()[0]
    };
    CatalogColumn {
        name: name.to_owned(),
        declared: row.get(0),
        typtype: byte(1),
        category: byte(2),
        not_null: row.get(3),
    }
}

/// How `t`'s `v` is read, `as_text` or not, and what it lands as, in order of `k`: its values,
/// or the error a read of them ends in.
///
/// The key, `k`, is read as its text, first, and names a refused row; the batches' values take
/// at most `bytes`.
async fn read(
    client: &Client,
    as_text: bool,
    bytes: usize,
) -> (Reading, Result<ArrayRef, ConnectorError>) {
    let key = reading(&catalog(client, "k").await, true);
    let value = reading(&catalog(client, "v").await, as_text);
    let statement = format!(
        "COPY (SELECT {}, {} FROM t ORDER BY k) TO STDOUT (FORMAT binary)",
        selected("\"k\"", &key),
        selected("\"v\"", &value),
    );
    let stream = client
        .copy_out(&statement)
        .await
        .unwrap_or_else(|error| panic!("{statement}: {error}"));
    let mut stream = pin!(stream);
    let mut decoder = Decoder::new(vec![key.column(), value.column()], ROWS, bytes, vec![0]);
    let mut batches: Vec<RecordBatch> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let mut chunk = chunk.expect("a chunk");
        loop {
            match decoder.push(mem::take(&mut chunk)) {
                Ok(Some(batch)) => batches.push(batch),
                Ok(None) => break,
                Err(error) => return (value, Err(error)),
            }
        }
    }
    match decoder.finish() {
        Ok(last) => batches.extend(last),
        Err(error) => return (value, Err(error)),
    }
    let [batch] = batches.as_slice() else {
        panic!("{} batches, where one was expected", batches.len());
    };
    (value, Ok(Arc::clone(batch.column(1))))
}

/// What the server answers of `expression` for each row of `t`, in order of `k`, as the text
/// of its type's output.
async fn answers(client: &Client, expression: &str) -> Vec<Option<String>> {
    let messages = client
        .simple_query(&format!("SELECT {expression} FROM t ORDER BY k"))
        .await
        .unwrap_or_else(|error| panic!("{expression}: {error}"));
    let mut answered = Vec::new();
    for message in messages {
        if let SimpleQueryMessage::Row(row) = message {
            answered.push(row.get(0).map(str::to_owned));
        }
    }
    answered
}

/// `bytes` in hex, as `encode(…, 'hex')` writes them.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut hex, byte| {
        write!(hex, "{byte:02x}").expect("a string takes text");
        hex
    })
}

/// A 16-byte UUID as Postgres prints it.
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

/// Each value of `array` as the text the answers of a case compare it with: a number, a
/// decimal, a day since 1970, microseconds since midnight or since 1970, text, the hex of bytes,
/// or a UUID as Postgres prints it.
fn shown(array: &ArrayRef) -> Vec<Option<String>> {
    (0..array.len())
        .map(|row| (!array.is_null(row)).then(|| value(array, row)))
        .collect()
}

/// Value `row` of `array`, shown as [`shown`] says.
fn value(array: &ArrayRef, row: usize) -> String {
    match array.data_type() {
        DataType::Boolean => array.as_boolean().value(row).to_string(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).to_string(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Float32 => format!("{:?}", array.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => format!("{:?}", array.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(..) => array.as_primitive::<Decimal128Type>().value_as_string(row),
        DataType::Decimal256(..) => array.as_primitive::<Decimal256Type>().value_as_string(row),
        DataType::Utf8 => array.as_string::<i32>().value(row).to_owned(),
        DataType::Binary => hex(array.as_binary::<i32>().value(row)),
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
        other => panic!("no case lands as {other}"),
    }
}

/// A type, values of it, and the expression whose answer for each is what it lands as.
struct Case {
    declared: &'static str,
    values: &'static [&'static str],
    answer: &'static str,
}

/// A type read as its text, values of it, and the text each lands as.
type Texts = (
    &'static str,
    &'static [&'static str],
    &'static [&'static str],
);

/// A type read as JSON, values of it, and the JSON each lands as, none for a null.
type Json = (
    &'static str,
    &'static [&'static str],
    &'static [Option<&'static str>],
);

/// The microseconds since midnight of `v`, a time of day.
const MICROS: &str = "(extract(epoch from v) * 1000000)::bigint";

/// The microseconds since 1970 of `v`, an instant, counted from its day and its time of day in
/// UTC: `extract`'s epoch is not exact near the end of the calendar.
const INSTANT: &str = "(v::date - DATE '1970-01-01')::bigint * 86400000000 \
                       + (extract(epoch from v::time) * 1000000)::bigint";

/// Asserts that each of `cases`, not read as text, lands as what its answer says.
async fn lands(client: &Client, cases: &[Case]) {
    for case in cases {
        table(client, case.declared, case.values).await;
        let (_, landed) = read(client, false, usize::MAX).await;
        let landed = landed.unwrap_or_else(|error| panic!("{}: {error}", case.declared));
        let expected = answers(client, case.answer).await;
        assert_eq!(shown(&landed), expected, "{}", case.declared);
    }
}

#[tokio::test]
async fn natives_land_as_the_values_the_server_holds() {
    let Some((client, _database)) = client().await else {
        return;
    };
    lands(&client, NATIVES).await;
}

/// The types read as themselves but text and times, each at its extremes and null.
const NATIVES: &[Case] = &[
    Case {
        declared: "boolean",
        values: &["true", "false", "NULL"],
        answer: "v::text",
    },
    Case {
        declared: "smallint",
        values: &["-32768", "32767", "0", "NULL"],
        answer: "v::text",
    },
    Case {
        declared: "integer",
        values: &["-2147483648", "2147483647", "NULL"],
        answer: "v::text",
    },
    Case {
        declared: "bigint",
        values: &["-9223372036854775808", "9223372036854775807", "NULL"],
        answer: "v::text",
    },
    Case {
        declared: "oid",
        values: &["0", "4294967295", "NULL"],
        answer: "v::text",
    },
    Case {
        declared: "numeric(10,2)",
        values: &["0", "1.5", "-99999999.99", "99999999.99", "NULL"],
        answer: "v::text",
    },
    Case {
        declared: "numeric(76,0)",
        values: &[
            "9999999999999999999999999999999999999999999999999999999999999999999999999999",
            "-1",
        ],
        answer: "v::text",
    },
    Case {
        declared: "numeric(38,38)",
        values: &["0.12345678901234567890123456789012345678", "-0.5"],
        answer: "v::text",
    },
    Case {
        declared: "bytea",
        values: &["'\\x'", "'\\x00ff7f'", "NULL"],
        answer: "encode(v, 'hex')",
    },
    Case {
        declared: "uuid",
        values: &[
            "'00000000-0000-0000-0000-000000000000'",
            "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
            "NULL",
        ],
        answer: "v::text",
    },
    Case {
        declared: "json",
        values: &[
            "'{\"b\": 1,  \"a\": [true, null]}'",
            "'\"s\"'",
            "'null'",
            "NULL",
        ],
        answer: "v::text",
    },
    Case {
        declared: "jsonb",
        values: &[
            "'{\"b\": 1,  \"a\": [true, null]}'",
            "'\"s\"'",
            "'null'",
            "NULL",
        ],
        answer: "v::text",
    },
];

#[tokio::test]
async fn text_of_every_kind_lands_as_its_own_text() {
    let Some((client, _database)) = client().await else {
        return;
    };
    // What the server prints of each, a `character`'s padding included.
    let cases = [
        Case {
            declared: "text",
            values: &["''", "'ünï'", "'a''b'", "E'line\\nbreak'", "NULL"],
            answer: "v",
        },
        Case {
            declared: "character varying(5)",
            values: &["'abcde'", "''", "NULL"],
            answer: "v",
        },
        Case {
            declared: "character(5)",
            values: &["'ab'", "'abcde'", "NULL"],
            answer: "v",
        },
        Case {
            declared: "name",
            values: &["repeat('n', 63)", "'Quoted \"Name\"'"],
            answer: "v",
        },
    ];
    lands(&client, &cases).await;
    table(&client, "character(5)", &["'ab'"]).await;
    let (_, landed) = read(&client, false, usize::MAX).await;
    assert_eq!(
        shown(&landed.expect("a character")),
        [Some("ab   ".to_owned())]
    );
}

#[tokio::test]
async fn times_land_as_the_instants_the_server_holds() {
    let Some((client, _database)) = client().await else {
        return;
    };
    let cases = [
        Case {
            declared: "date",
            values: &["'4714-11-24 BC'", "'5874897-12-31'", "'2000-01-01'", "NULL"],
            answer: "(v - DATE '1970-01-01')",
        },
        Case {
            declared: "time",
            values: &["'00:00'", "'24:00:00'", "'12:34:56.789012'", "NULL"],
            answer: MICROS,
        },
        Case {
            declared: "time(3)",
            values: &["'12:34:56.789'"],
            answer: MICROS,
        },
        Case {
            declared: "timestamp",
            values: &[
                "'4714-11-24 00:00:00 BC'",
                "'294247-01-10 04:00:54.775807'",
                "'2000-01-01 00:00:00.000001'",
                "NULL",
            ],
            answer: INSTANT,
        },
        Case {
            declared: "timestamp(3)",
            values: &["'2000-01-01 12:00:00.123'"],
            answer: INSTANT,
        },
        Case {
            declared: "timestamp with time zone",
            values: &[
                "'4714-11-24 00:00:00+00 BC'",
                "'294247-01-10 04:00:54.775807+00'",
                "'2000-01-01 00:00:00+02'",
                "NULL",
            ],
            answer: INSTANT,
        },
        Case {
            declared: "timestamp(0) with time zone",
            values: &["'2020-06-01 12:00:00+00'"],
            answer: INSTANT,
        },
    ];
    lands(&client, &cases).await;
}

#[tokio::test]
async fn floats_land_as_themselves() {
    let Some((client, _database)) = client().await else {
        return;
    };
    let values = [
        "'NaN'",
        "'Infinity'",
        "'-Infinity'",
        "'-0'",
        "0.1",
        "1e300",
        "4.9e-324",
        "NULL",
    ];
    table(&client, "double precision", &values).await;
    let (_, landed) = read(&client, false, usize::MAX).await;
    let parsed: Vec<Option<String>> = answers(&client, "v::text")
        .await
        .into_iter()
        .map(|text| text.map(|text| format!("{:?}", text.parse::<f64>().expect("a double"))))
        .collect();
    assert_eq!(shown(&landed.expect("doubles")), parsed);

    let values = ["'NaN'", "'-Infinity'", "'-0'", "3.4e38", "1.4e-45", "NULL"];
    table(&client, "real", &values).await;
    let (_, landed) = read(&client, false, usize::MAX).await;
    let parsed: Vec<Option<String>> = answers(&client, "v::text")
        .await
        .into_iter()
        .map(|text| text.map(|text| format!("{:?}", text.parse::<f32>().expect("a real"))))
        .collect();
    assert_eq!(shown(&landed.expect("reals")), parsed);
}

/// Asserts that `t`'s row keyed 7 holds a value `v`'s reading refuses, naming the column and the
/// key, and that `v` read as text lands as `texts`, each what `v::text` answers.
async fn refused_then_read_as_text(client: &Client, declared: &str, texts: &[&str]) {
    let (_, read_whole) = read(client, false, usize::MAX).await;
    let error = read_whole.expect_err(declared);
    assert_eq!(
        error.kind(),
        ConnectorErrorKind::Data,
        "{declared}: {error}"
    );
    assert_eq!(error.code(), Some(VALUE_UNREPRESENTABLE), "{declared}");
    let message = error.to_string();
    assert!(message.contains("column \"v\""), "{message}");
    assert!(message.contains("keyed (\"7\")"), "{message}");
    assert!(message.contains("as_text"), "{message}");
    let (reading, as_text) = read(client, true, usize::MAX).await;
    assert_eq!(reading.field.logical_type(), &LogicalType::Utf8);
    let landed = shown(&as_text.expect(declared));
    assert_eq!(landed, answers(client, "v::text").await, "{declared}");
    let expected: Vec<Option<String>> = texts.iter().map(|text| Some((*text).to_owned())).collect();
    assert_eq!(landed[6..], expected, "{declared}");
}

/// The values of a table whose row keyed 7 is `special`, after six ordinary `ordinary`.
fn after_six(ordinary: &'static str, special: &'static str) -> [&'static str; 7] {
    [
        ordinary, ordinary, ordinary, ordinary, ordinary, ordinary, special,
    ]
}

#[tokio::test]
async fn special_values_are_refused_and_read_by_as_text() {
    let Some((client, _database)) = client().await else {
        return;
    };
    let specials = [
        ("date", "'2000-01-01'", "'infinity'", "infinity"),
        ("date", "'2000-01-01'", "'-infinity'", "-infinity"),
        ("timestamp", "'2000-01-01'", "'infinity'", "infinity"),
        (
            "timestamp with time zone",
            "'2000-01-01'",
            "'-infinity'",
            "-infinity",
        ),
        (
            "timestamp",
            "'2000-01-01'",
            "'294276-12-31 23:59:59.999999'",
            "294276-12-31 23:59:59.999999",
        ),
        (
            "timestamp with time zone",
            "'2000-01-01'",
            "'294247-01-10 04:00:54.775808+00'",
            "294247-01-10 04:00:54.775808+00",
        ),
        // A numeric of a precision holds `NaN`, and no infinity.
        ("numeric(10,2)", "1", "'NaN'", "NaN"),
    ];
    for (declared, ordinary, special, text) in specials {
        table(&client, declared, &after_six(ordinary, special)).await;
        refused_then_read_as_text(&client, declared, &[text]).await;
    }
    // Postgres stores no infinity in a numeric of a precision, so none is read from one.
    table(&client, "numeric(10,2)", &[]).await;
    for infinity in ["'Infinity'", "'-Infinity'"] {
        let insert = format!("INSERT INTO t VALUES (1, {infinity})");
        let refused = client.batch_execute(&insert).await;
        assert!(refused.is_err(), "{infinity} stored in a numeric(10,2)");
    }
}

/// Types read as their text: each, values of it, and the text each lands as.
const TEXTS: &[Texts] = &[
    // Numerics of no decimal, `NaN` and the infinities among them.
    (
        "numeric",
        &["1.50", "'NaN'", "'-Infinity'", "1e-30"],
        &[
            "1.50",
            "NaN",
            "-Infinity",
            "0.000000000000000000000000000001",
        ],
    ),
    ("numeric(80,2)", &["1.5"], &["1.50"]),
    ("numeric(5,-2)", &["12345"], &["12300"]),
    ("numeric(3,5)", &["0.00123"], &["0.00123"]),
    // A money's number, whatever the locale prints of it.
    ("money", &["1234.56", "-0.01"], &["1234.56", "-0.01"]),
    (
        "time with time zone",
        &["'04:05:06.789+02'"],
        &["04:05:06.789+02"],
    ),
    (
        "time(0) with time zone",
        &["'04:05:06+00'"],
        &["04:05:06+00"],
    ),
    (
        "interval",
        &["'1 day 2 hours 3.5 seconds'"],
        &["P1DT2H3.5S"],
    ),
    ("bit(3)", &["B'101'"], &["101"]),
    ("bit varying(5)", &["B'1'"], &["1"]),
    (
        "inet",
        &["'10.1.2.3'", "'::1/64'"],
        &["10.1.2.3/32", "::1/64"],
    ),
    ("cidr", &["'10.0.0.0/8'"], &["10.0.0.0/8"]),
    ("macaddr", &["'08:00:2b:01:02:03'"], &["08:00:2b:01:02:03"]),
    (
        "macaddr8",
        &["'08:00:2b:01:02:03:04:05'"],
        &["08:00:2b:01:02:03:04:05"],
    ),
    ("point", &["'(1.5,-2)'"], &["(1.5,-2)"]),
    ("line", &["'{1,2,3}'"], &["{1,2,3}"]),
    ("lseg", &["'[(0,0),(1,1)]'"], &["[(0,0),(1,1)]"]),
    ("box", &["'(1,1),(0,0)'"], &["(1,1),(0,0)"]),
    ("path", &["'[(0,0),(1,1)]'"], &["[(0,0),(1,1)]"]),
    (
        "polygon",
        &["'((0,0),(1,1),(1,0))'"],
        &["((0,0),(1,1),(1,0))"],
    ),
    ("circle", &["'<(0,0),2>'"], &["<(0,0),2>"]),
    ("tsvector", &["'a fat cat'"], &["'a' 'cat' 'fat'"]),
    ("tsquery", &["'fat & cat'"], &["'fat' & 'cat'"]),
    ("xml", &["'<a>b</a>'"], &["<a>b</a>"]),
    ("pg_lsn", &["'16/B374D848'"], &["16/B374D848"]),
    ("regclass", &["'pg_class'"], &["pg_class"]),
    ("\"char\"", &["'a'"], &["a"]),
    ("xid8", &["'42'"], &["42"]),
    ("mood", &["'ok'"], &["ok"]),
    ("int4range", &["'[1,5)'", "'empty'"], &["[1,5)", "empty"]),
    ("span", &["'(1.5,2]'"], &["(1.5,2]"]),
    ("int4multirange", &["'{[1,3), [5,6)}'"], &["{[1,3),[5,6)}"]),
];

#[tokio::test]
async fn other_types_land_as_their_text() {
    let Some((client, _database)) = client().await else {
        return;
    };
    client
        .batch_execute(
            "CREATE TYPE mood AS ENUM ('sad', 'ok'); \
             CREATE TYPE span AS RANGE (subtype = numeric)",
        )
        .await
        .expect("an enum and a range");
    for &(declared, values, expected) in TEXTS {
        table(&client, declared, values).await;
        for as_text in [false, true] {
            let (reading, landed) = read(&client, as_text, usize::MAX).await;
            assert_eq!(reading.field.logical_type(), &LogicalType::Utf8);
            let landed = shown(&landed.unwrap_or_else(|error| panic!("{declared}: {error}")));
            let expected: Vec<Option<String>> = expected
                .iter()
                .map(|text| Some((*text).to_owned()))
                .collect();
            assert_eq!(landed, expected, "{declared}");
        }
        if declared != "money" {
            assert_eq!(answers(&client, "v::text").await, shown_texts(expected));
        }
    }
}

/// `texts`, each a value's text.
fn shown_texts(texts: &[&str]) -> Vec<Option<String>> {
    texts.iter().map(|text| Some((*text).to_owned())).collect()
}

/// Types read as JSON: each, values of it, and the JSON each lands as.
const JSON: &[Json] = &[
    // Arrays of no dimension, then of one, two and three, with nulls among their elements.
    (
        "integer[]",
        &[
            "'{}'",
            "'{1,NULL}'",
            "'{{1,2},{NULL,4}}'",
            "'{{{1},{2}},{{3},{NULL}}}'",
            "NULL",
        ],
        &[
            Some("[]"),
            Some("[1,null]"),
            Some("[[1,2],[null,4]]"),
            Some("[[[1],[2]],[[3],[null]]]"),
            None,
        ],
    ),
    (
        "text[]",
        &["'{\"a\\\"b\",NULL,\"\"}'"],
        &[Some("[\"a\\\"b\",null,\"\"]")],
    ),
    (
        "numeric[]",
        &["'{1.50,NaN,-Infinity}'"],
        &[Some("[1.50,\"NaN\",\"-Infinity\"]")],
    ),
    (
        "date[]",
        &["'{2000-01-01,infinity}'"],
        &[Some("[\"2000-01-01\",\"infinity\"]")],
    ),
    (
        "timestamp with time zone[]",
        &["ARRAY['2000-01-01 00:00:00+02'::timestamptz]"],
        &[Some("[\"1999-12-31T22:00:00+00:00\"]")],
    ),
    (
        "pair",
        &["ROW(1, 'x')", "ROW(NULL, NULL)", "NULL"],
        &[
            Some("{\"a\":1,\"b\":\"x\"}"),
            Some("{\"a\":null,\"b\":null}"),
            None,
        ],
    ),
    (
        "pair[]",
        &["ARRAY[ROW(1, 'x')::pair, NULL]"],
        &[Some("[{\"a\":1,\"b\":\"x\"},null]")],
    ),
];

#[tokio::test]
async fn arrays_and_composites_land_as_json() {
    let Some((client, _database)) = client().await else {
        return;
    };
    client
        .batch_execute("CREATE TYPE pair AS (a integer, b text)")
        .await
        .expect("a composite type");
    for &(declared, values, expected) in JSON {
        table(&client, declared, values).await;
        let (reading, landed) = read(&client, false, usize::MAX).await;
        assert_eq!(reading.field.logical_type(), &LogicalType::Json);
        let landed = landed.unwrap_or_else(|error| panic!("{declared}: {error}"));
        let shown = shown(&landed);
        let expected: Vec<Option<String>> = expected
            .iter()
            .map(|text| text.map(str::to_owned))
            .collect();
        assert_eq!(shown, expected, "{declared}");
        assert_eq!(answers(&client, "to_json(v)").await, expected, "{declared}");
    }
}

#[tokio::test]
async fn an_array_counted_from_another_bound_is_refused() {
    let Some((client, _database)) = client().await else {
        return;
    };
    // A lower bound other than 1 in the first dimension, in a later one, and above 1.
    for special in ["'[0:1]={1,2}'", "'[1:1][0:1]={{1,2}}'", "'[2:3]={1,2}'"] {
        table(&client, "integer[]", &after_six("'{1}'", special)).await;
        let text = special.trim_matches('\'');
        refused_then_read_as_text(&client, "integer[]", &[text]).await;
    }
    // An array inside a composite lands as its elements whatever its bounds, as the guide
    // says; its text keeps them.
    client
        .batch_execute("CREATE TYPE holder AS (a integer[])")
        .await
        .expect("a composite type");
    table(&client, "holder", &["ROW('[0:1]={1,2}'::integer[])"]).await;
    let (_, landed) = read(&client, false, usize::MAX).await;
    let landed = shown(&landed.expect("a composite"));
    assert_eq!(landed, [Some("{\"a\":[1,2]}".to_owned())]);
    let (_, as_text) = read(&client, true, usize::MAX).await;
    let as_text = shown(&as_text.expect("a composite's text"));
    assert_eq!(as_text, [Some("(\"[0:1]={1,2}\")".to_owned())]);
}

#[tokio::test]
async fn the_catalogs_vectors_count_from_zero_and_land_as_their_text() {
    let Some((client, _database)) = client().await else {
        return;
    };
    for declared in ["int2vector", "oidvector"] {
        table(&client, declared, &["'1 2'"]).await;
        let column = catalog(&client, "v").await;
        assert_eq!(column.category, b'A', "{declared}");
        let lower = answers(&client, "array_lower(v, 1)").await;
        assert_eq!(lower, [Some("0".to_owned())], "{declared}");
        let (_, landed) = read(&client, false, usize::MAX).await;
        assert_eq!(shown(&landed.expect(declared)), [Some("1 2".to_owned())]);
    }
}

#[tokio::test]
async fn domains_land_as_their_base() {
    let Some((client, _database)) = client().await else {
        return;
    };
    client
        .batch_execute(
            "CREATE DOMAIN positive AS integer CHECK (VALUE > 0); \
             CREATE DOMAIN amount AS numeric(10,2); \
             CREATE DOMAIN small_amount AS amount CHECK (VALUE < 100); \
             CREATE DOMAIN moment AS timestamp(3) with time zone; \
             CREATE DOMAIN ids AS integer[]",
        )
        .await
        .expect("domains");
    let domains: &[(&str, &str, &[&str])] = &[
        ("positive", "integer", &["1", "NULL"]),
        ("amount", "numeric(10,2)", &["1.5"]),
        ("small_amount", "numeric(10,2)", &["99.99"]),
        (
            "moment",
            "timestamp(3) with time zone",
            &["'2000-01-01 00:00:00.123+00'"],
        ),
        ("ids", "integer[]", &["'{1,2}'"]),
    ];
    for &(domain, base, values) in domains {
        table(&client, base, values).await;
        let based = catalog(&client, "v").await;
        let (base_reading, base_landed) = read(&client, false, usize::MAX).await;
        table(&client, domain, values).await;
        let column = catalog(&client, "v").await;
        assert_eq!(column, based, "{domain}");
        let (reading, landed) = read(&client, false, usize::MAX).await;
        assert_eq!(reading, base_reading, "{domain}");
        let landed = shown(&landed.expect(domain));
        assert_eq!(landed, shown(&base_landed.expect(base)), "{domain}");
    }
}

#[tokio::test]
async fn types_of_extensions_land_as_their_text() {
    let Some((client, database)) = client().await else {
        return;
    };
    let admin = database.admin().await;
    let extensions: [(&str, &str, &str, &str); 4] = [
        (
            "hstore",
            "hstore",
            "'a=>1, b=>NULL'",
            "\"a\"=>\"1\", \"b\"=>NULL",
        ),
        (
            "ltree",
            "ltree",
            "'top.science.astronomy'",
            "top.science.astronomy",
        ),
        ("citext", "citext", "'MixedCase'", "MixedCase"),
        (
            "postgis",
            "geometry",
            "'POINT(1 2)'",
            "0101000000000000000000F03F0000000000000040",
        ),
    ];
    let mut ran = Vec::new();
    for (extension, declared, value, text) in extensions {
        let available = admin
            .query_opt(
                "SELECT 1 FROM pg_available_extensions WHERE name = $1",
                &[&extension],
            )
            .await
            .expect("the server's extensions");
        if available.is_none() {
            continue;
        }
        admin
            .batch_execute(&format!("CREATE EXTENSION IF NOT EXISTS {extension}"))
            .await
            .expect("an extension");
        table(&client, declared, &[value]).await;
        let column = catalog(&client, "v").await;
        let (reading, landed) = read(&client, false, usize::MAX).await;
        assert_eq!(
            reading.field.logical_type(),
            &LogicalType::Utf8,
            "{declared}"
        );
        assert_eq!(column.declared, declared);
        let landed = shown(&landed.unwrap_or_else(|error| panic!("{declared}: {error}")));
        assert_eq!(landed, [Some(text.to_owned())], "{declared}");
        ran.push(extension);
    }
    // The testkit's images are Postgres's own, which build its contrib extensions and no others.
    assert_eq!(ran, ["hstore", "ltree", "citext"]);
}

/// A mebibyte.
const MIB: usize = 1 << 20;

#[tokio::test]
async fn a_value_larger_than_the_frame_is_refused_naming_its_column() {
    let Some((client, _database)) = client().await else {
        return;
    };
    table(
        &client,
        "text",
        &after_six("'a'", "repeat('a', 5 * 1024 * 1024)"),
    )
    .await;
    let (_, landed) = read(&client, false, 4 * MIB).await;
    let error = landed.expect_err("a value past the frame");
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some(LIMIT_EXCEEDED), "{error}");
    let message = error.to_string();
    assert!(message.contains("column \"v\""), "{message}");
    assert!(message.contains("keyed (\"7\")"), "{message}");
    // Within the frame, it is read whole.
    let (_, landed) = read(&client, false, 6 * MIB).await;
    let landed = landed.expect("a value within the frame");
    assert_eq!(landed.as_string::<i32>().value(6).len(), 5 * MIB);
}
