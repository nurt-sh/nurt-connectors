//! Every type through both roles: a table of a column of each row of the read direction of the
//! type table, read by the source and loaded by the destination through the engine's facade, and
//! the table it lands as held to the original in Postgres itself, by `EXCEPT ALL` both ways on the
//! text of each column.
//!
//! A column's text, on each side, is what the type table says it lands as: its type's output, as
//! `format('%s', …)` calls it, of a column read in its binary form or by its output; `to_json`'s
//! of one read as JSON; and the number of a `money`. Each is read in a session set as the source's
//! and the destination's are, so the text of a value is the same on both sides where the value
//! is. The destination lands JSON as `json`, which keeps the text it is given.
//!
//! A value the source refuses is left out of the table, and a table of its own holding it, read
//! alone, fails its run with the code the type table gives.

use std::fmt::Write as _;

use connectors_testkit::{Database, Postgres};
use nurt::{Connector, ErrorKind, Pipeline, Retry, RunStatus, Side, Stream, WriteMode};
use nurt_connector_postgres::{PostgresDestination, PostgresSource};
use serde_json::json;

use super::{SHOP, configured};
use crate::loads::{run, succeeded};
use crate::{ID, config};

/// The schema of the tables of a value the source refuses, one a table.
const REFUSED: &str = "refused";

/// The schema the destination lands in.
const LANDED: &str = "landed";

/// How a column's original text is written, as the type table says the column lands.
#[derive(Clone, Copy, Debug)]
enum Form {
    /// Its type's output, a null kept a null: a column read in its binary form, whose logical
    /// type's column has the same output, or by its output, which lands as text.
    Output,
    /// `to_json`'s, which lands as JSON: an array or a composite.
    Json,
    /// The text of its number: a `money`.
    Number,
}

/// A column of the table of every type: its name, its type, the SQL of each of its values, and
/// how its text is written.
struct Case {
    column: &'static str,
    declared: &'static str,
    values: &'static [&'static str],
    form: Form,
}

/// What the types of [`CASES`] and [`REFUSALS`] need, which the superuser makes: the extensions,
/// an enum, a composite, two composites that hold an array, one beside text, and a domain.
const TYPES: &str = "\
    CREATE EXTENSION citext SCHEMA shop; \
    CREATE EXTENSION hstore SCHEMA shop; \
    CREATE EXTENSION ltree SCHEMA shop; \
    CREATE TYPE shop.mood AS ENUM ('happy', 'sad'); \
    CREATE TYPE shop.pair AS (a integer, b text); \
    CREATE TYPE shop.holder AS (xs integer[]); \
    CREATE TYPE shop.labelled AS (t text, xs integer[]); \
    CREATE DOMAIN shop.cents AS numeric(10,2)";

/// A column of each row of the read direction of the type table, with values each lands as
/// itself, at the edges of its type where it has them.
const CASES: &[Case] = &[
    case("c_boolean", "boolean", &["true", "false"]),
    case("c_smallint", "smallint", &["-32768", "32767", "0"]),
    case("c_integer", "integer", &["-2147483648", "2147483647"]),
    case(
        "c_bigint",
        "bigint",
        &["-9223372036854775808", "9223372036854775807"],
    ),
    case(
        "c_real",
        "real",
        &[
            "'NaN'",
            "'-Infinity'",
            "'Infinity'",
            "'-0'",
            "3.4e38",
            "1.4e-45",
            "0.1",
        ],
    ),
    case(
        "c_double",
        "double precision",
        &["'NaN'", "'Infinity'", "'-0'", "0.1", "1e300", "4.9e-324"],
    ),
    case("c_oid", "oid", &["0", "4294967295"]),
    case(
        "c_decimal",
        "numeric(10,2)",
        &["0", "1.5", "-99999999.99", "99999999.99"],
    ),
    case(
        "c_wide_decimal",
        "numeric(76,0)",
        &[
            "9999999999999999999999999999999999999999999999999999999999999999999999999999",
            "-1",
        ],
    ),
    case(
        "c_fraction",
        "numeric(38,38)",
        &["0.12345678901234567890123456789012345678", "-0.5"],
    ),
    case(
        "c_numeric",
        "numeric",
        &[
            "'NaN'",
            "'Infinity'",
            "'-Infinity'",
            "1.5",
            "123456789012345678901234567890.123456789",
        ],
    ),
    case(
        "c_long_numeric",
        "numeric(80,2)",
        &[
            "1.25",
            "-999999999999999999999999999999999999999999999999999999999999999999999999999999.99",
        ],
    ),
    Case {
        column: "c_money",
        declared: "money",
        values: &["1234.56", "-0.01"],
        form: Form::Number,
    },
    case(
        "c_text",
        "text",
        &["''", "'ünï'", "'a''b'", "E'line\\nbreak'"],
    ),
    case("c_varchar", "character varying(10)", &["'abcde'", "''"]),
    case("c_character", "character(5)", &["'ab'", "'abcde'"]),
    case("c_name", "name", &["repeat('n', 63)", "'Quoted \"Name\"'"]),
    case("c_char", "\"char\"", &["'a'", "'Z'"]),
    case("c_bytea", "bytea", &["'\\x'", "'\\x00ff7f'"]),
    case(
        "c_uuid",
        "uuid",
        &[
            "'00000000-0000-0000-0000-000000000000'",
            "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
        ],
    ),
    case(
        "c_json",
        "json",
        &["'{\"b\": 1,  \"a\": [true, null]}'", "'\"s\"'", "'null'"],
    ),
    case(
        "c_jsonb",
        "jsonb",
        &["'{\"b\": 1,  \"a\": [true, null]}'", "'\"s\"'", "'null'"],
    ),
    case(
        "c_date",
        "date",
        &["'4714-11-24 BC'", "'5874897-12-31'", "'2000-01-01'"],
    ),
    case(
        "c_time",
        "time",
        &["'00:00'", "'24:00:00'", "'12:34:56.789012'"],
    ),
    case("c_time_3", "time(3)", &["'12:34:56.789'"]),
    case(
        "c_timestamp",
        "timestamp",
        &[
            "'4714-11-24 00:00:00 BC'",
            "'294247-01-10 04:00:54.775807'",
            "'2000-01-01 00:00:00.000001'",
        ],
    ),
    case(
        "c_timestamptz",
        "timestamp with time zone",
        &[
            "'4714-11-24 00:00:00+00 BC'",
            "'294247-01-10 04:00:54.775807+00'",
            "'2000-01-01 00:00:00+02'",
        ],
    ),
    case(
        "c_timetz",
        "time with time zone",
        &["'04:05:06.789+02'", "'23:59:59.999999-14'"],
    ),
    case(
        "c_interval",
        "interval",
        &["'1 day 2 hours 3.5 seconds'", "'-1 year -2 mons'", "'0'"],
    ),
    case("c_bit", "bit(3)", &["B'101'"]),
    case("c_varbit", "bit varying", &["B'1'", "B''"]),
    case(
        "c_inet",
        "inet",
        &["'10.1.2.3'", "'::1/128'", "'192.168.0.1/24'"],
    ),
    case("c_cidr", "cidr", &["'10.0.0.0/8'"]),
    case("c_macaddr", "macaddr", &["'08:00:2b:01:02:03'"]),
    case("c_macaddr8", "macaddr8", &["'08:00:2b:01:02:03:04:05'"]),
    case("c_point", "point", &["'(1,2)'"]),
    case("c_line", "line", &["'{1,-1,0}'"]),
    case("c_lseg", "lseg", &["'[(0,0),(1,1)]'"]),
    case("c_box", "box", &["'(1,1),(0,0)'"]),
    case(
        "c_path",
        "path",
        &["'[(0,0),(1,1)]'", "'((0,0),(1,1),(1,0))'"],
    ),
    case("c_polygon", "polygon", &["'((0,0),(1,1),(1,0))'"]),
    case("c_circle", "circle", &["'<(0,0),1>'"]),
    case("c_tsvector", "tsvector", &["'a fat cat'"]),
    case("c_tsquery", "tsquery", &["'fat & rat'"]),
    case("c_xml", "xml", &["'<a>b</a>'"]),
    case("c_pg_lsn", "pg_lsn", &["'16/B374D848'"]),
    case(
        "c_regclass",
        "regclass",
        &["'pg_catalog.pg_class'", "'shop.every'"],
    ),
    case("c_xid8", "xid8", &["'42'"]),
    case("c_enum", "shop.mood", &["'happy'", "'sad'"]),
    case("c_range", "int4range", &["'[1,5)'", "'empty'"]),
    case("c_multirange", "int4multirange", &["'{[1,3),[5,7)}'"]),
    case("c_citext", "shop.citext", &["'MiXeD'"]),
    case("c_hstore", "shop.hstore", &["'\"a\"=>\"1\", \"b\"=>NULL'"]),
    case("c_ltree", "shop.ltree", &["'a.b.c'"]),
    case("c_tid", "tid", &["'(0,1)'"]),
    Case {
        column: "c_integers",
        declared: "integer[]",
        values: &["'{1,2,3}'", "'{{1,2},{NULL,4}}'", "'{}'"],
        form: Form::Json,
    },
    Case {
        column: "c_texts",
        declared: "text[]",
        values: &["'{\"a b\",NULL}'"],
        form: Form::Json,
    },
    case("c_int2vector", "int2vector", &["'1 2'"]),
    case("c_oidvector", "oidvector", &["'1 2'"]),
    Case {
        column: "c_pair",
        declared: "shop.pair",
        values: &["ROW(1, 'x')", "ROW(NULL, NULL)"],
        form: Form::Json,
    },
    Case {
        column: "c_holder",
        declared: "shop.holder",
        values: &["ROW('{1,2}')"],
        form: Form::Json,
    },
    Case {
        column: "c_holders",
        declared: "shop.holder[]",
        values: &["ARRAY[ROW('{1,2}')::shop.holder, NULL]"],
        form: Form::Json,
    },
    case(
        "c_hstores",
        "shop.hstore[]",
        &["ARRAY['\"a\"=>\"1\"'::shop.hstore]"],
    ),
    case(
        "c_int2vectors",
        "int2vector[]",
        &["ARRAY['1 2'::int2vector]"],
    ),
    case("c_cents", "shop.cents", &["1.25"]),
    case("c_padded", "character(5)", &["'ab'"]),
    case(
        "c_infinite",
        "date",
        &["'infinity'", "'-infinity'", "'2000-01-01'"],
    ),
    case("c_not_a_number", "numeric(10,2)", &["'NaN'", "1.5"]),
    case("c_shifted", "integer[]", &["'[0:1]={1,2}'"]),
    case(
        "c_far",
        "timestamp",
        &["'294276-12-31 23:59:59.999999'", "'infinity'"],
    ),
];

/// A column of `declared` named `column`, holding `values`, whose text is its type's output.
const fn case(
    column: &'static str,
    declared: &'static str,
    values: &'static [&'static str],
) -> Case {
    Case {
        column,
        declared,
        values,
        form: Form::Output,
    }
}

/// The columns of [`CASES`] the source reads as their text: the way out of each value the type
/// table refuses, and text, which stays in its binary form.
const AS_TEXT: [&str; 5] = [
    "c_padded",
    "c_infinite",
    "c_not_a_number",
    "c_shifted",
    "c_far",
];

/// A value of each kind the type table says a read refuses, each in a table of its own of
/// [`REFUSED`]: the table's name, its type and the value.
///
/// The type table's other refusal, of a row larger than a frame takes, `limit_exceeded`, is the
/// read's own, tested by the source's reads (`source::reads`).
const REFUSALS: [(&str, &str, &str); 12] = [
    ("date_infinity", "date", "'infinity'"),
    ("date_before", "date", "'-infinity'"),
    ("timestamp_infinity", "timestamp", "'infinity'"),
    ("timestamp_before", "timestamp", "'-infinity'"),
    (
        "timestamptz_infinity",
        "timestamp with time zone",
        "'infinity'",
    ),
    (
        "timestamptz_before",
        "timestamp with time zone",
        "'-infinity'",
    ),
    (
        "timestamp_far",
        "timestamp",
        "'294276-12-31 23:59:59.999999'",
    ),
    (
        "timestamptz_far",
        "timestamp with time zone",
        "'294247-01-10 04:00:54.775808+00'",
    ),
    ("decimal_not_a_number", "numeric(10,2)", "'NaN'"),
    ("array_shifted", "integer[]", "'[0:1]={1,2}'"),
    ("holder_shifted", "shop.holder", "ROW('[0:1]={1,2}')"),
    // Text inside a value that holds an array, written as an array's bounds.
    (
        "labelled_as_bounds",
        "shop.labelled",
        "ROW('[0:1]={', '{1}')",
    ),
];

/// The code of a value its logical type does not hold, which the source refuses each of
/// [`REFUSALS`] with.
const VALUE_UNREPRESENTABLE: &str = "value_unrepresentable";

/// Makes the table of every type, `shop.every`, keyed by `k` from 1, a row for each value of the
/// column with the most and one of nulls after them, each column's values in its first rows and
/// nulls below; and the tables of [`REFUSALS`]; all of them the role's.
async fn tables(database: &Database) {
    database.schema(SHOP).await;
    database.schema(REFUSED).await;
    database.execute(TYPES).await;
    let mut create = String::from("CREATE TABLE shop.every (k integer PRIMARY KEY");
    for case in CASES {
        write!(create, ", {} {}", case.column, case.declared).expect("writing to a string");
    }
    create.push(')');
    database.execute(&create).await;
    let most = CASES.iter().map(|case| case.values.len()).max();
    let rows = most.expect("a case at least") + 1;
    for row in 0..rows {
        let (mut columns, mut values) = (String::from("k"), format!("{}", row + 1));
        for case in CASES {
            if let Some(value) = case.values.get(row) {
                write!(columns, ", {}", case.column).expect("writing to a string");
                write!(values, ", {value}").expect("writing to a string");
            }
        }
        let insert = format!("INSERT INTO shop.every ({columns}) VALUES ({values})");
        database.execute(&insert).await;
    }
    let mut made = vec!["shop.every".to_owned()];
    for (name, declared, value) in REFUSALS {
        database
            .execute(&format!(
                "CREATE TABLE refused.{name} (k integer PRIMARY KEY, v {declared}); \
                 INSERT INTO refused.{name} VALUES (1, {value})"
            ))
            .await;
        made.push(format!("refused.{name}"));
    }
    for table in made {
        let given = format!("ALTER TABLE {table} OWNER TO \"{}\"", database.user);
        database.execute(&given).await;
    }
}

/// The source of `database`, reading [`SHOP`] and [`REFUSED`], the columns of [`AS_TEXT`] as
/// their text.
fn source(database: &Database) -> Side {
    let settings = json!({
        "schemas": [SHOP, REFUSED],
        "readers": 2,
        "tables": { "shop": { "every": { "as_text": AS_TEXT } } },
    });
    Side::new(Connector::new(ID)).config(configured(database, settings))
}

/// The destination, landing in [`LANDED`] of `database`, JSON as `json`.
fn destination(database: &Database) -> Side {
    let mut config = config(database);
    config["schema"] = json!(LANDED);
    config["json"] = json!("json");
    config["writers"] = json!(2);
    Side::new(Connector::new(ID)).config(config)
}

/// What sets a session as the source's and the destination's are, which writes a value's text,
/// as the source writes it: the same zone, styles, digits and bytes, and bare names reaching the
/// system's catalog alone, as a `regclass` is written.
const SESSION: &str = "SET TimeZone TO 'UTC'; SET DateStyle TO 'ISO'; \
     SET IntervalStyle TO 'iso_8601'; SET extra_float_digits TO 3; SET bytea_output TO 'hex'; \
     SET search_path TO pg_catalog";

/// The text of `column` in a table aliased `t`, as `form` writes it.
fn text(column: &str, form: Form) -> String {
    match form {
        Form::Output => format!(
            "CASE WHEN t.{column} IS NOT DISTINCT FROM NULL THEN NULL \
             ELSE format('%s', t.{column}) END"
        ),
        Form::Json => format!("to_json(t.{column})::text"),
        Form::Number => format!("t.{column}::numeric::text"),
    }
}

/// Each row, by its key and its text, that `case`'s column holds in one of the original and the
/// table it landed as and not the other, both in `database`, which `admin` is connected to, in a
/// session set by [`SESSION`]: those the original holds and the landed table does not, then the
/// reverse.
async fn differing(
    admin: &tokio_postgres::Client,
    database: &Database,
    case: &Case,
) -> [Vec<String>; 2] {
    let original = format!(
        "SELECT t.k, {} FROM shop.every t",
        text(case.column, case.form)
    );
    let landed = format!(
        "SELECT t.k, {} FROM {LANDED}.\"shop.every\" t",
        text(case.column, Form::Output)
    );
    let mut differing = [Vec::new(), Vec::new()];
    for (index, (first, second)) in [(&original, &landed), (&landed, &original)]
        .into_iter()
        .enumerate()
    {
        let sql = format!("{first} EXCEPT ALL {second} ORDER BY 1");
        let rows = admin
            .query(&sql, &[])
            .await
            .unwrap_or_else(|error| panic!("{}: {sql}: {}", case.column, database.said(&error)));
        differing[index] = rows
            .iter()
            .map(|row| {
                let (k, text): (i32, Option<String>) = (row.get(0), row.get(1));
                format!("{k}: {text:?}")
            })
            .collect();
    }
    differing
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_type_round_trips_through_both_roles() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    tables(&database).await;
    database.schema(LANDED).await;
    let host = nurt::Host::new()
        .source::<PostgresSource>()
        .destination::<PostgresDestination>();
    let every = Stream::new(format!("{SHOP}.every")).write(WriteMode::Append);
    let pipeline = Pipeline::builder("every", source(&database), destination(&database));
    succeeded(run(&host, pipeline.stream(every)).await);
    let admin = database.admin().await;
    let set = admin.batch_execute(SESSION).await;
    set.unwrap_or_else(|error| panic!("setting the session: {}", database.said(&error)));
    let mut differences = String::new();
    for case in CASES {
        let [lost, gained] = differing(&admin, &database, case).await;
        if lost.is_empty() && gained.is_empty() {
            continue;
        }
        write!(
            differences,
            "\n{} ({}): the original's {lost:?}, landed as {gained:?}",
            case.column, case.declared
        )
        .expect("writing to a string");
    }
    assert!(
        differences.is_empty(),
        "values that did not round trip:{differences}"
    );
    for (name, declared, _) in REFUSALS {
        let refused = Stream::new(format!("{REFUSED}.{name}"));
        let pipeline = Pipeline::builder(
            format!("refused-{name}"),
            source(&database),
            destination(&database),
        )
        .stream(refused)
        .retry(Retry::new().max_attempts(1));
        let outcome = run(&host, pipeline).await;
        assert_eq!(outcome.status(), RunStatus::Failed, "{name} ({declared})");
        let failed: Vec<(ErrorKind, bool, Option<String>)> = outcome
            .report
            .attempts
            .iter()
            .filter_map(|attempt| attempt.error.as_ref())
            .map(|error| (error.kind, error.retryable, error.connector_code.clone()))
            .collect();
        // A refusal no attempt mends, which a run tries no more.
        let code = Some(VALUE_UNREPRESENTABLE.to_owned());
        assert_eq!(
            failed,
            [(ErrorKind::Source, false, code)],
            "{name} ({declared})"
        );
    }
}
