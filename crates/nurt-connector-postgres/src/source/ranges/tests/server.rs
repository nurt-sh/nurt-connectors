//! Key ranges against a server, the testkit's, which these skip where none can run: the bounds a
//! read sets, read back by each key type exactly as the statement a read runs reads them, on
//! every kind of relation; the order Postgres gives a plan's bounds; and the statistics a split
//! reads.

use std::pin::pin;

use connectors_testkit::{Database, Postgres};
use futures_util::StreamExt as _;
use nurt_connector::Exclusion;
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::limits::MAX_CATALOG_STREAMS;
use serde_json::json;
use tokio_postgres::{Client, IsolationLevel};

use super::super::{RANGE_BYTES, rank, split};
use crate::connect::Dialer;
use crate::source::catalog::ordered;
use crate::source::catalog::ordering::orderings;
use crate::source::catalog::tests::server::config;
use crate::source::catalog::{Table, begin, discover};
use crate::source::cursor::Position;
use crate::source::part::{Part, Range};
use crate::source::purpose;
use crate::source::query::{Base, SET_BOUNDS, query};
use crate::types::{BatchLimits, Decoder, reading};

/// A session of the source's own, of `database`, as its role.
pub(crate) async fn session(database: &Database) -> Client {
    let config = config(database, json!({}));
    Dialer::new(&config.connection)
        .expect("a dialer")
        .dial(&purpose())
        .await
        .expect("a session")
}

/// Each relation of `public` in `database` that discovery finds, as it finds it.
pub(crate) async fn tables(database: &Database) -> Vec<Table> {
    let config = config(database, json!({"schemas": ["public"]}));
    let mut client = session(database).await;
    let tx = begin(&mut client).await.expect("a snapshot");
    discover(&tx, &config, MAX_CATALOG_STREAMS)
        .await
        .expect("discovery")
}

/// The relation `name` among `tables`, each of its columns read as its text, so that every value
/// of every type is read as it prints.
pub(crate) fn texted(tables: &[Table], name: &str) -> Table {
    let mut table = tables
        .iter()
        .find(|table| table.name == name)
        .unwrap_or_else(|| panic!("{name} is found"))
        .clone();
    for (column, read) in &mut table.columns {
        *read = reading(column, true);
    }
    table
}

/// The key of each row a read of `part` of `table` from `from`, its bounds over `base`, reads, in
/// order, as the texts of its columns: the statement a read runs, and the bounds it sets, in a
/// transaction of `client`.
async fn keys(
    client: &mut Client,
    (table, base): (&Table, Base),
    part: &Part,
    from: &Position,
) -> Vec<Vec<String>> {
    let query = query(table, part, from, &Exclusion::default(), base);
    let tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .expect("a transaction");
    if let Some(bounds) = &query.bounds {
        tx.execute(SET_BOUNDS, &[&bounds.as_str()])
            .await
            .expect("the bounds set");
    }
    let limits = BatchLimits {
        rows: 1 << 20,
        aim: usize::MAX,
        row_bytes: usize::MAX,
    };
    let key = query.key.clone();
    let mut decoder = Decoder::new(query.columns, limits, query.key).hiding(query.hidden);
    let mut batches: Vec<RecordBatch> = Vec::new();
    let mut chunks = pin!(
        tx.copy_out(query.sql.as_str())
            .await
            .unwrap_or_else(|error| panic!("{}: {error:?}", query.sql))
    );
    while let Some(chunk) = chunks.next().await {
        let mut answered = decoder.push(chunk.expect("a chunk")).expect("rows");
        while let Some(batch) = answered {
            batches.push(batch);
            answered = decoder.push(bytes::Bytes::new()).expect("rows");
        }
    }
    batches.extend(decoder.finish().expect("rows"));
    tx.commit().await.expect("the read ends");
    let mut keys = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let texts = key
                .iter()
                .map(|&index| batch.column(index).as_string::<i32>().value(row).to_owned())
                .collect();
            keys.push(texts);
        }
    }
    keys
}

/// Each relation of the round trip, the statements that make it as the superuser, and the
/// columns of the key it is read by: its primary key, or for a view and a materialized view,
/// which have none, a column a test reads it by.
const TYPED: [(&str, &str, &[&str]); 23] = [
    (
        "k_bigint",
        "CREATE TABLE k_bigint (k bigint PRIMARY KEY); INSERT INTO k_bigint VALUES \
         (-9223372036854775808), (-1), (0), (1), (9223372036854775807)",
        &["k"],
    ),
    (
        "k_uuid",
        "CREATE TABLE k_uuid (k uuid PRIMARY KEY); INSERT INTO k_uuid VALUES \
         ('00000000-0000-0000-0000-000000000000'), ('A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'), \
         ('ffffffff-ffff-ffff-ffff-ffffffffffff')",
        &["k"],
    ),
    (
        "k_text",
        "CREATE TABLE k_text (k text COLLATE \"en-x-icu\" PRIMARY KEY); INSERT INTO k_text \
         VALUES ('a'), ('B'), ('b'), ('ä'), ('a\"b'), (E'tab\\there'), ('{x,y}'), (E'\\\\'), \
         (''), ('  spaced  '), ('ß'), ('🙂')",
        &["k"],
    ),
    (
        "k_c",
        "CREATE TABLE k_c (k text COLLATE \"C\" PRIMARY KEY); \
         INSERT INTO k_c VALUES ('a'), ('B'), ('b')",
        &["k"],
    ),
    (
        "k_loose",
        "CREATE COLLATION loose (provider = icu, locale = 'und-u-kn-ks-level2', \
             deterministic = false); \
         CREATE TABLE k_loose (k text COLLATE loose PRIMARY KEY); \
         INSERT INTO k_loose VALUES ('a10'), ('a9'), ('B2')",
        &["k"],
    ),
    (
        "k_tstz",
        "CREATE TABLE k_tstz (k timestamptz PRIMARY KEY); INSERT INTO k_tstz VALUES \
         ('-infinity'), ('infinity'), ('2026-12-08 10:00:00.123456+05:30'), \
         ('0001-01-01 00:00:00 BC'), ('294276-12-31 23:59:59.999999 UTC')",
        &["k"],
    ),
    (
        "k_two",
        "CREATE TABLE k_two (a bigint, b text, PRIMARY KEY (a, b)); INSERT INTO k_two VALUES \
         (1, 'x'), (1, 'y'), (2, 'a'), (2, 'a\"b'), (3, '')",
        &["a", "b"],
    ),
    (
        "k_numeric",
        "CREATE TABLE k_numeric (k numeric PRIMARY KEY); INSERT INTO k_numeric VALUES (1.0), \
         (1.000001), ('NaN'), ('Infinity'), ('-Infinity'), \
         (0.00000000000000000000000000000000000001), (123456789012345678901234567890.123456789)",
        &["k"],
    ),
    (
        "k_date",
        "CREATE TABLE k_date (k date PRIMARY KEY); INSERT INTO k_date VALUES ('-infinity'), \
         ('infinity'), ('4713-01-01 BC'), ('2026-12-08'), ('5874897-12-31')",
        &["k"],
    ),
    (
        "k_domain",
        "CREATE DOMAIN posint AS integer CHECK (VALUE > 0); \
         CREATE TABLE k_domain (k posint PRIMARY KEY); \
         INSERT INTO k_domain VALUES (1), (2), (10)",
        &["k"],
    ),
    (
        "k_strict",
        "CREATE DOMAIN strict_text AS text NOT NULL; \
         CREATE TABLE k_strict (k bigint PRIMARY KEY, note strict_text); \
         INSERT INTO k_strict VALUES (1, 'a'), (2, 'b'), (3, 'c')",
        &["k"],
    ),
    (
        "k_nested",
        "CREATE TYPE holder AS (v strict_text); \
         CREATE TABLE k_nested (k bigint PRIMARY KEY, h holder, l strict_text[]); \
         INSERT INTO k_nested VALUES (1, ROW('a'), '{a}'), (2, NULL, NULL), (3, ROW('c'), '{}')",
        &["k"],
    ),
    (
        "k_float",
        "CREATE TABLE k_float (k double precision PRIMARY KEY); INSERT INTO k_float VALUES \
         (0.1), (-0.0), ('NaN'), ('Infinity'), (1e308), (5e-324)",
        &["k"],
    ),
    (
        "k_bytea",
        "CREATE TABLE k_bytea (k bytea PRIMARY KEY); INSERT INTO k_bytea VALUES ('\\x00ff'), \
         ('\\x'), ('a\"b\\\\c'), ('{1,2}')",
        &["k"],
    ),
    (
        "k_interval",
        "CREATE TABLE k_interval (k interval PRIMARY KEY); INSERT INTO k_interval VALUES \
         ('1 day'), ('25 hours'), ('1 mon -3 days 00:00:01.5'), ('-178000000 years')",
        &["k"],
    ),
    (
        "k_char",
        "CREATE TABLE k_char (k char(5) PRIMARY KEY); \
         INSERT INTO k_char VALUES ('ab'), ('ab  c'), ('\"')",
        &["k"],
    ),
    (
        "k_timestamp",
        "CREATE TABLE k_timestamp (k timestamp PRIMARY KEY); INSERT INTO k_timestamp VALUES \
         ('2026-12-08 10:00:00.5'), ('infinity'), ('-infinity'), ('4713-01-01 00:00:00 BC')",
        &["k"],
    ),
    (
        "k_span",
        "CREATE TABLE k_span (k int4range PRIMARY KEY); INSERT INTO k_span VALUES \
         ('[1,5)'), ('empty'), ('(,3]'), ('[2,)')",
        &["k"],
    ),
    (
        "nurt_bounds",
        "CREATE TABLE nurt_bounds (nurt_row integer, low text, \"from\" text, \"row\" text, \
         texts text, nurt_bounds text, format bigint PRIMARY KEY); \
         INSERT INTO nurt_bounds VALUES (1, 'a', 'b', 'c', 'd', 'e', 5), \
         (2, 'a', 'b', 'c', 'd', 'e', 10), (3, 'a', 'b', 'c', 'd', 'e', 20)",
        &["format"],
    ),
    (
        "k_named",
        "CREATE TABLE k_named (low bigint, \"from\" text, tag posint, \
             PRIMARY KEY (low, \"from\")); \
         INSERT INTO k_named VALUES (1, 'b', 1), (1, 'a', 2), (2, 'a', 3), (10, 'a', 4)",
        &["low", "from"],
    ),
    (
        "k_root",
        "CREATE TABLE k_root (k bigint PRIMARY KEY, v text) PARTITION BY RANGE (k); \
         CREATE TABLE k_low PARTITION OF k_root FOR VALUES FROM (MINVALUE) TO (10); \
         CREATE TABLE k_high PARTITION OF k_root FOR VALUES FROM (10) TO (MAXVALUE); \
         INSERT INTO k_root VALUES (1, 'a'), (5, 'b'), (15, 'c'), (20, 'd')",
        &["k"],
    ),
    (
        "k_view",
        "CREATE VIEW k_view AS SELECT k, k * 2 AS twice FROM k_bigint WHERE k BETWEEN -1 AND 1",
        &["k"],
    ),
    (
        "k_shown",
        "CREATE MATERIALIZED VIEW k_shown AS SELECT k FROM k_uuid",
        &["k"],
    ),
];

/// Each relation keyed by `citext` of the database's default, the statements that make it as the
/// database's owner, and the columns of its key, which [`citext_bounds_round_trip_where_text_orders_by_bytes`]
/// reads in a database whose default collation is `C`.
const FOLDED: [(&str, &str, &[&str]); 3] = [
    (
        "k_citext",
        "CREATE TABLE k_citext (k citext PRIMARY KEY); \
         INSERT INTO k_citext VALUES ('a'), ('B'), ('c'), ('D')",
        &["k"],
    ),
    (
        "k_lead",
        "CREATE TABLE k_lead (a citext, b bigint, PRIMARY KEY (a, b)); \
         INSERT INTO k_lead VALUES ('a', 1), ('B', 1), ('B', 2), ('c', 1)",
        &["a", "b"],
    ),
    (
        "k_mixed",
        "CREATE TABLE k_mixed (a bigint, b citext, PRIMARY KEY (a, b)); \
         INSERT INTO k_mixed VALUES (1, 'a'), (1, 'B'), (1, 'c'), (2, 'a'), (2, 'B')",
        &["a", "b"],
    ),
];

/// The relations keyed by text that orders apart from `text` of the database's default, and the
/// text of each row's leading key value in the key's order: of [`TYPED`], of `C`, which orders by
/// bytes, and of a nondeterministic ICU collation, which orders the numbers in text by their values
/// and is blind to case; and of [`FOLDED`], `citext` in a database whose default is `C`, which
/// lower-cases its strings before it orders them by their bytes, where `text` orders `B` before
/// `a`.
const COLLATED: [(&str, &[&str]); 4] = [
    ("k_c", &["B", "a", "b"]),
    ("k_loose", &["a9", "a10", "B2"]),
    ("k_citext", &["a", "B", "c", "D"]),
    ("k_lead", &["a", "B", "B", "c"]),
];

/// The relations of [`TYPED`] that hold a column of a domain, whose bounds a read populates over a
/// row of their own: every other's it populates over a null.
const DOMAINED: [&str; 3] = ["k_domain", "k_strict", "k_named"];

/// The bases a read may populate the bounds of `table` over: a row of it, which any table takes,
/// and a null of its row type, where no column of it is of a domain, as a read then takes.
fn bases(table: &Table) -> Vec<Base> {
    if table.columns.iter().any(|(column, _)| column.domain) {
        vec![Base::Row]
    } else {
        vec![Base::Null, Base::Row]
    }
}

/// `table` read as if keyed by its columns `key`, a view's among them, each compared by its
/// type's ordering as discovery finds a key's, in `client`.
async fn keyed(client: &mut Client, mut table: Table, key: &[&str]) -> Table {
    table.key = key
        .iter()
        .map(|column| {
            table
                .columns
                .iter()
                .position(|(found, _)| found.name == *column)
                .expect("a key column")
        })
        .collect();
    let asked: Vec<(u32, String)> = table
        .key
        .iter()
        .map(|&index| (table.oid, table.columns[index].0.name.clone()))
        .collect();
    let tx = client.transaction().await.expect("a transaction");
    let orderings = orderings(&tx, &asked).await.expect("the orderings");
    drop(tx);
    table.compared = asked
        .iter()
        .map(|column| orderings[column].clone())
        .collect();
    table
}

/// The bounds a read sets are read back by each key's type exactly, as the statement a read runs
/// reads them: past each key a read reads exactly the rows after it, and between the leading values
/// of any two rows exactly the rows from the first to the second, for keys of one and of several
/// columns, of the types of `pg_catalog` the source orders, of a collation other than the
/// default's, and of a domain, on a table holding a domain that holds no nulls, a partitioned
/// table, a view and a materialized view, each over a row of it, and over a null where no column
/// of it is of a domain; and a range of a table that holds no row reads none, over either base.
///
/// [`every_type_the_source_orders_round_trips_its_bounds`] holds each listed type, and
/// [`citext_bounds_round_trip_where_text_orders_by_bytes`] `citext`.
///
/// A key of a collation other than the database's default is read in the key's collation, which
/// takes a bound blind to case for the key it differs from in case alone.
///
/// A table whose columns hold a domain that holds no nulls only below their top, `k_nested`, in a
/// composite and as an array's element, is populated over a null: its input reads such a column
/// as a null of its type, and never runs the domain's.
///
/// The table `nurt_bounds` bears the statement's own names, over either base, and is keyed by a
/// column named as the read names its columns' texts, `format`, whose values' texts order apart
/// from the values; and `k_named`, keyed by columns named as the bounds the statement populates.
#[tokio::test]
async fn bounds_round_trip_by_every_key_type_on_every_kind_of_relation() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    for (name, made, _) in TYPED {
        database.execute(made).await;
        database
            .execute(&format!("GRANT SELECT ON {name} TO \"{}\"", database.user))
            .await;
    }
    database
        .execute(
            "CREATE TABLE k_empty (k bigint PRIMARY KEY, note strict_text); \
             CREATE TABLE k_void (k bigint PRIMARY KEY, note text)",
        )
        .await;
    database
        .execute(&format!(
            "GRANT SELECT ON k_empty, k_void TO \"{}\"",
            database.user
        ))
        .await;
    let found = tables(&database).await;
    let mut client = session(&database).await;
    for (name, _, key) in TYPED {
        let table = keyed(&mut client, texted(&found, name), key).await;
        let over = bases(&table);
        assert_eq!(over == [Base::Row], DOMAINED.contains(&name), "{name}");
        for base in over {
            round_trip(&mut client, name, (&table, base)).await;
        }
    }
    let ranged = Part::Range(Range {
        low: Some("1".to_owned()),
        high: Some("9".to_owned()),
    });
    let resumed = Position::Key(vec!["3".to_owned()]);
    blind_to_case(&mut client, &texted(&found, "k_loose")).await;
    for name in ["k_empty", "k_void"] {
        let empty = texted(&found, name);
        for base in bases(&empty) {
            let read = keys(&mut client, (&empty, base), &ranged, &resumed).await;
            assert!(read.is_empty(), "{name} over {base:?}: {read:?}");
        }
    }
}

/// The bounds a read sets of a key of `citext` of the database's default round-trip as
/// [`bounds_round_trip_by_every_key_type_on_every_kind_of_relation`] holds them, alone, as the first
/// column of `(citext, bigint)` and as the second of `(bigint, citext)`, over each base, in a
/// database whose default collation is `C`.
///
/// There `citext` lower-cases its strings by the default before it orders them, `a` before `B`,
/// and `text` orders by bytes, `B` before `a`: so a read that compared the key by `text`'s
/// operators, as a bare `>` through the sessions' `search_path`, `pg_catalog` alone, finds them,
/// would read past each key other rows, where under `en_US.utf8` the two orders agree.
#[tokio::test]
async fn citext_bounds_round_trip_where_text_orders_by_bytes() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database_in("LOCALE 'C'").await;
    database
        .execute("CREATE EXTENSION citext SCHEMA public")
        .await;
    let mut client = session(&database).await;
    let made: Vec<&str> = FOLDED.iter().map(|(_, made, _)| *made).collect();
    client
        .batch_execute(&format!(
            "START TRANSACTION READ WRITE; SET LOCAL search_path TO public; {}; COMMIT",
            made.join("; ")
        ))
        .await
        .expect("the tables of the database's role");
    let found = tables(&database).await;
    for (relation, _, key) in FOLDED {
        let table = keyed(&mut client, texted(&found, relation), key).await;
        for base in bases(&table) {
            round_trip(&mut client, relation, (&table, base)).await;
        }
    }
}

/// A sample of each type the source's lists order a key by, by its name in the list: the column
/// type a table is keyed by, beside an `integer`, and three values of it, apart by the type, but
/// for `bool`, which holds two.
///
/// A range's and a multirange's hold an empty one and an open bound, and those of timestamps a
/// text a range quotes.
const SAMPLES: [(&str, &str, &[&str]); 45] = [
    ("bit", "bit(3)", &["B'101'", "B'000'", "B'111'"]),
    ("bool", "boolean", &["true", "false"]),
    ("bytea", "bytea", &["'\\x00'", "'\\x'", "'\\xff00'"]),
    ("char", "\"char\"", &["'a'", "'B'", "'c'"]),
    (
        "cidr",
        "cidr",
        &["'10.0.0.0/8'", "'192.168.0.0/16'", "'::1/128'"],
    ),
    (
        "date",
        "date",
        &["'2026-12-10'", "'infinity'", "'-infinity'"],
    ),
    ("float4", "real", &["0.1", "'-0'", "'NaN'", "'-Infinity'"]),
    ("float8", "double precision", &["0.1", "'NaN'", "1e308"]),
    ("inet", "inet", &["'10.1.2.3'", "'10.1.2.3/8'", "'::1'"]),
    ("int2", "smallint", &["-32768", "0", "32767"]),
    ("int4", "integer", &["-2147483648", "0", "2147483647"]),
    (
        "int8",
        "bigint",
        &["-9223372036854775808", "0", "9223372036854775807"],
    ),
    (
        "interval",
        "interval",
        &["'1 day'", "'25 hours'", "'-1 mon'"],
    ),
    (
        "macaddr",
        "macaddr",
        &[
            "'08:00:2b:01:02:03'",
            "'00:00:00:00:00:00'",
            "'ff:ff:ff:ff:ff:ff'",
        ],
    ),
    (
        "macaddr8",
        "macaddr8",
        &[
            "'08:00:2b:01:02:03:04:05'",
            "'00:00:00:00:00:00:00:00'",
            "'ff:ff:ff:ff:ff:ff:ff:ff'",
        ],
    ),
    ("numeric", "numeric", &["1.0", "'NaN'", "-0.5"]),
    ("oid", "oid", &["0", "1", "4294967295"]),
    ("oid8", "oid8", &["'0'", "'1'", "'18446744073709551615'"]),
    (
        "pg_lsn",
        "pg_lsn",
        &["'0/0'", "'16/B374D848'", "'FFFFFFFF/FFFFFFFF'"],
    ),
    (
        "tid",
        "tid",
        &["'(0,1)'", "'(0,2)'", "'(4294967295,65535)'"],
    ),
    ("time", "time", &["'00:00'", "'12:34:56.789'", "'24:00:00'"]),
    (
        "timestamp",
        "timestamp",
        &["'2026-12-10 10:00'", "'infinity'", "'-infinity'"],
    ),
    (
        "timestamptz",
        "timestamptz",
        &["'2026-12-10 10:00+01'", "'infinity'", "'-infinity'"],
    ),
    (
        "timetz",
        "timetz",
        &["'04:05:06.789+02'", "'04:05:06.789-03'", "'00:00+00'"],
    ),
    ("tsquery", "tsquery", &["'a & b'", "'a | b'", "'!a'"]),
    ("tsvector", "tsvector", &["'a b'", "'a:1 b:2'", "'c'"]),
    (
        "uuid",
        "uuid",
        &[
            "'00000000-0000-0000-0000-000000000000'",
            "'ffffffff-ffff-ffff-ffff-ffffffffffff'",
            "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
        ],
    ),
    ("varbit", "varbit", &["B''", "B'1'", "B'10'"]),
    ("xid8", "xid8", &["'0'", "'1'", "'18446744073709551615'"]),
    ("bpchar", "character(3)", &["'a'", "'b '", "'c'"]),
    ("name", "name", &["'a'", "'B'", "'c'"]),
    ("text", "text", &["'a'", "'B'", "'c'"]),
    ("varchar", "character varying(5)", &["'a'", "'B'", "'c'"]),
    (
        "daterange",
        "daterange",
        &["'[2026-12-10,2026-12-12]'", "'empty'", "'[-infinity,)'"],
    ),
    (
        "int4range",
        "int4range",
        &["'[-2147483648,0)'", "'empty'", "'(0,]'"],
    ),
    (
        "int8range",
        "int8range",
        &[
            "'[-9223372036854775808,0]'",
            "'empty'",
            "'(,9223372036854775806]'",
        ],
    ),
    (
        "numrange",
        "numrange",
        &["'[1.5,2.50]'", "'empty'", "'(-0.5,)'"],
    ),
    (
        "tsrange",
        "tsrange",
        &[
            "'[2026-12-10 10:00,2026-12-10 11:00)'",
            "'empty'",
            "'[-infinity,infinity]'",
        ],
    ),
    (
        "tstzrange",
        "tstzrange",
        &[
            "'[2026-12-10 10:00+01,2026-12-10 11:00+01)'",
            "'empty'",
            "'(,infinity)'",
        ],
    ),
    (
        "datemultirange",
        "datemultirange",
        &[
            "'{}'",
            "'{[2026-12-10,2026-12-11), [2026-12-20,)}'",
            "'{(,2026-01-01)}'",
        ],
    ),
    (
        "int4multirange",
        "int4multirange",
        &["'{}'", "'{[1,3), [5,7)}'", "'{(,0)}'"],
    ),
    (
        "int8multirange",
        "int8multirange",
        &["'{}'", "'{[1,3), [5,7)}'", "'{[-9223372036854775808,0)}'"],
    ),
    (
        "nummultirange",
        "nummultirange",
        &["'{}'", "'{[1.5,2.5], (3,)}'", "'{(,-0.5)}'"],
    ),
    (
        "tsmultirange",
        "tsmultirange",
        &[
            "'{}'",
            "'{[2026-12-10 10:00,2026-12-10 11:00)}'",
            "'{[-infinity,infinity]}'",
        ],
    ),
    (
        "tstzmultirange",
        "tstzmultirange",
        &[
            "'{}'",
            "'{[2026-12-10 10:00+01,2026-12-10 11:00+01)}'",
            "'{(,infinity)}'",
        ],
    ),
];

/// The types the source's lists name that a major before some lacks, each with the first major
/// that has it.
const LACKED: [(&str, u32); 1] = [("oid8", 19)];

/// Each type the source's lists order a key by, by its name in its list: [`ordered::ORDERED`],
/// [`ordered::COLLATED`], [`ordered::RANGES`] and [`ordered::MULTIRANGES`].
fn listed() -> impl Iterator<Item = &'static &'static str> {
    ordered::ORDERED
        .iter()
        .chain(&ordered::COLLATED)
        .chain(&ordered::RANGES)
        .chain(&ordered::MULTIRANGES)
}

/// Every type the source's lists order a key by round-trips its bounds, as
/// [`bounds_round_trip_by_every_key_type_on_every_kind_of_relation`] holds them: the test draws its
/// types from the lists themselves, [`listed`], and fails on a listed type it has no sample of, so
/// each type the source orders by is held to read its bound back as itself.
///
/// Each keys a table `(k, n)`, its rows' `n` apart, over each base it may take. Only a type of
/// [`LACKED`] on a major before its own is passed over; every other sample's column must name its
/// listed type, by the server's `typname`, so that a sample of another type, or of none, fails.
#[tokio::test]
async fn every_type_the_source_orders_round_trips_its_bounds() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let admin = database.admin().await;
    let mut made = Vec::new();
    for name in listed() {
        let (_, column, values) = SAMPLES
            .iter()
            .find(|(sampled, _, _)| sampled == name)
            .unwrap_or_else(|| panic!("no sample of {name}, a type the source orders"));
        let lacked = LACKED
            .iter()
            .any(|(type_name, major)| type_name == name && postgres.major() < *major);
        if lacked {
            continue;
        }
        let resolved: Option<String> = admin
            .query_one(
                "SELECT t.typname::pg_catalog.text FROM pg_catalog.pg_type AS t \
                 WHERE t.oid = pg_catalog.to_regtype($1)",
                &[column],
            )
            .await
            .ok()
            .map(|row| row.get(0));
        assert_eq!(
            resolved.as_deref(),
            Some(*name),
            "the sample of {name}: {column}"
        );
        let rows: Vec<String> = values
            .iter()
            .enumerate()
            .flat_map(|(n, value)| [format!("({value}, {n})"), format!("({value}, {})", n + 10)])
            .collect();
        let table = format!("s_{name}");
        database
            .execute(&format!(
                "CREATE TABLE {table} (k {column}, n integer, PRIMARY KEY (k, n)); \
                 INSERT INTO {table} VALUES {}; \
                 GRANT SELECT ON {table} TO \"{}\"",
                rows.join(", "),
                database.user
            ))
            .await;
        made.push(table);
    }
    let found = tables(&database).await;
    let mut client = session(&database).await;
    for table in &made {
        let keyed = keyed(&mut client, texted(&found, table), &["k", "n"]).await;
        for base in bases(&keyed) {
            round_trip(&mut client, table, (&keyed, base)).await;
        }
    }
}

/// Holds the reads of `loose`, `k_loose`, keyed by text of a collation blind to case, in `client`,
/// to bound it by a key that differs from one of its rows' in case alone as by that row's: from
/// `A9` its range reads `a9` on, and past it a read reads what follows `a9`.
async fn blind_to_case(client: &mut Client, loose: &Table) {
    let texts = |keys: &[&str]| -> Vec<Vec<String>> {
        keys.iter().map(|key| vec![(*key).to_owned()]).collect()
    };
    let from_upper = Part::Range(Range {
        low: Some("A9".to_owned()),
        high: None,
    });
    let past_upper = Position::Key(vec!["A9".to_owned()]);
    for base in bases(loose) {
        let read = keys(client, (loose, base), &from_upper, &Position::Start).await;
        assert_eq!(read, texts(&["a9", "a10", "B2"]), "from A9 over {base:?}");
        let read = keys(client, (loose, base), &Part::Whole, &past_upper).await;
        assert_eq!(read, texts(&["a10", "B2"]), "past A9 over {base:?}");
    }
}

/// Holds the reads of `table`, the relation `name`, its bounds over `base`, in `client` to its
/// rows: past each key, the rows after it, and between the leading values of any two rows, or
/// from the start of the key, the rows from the first to the second.
async fn round_trip(client: &mut Client, name: &str, (table, base): (&Table, Base)) {
    let read = (table, base);
    let all = keys(client, read, &Part::Whole, &Position::Start).await;
    assert!(all.len() >= 3, "{name}: {all:?}");
    if let Some((_, order)) = COLLATED.iter().find(|(collated, _)| *collated == name) {
        let leading: Vec<&str> = all.iter().map(|key| key[0].as_str()).collect();
        assert_eq!(leading, *order, "{name} in its key's collation");
    }
    let first = |index: usize| {
        all.iter()
            .position(|key| key[0] == all[index][0])
            .expect("its own leading value")
    };
    for (index, key) in all.iter().enumerate() {
        let resumed = Position::Key(key.clone());
        let after = keys(client, read, &Part::Whole, &resumed).await;
        assert_eq!(
            after,
            all[index + 1..],
            "{name} over {base:?}: past {key:?}"
        );
        let low = Some(key[0].clone());
        let ends = (index + 1..all.len()).map(|next| (Some(all[next][0].clone()), first(next)));
        for (high, end) in [(None, all.len())].into_iter().chain(ends) {
            let ranged = Part::Range(Range {
                low: low.clone(),
                high: high.clone(),
            });
            let within = keys(client, read, &ranged, &Position::Start).await;
            let from = first(index);
            let expected = if from < end { &all[from..end] } else { &[][..] };
            assert_eq!(
                within, expected,
                "{name} over {base:?}: from {low:?} to {high:?}"
            );
            let open = Part::Range(Range {
                low: None,
                high: high.clone(),
            });
            let below = keys(client, read, &open, &Position::Start).await;
            assert_eq!(below, all[..end], "{name} over {base:?}: to {high:?}");
        }
    }
}

/// The plan of the `SELECT` a read of a range of `table`, `big`, runs from a key in `client`, its
/// bounds over `base`, as `EXPLAIN` gives it, its bounds set.
async fn explained(client: &mut Client, table: &Table, base: Base) -> String {
    let ranged = Part::Range(Range {
        low: Some("1000".to_owned()),
        high: Some("50000".to_owned()),
    });
    let resumed = Position::Key(vec!["2000".to_owned(), "x1".to_owned()]);
    let query = query(table, &ranged, &resumed, &Exclusion::default(), base);
    let select = query
        .sql
        .strip_prefix("COPY (")
        .and_then(|sql| sql.strip_suffix(") TO STDOUT (FORMAT binary)"))
        .expect("a COPY of a SELECT");
    let tx = client.transaction().await.expect("a transaction");
    let bounds = query.bounds.expect("bounds");
    tx.execute(SET_BOUNDS, &[&bounds.as_str()])
        .await
        .expect("the bounds set");
    let rows = tx
        .query(&format!("EXPLAIN {select}"), &[])
        .await
        .expect("a plan");
    let plan: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
    plan.join("\n")
}

/// Holds `plan`, the plan of the `SELECT` a read of a range of `big` runs from a key, to read
/// `big` by its key's index, each bound a condition of the index scan; and returns the plan of the
/// common table expression that populates its bounds, each of its lines.
fn by_the_index(plan: &str) -> Vec<&str> {
    let condition = plan
        .lines()
        .find(|line| line.trim_start().starts_with("Index Cond:"))
        .unwrap_or_else(|| panic!("an index scan:\n{plan}"));
    for part in ["(low >= ", "(low < ", "(ROW(low, \"from\") > ROW("] {
        assert!(condition.contains(part), "{part} in\n{plan}");
    }
    let mut lines = plan.lines();
    let head = lines
        .find(|line| line.trim_start().starts_with("CTE nurt_bounds"))
        .unwrap_or_else(|| panic!("the bounds' expression:\n{plan}"));
    let depth = |line: &str| line.len() - line.trim_start().len();
    lines.take_while(|line| depth(line) > depth(head)).collect()
}

/// The statement a read of a range runs from a key holds its rows to its bounds by the key's
/// index: Postgres takes each bound, read once, as a condition of an index scan, the row
/// comparison past the key among them, in place of filtering every row of the table.
///
/// Its bounds read no row of the table, populated over a null; and over a row of it, they read
/// its first by the key's index, which neither scans the table nor sorts it, though the key's
/// columns bear the names of the bounds.
#[tokio::test]
async fn a_range_is_read_by_the_key_s_index() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute(
            "CREATE TABLE big (low bigint, \"from\" text, pad text, PRIMARY KEY (low, \"from\")); \
             INSERT INTO big SELECT i / 3, 'x' || (i % 3), repeat('p', 50) \
                 FROM generate_series(1, 300000) AS i; \
             ANALYZE big",
        )
        .await;
    database
        .execute(&format!("GRANT SELECT ON big TO \"{}\"", database.user))
        .await;
    let mut client = session(&database).await;
    let found = tables(&database).await;
    let big = texted(&found, "big");
    let plan = explained(&mut client, &big, Base::Null).await;
    let bounds = by_the_index(&plan);
    assert!(
        bounds.iter().all(|line| !line.contains("Scan")),
        "a null base reads no row of the table:\n{plan}"
    );
    let plan = explained(&mut client, &big, Base::Row).await;
    let bounds = by_the_index(&plan);
    assert!(
        bounds
            .iter()
            .any(|line| line.contains("Index Scan using big_pkey on big nurt_row")),
        "the row base by the key's index:\n{plan}"
    );
    assert!(
        bounds
            .iter()
            .all(|line| !line.contains("Seq Scan") && !line.contains("Sort")),
        "the row base, its first by the key's index:\n{plan}"
    );
}

/// The relations the ranking of bounds is held on, each of its key `k`, which the role may read.
const RANKED_TABLES: &str = "\
    CREATE DOMAIN posint AS integer CHECK (VALUE > 0); \
    CREATE TABLE r_text (k text COLLATE \"en-x-icu\" PRIMARY KEY); \
    CREATE TABLE r_domain (k posint PRIMARY KEY); \
    CREATE TABLE r_numeric (k numeric PRIMARY KEY); \
    CREATE TABLE r_tstz (k timestamptz PRIMARY KEY); \
    CREATE TABLE r_bytea (k bytea PRIMARY KEY); \
    CREATE TABLE r_span (k int4range PRIMARY KEY); \
    CREATE TABLE r_char (k char(3) PRIMARY KEY); \
    CREATE COLLATION loose (provider = icu, locale = 'und-u-kn-ks-level2', deterministic = false); \
    CREATE TABLE r_c (k text COLLATE \"C\" PRIMARY KEY); \
    CREATE TABLE r_loose (k text COLLATE loose PRIMARY KEY)";

/// Each relation of [`RANKED_TABLES`], bounds of its key, and the rank of each in the key's
/// order.
const RANKED: [(&str, &[&str], &[i64]); 9] = [
    ("r_text", &["b", "a", "B", "ä", "a"], &[3, 1, 4, 2, 1]),
    ("r_domain", &["10", "9", "100"], &[2, 1, 3]),
    ("r_numeric", &["1.00", "1.0", "-1", "NaN"], &[2, 2, 1, 3]),
    (
        "r_tstz",
        &[
            "2026-12-08 10:00:00+00",
            "infinity",
            "2026-12-08 11:00:00+01",
        ],
        &[1, 2, 1],
    ),
    (
        "r_bytea",
        &["\\x02", "\\x0100", "\\x", "\\x01"],
        &[4, 3, 1, 2],
    ),
    ("r_span", &["[2,)", "empty", "(,3]", "[1,5)"], &[4, 1, 2, 3]),
    ("r_char", &["b  ", "a", "a  "], &[2, 1, 1]),
    ("r_c", &["b", "B", "a"], &[3, 1, 2]),
    ("r_loose", &["a10", "A9", "a9", "b"], &[2, 1, 1, 3]),
];

/// Postgres orders a plan's bounds by their column's type, each bound as one array in text, which
/// its type reads: text by its collation, an ICU one, `C` and a nondeterministic one blind to case
/// among them, a domain, `bytea`, a range and `char` as their types, and bounds equal by the type,
/// as `numeric`'s `1.0` and `1.00`, or by the collation, as `a9` and `A9`, alike.
#[tokio::test]
async fn bounds_are_ranked_in_their_column_s_order() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.execute(RANKED_TABLES).await;
    let names: Vec<&str> = RANKED.iter().map(|(name, _, _)| *name).collect();
    database
        .execute(&format!(
            "GRANT SELECT ON {} TO \"{}\"",
            names.join(", "),
            database.user
        ))
        .await;
    let found = tables(&database).await;
    let mut client = session(&database).await;
    let tx = client.transaction().await.expect("a transaction");
    let mut otherwise = Vec::new();
    for (name, bounds, ranks) in RANKED {
        let table = texted(&found, name);
        let ranked = rank(&tx, &table, bounds, name).await.expect("ranks");
        if ranked != ranks {
            otherwise.push((name, ranked, ranks));
        }
    }
    assert!(otherwise.is_empty(), "ranked, and ranks: {otherwise:?}");
    // A bound its type does not read is the server's refusal of a value.
    let table = texted(&found, "r_domain");
    let error = rank(&tx, &table, &["0"], "r_domain")
        .await
        .expect_err("a bound the domain refuses");
    assert_eq!(error.code(), Some("value_refused"), "{error}");
}

/// A split reads the histogram of the leading column of the key, its bounds in the column's
/// order, and the table's bytes, its partitions' for a partitioned table: none of a table never
/// analysed, and of one too small for two ranges.
///
/// A partitioned table whose leaves alone are analysed, as autovacuum analyses them and never it,
/// is split by its leaves' histograms.
#[tokio::test]
async fn a_split_reads_the_histogram_and_the_size_of_the_table() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute(
            "CREATE TABLE s_small (k bigint PRIMARY KEY) WITH (autovacuum_enabled = false); \
             INSERT INTO s_small SELECT i FROM generate_series(1, 1000) AS i; \
             CREATE TABLE s_large (k bigint PRIMARY KEY, pad text) \
                 WITH (autovacuum_enabled = false); \
             INSERT INTO s_large SELECT i, repeat('x', 200) FROM generate_series(1, 400000) AS i; \
             CREATE TABLE s_root (k bigint PRIMARY KEY, pad text) PARTITION BY RANGE (k); \
             CREATE TABLE s_one PARTITION OF s_root FOR VALUES FROM (MINVALUE) TO (200000) \
                 WITH (autovacuum_enabled = false); \
             CREATE TABLE s_two PARTITION OF s_root FOR VALUES FROM (200000) TO (MAXVALUE) \
                 WITH (autovacuum_enabled = false); \
             INSERT INTO s_root SELECT i, repeat('x', 200) FROM generate_series(1, 400000) AS i",
        )
        .await;
    database
        .execute(&format!(
            "GRANT SELECT ON s_small, s_large, s_root, s_one, s_two TO \"{}\"",
            database.user
        ))
        .await;
    let found = tables(&database).await;
    let mut client = session(&database).await;
    for name in ["s_small", "s_large", "s_root"] {
        let tx = client.transaction().await.expect("a transaction");
        let table = texted(&found, name);
        let ranges = split(&tx, &table, RANGE_BYTES, name)
            .await
            .expect("a split");
        assert!(ranges.is_empty(), "{name} never analysed: {ranges:?}");
    }
    database.execute("ANALYZE s_one, s_two").await;
    let tx = client.transaction().await.expect("a transaction");
    let ranges = split(&tx, &texted(&found, "s_root"), RANGE_BYTES, "s_root")
        .await
        .expect("a split");
    assert!(ranges.len() >= 2, "s_root by its leaves: {ranges:?}");
    in_order("s_root", &ranges);
    drop(tx);
    database.execute("ANALYZE s_small, s_large, s_root").await;
    for (name, least) in [("s_small", 0), ("s_large", 2), ("s_root", 2)] {
        let tx = client.transaction().await.expect("a transaction");
        let table = texted(&found, name);
        let ranges = split(&tx, &table, RANGE_BYTES, name)
            .await
            .expect("a split");
        assert!(ranges.len() >= least, "{name}: {ranges:?}");
        if least == 0 {
            assert!(
                ranges.is_empty(),
                "{name} holds less than two ranges: {ranges:?}"
            );
            continue;
        }
        in_order(name, &ranges);
    }
}

/// Holds `ranges`, the split of the table `name` keyed by a `bigint`, to part its key in the key's
/// order, each meeting the next, from the start of the key to its end.
fn in_order(name: &str, ranges: &[Range]) {
    assert_eq!(ranges[0].low, None, "{name}");
    assert_eq!(ranges.last().and_then(|range| range.high.clone()), None);
    let points: Vec<i64> = ranges[1..]
        .iter()
        .map(|range| {
            range
                .low
                .as_deref()
                .expect("a point")
                .parse()
                .expect("a bigint")
        })
        .collect();
    assert!(
        points.windows(2).all(|pair| pair[0] < pair[1]),
        "{points:?}"
    );
    for pair in ranges.windows(2) {
        assert_eq!(pair[0].high, pair[1].low, "{name}");
    }
}
