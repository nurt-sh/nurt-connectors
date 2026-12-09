//! Reads by a cursor column against a server, the testkit's, which these skip where none can run:
//! the order a read reads each cursor type in, the rows it marks the last of their value, by the
//! type's own equality, and a read past each value, its bound read back by the column's type
//! exactly as the statement a read runs reads it.

use std::pin::pin;

use connectors_testkit::{Database, Postgres};
use futures_util::StreamExt as _;
use nurt_connector::Exclusion;
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::Int64Type;
use nurt_connector::arrow_array::{Array as _, RecordBatch};
use nurt_connector::limits::MAX_CATALOG_STREAMS;
use serde_json::{Value, json};
use tokio_postgres::{Client, IsolationLevel};

use crate::source::catalog::tests::server::config;
use crate::source::catalog::{Table, begin, discover};
use crate::source::cursor::Position;
use crate::source::part::Part;
use crate::source::query::{Base, Query, SET_BOUNDS, query};
use crate::source::ranges::tests::server::{session, texted};
use crate::types::{BatchLimits, Decoder};

/// A row a read by a cursor column read: the text of its `n`, its cursor value's text, and
/// whether it is the last of its value, as the rank of the row after it, or no row, says.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Row {
    n: String,
    value: String,
    last: bool,
}

/// Each relation of `public` in `database` that discovery finds with the cursor columns
/// `tables` names, as it finds them.
async fn cursored(database: &Database, tables: Value) -> Vec<Table> {
    let config = config(
        database,
        json!({"schemas": ["public"], "tables": {"public": tables}}),
    );
    let mut client = session(database).await;
    let tx = begin(&mut client).await.expect("a snapshot");
    discover(&tx, &config, MAX_CATALOG_STREAMS)
        .await
        .expect("discovery")
}

/// Each row a read of `table` by its cursor column from `from`, its bounds over `base`, reads, in
/// order: the statement a read runs, and the bounds it sets and checks, in a transaction of
/// `client`.
async fn rows(client: &mut Client, (table, base): (&Table, Base), from: &Position) -> Vec<Row> {
    let query = query(table, &Part::Cursor, from, &Exclusion::default(), base);
    let by = query.by_cursor.expect("a read by its cursor column");
    let names: Vec<String> = query
        .columns
        .iter()
        .map(|column| column.field.name().clone())
        .collect();
    let n = (query.hidden..names.len())
        .find(|&index| names[index] == "n")
        .expect("a column n");
    let mut read: Vec<(String, String, i64)> = Vec::new();
    for batch in &copied(client, query).await {
        let ranks = batch.column(by.rank).as_primitive::<Int64Type>();
        assert_eq!(ranks.null_count(), 0, "every row ranked");
        for row in 0..batch.num_rows() {
            let n = batch.column(n).as_string::<i32>().value(row).to_owned();
            let value = batch.column(by.text).as_string::<i32>().value(row);
            read.push((n, value.to_owned(), ranks.value(row)));
        }
    }
    // A row is the last of its value where the next row's rank differs, or no row follows.
    let mut rows = Vec::with_capacity(read.len());
    for (place, (n, value, rank)) in read.iter().enumerate() {
        let last = read.get(place + 1).is_none_or(|(_, _, next)| next != rank);
        rows.push(Row {
            n: n.clone(),
            value: value.clone(),
            last,
        });
    }
    rows
}

/// The batches `query` reads, in a transaction of `client` that sets its bounds and runs its check
/// first, as a read does.
async fn copied(client: &mut Client, query: Query) -> Vec<RecordBatch> {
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
    if let Some(check) = &query.check {
        tx.batch_execute(check)
            .await
            .unwrap_or_else(|error| panic!("{check}: {error:?}"));
    }
    let limits = BatchLimits {
        rows: 1 << 20,
        aim: usize::MAX,
        row_bytes: usize::MAX,
    };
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
    batches
}

/// The superuser's statements that make the relations of [`CURSORED`], each of a column `n` that
/// names its rows, which the role may read.
const MADE: &str = "\
    CREATE EXTENSION IF NOT EXISTS citext; \
    CREATE COLLATION loose (provider = icu, locale = 'und-u-kn-ks-level2', deterministic = false); \
    CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy'); \
    CREATE DOMAIN posint AS integer CHECK (VALUE > 0); \
    CREATE DOMAIN tag AS text CHECK (VALUE <> ''); \
    CREATE DOMAIN strict_text AS text NOT NULL; \
    CREATE DOMAIN folded AS citext; \
    CREATE TABLE c_numeric (n bigint PRIMARY KEY, c numeric NOT NULL); \
    INSERT INTO c_numeric VALUES (1, 1.0), (2, 1.00), (3, 2), (4, 1.000), (5, 'NaN'), (6, 0.5); \
    CREATE TABLE c_citext (n bigint PRIMARY KEY, c citext NOT NULL); \
    INSERT INTO c_citext VALUES (1, 'A'), (2, 'a'), (3, 'b'), (4, 'B'), (5, 'c'); \
    CREATE TABLE c_loose (n bigint PRIMARY KEY, c text COLLATE loose NOT NULL); \
    INSERT INTO c_loose VALUES (1, 'a9'), (2, 'A9'), (3, 'a10'), (4, 'B2'), (5, 'b2'); \
    CREATE TABLE c_tstz (n bigint PRIMARY KEY, c timestamptz NOT NULL); \
    INSERT INTO c_tstz VALUES (1, '2026-12-08 10:00:00+00'), (2, '2026-12-08 11:00:00+01'), \
        (3, 'infinity'), (4, '-infinity'), (5, '2026-12-08 10:00:00.000001+00'); \
    CREATE TABLE c_date (n bigint PRIMARY KEY, c date NOT NULL); \
    INSERT INTO c_date VALUES (1, '2026-12-08'), (2, 'infinity'), (3, '2026-12-08'), \
        (4, '-infinity'), (5, '4713-01-01 BC'); \
    CREATE TABLE c_enum (n bigint PRIMARY KEY, c mood NOT NULL); \
    INSERT INTO c_enum VALUES (1, 'happy'), (2, 'sad'), (3, 'ok'), (4, 'sad'); \
    CREATE TABLE c_domain (n bigint PRIMARY KEY, c posint NOT NULL); \
    INSERT INTO c_domain VALUES (1, 10), (2, 9), (3, 10), (4, 100); \
    CREATE TABLE c_folded (n bigint PRIMARY KEY, c folded NOT NULL); \
    INSERT INTO c_folded VALUES (1, 'b'), (2, 'A'), (3, 'a'); \
    CREATE TABLE c_strict (n bigint PRIMARY KEY, c bigint NOT NULL, note strict_text); \
    INSERT INTO c_strict VALUES (1, 2, 'x'), (2, 1, 'y'), (3, 2, 'z'); \
    CREATE TABLE c_keyless (n text NOT NULL, c bigint NOT NULL, label tag); \
    INSERT INTO c_keyless VALUES ('1', 3, 'a'), ('2', 1, NULL), ('3', 3, 'c'), ('4', 2, 'd'); \
    CREATE TABLE nurt_bounds (nurt_row integer, low text, \"from\" text, \"row\" text, \
        texts text, nurt_bounds text, nurt_last text, lead text, format bigint NOT NULL, \
        n bigint PRIMARY KEY); \
    INSERT INTO nurt_bounds VALUES (1, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 10, 1), \
        (2, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 5, 2), (3, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 10, 3), \
        (4, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 20, 4); \
    CREATE TABLE c_empty (n bigint PRIMARY KEY, c bigint NOT NULL, note strict_text)";

/// Each relation the round trip reads by a cursor column, its cursor, whether the read may take a
/// null as its bounds' base, and the `n` of its rows in the read's order, in runs of equal values
/// by the type's own equality: rows of one run in the key's order, or in any order where the
/// table has no key.
const CURSORED: [(&str, &str, bool, &[&[&str]]); 11] = [
    (
        "c_numeric",
        "c",
        true,
        &[&["6"], &["1", "2", "4"], &["3"], &["5"]],
    ),
    ("c_citext", "c", true, &[&["1", "2"], &["3", "4"], &["5"]]),
    ("c_loose", "c", true, &[&["1", "2"], &["3"], &["4", "5"]]),
    ("c_tstz", "c", true, &[&["4"], &["1", "2"], &["5"], &["3"]]),
    ("c_date", "c", true, &[&["4"], &["5"], &["1", "3"], &["2"]]),
    ("c_enum", "c", true, &[&["2", "4"], &["3"], &["1"]]),
    ("c_domain", "c", false, &[&["2"], &["1", "3"], &["4"]]),
    ("c_folded", "c", false, &[&["2", "3"], &["1"]]),
    ("c_strict", "c", false, &[&["2"], &["1", "3"]]),
    ("c_keyless", "c", true, &[&["2"], &["4"], &["1", "3"]]),
    (
        "nurt_bounds",
        "format",
        true,
        &[&["2"], &["1", "3"], &["4"]],
    ),
];

/// The schema of the operators that compare the values of each cursor of [`CURSORED`] whose type
/// is not ordered by `pg_catalog`'s: `citext`'s, and a domain over it.
const EXTENDED: [&str; 2] = ["c_citext", "c_folded"];

/// A read by a cursor column reads its rows in the column's order, by its type, and then the
/// key's, and marks the last row of each value, by the type's own equality.
///
/// `numeric`'s `1.0` and `1.00`, `citext`'s `A` and `a`, a nondeterministic collation's `a9` and
/// `A9`, one instant in two zones, and equal dates, labels and domains' values, are each one value.
/// A read past any row's value reads exactly the rows after its value's last row, never one of its
/// own value, over a row of the table, and over a null where no column refuses one; and the check
/// it runs first reads the value as its type does.
///
/// A cursor of an extension's type is compared by its operators, of its schema, and so is a
/// domain over it; a table with no key is read by its cursor alone, its bounds over its first row
/// by its cursor; the table `nurt_bounds` bears the statement's own names, and its cursor,
/// `format`, a function's, whose values' texts order apart from the values; and a table that holds
/// no row reads none past a value.
#[tokio::test]
async fn a_read_by_a_cursor_marks_each_value_s_last_row_and_resumes_past_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.execute(MADE).await;
    let mut settings = serde_json::Map::new();
    for (name, cursor, _, _) in CURSORED {
        database
            .execute(&format!("GRANT SELECT ON {name} TO \"{}\"", database.user))
            .await;
        settings.insert(name.to_owned(), json!({ "cursor": cursor }));
    }
    database
        .execute(&format!("GRANT SELECT ON c_empty TO \"{}\"", database.user))
        .await;
    settings.insert("c_empty".to_owned(), json!({"cursor": "c"}));
    let found = cursored(&database, Value::Object(settings)).await;
    let mut client = session(&database).await;
    for (name, _, null, runs) in CURSORED {
        let table = texted(&found, name);
        let schema = &table
            .cursor
            .as_ref()
            .expect("a cursor")
            .ordering
            .greater
            .schema;
        let ordered_by = if EXTENDED.contains(&name) {
            "public"
        } else {
            "pg_catalog"
        };
        assert_eq!(schema, ordered_by, "{name}");
        let bases = if null {
            vec![Base::Null, Base::Row]
        } else {
            vec![Base::Row]
        };
        for base in bases {
            round_trip(&mut client, name, (&table, base), runs).await;
        }
    }
    let empty = texted(&found, "c_empty");
    let past = Position::Value("1".to_owned());
    assert!(
        rows(&mut client, (&empty, Base::Row), &past)
            .await
            .is_empty()
    );
}

/// Holds the reads of `table`, the relation `name`, by its cursor column, its bounds over `base`,
/// in `client` to `runs`: its rows in their order, each run's last row marked, and past each
/// row's value, the rows of the runs after its own.
async fn round_trip(
    client: &mut Client,
    name: &str,
    (table, base): (&Table, Base),
    runs: &[&[&str]],
) {
    let read = (table, base);
    let all = rows(client, read, &Position::Start).await;
    let keyed = !table.key.is_empty();
    let mut at = 0;
    for run in runs {
        let rows = &all[at..at + run.len()];
        let mut ns: Vec<&str> = rows.iter().map(|row| row.n.as_str()).collect();
        let mut expected = run.to_vec();
        if !keyed {
            ns.sort_unstable();
            expected.sort_unstable();
        }
        assert_eq!(ns, expected, "{name} over {base:?}: {all:?}");
        let marked: Vec<bool> = rows.iter().map(|row| row.last).collect();
        let mut last = vec![false; run.len()];
        last[run.len() - 1] = true;
        assert_eq!(marked, last, "{name} over {base:?}: {all:?}");
        at += run.len();
    }
    assert_eq!(at, all.len(), "{name} over {base:?}: {all:?}");
    let mut end = 0;
    for run in runs {
        end += run.len();
        for row in &all[end - run.len()..end] {
            let past = Position::Value(row.value.clone());
            let after = rows(client, read, &past).await;
            let rest: Vec<&str> = after.iter().map(|row| row.n.as_str()).collect();
            let mut expected: Vec<&str> = all[end..].iter().map(|row| row.n.as_str()).collect();
            let mut read_out = rest.clone();
            if !keyed {
                read_out.sort_unstable();
                expected.sort_unstable();
            }
            assert_eq!(
                read_out, expected,
                "{name} over {base:?}: past {:?}",
                row.value
            );
            let lasts: Vec<bool> = after.iter().map(|row| row.last).collect();
            let all_lasts: Vec<bool> = all[end..].iter().map(|row| row.last).collect();
            assert_eq!(
                lasts, all_lasts,
                "{name} over {base:?}: past {:?}",
                row.value
            );
        }
    }
}

/// The plan of the `SELECT` a read of `table` by its cursor column from its start runs, as
/// `EXPLAIN` gives it, in `client`.
async fn planned(client: &mut Client, table: &Table) -> String {
    let query = query(
        table,
        &Part::Cursor,
        &Position::Start,
        &Exclusion::default(),
        Base::Null,
    );
    let select = query
        .sql
        .strip_prefix("COPY (")
        .and_then(|sql| sql.strip_suffix(") TO STDOUT (FORMAT binary)"))
        .expect("a COPY of a SELECT");
    let rows = client
        .query(&format!("EXPLAIN {select}"), &[])
        .await
        .expect("a plan");
    let plan: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
    plan.join("\n")
}

/// A read by a cursor column of a keyed table sorts its rows once, in the subquery it ranks them
/// over, and never again above the rank.
///
/// The subquery sorts by the cursor column and then the key, an order that serves the rank's
/// window, and with an index on the two it may sort none. A window by the cursor column beside an
/// `ORDER BY` of the cursor and the key sorted each run of equal values again above the window,
/// an incremental sort, probed on 15 and 19.
#[tokio::test]
async fn a_read_by_a_cursor_sorts_its_rows_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute(&format!(
            "CREATE TABLE runs (n bigint PRIMARY KEY, c bigint NOT NULL, pad text); \
             INSERT INTO runs SELECT i, i / 10, repeat('p', 50) FROM generate_series(1, 50000) \
                 AS i; \
             ANALYZE runs; \
             GRANT SELECT ON runs TO \"{}\"",
            database.user
        ))
        .await;
    let found = cursored(&database, json!({"runs": {"cursor": "c"}})).await;
    let runs = texted(&found, "runs");
    let mut client = session(&database).await;
    for index in [false, true] {
        if index {
            database
                .execute("CREATE INDEX ON runs (c, n); ANALYZE runs")
                .await;
        }
        let plan = planned(&mut client, &runs).await;
        assert!(!plan.contains("Incremental Sort"), "index {index}: {plan}");
        assert!(
            plan.matches("Sort Key").count() <= 1,
            "index {index}: {plan}"
        );
        assert!(plan.contains("WindowAgg"), "index {index}: {plan}");
    }
}
