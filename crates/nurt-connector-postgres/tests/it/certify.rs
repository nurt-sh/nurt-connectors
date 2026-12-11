//! Certification in process: the engine's destination clauses, run against a database of the
//! testkit's server, with what was published read back through the destination's own
//! read-back; and its source clauses, run against a database of tables to read.

use connectors_testkit::certify::ReadingProbe;
use connectors_testkit::{Database, Postgres};
use nurt_connector::testing::{Inapplicable, Outcome, Report, certify_destination, certify_source};
use nurt_connector::{
    BoxFuture, ConnectContext, ConnectorError, Result, StreamName, StreamState, TableRef,
    source_factory,
};
use nurt_connector_postgres::{PostgresDestination, PostgresSource};
use serde_json::{Value, json};

use super::config;

/// `name` as one quoted identifier.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Drops `column` of `table` with `ALTER TABLE … DROP COLUMN` as the superuser of `database`, as
/// someone outside the pipeline would.
pub(super) async fn drop_column(database: &Database, table: &TableRef, column: &str) -> Result<()> {
    let statement = format!(
        "ALTER TABLE public.{} DROP COLUMN {}",
        quoted(&table.name),
        quoted(column)
    );
    database
        .admin()
        .await
        .batch_execute(&statement)
        .await
        .map_err(|error| ConnectorError::internal(format!("dropping a column: {error}")))
}

/// A probe of `database` that reads back through the destination's `ReadBack`, and drops a
/// column as its superuser.
async fn probe(database: &Database) -> ReadingProbe<PostgresDestination> {
    let superuser = database.clone();
    let drop = move |table: &TableRef, column: &str| -> BoxFuture<'static, Result<()>> {
        let (database, table, column) = (superuser.clone(), table.clone(), column.to_owned());
        Box::pin(async move { drop_column(&database, &table, &column).await })
    };
    ReadingProbe::connect(config(database), drop)
        .await
        .expect("the destination connects")
}

#[tokio::test]
async fn the_destination_is_certified_in_process() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let probe = probe(&database).await; // `ReadBack`, and `ALTER TABLE .. DROP COLUMN` as admin
    // Certified again, the database it certified before passes alike.
    for _ in 0..2 {
        let report = certify_destination::<PostgresDestination>(config(&database), &probe).await;
        report.assert_passed();
        let not_passed = report.ids(|outcome| *outcome != Outcome::Passed);
        assert_eq!(not_passed, [] as [&str; 0], "{report}");
        assert_eq!(report.noted(), [] as [&str; 0], "{report}");
    }
}

/// The tables the source is certified on, each the role's, in catalog order: `accounts`, keyed,
/// the first stream, which holds rows; `events`, keyed and the largest, analysed so that a plan
/// splits it into ranges of its key; `notes`, small and keyless, which no read checkpoints;
/// `orders`, keyed; and `ticks`, keyless and read by its cursor column, `at`, four rows holding
/// each value.
///
/// A plan splits a table by its size, as `pg_table_size` counts it, a range for each 32 MiB of it.
/// `events` holds 85,000 rows of an 8-byte key and 352 bytes of text, about 20 rows a page: about
/// 33 MiB of pages, which a plan reads in two ranges of about 14.7 MiB of rows each, and about
/// 31 MB, 29.7 MiB, of text rendered. Each row stays inline and uncompressed, as it is under the 2 KB or so
/// past which Postgres compresses a row's values or moves them out of line.
///
/// In process each source clause holds the SDK's default 64 MiB at once: `S-RESUME` two ranges,
/// and `S-PARTITION` the stream's text. Over the wire `K-SOURCE` loads the whole source, 97,020
/// rows, twice and renders both loads, about 63 MB, 60.4 MiB, of text, within a few percent of
/// what the default allows, 100,000 rows and 64 MiB: the wire's targets let each clause hold
/// twice it.
const TABLES: &str = "\
    CREATE TABLE accounts (id bigint PRIMARY KEY, name text NOT NULL); \
    INSERT INTO accounts SELECT i, md5(i::text) FROM generate_series(1, 4000) AS i; \
    CREATE TABLE events (id bigint PRIMARY KEY, body text NOT NULL); \
    INSERT INTO events SELECT i, repeat(md5(i::text), 11) FROM generate_series(1, 85000) AS i; \
    CREATE TABLE notes (said text NOT NULL); \
    INSERT INTO notes SELECT 'note ' || i FROM generate_series(1, 20) AS i; \
    CREATE TABLE orders (id integer PRIMARY KEY, account bigint NOT NULL, \
        total numeric(12, 2) NOT NULL); \
    INSERT INTO orders SELECT i, i % 4000 + 1, i * 1.25 FROM generate_series(1, 4000) AS i; \
    CREATE TABLE ticks (at timestamptz NOT NULL, reading double precision NOT NULL); \
    INSERT INTO ticks SELECT timestamptz '2026-01-01 00:00:00+00' + i / 4 * interval '1 second', \
        i * 0.5 FROM generate_series(0, 3999) AS i; \
    ANALYZE events";

/// The tables the source is certified on, as [`TABLES`] makes them.
const NAMES: [&str; 5] = ["accounts", "events", "notes", "orders", "ticks"];

/// A database of `postgres` holding the tables the source is certified on, each the role's.
pub(super) async fn source_database(postgres: &Postgres) -> Database {
    let database = postgres.database().await;
    database.execute(TABLES).await;
    for table in NAMES {
        let owned = format!("ALTER TABLE {table} OWNER TO {}", quoted(&database.user));
        database.execute(&owned).await;
    }
    database
}

/// The source's configuration for `database`: the connection's, batches of 1,000 rows, so that
/// every partition of a keyed table checkpoints before its end, and `ticks` read by its cursor
/// column.
pub(super) fn source_config(database: &Database) -> Value {
    let mut config = config(database);
    config["batch_rows"] = json!(1000);
    config["tables"] = json!({ "public": { "ticks": { "cursor": "at" } } });
    config
}

/// Asserts that a plan of `events` from empty state, by the source `config` names, reads it in
/// ranges of its key, so that certification reads a table in ranges.
async fn assert_split(database: &Database, config: Value) {
    let source = source_factory::<PostgresSource>()
        .connect(config, ConnectContext::new())
        .await
        .expect("the source connects");
    let events = StreamName::with_namespace("public", "events").expect("a stream name");
    let plan = source
        .plan(&events, &StreamState::default())
        .await
        .expect("events is planned");
    let size: i64 = (database.admin().await)
        .query_one("SELECT pg_catalog.pg_table_size('public.events')", &[])
        .await
        .expect("the table's size")
        .get(0);
    let ids: Vec<String> = plan
        .partitions
        .iter()
        .map(|partition| partition.id().to_string())
        .collect();
    assert!(
        ids.len() >= 2,
        "events, of {size} bytes, is planned as {ids:?}"
    );
}

/// Asserts that the clauses of `report` with the ids of `inapplicable` do not apply, each for the
/// reason beside it.
pub(super) fn assert_inapplicable(report: &Report, inapplicable: &[(&str, Inapplicable)]) {
    for (clause, reason) in inapplicable {
        let stated = Outcome::Inapplicable(reason.clone());
        assert_eq!(report.outcome(clause), Some(&stated), "{clause}: {report}");
    }
}

/// Why `S-BARRIER` and `S-ACK` do not apply to the source: each stream checkpoints where its read
/// chooses, and the source keeps no position outside the engine.
pub(super) const SOURCE_INAPPLICABLE: [(&str, Inapplicable); 2] = [
    ("S-BARRIER", Inapplicable::NoStreamOnDemand),
    ("S-ACK", Inapplicable::NoAcknowledgedPositions),
];

/// Asserts that `S-STOP` of `report` passed with no following read asked to stop, as no stream
/// plans a partition that never ends, as its note says.
pub(super) fn assert_unfollowed(report: &Report) {
    let note = report.note("S-STOP").expect("S-STOP is noted");
    assert!(note.starts_with("unfollowed: "), "{report}");
}

#[tokio::test]
async fn the_source_is_certified_in_process() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = source_database(postgres).await;
    let config = source_config(&database);
    assert_split(&database, config.clone()).await;
    let report = certify_source::<PostgresSource>(config).await;
    report.assert_passed();
    let passed = report.ids(|outcome| *outcome == Outcome::Passed);
    let read = [
        "S-CHECK",
        "S-DISCOVER",
        "S-PLAN",
        "S-RESUME",
        "S-PARTITION",
        "S-STOP",
    ];
    assert_eq!(passed, read, "{report}");
    assert_inapplicable(&report, &SOURCE_INAPPLICABLE);
    assert_eq!(report.noted(), ["S-STOP"], "{report}");
    assert_unfollowed(&report);
}
