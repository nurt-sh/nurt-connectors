//! Certification in process: the engine's destination clauses, run against a database of the
//! testkit's server, with what was published read back through the destination's own
//! read-back; and its source clauses, run against a database of tables to read.

use connectors_testkit::certify::ReadingProbe;
use connectors_testkit::{Database, Postgres};
use nurt_connector::testing::{Outcome, Report, certify_destination, certify_source};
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
        let not_passed: Vec<_> = report
            .results
            .iter()
            .filter(|result| !matches!(result.outcome, Outcome::Passed))
            .map(|result| result.clause.id)
            .collect();
        assert_eq!(not_passed, [] as [&str; 0], "{report}");
        assert_eq!(report.note("D-TABLES"), None, "{report}");
    }
}

/// The tables the source is certified on, each the role's, in catalog order: `accounts`, keyed,
/// the first stream, which holds rows; `events`, keyed and the largest, analysed so that a plan
/// splits it into ranges of its key; `notes`, small and keyless, which no read checkpoints;
/// `orders`, keyed; and `ticks`, keyless and read by its cursor column, `at`, four rows holding
/// each value.
///
/// A plan splits a table by its size, as `pg_table_size` counts it, a range for each 32 MiB of it,
/// and certification holds 64 MiB of all of a clause's reads together: `S-RESUME` reads each
/// partition whole and again from five of its checkpoints, about 3.4 times its bytes, so a table
/// of more than 32 MiB of rows leaves it not observed. `events` is split by sparse pages, as bloat
/// splits a table, rather than by bytes of rows: filled to a tenth of each page, two of its wide
/// rows a page, its 10,000 rows take about 40 MB of pages, and a read of them under 4 MB. Each row
/// stays inline and uncompressed, as it is under the 2 KB or so past which Postgres compresses a
/// row's values or moves them out of line.
const TABLES: &str = "\
    CREATE TABLE accounts (id bigint PRIMARY KEY, name text NOT NULL); \
    INSERT INTO accounts SELECT i, md5(i::text) FROM generate_series(1, 4000) AS i; \
    CREATE TABLE events (id bigint PRIMARY KEY, body text NOT NULL) WITH (fillfactor = 10); \
    INSERT INTO events SELECT i, repeat(md5(i::text), 11) FROM generate_series(1, 10000) AS i; \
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

/// The ids of the clauses of `report` that passed, in order.
fn passed_ids(report: &Report) -> Vec<&'static str> {
    report
        .results
        .iter()
        .filter(|result| result.outcome == Outcome::Passed)
        .map(|result| result.clause.id)
        .collect()
}

/// Asserts that the clauses of `report` with the ids of `inapplicable` do not apply, each for the
/// reason beside it.
pub(super) fn assert_inapplicable(report: &Report, inapplicable: &[(&str, &str)]) {
    for (clause, reason) in inapplicable {
        let outcome = report.outcome(clause);
        let stated =
            matches!(outcome, Some(Outcome::Inapplicable(why)) if why.to_string() == *reason);
        assert!(stated, "{clause} does not apply, as {reason}: {report}");
    }
}

/// Why `S-BARRIER` and `S-ACK` do not apply to the source: each stream checkpoints where its read
/// chooses, and the source keeps no position outside the engine.
pub(super) const SOURCE_INAPPLICABLE: [(&str, &str); 2] = [
    ("S-BARRIER", "no stream checkpoints on demand"),
    ("S-ACK", "the source does not tell where it stands"),
];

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
    let passed = passed_ids(&report);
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
}
