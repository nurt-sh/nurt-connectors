//! Reads of the source that converge through faults: the backend of a read ended by
//! `pg_terminate_backend`, the shipped binary that serves the source killed, and the source's
//! server restarted, each while a read's `COPY` is held mid-table, after a commit of rows the
//! run read landed; then the engine's next attempt, or the next run, resumes from what landed.
//!
//! These are `faults::reads::`, not `source::faults::`: the package's `faults` CI metadata and
//! the `mutants` profile of `.config/nextest.toml` select the fault tests by `^faults::`, which is
//! anchored, so a fault of the source's under `source::` would run with each mutant's tests and
//! not in the fault jobs that repeat them.
//!
//! Each run reads `shop.items`, [`ROWS`] rows that take 46 MiB, which a plan reads in two ranges
//! by the bytes of its rows, through a [`Proxy`], in batches of 1,000 rows, and appends them, a
//! commit due every 100 ms, to a table of another database, which no fault reaches: a row read
//! twice is a row landed twice. A fault is aimed at what every run does, a read's `COPY`: the
//! proxy stalls until the server waits to send a `COPY`'s rows, held behind it, once the landed
//! table holds rows, and the fault falls there. A run that ends first fails the test.
//!
//! Each test holds the landed table to the source's exactly: every row once, none missing, none
//! twice.

use std::time::Duration;

use connectors_testkit::{Database, Postgres, Proxy};
use nurt::{
    Commit, Connector, ErrorKind, Host, Kills, Pipeline, PipelineBuilder, Retry, RunStatus, Side,
    Stream, WriteMode,
};
use nurt_connector::wire::TRANSPORT;
use nurt_connector::{ConnectContext, StreamName, StreamState, source_factory};
use nurt_connector_postgres::{PostgresDestination, PostgresSource};
use nurt_host::CONNECTOR_LOST;
use serde_json::{Value, json};
use tokio_postgres::Client;

use super::{Ending, Spawned, committed_in, failures, faulted, kill_every_spawned, spawning};
use crate::loads::{destination, run, succeeded};
use crate::placements::found;
use crate::{config, plain};

/// The id the source and the destination answer to.
const ID: &str = "sh.nurt.postgres";

/// How many rows the source's table holds.
const ROWS: u64 = 200_000;

/// The name the server shows for the source's connections.
const APPLICATION: &str = "nurt-postgres-source";

/// The code of an error of a connection that was lost.
const CONNECTION_LOST: &str = "connection_lost";

/// What makes `shop.items`: [`ROWS`] rows of 192 bytes of text each, which does not compress,
/// analysed so a plan splits it: 46 MiB of pages, as `pg_table_size` counts them, and 38 MB of
/// `COPY` in its bodies alone, far more than the sockets between the server and the source hold.
const ITEMS: &str = "\
    CREATE TABLE shop.items (id bigint PRIMARY KEY, body text NOT NULL); \
    INSERT INTO shop.items SELECT i, repeat(md5(i::text), 6) \
        FROM generate_series(1, 200000) AS i; \
    ANALYZE shop.items";

/// The table the destination appends the rows of `shop.items` to, named as the stream is.
const LANDED: &str = "public.\"shop.items\"";

/// Makes `shop.items` in `database`, the role's, and asserts that a plan of it from empty state
/// reads it in two ranges at least.
async fn items(database: &Database) {
    database.schema("shop").await;
    database.execute(ITEMS).await;
    let owned = format!("ALTER TABLE shop.items OWNER TO \"{}\"", database.user);
    database.execute(&owned).await;
    let mut settings = config(database);
    settings["schemas"] = json!(["shop"]);
    let source = source_factory::<PostgresSource>()
        .connect(settings, ConnectContext::new())
        .await
        .expect("the source connects");
    let items = StreamName::with_namespace("shop", "items").expect("a stream name");
    let plan = source.plan(&items, &StreamState::default()).await;
    let ranges = plan.expect("items is planned").partitions.len();
    assert!(ranges >= 2, "items is planned as {ranges} partitions");
}

/// The source's configuration as it reaches `database` in the clear, as a proxy does: it reads
/// `shop` with two readers, in batches of 1,000 rows.
fn settings(database: &Database) -> Value {
    let mut config = plain(database);
    config["schemas"] = json!(["shop"]);
    config["readers"] = json!(2);
    config["batch_rows"] = json!(1000);
    config
}

/// The source, reaching `database` as [`settings`] say.
fn source(database: &Database) -> Side {
    Side::new(Connector::new(ID)).config(settings(database))
}

/// A host running the source and the destination in its own process.
fn host() -> Host {
    Host::new()
        .source::<PostgresSource>()
        .destination::<PostgresDestination>()
}

/// A run of `source`'s `shop.items` appended to `landing`, a commit due every 100 ms; a failed
/// attempt tried again within a quarter of a second.
fn appending(source: Side, landing: &Database) -> PipelineBuilder {
    let retry = Retry::new()
        .initial(Duration::from_millis(50))
        .max_delay(Duration::from_millis(250));
    Pipeline::builder("read", source, destination(landing))
        .stream(Stream::new("shop.items").write(WriteMode::Append))
        .commit(Commit::new().every(Duration::from_millis(100)))
        .retry(retry)
}

/// A failure of the source that a new attempt may mend, coded `code`.
fn lost(code: &str) -> (ErrorKind, bool, Option<String>) {
    (ErrorKind::Source, true, Some(code.to_owned()))
}

/// The backend of the source's connection to the database `admin` is connected to that is in a
/// read's `COPY` and waits to send its rows, where one is.
async fn copying(admin: &Client) -> Option<i32> {
    let row = admin
        .query_opt(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND application_name = $1 AND state = 'active' \
             AND query LIKE 'COPY %' AND wait_event = 'ClientWrite' LIMIT 1",
            &[&APPLICATION],
        )
        .await
        .expect("the server's activity reads");
    row.map(|row| row.get(0))
}

/// Whether the landed table, of the database `admin` is connected to, holds a row: whether a
/// commit of rows the run read landed.
async fn landed_any(admin: &Client) -> bool {
    let sql = format!("SELECT EXISTS (SELECT 1 FROM {LANDED})");
    let row = admin.query_one(&sql, &[]).await;
    row.expect("the landed table reads").get(0)
}

/// Holds every byte through `proxy` back, and returns, still holding them, once a read's `COPY`
/// of `source` waits to send its rows, held behind the proxy, and `landing`'s table holds rows a
/// commit landed: the backend of the read.
///
/// It stalls, lets what the servers show settle, and looks, until it finds both.
async fn held_mid_read(
    proxy: &Proxy,
    (source, landing): (&Database, &Database),
    ending: &Ending,
) -> i32 {
    let (source, landing) = (source.admin().await, landing.admin().await);
    loop {
        ending.before("a read's COPY was held mid-table once a commit of its rows landed");
        proxy.stall(true);
        tokio::time::sleep(Duration::from_millis(10)).await;
        if let Some(backend) = copying(&source).await
            && landed_any(&landing).await
        {
            return backend;
        }
        proxy.stall(false);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Asserts that the table `landing` holds, appended, holds each row of `source`'s `shop.items`
/// once, as the table holds it: none twice, none missing, none other.
async fn every_row_once(source: &Database, landing: &Database) {
    let read = |database: &Database, table: &str| {
        let sql = format!("SELECT id, md5(body) FROM {table} ORDER BY id, 2");
        let database = database.clone();
        async move {
            let rows = database.admin().await.query(&sql, &[]).await;
            let rows = rows.unwrap_or_else(|error| panic!("{sql}: {}", database.said(&error)));
            rows.iter()
                .map(|row| (row.get(0), row.get(1)))
                .collect::<Vec<(i64, String)>>()
        }
    };
    let held = read(landing, LANDED).await;
    let table = read(source, "shop.items").await;
    let twice: Vec<i64> = held
        .windows(2)
        .filter(|pair| pair[0].0 == pair[1].0)
        .map(|pair| pair[0].0)
        .take(5)
        .collect();
    assert_eq!(
        twice,
        [] as [i64; 0],
        "keys landed twice, the first of them"
    );
    assert_eq!(
        held.len(),
        table.len(),
        "the rows landed, against the table's"
    );
    let differing = held.iter().zip(&table).find(|(held, row)| held != row);
    assert_eq!(
        differing, None,
        "the first row landed that differs from the table"
    );
}

/// Ends, by `pg_terminate_backend`, the backend of a read of `source` held mid-table through
/// `proxy` once rows landed in `landing`, then lets the proxy go on: whether it ended.
async fn terminated_mid_read(
    proxy: &Proxy,
    databases: (&Database, &Database),
    ending: Ending,
) -> bool {
    let backend = held_mid_read(proxy, databases, &ending).await;
    let admin = databases.0.admin().await;
    let ended = admin
        .query_one("SELECT pg_terminate_backend($1, 5000)", &[&backend])
        .await;
    proxy.stall(false);
    ended.expect("the backend is told to end").get(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_ended_by_pg_terminate_backend_resumes_to_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, postgres.database().await);
    items(&database).await;
    let proxy = Proxy::before(&database).await;
    let fault = |ending| terminated_mid_read(&proxy, (&database, &landing), ending);
    let read = appending(source(&proxy.database()), &landing);
    let injected = Box::pin(faulted(&host(), read, fault)).await;
    assert!(injected.fault, "the read's backend did not end");
    // The attempt the fault ended landed some rows, and a later one the rest.
    let first: u64 = committed_in(&injected.told, 1).iter().sum();
    assert!(
        0 < first && first < ROWS,
        "the first attempt landed {first} rows"
    );
    let outcome = succeeded(injected.outcome);
    let failed = failures(&outcome);
    assert!(failed.contains(&lost(CONNECTION_LOST)), "{failed:?}");
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    every_row_once(&database, &landing).await;
}

/// Kills the source the run's host spawned while a read of `source` is held mid-table through
/// `proxy` once rows landed in `landing`, then lets the proxy go on once it is seen to end: how
/// many connectors it killed.
async fn killed_mid_read(
    proxy: &Proxy,
    databases: (&Database, &Database),
    (kills, spawned): (&Kills, &Spawned),
    ending: Ending,
) -> usize {
    held_mid_read(proxy, databases, &ending).await;
    let killed = kill_every_spawned(kills, spawned).await;
    proxy.stall(false);
    killed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_spawned_source_killed_mid_read_resumes_to_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, postgres.database().await);
    items(&database).await;
    let proxy = Proxy::before(&database).await;
    let found = found();
    let (kills, spawned) = (Kills::new(), Spawned::default());
    let in_process = Host::new().destination::<PostgresDestination>();
    let spawned_source = source(&proxy.database());
    let (killing, side) = spawning(in_process, spawned_source, (found.path(), &kills, &spawned));
    // One attempt: the kill ends the run, and the next run is the next attempt.
    let once = appending(side, &landing).retry(Retry::new().max_attempts(1));
    let fault = |ending| killed_mid_read(&proxy, (&database, &landing), (&kills, &spawned), ending);
    let killed = Box::pin(faulted(&killing, once, fault)).await;
    // A single connector spawned, the source, killed; and the run failed as a lost connector fails
    // it, by the code of whichever end noticed first.
    assert_eq!(killed.fault, 1, "the connectors spawned and killed");
    assert!(
        kills.landed() >= 1,
        "the host saw no connection the kill was to end"
    );
    let outcome = killed.outcome;
    assert_eq!(outcome.status(), RunStatus::Failed, "{:?}", outcome.error);
    let failed = failures(&outcome);
    let expected = [[lost(TRANSPORT)], [lost(CONNECTOR_LOST)]];
    assert!(
        expected.iter().any(|lost| failed == *lost),
        "{failed:?}, not one of {expected:?}"
    );
    let landed = outcome.report.rows;
    assert!(landed > 0, "no commit landed before the kill");
    let next = succeeded(run(&host(), appending(source(&proxy.database()), &landing)).await);
    assert_eq!(landed + next.report.rows, ROWS, "each row is counted once");
    every_row_once(&database, &landing).await;
}

/// Restarts `postgres`, the source's server, while a read of `source` is held mid-table through
/// `proxy` once rows landed in `landing`, then lets the proxy go on.
async fn restarted_mid_read(
    postgres: &Postgres,
    proxy: &Proxy,
    databases: (&Database, &Database),
    ending: Ending,
) {
    held_mid_read(proxy, databases, &ending).await;
    postgres.restart().await;
    proxy.stall(false);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_restarted_mid_read_resumes() {
    let Some(shared) = Postgres::shared().await else {
        return;
    };
    let Some(postgres) = Postgres::dedicated().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, shared.database().await);
    items(&database).await;
    let proxy = Proxy::before(&database).await;
    let host = host();
    // One attempt a run: the restart ends the run whatever the engine's backoff would draw
    // against how long the server takes to come back, and the next run is the next attempt.
    let once =
        || appending(source(&proxy.database()), &landing).retry(Retry::new().max_attempts(1));
    let fault = |ending| restarted_mid_read(&postgres, &proxy, (&database, &landing), ending);
    let cut_short = Box::pin(faulted(&host, once(), fault)).await.outcome;
    assert_eq!(
        cut_short.status(),
        RunStatus::Failed,
        "{:?}",
        cut_short.error
    );
    assert_eq!(failures(&cut_short), [lost(CONNECTION_LOST)]);
    let landed = cut_short.report.rows;
    assert!(landed > 0, "no commit landed before the restart");
    let next = succeeded(run(&host, once()).await);
    assert_eq!(landed + next.report.rows, ROWS, "each row is counted once");
    every_row_once(&database, &landing).await;
    postgres.remove().await;
}
