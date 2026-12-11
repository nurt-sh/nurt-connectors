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
//! Each run reads `shop.items`, [`ROWS`] rows that take 46 MiB, as [`filled`] makes them, which a
//! plan reads in two ranges by the bytes of its rows, through a [`Proxy`], in batches of 1,000
//! rows, and appends them, a commit due every 100 ms, to a table of another database, which no
//! fault reaches: a row read twice is a row landed twice.
//!
//! A fault is aimed at what every run reaches, however fast it reads: a read's `COPY` held
//! mid-table behind the stalled proxy, once a commit of rows read before the hold has landed. The
//! proxy holds every byte of the source's, so no read can end while it holds them, and the
//! commits, which reach the destination's own server, go on landing what was read before the
//! hold. Where none lands within [`COMMIT_WAIT`], as where the hold caught a read before its first
//! checkpoint, the proxy lets the read on for a few milliseconds and holds it again further on;
//! a read of 38 MB of `COPY` and more that ended within those milliseconds would read faster than
//! any machine these tests run on. A run that ends anyway fails the test.
//!
//! Each test holds the landed table to the source's exactly: every row once, none missing, none
//! twice.

use std::time::{Duration, Instant};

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

use super::{
    CONNECTION_LOST, Ending, Spawned, committed_in, failures, faulted, kill_every_spawned, spawning,
};
use crate::loads::{destination, run, succeeded};
use crate::placements::found;
use crate::{FILLED_ROWS, ID, config, filled, plain};

/// How many rows the source's table holds.
const ROWS: u64 = FILLED_ROWS;

/// The name the server shows for the source's connections.
const APPLICATION: &str = "nurt-postgres-source";

/// The table the destination appends the rows of `shop.items` to: its namespace and name joined
/// by `__`.
const LANDED: &str = "public.shop__items";

/// How long a read held mid-table waits for a commit of the rows it read before the hold, before
/// the proxy lets it on and holds it again further on: many times the commit interval, so a
/// commit of what was read lands within it on a busy machine.
const COMMIT_WAIT: Duration = Duration::from_secs(10);

/// How long the proxy lets a read held mid-table on, where no commit landed while it held it.
const LET_ON: Duration = Duration::from_millis(5);

/// Makes `shop.items` in `database`, the role's, and asserts that a plan of it from empty state
/// reads it in two ranges at least.
async fn items(database: &Database) {
    database.schema("shop").await;
    database.execute(&filled("shop.items")).await;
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

/// The backend of the source's connection to `database`, which `admin` is connected to, that is
/// in a read's `COPY` and waits to send its rows, held: where one is.
async fn reading_held(admin: &Client, database: &Database) -> Option<i32> {
    let row = admin
        .query_opt(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND application_name = $1 AND state = 'active' \
             AND query LIKE 'COPY %' AND wait_event = 'ClientWrite' LIMIT 1",
            &[&APPLICATION],
        )
        .await
        .unwrap_or_else(|error| panic!("the server's activity: {}", database.said(&error)));
    row.map(|row| row.get(0))
}

/// Whether the landed table of `landing`, which `admin` is connected to, holds a row: whether a
/// commit of rows the run read landed.
async fn landed_any(admin: &Client, landing: &Database) -> bool {
    let sql = format!("SELECT EXISTS (SELECT 1 FROM {LANDED})");
    let row = admin.query_one(&sql, &[]).await;
    let row = row.unwrap_or_else(|error| panic!("{sql}: {}", landing.said(&error)));
    row.get(0)
}

/// Whether the landed table of `landing` holds a row within `wait`, looked at every 20 ms.
async fn landed_within(admin: &Client, landing: &Database, wait: Duration) -> bool {
    let until = Instant::now() + wait;
    loop {
        if landed_any(admin, landing).await {
            return true;
        }
        if Instant::now() >= until {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Holds every byte through `proxy` back, and returns, still holding them, once a read's `COPY`
/// of `source` is held mid-table behind the proxy and `landing`'s table holds rows a commit
/// landed: the backend of the read.
///
/// It holds the bytes, lets what the server shows settle, and looks for a held read; holding one,
/// it waits up to [`COMMIT_WAIT`] for a commit to land, and lets the read on for [`LET_ON`] where
/// none does, or where it holds none, and looks again.
async fn held_mid_read(
    proxy: &Proxy,
    (source, landing): (&Database, &Database),
    ending: &Ending,
) -> i32 {
    let (source_admin, landing_admin) = (source.admin().await, landing.admin().await);
    loop {
        ending.before("a read's COPY was held mid-table once a commit of its rows landed");
        proxy.stall(true);
        tokio::time::sleep(Duration::from_millis(10)).await;
        if let Some(backend) = reading_held(&source_admin, source).await
            && landed_within(&landing_admin, landing, COMMIT_WAIT).await
        {
            return backend;
        }
        proxy.stall(false);
        tokio::time::sleep(LET_ON).await;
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
    (source, landing): (&Database, &Database),
    ending: Ending,
) -> bool {
    let backend = held_mid_read(proxy, (source, landing), &ending).await;
    let admin = source.admin().await;
    let ended = admin
        .query_one("SELECT pg_terminate_backend($1, 5000)", &[&backend])
        .await;
    proxy.stall(false);
    let ended = ended.unwrap_or_else(|error| panic!("ending the backend: {}", source.said(&error)));
    ended.get(0)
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
    assert_eq!(failures(&outcome), [lost(CONNECTION_LOST)]);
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
