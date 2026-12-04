//! Loads that converge through faults: connections cut while rows are staged.
//!
//! Each test merges [`ROWS`] generated rows with a commit due every 10,000, injects its fault once
//! the table is created, lets the engine's retries finish the run, and holds the table to the
//! generator's model, each row once, and its staging to no row.
//!
//! The generator reads far faster than a commit lands, so a run commits a few times, each taking
//! what was sealed when it began; a fault is aimed at what every run does, its first `COPY`, not
//! at a commit by its number.

use std::future::Future;
use std::time::Duration;

use connectors_testkit::{Database, Postgres, Proxy};
use nurt::{
    Commit, Connector, ErrorKind, ErrorReport, Event, EventKind, Host, Outcome, Pipeline,
    PipelineBuilder, Retry, Side, Stream, WriteMode,
};
use tokio::sync::watch;
use tokio_postgres::Client;

use super::loads::{generated, generated_rows, generator, host, succeeded, within};
use crate::plain;

/// The seed of the generated rows.
const SEED: u64 = 16;

/// How many rows each test merges.
const ROWS: u64 = 200_000;

/// The stream the generator makes, and the table it lands in.
const TABLE: &str = "events";

/// The staging table of [`TABLE`].
const STAGING: &str = "_nurt_staging__events";

/// The code of an error of a connection that was lost.
const CONNECTION_LOST: &str = "connection_lost";

/// A merge of [`ROWS`] generated rows into `destination`, a commit due every 10,000.
///
/// A failed attempt, or a commit answered transiently, is tried again within a quarter of a
/// second, so a test takes no longer than its fault.
fn merging(destination: Side) -> PipelineBuilder {
    let retry = Retry::new()
        .initial(Duration::from_millis(50))
        .max_delay(Duration::from_millis(250));
    Pipeline::builder("faulted", generator(SEED, &[(TABLE, ROWS)]), destination)
        .stream(Stream::new(TABLE).write(WriteMode::merge(["id"])))
        .commit(Commit::new().rows(10_000))
        .retry(retry)
}

/// The destination, reaching the database `proxy` stands in front of through it.
fn through(proxy: &Proxy) -> Side {
    Side::new(Connector::new("sh.nurt.postgres")).config(plain(&proxy.database()))
}

/// Builds `builder` on `host` and runs it to its end, awaiting `fault` once the run has created
/// its table; the outcome, and every event told from then on.
///
/// # Panics
///
/// Where the run ends before `fault` does.
async fn faulted(
    host: &Host,
    builder: PipelineBuilder,
    fault: impl Future<Output = ()>,
) -> (Outcome, Vec<Event>) {
    let pipeline = within(builder.build(host))
        .await
        .expect("the pipeline builds");
    let running = pipeline.start();
    let mut events = running.events();
    let (ended, ending) = watch::channel(false);
    let run = async {
        let outcome = within(running).await;
        ended.send_replace(true);
        outcome
    };
    let injecting = async {
        loop {
            let event = events.next().await.expect("the run creates its table");
            let event = event.expect("no event is missed");
            if matches!(event.kind, EventKind::SchemaChanged { .. }) {
                break;
            }
        }
        let mut ending = ending;
        tokio::select! {
            biased;
            () = fault => {}
            _ = ending.wait_for(|ended| *ended) => panic!("the run ended before its fault"),
        }
        let mut told = Vec::new();
        while let Some(event) = events.next().await {
            told.push(event.expect("no event is missed"));
        }
        told
    };
    tokio::join!(run, injecting)
}

/// Each attempt of `outcome` that failed, as its error's kind, whether it was retryable, and the
/// connector's code.
fn failures(outcome: &Outcome) -> Vec<(ErrorKind, bool, Option<String>)> {
    outcome
        .report
        .attempts
        .iter()
        .filter_map(|attempt| attempt.error.as_ref())
        .map(failure)
        .collect()
}

/// `error` as its kind, whether it was retryable, and the connector's code.
fn failure(error: &ErrorReport) -> (ErrorKind, bool, Option<String>) {
    (error.kind, error.retryable, error.connector_code.clone())
}

/// A failure of the destination that a new attempt may mend, coded `code`.
fn transient(code: &str) -> (ErrorKind, bool, Option<String>) {
    (ErrorKind::Destination, true, Some(code.to_owned()))
}

/// Asserts that the table holds each row the generator makes once, as its model has it, and that
/// its staging holds no row: what older epochs staged was discarded, and what the last staged was
/// published.
async fn converged(database: &Database) {
    let held = generated_rows(database, TABLE).await;
    let expected = generated(SEED, 0..ROWS);
    assert_eq!(held.len(), expected.len(), "the rows the table holds");
    let differing = held
        .iter()
        .zip(&expected)
        .find(|(held, expected)| held != expected);
    assert_eq!(differing, None, "the first row that differs from the model");
    let sql = format!("SELECT _nurt_epoch, count(*) FROM \"{STAGING}\" GROUP BY 1 ORDER BY 1");
    let staged: Vec<(i64, i64)> = database
        .admin()
        .await
        .query(&sql, &[])
        .await
        .expect("the staging table reads")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(staged, [], "rows left in staging, by epoch");
}

/// Whether a backend of the database `admin` is connected to, other than its own, runs a `COPY`.
async fn copying(admin: &Client) -> bool {
    admin
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND state = 'active' AND query LIKE 'COPY %'",
            &[],
        )
        .await
        .expect("the server's activity reads")
        .get::<_, i64>(0)
        > 0
}

/// Cuts every connection through `proxy` while a `COPY` into staging is in flight: holds the
/// proxy's bytes back, so what the server shows stands still, until it shows one, which then
/// waits for rows the cut keeps from it.
async fn cut_while_copying(proxy: &Proxy, database: &Database) {
    let admin = database.admin().await;
    loop {
        proxy.stall(true);
        let found = copying(&admin).await;
        if found {
            proxy.cut_now();
        }
        proxy.stall(false);
        if found {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connections_cut_during_staging() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let fault = cut_while_copying(&proxy, &database);
    let (outcome, _) = faulted(&host(), merging(through(&proxy)), fault).await;
    let outcome = succeeded(outcome);
    assert!(
        failures(&outcome).contains(&transient(CONNECTION_LOST)),
        "{:?}",
        failures(&outcome)
    );
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    converged(&database).await;
}
