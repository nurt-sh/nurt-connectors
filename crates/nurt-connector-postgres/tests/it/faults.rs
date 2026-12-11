//! Loads that converge through faults: of the destination, connections cut while rows are staged
//! and around a commit's `COMMIT`, the server restarted, the server stalled past the statement
//! timeout, the connector's binary killed, and the disk the tables sit on filled; and of the
//! source, in `reads`, a read's backend ended, its binary killed and its server restarted.
//!
//! Each test of the destination merges [`ROWS`] generated rows, more where it fills a disk, with
//! a commit due every 10,000, injects its fault once the table is created, or lets the load fill
//! the disk, lets the engine's retries or a second run finish the load, and holds the table to the
//! generator's model, each row once, and its staging to no row.
//!
//! The generator reads far faster than a commit lands, so a run commits a few times, each taking
//! what was sealed when it began; a fault is aimed at what every run does, its first commit and
//! its first `COPY`, not at a commit by its number.
//!
//! The server ends a load's connections itself only in the restart: the image stops with a fast
//! shutdown, which ends each backend as `pg_terminate_backend` does. The writer's and the
//! session's tests end their connections with `pg_terminate_backend` itself.

mod disk;
mod killed;
mod reads;

use std::env;
use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use connectors_testkit::{Armed, Cut, Database, Postgres, Proxy};
use nurt::{
    Access, Commit, Connector, ErrorKind, ErrorReport, Event, EventKind, Host, Kills, Outcome,
    Pipeline, PipelineBuilder, Retry, RunStatus, Scope, Side, Stream, WriteMode, json,
};
use nurt_host::Bubblewrap;
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio_postgres::{Client, Transaction};

use super::loads::{
    destination, generated, generated_rows, generator, host, run, succeeded, within,
};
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

/// The code of an error of a statement that ran longer than the session allows.
const STATEMENT_TIMEOUT: &str = "statement_timeout";

/// The code of an error of a statement kept prepared that no longer fits what it was prepared
/// against.
const STATEMENT_STALE: &str = "statement_stale";

/// The statement timeout of the test that holds a `COPY` past it.
///
/// The session's timeout covers every statement of the load, so it is set far above the longest
/// ordinary one: on a machine at a load average of 20 to 30, with the whole suite running beside
/// it, that statement, an `INSERT` of a commit's rows, took 1.5 s, so the timeout is nearly seven
/// times that. The held `COPY` meets it alone, and the test lasts about this long beyond what a
/// load takes.
const STALLED_STATEMENT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long past the timeout the held `COPY`'s data is held back: the server sees that the
/// timeout passed only once data comes, so this leaves its timer that long to go off on a machine
/// too busy to keep time.
const PAST_THE_TIMEOUT: Duration = Duration::from_secs(2);

/// A merge of `rows` generated rows into `destination`, a commit due every 10,000 rows.
///
/// A failed attempt, or a commit answered transiently, is tried again within a quarter of a
/// second, so a test takes no longer than its fault.
fn merging(destination: Side, rows: u64) -> PipelineBuilder {
    let retry = Retry::new()
        .initial(Duration::from_millis(50))
        .max_delay(Duration::from_millis(250));
    Pipeline::builder("faulted", generator(SEED, &[(TABLE, rows)]), destination)
        .stream(Stream::new(TABLE).write(WriteMode::merge(["id"])))
        .commit(Commit::new().rows(10_000))
        .retry(retry)
}

/// The destination, reaching the database `proxy` stands in front of through it.
fn through(proxy: &Proxy) -> Side {
    Side::new(Connector::new("sh.nurt.postgres")).config(plain(&proxy.database()))
}

/// Whether the run a fault is injected into has ended, which a fault that waits for the run to
/// reach a point looks at, so it fails rather than wait for ever.
#[derive(Debug)]
struct Ending(watch::Receiver<bool>);

impl Ending {
    /// Panics where the run has ended, before `what`.
    fn before(&self, what: &str) {
        assert!(!self.ended(), "the run ended before {what}");
    }

    /// Whether the run has ended, for a fault that says so with how the run ended.
    fn ended(&self) -> bool {
        *self.0.borrow()
    }
}

/// A run a fault was injected into.
struct Faulted<T> {
    /// How the run ended.
    outcome: Outcome,
    /// Every event the run told from the fault on.
    told: Vec<Event>,
    /// What the fault returned.
    fault: T,
}

/// Builds `builder` on `host` and runs it to its end, injecting the fault `fault` makes once the
/// run has created its table.
///
/// The run's events are read while the fault is injected, so none waits on it to be read.
///
/// # Panics
///
/// Where the run ends before it creates its table, and where a reader falls so far behind that
/// an event it needs is missed.
async fn faulted<T, F: Future<Output = T>>(
    host: &Host,
    builder: PipelineBuilder,
    fault: impl FnOnce(Ending) -> F,
) -> Faulted<T> {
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
        let telling = async {
            let mut told = Vec::new();
            while let Some(event) = events.next().await {
                told.push(event.expect("no event is missed"));
            }
            told
        };
        tokio::join!(fault(Ending(ending)), telling)
    };
    let (outcome, (fault, told)) = tokio::join!(run, injecting);
    Faulted {
        outcome,
        told,
        fault,
    }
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

/// Asserts that the table holds each of the `rows` rows the generator makes once, as its model has
/// it, and that its staging holds no row: what older epochs staged was discarded, and what the
/// last staged was published.
async fn converged(database: &Database, rows: u64) {
    let held = generated_rows(database, TABLE).await;
    let expected = generated(SEED, 0..rows);
    assert_eq!(held.len(), expected.len(), "the rows the table holds");
    let differing = held
        .iter()
        .zip(&expected)
        .find(|(held, expected)| held != expected);
    assert_eq!(differing, None, "the first row that differs from the model");
    // `admin` panics on its own where the connection is at fault, naming it.
    let admin = database.admin().await;
    let sql = format!("SELECT _nurt_epoch, count(*) FROM \"{STAGING}\" GROUP BY 1 ORDER BY 1");
    let staged: Vec<(i64, i64)> = admin
        .query(&sql, &[])
        .await
        .unwrap_or_else(|error| panic!("reading the staging table {STAGING} failed: {error}"))
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(staged, [], "rows left in staging, by epoch");
}

/// Whether a backend of the database `admin` is connected to, other than its own, is in a `COPY`
/// and waits for its client: for its rows, or, where a stall fell between the messages of the
/// `COPY`, for the next of them.
async fn copying(admin: &Client) -> bool {
    copying_for(admin, Duration::ZERO).await
}

/// Whether such a backend has run its `COPY` for `age` or longer.
async fn copying_for(admin: &Client, age: Duration) -> bool {
    admin
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND state = 'active' AND query LIKE 'COPY %' \
             AND wait_event = 'ClientRead' \
             AND clock_timestamp() - query_start >= make_interval(secs => $1)",
            &[&age.as_secs_f64()],
        )
        .await
        .expect("the server's activity reads")
        .get::<_, i64>(0)
        > 0
}

/// Holds every byte through `proxy` back, and returns once a `COPY` into staging is in flight and
/// waits for rows the proxy holds: stalls, lets what the server shows settle, and looks, until it
/// finds one.
async fn stall_at_a_copy(proxy: &Proxy, database: &Database, ending: &Ending) {
    let admin = database.admin().await;
    loop {
        ending.before("a COPY waited for its rows");
        proxy.stall(true);
        tokio::time::sleep(Duration::from_millis(10)).await;
        if copying(&admin).await {
            return;
        }
        proxy.stall(false);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Cuts every connection through `proxy` while a `COPY` into staging waits for its rows, so the
/// cut lands inside a flush's transaction.
async fn cut_while_copying(proxy: &Proxy, database: &Database, ending: Ending) {
    stall_at_a_copy(proxy, database, &ending).await;
    proxy.cut_now();
    proxy.stall(false);
}

/// Holds the rows of the next `COPY` into staging through `proxy` back until the server's
/// timeout has passed on it, while every other statement goes on.
///
/// Only the `COPY`'s rows are held, once the server is inside it: a stall of every byte can fall
/// between the messages a client sent at once, where the timeout passing aborts the transaction
/// out of step with the client, whose next statement then meets a transaction it was never told
/// was aborted.
///
/// The hold ends once the server shows a `COPY` that has run for `STALLED_STATEMENT_TIMEOUT` and
/// `PAST_THE_TIMEOUT` more. The server goes on showing it, as it waits for the rows, which the
/// proxy holds, so the hold ends by the server's clock of the statement, not by a clock of the
/// test's.
async fn hold_a_copy_past_the_timeout(proxy: &Proxy, database: &Database, ending: Ending) {
    let held = proxy.hold_copy();
    while !held.held() {
        ending.before("a COPY's rows were held");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let admin = database.admin().await;
    while !copying_for(&admin, STALLED_STATEMENT_TIMEOUT + PAST_THE_TIMEOUT).await {
        ending.before("the timeout passed on the held COPY");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    held.release();
}

/// Holds the run's first commit before it publishes: locks the table it publishes into, in a
/// transaction of `admin`, and returns the transaction once `watching`, a second superuser's
/// client of the database, sees the commit wait for the lock, its flushes done.
///
/// The lock, `SHARE`, keeps out only what writes the table: a flush locks the table's staging and
/// reads the table alone.
///
/// Its flushes are done because the engine flushes a table writer only before a commit or under
/// its budget's pressure, which these loads' small rows never make: so the commit's `COMMIT` is
/// the next one after it is seen waiting, and a [`Cut`] armed then falls on it, not on a flush's.
/// An engine that flushed otherwise would fail the tests that cut there, not pass them falsely.
async fn holding_the_first_commit<'a>(
    admin: &'a mut Client,
    watching: &Client,
    ending: &Ending,
) -> Transaction<'a> {
    let holding = admin.transaction().await.expect("a transaction begins");
    holding
        .batch_execute(&format!("LOCK TABLE \"{TABLE}\" IN SHARE MODE"))
        .await
        .expect("the table locks");
    let waiting = format!(
        "SELECT count(*) FROM pg_locks WHERE relation = '\"{TABLE}\"'::regclass AND NOT granted"
    );
    loop {
        ending.before("its first commit waited for the table");
        let row = watching.query_one(&waiting, &[]).await;
        if row.expect("the server's locks read").get::<_, i64>(0) > 0 {
            return holding;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// Arms `cut` for the `COMMIT` of the run's first commit: holds the commit until its flushes are
/// done, then arms the cut and lets it go on, so no other `COMMIT` comes first; the cut armed.
async fn cut_at_the_first_commit(
    proxy: &Proxy,
    database: &Database,
    cut: Cut,
    ending: Ending,
) -> Armed {
    let mut admin = database.admin().await;
    let watching = database.admin().await;
    let holding = holding_the_first_commit(&mut admin, &watching, &ending).await;
    let armed = proxy.cut_when(cut);
    holding.rollback().await.expect("the lock is released");
    armed
}

/// Restarts `postgres` while the run's first commit is held, which ends the commit's connection
/// and the lock's alike.
async fn restart_at_the_first_commit(postgres: &Postgres, database: &Database, ending: Ending) {
    let mut admin = database.admin().await;
    let watching = database.admin().await;
    let _holding = holding_the_first_commit(&mut admin, &watching, &ending).await;
    postgres.restart().await;
}

/// The rows of each commit that landed in `attempt` and was answered, as the run told them.
fn committed_in(told: &[Event], attempt: u64) -> Vec<u64> {
    told.iter()
        .filter(|event| event.attempt == attempt)
        .filter_map(|event| match event.kind {
            EventKind::Committed { rows, .. } => Some(rows),
            _ => None,
        })
        .collect()
}

/// The errors the run's commits were sent again in place after.
fn commit_retries(told: &[Event]) -> Vec<(ErrorKind, bool, Option<String>)> {
    told.iter()
        .filter_map(|event| match &event.kind {
            EventKind::Retrying {
                scope: Scope::Commit,
                error,
                ..
            } => Some(failure(error)),
            _ => None,
        })
        .collect()
}

/// The rows of each commit of an earlier attempt that a later one found landed.
fn credited(told: &[Event]) -> Vec<u64> {
    told.iter()
        .filter_map(|event| match event.kind {
            EventKind::Credited { rows, .. } => Some(rows),
            _ => None,
        })
        .collect()
}

/// The process ids of the connectors a host spawned, as it told them.
type Spawned = Arc<Mutex<Vec<u32>>>;

/// `host`, which runs one role in process, spawning the connector binary in `connectors` for the
/// other, `side`: in the sandbox where one can be made, the host letting the pipeline grant the
/// network and `side` granted it, and trusted elsewhere; its connectors killed by `kills` and each
/// told to `spawned` as it is spawned.
///
/// # Panics
///
/// Where no sandbox can be made on Linux and `NURT_REQUIRE_SANDBOX` asks for one.
fn spawning(
    host: Host,
    side: Side,
    (connectors, kills, spawned): (&Path, &Kills, &Spawned),
) -> (Host, Side) {
    let told = Arc::clone(spawned);
    let host = host
        .connectors(connectors)
        .kills(kills)
        .on_spawn(move |id| told.lock().push(id));
    match Bubblewrap::new().usable() {
        Ok(()) => (host.allow_network(), side.access(Access::new().network())),
        Err(unusable) => {
            let variable = nurt_testkit::process::REQUIRE_SANDBOX;
            let required = env::var_os(variable).is_some_and(|required| required != "0");
            assert!(
                !(required && cfg!(target_os = "linux")),
                "a sandbox is required here, and none can be made: {unusable}"
            );
            (host.trust_binaries(), side)
        }
    }
}

/// Kills every connector a host spawned, as `spawned` tells them, by `kills`, each with its whole
/// process group, and returns once each is seen to end: how many it killed.
async fn kill_every_spawned(kills: &Kills, spawned: &Spawned) -> usize {
    let killed = spawned.lock().clone();
    // No patience: each group is killed at once.
    kills.kill();
    let ended = async {
        while nurt_host::spawned().iter().any(|id| killed.contains(id)) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    within(ended).await;
    killed.len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connections_cut_during_staging() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let fault = |ending| cut_while_copying(&proxy, &database, ending);
    let injected = faulted(&host(), merging(through(&proxy), ROWS), fault).await;
    let outcome = succeeded(injected.outcome);
    assert!(
        failures(&outcome).contains(&transient(CONNECTION_LOST)),
        "{:?}",
        failures(&outcome)
    );
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    converged(&database, ROWS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connections_cut_during_a_commit() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for cut in [
        Cut::Before("COMMIT"),
        Cut::AfterSent("COMMIT"),
        Cut::AfterAnswered("COMMIT"),
    ] {
        let database = postgres.database().await;
        let proxy = Proxy::before(&database).await;
        let fault = |ending| cut_at_the_first_commit(&proxy, &database, cut, ending);
        let Faulted {
            outcome,
            told,
            fault: armed,
        } = Box::pin(faulted(&host(), merging(through(&proxy), ROWS), fault)).await;
        assert!(
            armed.fired(),
            "{cut:?}: the cut never fell on the commit's COMMIT"
        );
        let outcome = succeeded(outcome);
        let first = committed_in(&told, 1);
        let lost = commit_retries(&told).contains(&transient(CONNECTION_LOST));
        match cut {
            // The commit never reached the server: the session it was sent again on had lost its
            // connection, and the next attempt's session found that it never landed.
            Cut::Before(_) => {
                assert!(first.is_empty(), "{cut:?}: {first:?}");
                assert!(lost, "{cut:?}: {:?}", commit_retries(&told));
                assert!(credited(&told).is_empty(), "{cut:?}: {:?}", credited(&told));
            }
            // The commit landed and its answer was lost: the next attempt's session found it
            // landed, and the engine counted it once.
            Cut::AfterSent(_) => {
                assert!(first.is_empty(), "{cut:?}: {first:?}");
                assert!(lost, "{cut:?}: {:?}", commit_retries(&told));
                assert_eq!(credited(&told).len(), 1, "{cut:?}");
            }
            // The commit landed and was answered, then its connection was cut: a commit after it,
            // where rows were left for one, met the lost connection; where none was, the cut that
            // fired harmed nothing.
            Cut::AfterAnswered(_) => {
                assert_eq!(first.len(), 1, "{cut:?}: {first:?}");
                assert!(
                    lost || first == [ROWS],
                    "{cut:?}: {:?}",
                    commit_retries(&told)
                );
                assert!(credited(&told).is_empty(), "{cut:?}: {:?}", credited(&told));
            }
        }
        assert_eq!(
            outcome.report.rows, ROWS,
            "{cut:?}: each row is counted once"
        );
        converged(&database, ROWS).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_server_stalls_past_the_statement_timeout() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    // The connector sets the session's timeout, so no role or database setting can confine it to
    // the held statement: it is wide enough that no other meets it.
    let statement = STALLED_STATEMENT_TIMEOUT.as_secs();
    let mut config = plain(&proxy.database());
    config["timeouts"] = json!({ "statement": format!("{statement}s") });
    let destination = Side::new(Connector::new("sh.nurt.postgres")).config(config);
    let fault = |ending| hold_a_copy_past_the_timeout(&proxy, &database, ending);
    let injected = Box::pin(faulted(&host(), merging(destination, ROWS), fault)).await;
    let outcome = succeeded(injected.outcome);
    assert!(
        failures(&outcome).contains(&transient(STATEMENT_TIMEOUT)),
        "{:?}",
        failures(&outcome)
    );
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    converged(&database, ROWS).await;
}

/// Every error the run met: each failed attempt's, and each a call was sent again in place after.
fn met(outcome: &Outcome, told: &[Event]) -> Vec<(ErrorKind, bool, Option<String>)> {
    let retried = told.iter().filter_map(|event| match &event.kind {
        EventKind::Retrying { error, .. } => Some(failure(error)),
        _ => None,
    });
    failures(outcome).into_iter().chain(retried).collect()
}

/// Alters the type of the owner record's pipeline in `database`'s catalog, as an operator might.
async fn alter_the_catalog(database: &Database, ending: Ending) {
    ending.before("the catalog was altered");
    database
        .execute("ALTER TABLE _nurt_owners ALTER COLUMN pipeline TYPE varchar(200)")
        .await;
}

/// An operator alters a column of the destination's catalog once the run has created its table.
///
/// It is the type of the owner record's pipeline, which the owner read the session's connection
/// keeps prepared returns: that read is stale at its next run, which a new try prepares again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_catalog_is_altered_during_a_run() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let fault = |ending| alter_the_catalog(&database, ending);
    let merge = merging(destination(&database), ROWS);
    let injected = Box::pin(faulted(&host(), merge, fault)).await;
    let outcome = succeeded(injected.outcome);
    let met = met(&outcome, &injected.told);
    assert!(met.contains(&transient(STATEMENT_STALE)), "{met:?}");
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    converged(&database, ROWS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_server_restarts_during_a_run() {
    let Some(postgres) = Postgres::dedicated().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    // One attempt a run: the restart ends the run whatever the engine's backoff would draw
    // against how long the server takes to come back, and the next run is the next attempt.
    let once = || merging(destination(&database), ROWS).retry(Retry::new().max_attempts(1));
    let fault = |ending| restart_at_the_first_commit(&postgres, &database, ending);
    let cut_short = Box::pin(faulted(&host, once(), fault)).await.outcome;
    assert_eq!(
        cut_short.status(),
        RunStatus::Failed,
        "{:?}",
        cut_short.error
    );
    assert_eq!(failures(&cut_short), [transient(CONNECTION_LOST)]);
    let next = succeeded(run(&host, once()).await);
    assert_eq!(next.report.rows, ROWS, "nothing of the first run landed");
    converged(&database, ROWS).await;
    postgres.remove().await;
}
