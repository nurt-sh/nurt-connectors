//! A load whose server crashes, stopped at once as `pg_ctl stop -m immediate` stops it and started
//! again: while a `COPY` into staging waits for its rows, and while the run's first commit waits
//! for its table's lock.
//!
//! The run fails as a lost connection; the server keeps every commit it answered and nothing of
//! the transaction the crash fell in; the next run lands every row once, its staging empty.
//!
//! Each runs on a server of its own, which the crash takes down.

use connectors_testkit::{Database, Postgres, Proxy};
use nurt::{Outcome, PipelineBuilder, Retry, RunStatus};
use nurt_connector::codes::CONNECTION_LOST;

use super::{
    ROWS, converged, holding_the_first_commit, merging, stall_at_a_copy, through, transient,
};
use crate::destination::loads::{destination, host};
use crate::faults::{Ending, failures, faulted};
use crate::{run, succeeded};

/// Crashes `postgres` while a `COPY` into staging, through `proxy`, waits for rows the proxy
/// holds, then lets the proxy go on.
///
/// A backend the crash ends sends its client a last word, which goes into the sockets on the
/// way, whatever the proxy holds; one that cannot is killed five seconds on.
async fn crashed_while_copying(
    postgres: &Postgres,
    proxy: &Proxy,
    database: &Database,
    ending: Ending,
) {
    stall_at_a_copy(proxy, database, &ending).await;
    postgres.crash().await;
    proxy.stall(false);
}

/// Crashes `postgres` while the run's first commit waits for its table's lock, which ends the
/// commit's connection and the lock's alike.
async fn crashed_at_the_first_commit(postgres: &Postgres, database: &Database, ending: Ending) {
    let mut admin = database.admin().await;
    let watching = database.admin().await;
    let _holding = holding_the_first_commit(&mut admin, &watching, &ending).await;
    postgres.crash().await;
}

/// Asserts that `cut_short`, a run the crash ended, failed as a lost connection, then runs
/// `once()` again on `host` and holds the table to every row once, its staging empty.
async fn converges_after(
    cut_short: Outcome,
    once: impl Fn() -> PipelineBuilder,
    database: &Database,
) {
    assert_eq!(
        cut_short.status(),
        RunStatus::Failed,
        "{:?}",
        cut_short.error
    );
    assert_eq!(failures(&cut_short), [transient(CONNECTION_LOST)]);
    let landed = cut_short.report.rows;
    let next = succeeded(run(&host(), once()).await);
    assert_eq!(landed + next.report.rows, ROWS, "each row is counted once");
    converged(database, ROWS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_server_crashes_while_a_copy_stages() {
    let Some(postgres) = Postgres::dedicated().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    // One attempt a run: the crash ends the run whatever the engine's backoff would draw against
    // how long the server takes to recover, and the next run is the next attempt.
    let once = || merging(through(&proxy), ROWS).retry(Retry::new().max_attempts(1));
    let fault = |ending| crashed_while_copying(&postgres, &proxy, &database, ending);
    let cut_short = Box::pin(faulted(&host(), once(), fault)).await.outcome;
    converges_after(cut_short, once, &database).await;
    postgres.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_server_crashes_at_the_first_commit() {
    let Some(postgres) = Postgres::dedicated().await else {
        return;
    };
    let database = postgres.database().await;
    let once = || merging(destination(&database), ROWS).retry(Retry::new().max_attempts(1));
    let fault = |ending| crashed_at_the_first_commit(&postgres, &database, ending);
    let cut_short = Box::pin(faulted(&host(), once(), fault)).await.outcome;
    assert_eq!(cut_short.report.rows, 0, "the first commit never landed");
    converges_after(cut_short, once, &database).await;
    postgres.remove().await;
}
