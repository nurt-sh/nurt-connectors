//! A read whose server crashes, stopped at once as `pg_ctl stop -m immediate` stops it and
//! started again, while a read is held unfinished at its `COPY` once rows the run read have
//! landed: the run fails as a lost connection, and the next run resumes from what landed, every
//! row once.
//!
//! It runs on a server of its own, which the crash takes down; the rows land on the shared one.

use connectors_testkit::{Postgres, Proxy};
use nurt::{Retry, RunStatus};
use nurt_connector::codes::CONNECTION_LOST;

use super::{
    Missed, ROWS, Watching, appending, every_row_once, fell, held_mid_read, host, items, lost,
    source,
};
use crate::faults::{Ending, failures, faulted};
use crate::{run, succeeded};

/// Crashes `postgres`, the source's server, while a read of the source's is held unfinished
/// through `proxy` once rows landed, and lets the proxy go on once the server has ended its
/// backends, as the aim's own client of it, ended with them, shows, or once the server is back;
/// where the run ended first, what the aim saw.
///
/// The proxy does not hold until the server is back: a backend the crash ends sends its client a
/// last word, and one blocked on the full sockets the proxy holds is killed only five seconds on.
async fn crashed_mid_read(
    postgres: &Postgres,
    proxy: &Proxy,
    watching: &Watching<'_>,
    ending: Ending,
) -> Result<(), Missed> {
    held_mid_read(proxy, watching, &ending).await?;
    let mut crash = Box::pin(postgres.crash());
    tokio::select! {
        biased;
        () = &mut crash => {}
        () = watching.source_ended() => {
            proxy.stall(false);
            crash.await;
        }
    }
    proxy.stall(false);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_crashed_mid_read_resumes_to_every_row_once() {
    let Some(shared) = Postgres::shared().await else {
        return;
    };
    let Some(postgres) = Postgres::dedicated().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, shared.database().await);
    items(&database).await;
    let proxy = Proxy::before(&database).await;
    // One attempt a run: the crash ends the run whatever the engine's backoff would draw against
    // how long the server takes to recover, and the next run is the next attempt.
    let once =
        || appending(source(&proxy.database()), &landing).retry(Retry::new().max_attempts(1));
    let watching = Watching::of(&database, &landing).await;
    let fault = |ending| crashed_mid_read(&postgres, &proxy, &watching, ending);
    let crashed = Box::pin(faulted(&host(), once(), fault)).await;
    fell(crashed.fault, &crashed.outcome);
    let cut_short = crashed.outcome;
    assert_eq!(
        cut_short.status(),
        RunStatus::Failed,
        "{:?}",
        cut_short.error
    );
    assert_eq!(failures(&cut_short), [lost(CONNECTION_LOST)]);
    let landed = cut_short.report.rows;
    assert!(landed > 0, "no commit landed before the crash");
    let next = succeeded(run(&host(), once()).await);
    assert_eq!(landed + next.report.rows, ROWS, "each row is counted once");
    every_row_once(&database, &landing).await;
    postgres.remove().await;
}
