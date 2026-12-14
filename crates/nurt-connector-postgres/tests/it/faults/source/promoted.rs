//! A read across a failover: the source's server is a primary with a streaming standby, which is
//! promoted while a read is held unfinished at its `COPY` once rows the run read have landed; the
//! primary stops, and the address the source dials, a proxy, moves to the promoted standby.
//!
//! The run fails as a lost connection; the next run, through the same address, reads the standby,
//! which holds the primary's table, from what landed, every row once.

use connectors_testkit::{Postgres, Proxy, StandbyPair};
use nurt::{Retry, RunStatus};
use nurt_connector::codes::CONNECTION_LOST;

use super::{
    Missed, ROWS, Watching, appending, every_row_once, fell, held_mid_read, host, items, lost,
    source,
};
use crate::faults::{Ending, failures, faulted};
use crate::{run, succeeded};

/// Promotes `pair`'s standby while a read of the source's is held unfinished through `proxy`
/// once rows landed, which stops the primary, points the proxy at the standby, and lets it go on;
/// where the run ended first, what the aim saw.
///
/// The primary's fast shutdown ends each backend, which flushes its last message into the
/// sockets on the way: the proxy lets go once the aim's own client of the primary has ended with
/// them, so a backend blocked on the full sockets it holds does not keep the primary from
/// stopping.
async fn promoted_mid_read(
    pair: &StandbyPair,
    proxy: &Proxy,
    watching: &Watching<'_>,
    ending: Ending,
) -> Result<(), Missed> {
    held_mid_read(proxy, watching, &ending).await?;
    let mut promotion = Box::pin(pair.promote());
    tokio::select! {
        biased;
        () = &mut promotion => {}
        () = watching.source_ended() => {
            proxy.stall(false);
            promotion.await;
        }
    }
    proxy.point_at(&pair.on_standby(watching.source));
    proxy.stall(false);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_across_a_promotion_resumes_on_the_standby_to_every_row_once() {
    let Some(shared) = Postgres::shared().await else {
        return;
    };
    let Some(pair) = StandbyPair::started().await else {
        return;
    };
    let (database, landing) = (pair.primary().database().await, shared.database().await);
    items(&database).await;
    let proxy = Proxy::before(&database).await;
    // One attempt a run: the failover ends the run whatever the engine's backoff would draw
    // against how long a promotion takes, and the next run is the next attempt.
    let once =
        || appending(source(&proxy.database()), &landing).retry(Retry::new().max_attempts(1));
    let watching = Watching::of(&database, &landing).await;
    let fault = |ending| promoted_mid_read(&pair, &proxy, &watching, ending);
    let promoted = Box::pin(faulted(&host(), once(), fault)).await;
    fell(promoted.fault, &promoted.outcome);
    let cut_short = promoted.outcome;
    assert_eq!(
        cut_short.status(),
        RunStatus::Failed,
        "{:?}",
        cut_short.error
    );
    assert_eq!(failures(&cut_short), [lost(CONNECTION_LOST)]);
    let landed = cut_short.report.rows;
    assert!(landed > 0, "no commit landed before the promotion");
    let next = succeeded(run(&host(), once()).await);
    assert_eq!(landed + next.report.rows, ROWS, "each row is counted once");
    every_row_once(&pair.on_standby(&database), &landing).await;
    pair.remove().await;
}
