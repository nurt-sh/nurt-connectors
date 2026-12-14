//! A load across a failover: its server is a primary with a streaming standby, which is promoted
//! while the run's first commit waits for its table's lock; the primary stops, which ends the
//! commit's connection, and the address the destination dials, a proxy, moves to the promoted
//! standby.
//!
//! The run fails as a lost connection; the next run, through the same address, lands every row
//! once on the standby, which holds the destination's catalog and staging as the primary last
//! committed them, its staging empty.
//!
//! The aim is the commit's lock, as the restart's is: a load stages all its rows faster than its
//! first commit lands, so no `COPY` is sure to follow a commit.

use connectors_testkit::{Database, Proxy, StandbyPair};
use nurt::{Retry, RunStatus};
use nurt_connector::codes::CONNECTION_LOST;

use super::{ROWS, converged, holding_the_first_commit, merging, through, transient};
use crate::destination::loads::host;
use crate::faults::{Ending, failures, faulted};
use crate::{run, succeeded};

/// Promotes the pair's standby while the run's first commit waits for its table's lock, which
/// stops the primary, ending the commit's connection and the lock's alike, and points `proxy` at
/// the standby.
async fn promoted_at_the_first_commit(
    pair: &StandbyPair,
    proxy: &Proxy,
    database: &Database,
    ending: Ending,
) {
    let mut admin = database.admin().await;
    let watching = database.admin().await;
    let _holding = holding_the_first_commit(&mut admin, &watching, &ending).await;
    pair.promote().await;
    proxy.point_at(&pair.on_standby(database));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_load_across_a_promotion_lands_every_row_once_on_the_standby() {
    let Some(pair) = StandbyPair::started().await else {
        return;
    };
    let database = pair.primary().database().await;
    let proxy = Proxy::before(&database).await;
    // One attempt a run: the failover ends the run whatever the engine's backoff would draw
    // against how long a promotion takes, and the next run is the next attempt.
    let once = || merging(through(&proxy), ROWS).retry(Retry::new().max_attempts(1));
    let fault = |ending| promoted_at_the_first_commit(&pair, &proxy, &database, ending);
    let cut_short = Box::pin(faulted(&host(), once(), fault)).await.outcome;
    assert_eq!(
        cut_short.status(),
        RunStatus::Failed,
        "{:?}",
        cut_short.error
    );
    assert_eq!(failures(&cut_short), [transient(CONNECTION_LOST)]);
    assert_eq!(cut_short.report.rows, 0, "the first commit never landed");
    let next = succeeded(run(&host(), once()).await);
    assert_eq!(next.report.rows, ROWS, "each row is counted once");
    converged(&pair.on_standby(&database), ROWS).await;
    pair.remove().await;
}
