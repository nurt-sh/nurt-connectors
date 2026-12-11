//! A load through the shipped binary, spawned, killed with its process group while the run's
//! first commit waits to publish; the next run converges.
//!
//! The host that spawns it kills it by a [`Kills`] of its own, which reaches the connectors that
//! host spawned and no other's, so the load runs beside every other test of the process.

use connectors_testkit::{Database, Postgres};
use nurt::{Connector, Host, Kills, Retry, RunStatus, Side};
use nurt_connector::wire::TRANSPORT;
use nurt_connector_reference::GeneratorSource;
use nurt_host::CONNECTOR_LOST;

use super::{
    Ending, ROWS, Spawned, converged, failures, faulted, holding_the_first_commit,
    kill_every_spawned, merging, spawning, transient,
};
use crate::config;
use crate::loads::{destination, host, run, succeeded};
use crate::placements::found;

/// Kills every connector the run's host spawned, each with its whole process group, while the
/// run's first commit waits to publish, then lets the commit's connection go on once each is seen
/// to end; how many connectors it killed.
async fn kill_at_the_first_commit(
    database: &Database,
    kills: &Kills,
    spawned: &Spawned,
    ending: Ending,
) -> usize {
    let mut admin = database.admin().await;
    let watching = database.admin().await;
    let holding = holding_the_first_commit(&mut admin, &watching, &ending).await;
    let killed = kill_every_spawned(kills, spawned).await;
    holding.rollback().await.expect("the lock is released");
    killed
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_connector_is_killed_during_a_run() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let found = found();
    let (kills, spawned) = (Kills::new(), Spawned::default());
    let in_process = Host::new().source::<GeneratorSource>();
    let spawned_side = Side::new(Connector::new("sh.nurt.postgres")).config(config(&database));
    let (killing, side) = spawning(in_process, spawned_side, (found.path(), &kills, &spawned));
    // One attempt: the kill ends the run, and the next run is the next attempt.
    let once = merging(side, ROWS).retry(Retry::new().max_attempts(1));
    let fault = |ending| kill_at_the_first_commit(&database, &kills, &spawned, ending);
    let killed = Box::pin(faulted(&killing, once, fault)).await;
    // A single connector spawned, the destination, killed; and the run failed as a lost connector
    // fails it, by the code of whichever end noticed first.
    assert_eq!(killed.fault, 1);
    assert!(
        kills.landed() >= 1,
        "the host saw no connection the kill was to end end"
    );
    let outcome = killed.outcome;
    assert_eq!(outcome.status(), RunStatus::Failed);
    let failed = failures(&outcome);
    let expected = [[transient(TRANSPORT)], [transient(CONNECTOR_LOST)]];
    assert!(
        expected.iter().any(|lost| failed == *lost),
        "{failed:?}, not one of {expected:?}"
    );
    succeeded(run(&host(), merging(destination(&database), ROWS)).await);
    converged(&database, ROWS).await;
}
