//! A load through the shipped binary, spawned, killed with its process group while the run's
//! first commit waits to publish; the next run converges.
//!
//! The host that spawns it kills it by a [`Kills`] of its own, which reaches the connectors that
//! host spawned and no other's, so the load runs beside every other test of the process.

use std::env;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use connectors_testkit::{Database, Postgres};
use nurt::{Access, Connector, Host, Kills, Retry, RunStatus, Side};
use nurt_connector::wire::TRANSPORT;
use nurt_connector_reference::GeneratorSource;
use nurt_host::{Bubblewrap, CONNECTOR_LOST};
use parking_lot::Mutex;
use serde_json::Value;

use super::{
    Ending, ROWS, converged, failures, faulted, holding_the_first_commit, merging, transient,
};
use crate::config;
use crate::loads::{destination, host, run, succeeded, within};
use crate::placements::found;

/// The process ids of the connectors a host spawned, as it told them.
type Spawned = Arc<Mutex<Vec<u32>>>;

/// A host that spawns the connector binary in `connectors`, in the sandbox where one can be made,
/// granted the network, and trusted elsewhere, its connectors killed by `kills` and each told to
/// `spawned` as it is spawned; and the destination as it reaches the server with `config`.
///
/// # Panics
///
/// Where no sandbox can be made on Linux and `NURT_REQUIRE_SANDBOX` asks for one.
fn spawning(connectors: &Path, config: Value, kills: &Kills, spawned: &Spawned) -> (Host, Side) {
    let told = Arc::clone(spawned);
    let host = Host::new()
        .source::<GeneratorSource>()
        .connectors(connectors)
        .kills(kills)
        .on_spawn(move |id| told.lock().push(id));
    let destination = Side::new(Connector::new("sh.nurt.postgres")).config(config);
    match Bubblewrap::new().usable() {
        Ok(()) => (
            host.allow_network(),
            destination.access(Access::new().network()),
        ),
        Err(unusable) => {
            let variable = nurt_testkit::process::REQUIRE_SANDBOX;
            let required = env::var_os(variable).is_some_and(|required| required != "0");
            assert!(
                !(required && cfg!(target_os = "linux")),
                "a sandbox is required here, and none can be made: {unusable}"
            );
            (host.trust_binaries(), destination)
        }
    }
}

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
    let killed = spawned.lock().clone();
    // No patience: each group is killed at once.
    kills.kill();
    let ended = async {
        while nurt_host::spawned().iter().any(|id| killed.contains(id)) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    within(ended).await;
    holding.rollback().await.expect("the lock is released");
    killed.len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_connector_is_killed_during_a_run() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let found = found();
    let (kills, spawned) = (Kills::new(), Spawned::default());
    let (killing, side) = spawning(found.path(), config(&database), &kills, &spawned);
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
