//! A load through the shipped binary, spawned, killed with its process group while the run's
//! first commit waits to publish; the next run converges.
//!
//! The facade's kill, [`StopsSpawned`], stops every connector its process spawned. So the killed
//! load runs in a process of its own, this test binary run again for
//! [`a_load_whose_connector_is_killed`] alone, where the destination is the only connector spawned,
//! whichever runner runs the suite.

use std::env;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use connectors_testkit::Postgres;
use nurt::{Access, Connector, Host, Retry, RunStatus, Side, StopsSpawned};
use nurt_connector::wire::TRANSPORT;
use nurt_connector_reference::GeneratorSource;
use nurt_host::{Bubblewrap, CONNECTOR_LOST};
use serde_json::{Value, json};
use tokio_postgres::{Client, Config, NoTls};

use super::{Ending, converged, failures, faulted, holding_the_first_commit, merging, transient};
use crate::config;
use crate::loads::{destination, host, run, succeeded, within};
use crate::placements::found;

/// The variable [`the_connector_is_killed_during_a_run`] sets for the process it runs
/// [`a_load_whose_connector_is_killed`] in: the destination's configuration and the superuser's
/// URL of its server, as JSON.
const KILLED_RUN: &str = "NURT_TEST_KILLED_RUN";

/// What the inner process says before what became of its run.
const TOLD: &str = "the killed run: ";

/// A host that spawns the connector binary in `connectors`, in the sandbox where one can be made,
/// granted the network, and trusted elsewhere; and the destination as it reaches the server with
/// `config`.
///
/// # Panics
///
/// Where no sandbox can be made on Linux and `NURT_REQUIRE_SANDBOX` asks for one.
fn spawning(connectors: &Path, config: Value) -> (Host, Side) {
    let host = Host::new()
        .source::<GeneratorSource>()
        .connectors(connectors);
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

/// A superuser's client of the database `name` on the server `server`, a superuser's URL.
async fn superuser(server: &str, name: &str) -> Client {
    let mut config: Config = server.parse().expect("the server's URL parses");
    config.dbname(name);
    let (client, connection) = config
        .connect(NoTls)
        .await
        .unwrap_or_else(|error| panic!("connecting to the database failed: {error}"));
    tokio::spawn(async move {
        connection.await.ok();
    });
    client
}

/// Kills every connector this process spawned, each with its whole process group, while the run's
/// first commit waits to publish, then lets the commit's connection go on; how many connectors it
/// killed.
async fn kill_at_the_first_commit(server: &str, name: &str, ending: Ending) -> usize {
    let mut admin = superuser(server, name).await;
    let watching = superuser(server, name).await;
    let holding = holding_the_first_commit(&mut admin, &watching, &ending).await;
    let spawned = nurt_host::spawned().len();
    // No patience: each group is killed at once, and seen to end before the stop returns.
    let stopping = tokio::task::spawn_blocking(|| StopsSpawned::within(Duration::ZERO).stop());
    let stopped = stopping.await.expect("the stop returns");
    stopped.expect("every connector spawned ended, with its group");
    holding.rollback().await.expect("the lock is released");
    spawned
}

/// The load whose connector is killed, which [`the_connector_is_killed_during_a_run`] runs in a
/// process of its own and reads what it says of its run from.
///
/// It runs only where `NURT_TEST_KILLED_RUN` is set, as the outer test sets it for that process
/// alone: run on its own, as a suite runs it, it says so and returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_load_whose_connector_is_killed() {
    let Ok(given) = env::var(KILLED_RUN) else {
        eprintln!(
            "skipped, this runs only in the process the_connector_is_killed_during_a_run starts"
        );
        return;
    };
    let given: Value = serde_json::from_str(&given).expect("the outer test's JSON");
    let server = given["server"].as_str().expect("the server's URL");
    let name = given["destination"]["database"]
        .as_str()
        .expect("the database's name");
    let found = found();
    let (host, destination) = spawning(found.path(), given["destination"].clone());
    // One attempt: the kill ends the run, and the outer test's run is the next attempt.
    let once = merging(destination).retry(Retry::new().max_attempts(1));
    let fault = |ending| kill_at_the_first_commit(server, name, ending);
    let killed = Box::pin(faulted(&host, once, fault)).await;
    let outcome = killed.outcome;
    let told = (killed.fault, outcome.status(), failures(&outcome));
    println!("{TOLD}{told:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_connector_is_killed_during_a_run() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let given = json!({ "destination": config(&database), "server": postgres.url() });
    let (_, path) = module_path!().split_once("::").expect("a crate's module");
    let inner = format!("{path}::a_load_whose_connector_is_killed");
    let mut command = Command::new(env::current_exe().expect("the test binary"));
    command
        .args(["--exact", &inner, "--nocapture"])
        .env(KILLED_RUN, given.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    // Its process group, and what it spawned, end with this process however this test ends.
    let child = nurt_testkit::process::guarded(&mut command).expect("the test binary runs");
    let waited = tokio::task::spawn_blocking(|| child.wait_with_output());
    let output = within(waited)
        .await
        .expect("the wait returns")
        .expect("the test binary's output reads");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
    let told = stdout.lines().find_map(|line| line.strip_prefix(TOLD));
    // A single connector spawned, the destination, killed; and the run failed as a lost connector
    // fails it, by the code of whichever end noticed first.
    let failed = |code: &str| format!("{:?}", (1, RunStatus::Failed, [transient(code)]));
    let expected = [failed(TRANSPORT), failed(CONNECTOR_LOST)];
    assert!(
        told.is_some_and(|told| expected.iter().any(|failed| failed == told)),
        "{told:?}, not one of {expected:?}"
    );
    succeeded(run(&host(), merging(destination(&database))).await);
    converged(&database).await;
}
