//! Loads that converge through faults, each role's in a module of its name: the destination's,
//! connections cut while rows are staged and around a commit's `COMMIT`, in the clear and over
//! TLS, the server restarted and crashed, the server stalled past the statement timeout, the
//! catalog altered, the connector's binary killed, the disk the tables sit on filled, a load
//! through a network that delays each message, one through a network gone silent, and one across
//! a standby's promotion (`destination`); and the source's, a read's backend ended, its binary
//! killed, its server restarted and crashed, its connections cut in the clear and over TLS, a read
//! through a network that delays each message, one through a network gone silent, one across a
//! promotion, and one of a standby that its replay cancels (`source`).
//!
//! They are here, not under each role's own module, because the shared configuration finds them
//! by `^faults::`, which is anchored: the package's `faults` CI metadata, which the jobs that
//! repeat them run, and the `mutants` profile of `.config/nextest.toml`, which leaves them out of
//! each mutant's run (`CONTRIBUTING.md`, Layout). What both roles' faults use is here: a run with
//! its fault injected ([`faulted`]), or run with every event it told ([`ran`]), how its attempts
//! failed and what each committed, a network that delays each message ([`delayed`]), and a
//! connector's binary spawned and killed.

mod destination;
mod source;

use std::env;
use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use connectors_testkit::Proxy;
use nurt::{
    Access, ErrorKind, ErrorReport, Event, EventKind, Host, Kills, Outcome, PipelineBuilder, Side,
};
use nurt_host::Bubblewrap;
use parking_lot::Mutex;
use tokio::sync::watch;

use crate::within;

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

    /// What `work` comes to; a panic where the run ends first, before `what`.
    async fn awaiting<T>(&self, what: &str, work: impl Future<Output = T>) -> T {
        let mut ending = self.0.clone();
        tokio::select! {
            biased;
            done = work => done,
            _ = ending.wait_for(|ended| *ended) => panic!("the run ended before {what}"),
        }
    }

    /// Returns once the run has ended, as a fault that waits to see how long the run took to fail
    /// waits.
    async fn end(&self) {
        let mut ending = self.0.clone();
        // The sender lives as long as the run, which tells it ended before it goes.
        ending.wait_for(|ended| *ended).await.ok();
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

/// How long a network gone silent takes to end a connection, at either end, in the faults that
/// silence one: `timeouts.silence`, as each sets it, the least but two seconds, so each takes
/// seconds where the default's two minutes would take minutes.
const SILENCE: &str = "10s";

/// How long after a silence the connector may take to notice it: the [`SILENCE`], at which its
/// last probe falls or its data has gone unacknowledged, the second between the probes, at whose
/// end the system looks, and ten seconds for a loaded machine.
const NOTICED_WITHIN: Duration = Duration::from_secs(10 + 1 + 10);

/// How long a backend may outlive a silence: the server's end notices as the connector's does,
/// and the client check, every five seconds, ends a statement that waits or computes.
const GONE_WITHIN: Duration = NOTICED_WITHIN.saturating_add(Duration::from_secs(5));

/// How long a fault waits for the point it aims at, before it falls.
const AIM_WITHIN: Duration = Duration::from_secs(60);

/// Builds `builder` on `host` and runs it to its end, with no fault: how it ended, and every event
/// it told, read as the run tells them.
async fn ran(host: &Host, builder: PipelineBuilder) -> (Outcome, Vec<Event>) {
    let pipeline = within(builder.build(host))
        .await
        .expect("the pipeline builds");
    let running = pipeline.start();
    let mut events = running.events();
    let telling = async {
        let mut told = Vec::new();
        while let Some(event) = events.next().await {
            told.push(event.expect("no event is missed"));
        }
        told
    };
    tokio::join!(within(running), telling)
}

/// Holds each message of every connection made through `proxy` from now on for `delay`, each
/// way, and asserts that a round trip through it then takes twice `delay` at least.
async fn delayed(proxy: &Proxy, delay: Duration) {
    proxy.delay(delay);
    let client = proxy.database().admin().await;
    let started = Instant::now();
    client
        .batch_execute("SELECT 1")
        .await
        .expect("a round trip through the proxy");
    let took = started.elapsed();
    assert!(
        took >= 2 * delay,
        "a round trip through the proxy took {took:?}, under twice {delay:?}"
    );
}

/// Asserts that `outcome`, which told `told`, ran in one attempt and sent nothing again in place:
/// no error met it, so no timeout fired, whether or not the configuration sets it.
fn untroubled(outcome: &Outcome, told: &[Event]) {
    let failed = failures(outcome);
    assert!(failed.is_empty(), "attempts failed: {failed:?}");
    let retried: Vec<(ErrorKind, bool, Option<String>)> = told
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::Retrying { error, .. } => Some(failure(error)),
            _ => None,
        })
        .collect();
    assert!(retried.is_empty(), "calls sent again: {retried:?}");
    let attempts = outcome.report.attempts.len();
    assert_eq!(attempts, 1, "the run's attempts");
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
