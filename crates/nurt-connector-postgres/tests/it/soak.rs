//! The soaks, each role's in a module of its name, each a pipeline that runs continuously for as
//! long as `NURT_SOAK_SECONDS` says, a minute where it is unset, committing every half second: the
//! destination's, a growing log followed into an append table and a merge table (`destination`);
//! and the source's, a table followed by its cursor column as a writer grows it (`source`).
//!
//! Each shows what grows with each commit or each read, as connections and staging do, and only
//! over time; each runs on the real clock for as long as it is asked to, so the suite leaves them
//! out, and `just soak` runs them beside each other, each on a database of its own, nightly for an
//! hour. They are here, not under each role's own module, because the shared configuration finds
//! them by `^soak::`, as it finds the faults (`CONTRIBUTING.md`, Layout), and the bar asks a soak
//! of each role under `soak::<role>::`. What both soaks use is here: how long they load, a run
//! soaked until a condition and stopped after a commit ([`soaked`]), and the sampling of its
//! connector's connections, and of staging, throughout.

mod destination;
mod source;

use std::future::Future;
use std::pin::pin;
use std::time::{Duration, Instant};

use connectors_testkit::Database;
use nurt::{Event, EventKind, Host, Outcome, PipelineBuilder, StopMode};
use tokio::sync::watch;
use tokio_postgres::Client;

use super::within;

/// How often a commit falls due.
const COMMITTED_EVERY: Duration = Duration::from_millis(500);

/// How often the connector's connections, and the staging tables, are counted.
const SAMPLED_EVERY: Duration = Duration::from_millis(250);

/// How long a run has to stop once asked, its last commit included.
const STOPPING: Duration = Duration::from_secs(120);

/// The rows a table is read back in at a time, so that an hour's rows are never held at once.
const READ_BACK: i32 = 10_000;

/// How long a soak loads: `NURT_SOAK_SECONDS`, or a minute where it is unset.
fn soaking() -> Duration {
    let seconds = match std::env::var("NURT_SOAK_SECONDS") {
        Err(std::env::VarError::NotPresent) => 60,
        seconds => seconds
            .ok()
            .and_then(|seconds| seconds.parse().ok())
            .expect("NURT_SOAK_SECONDS is a whole number of seconds"),
    };
    Duration::from_secs(seconds)
}

/// Whose connections a soak counts on its database's server: a role's, as the destination's are,
/// or those named by an application, as the source's are.
#[derive(Clone, Copy, Debug)]
enum Counted<'a> {
    /// The connections of this role.
    Role(&'a str),
    /// The connections that name themselves by this application.
    Application(&'a str),
}

/// The connections to `database` the server holds now that `counted` names.
async fn connections(admin: &Client, database: &Database, counted: Counted<'_>) -> i64 {
    let (sql, name) = match counted {
        Counted::Role(role) => (
            "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND usename = $2",
            role,
        ),
        Counted::Application(application) => (
            "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND application_name = $2",
            application,
        ),
    };
    admin
        .query_one(sql, &[&database.name, &name])
        .await
        .expect("the server's activity reads")
        .get(0)
}

/// Each staging table of the database `admin` is connected to: its name, how many rows it holds,
/// and how many bytes it takes, as `pg_total_relation_size` counts them, its index among them.
async fn staging(admin: &Client) -> Vec<(String, i64, i64)> {
    let tables = admin
        .query(
            "SELECT relname::text, pg_total_relation_size(oid) FROM pg_class \
             WHERE relname LIKE '\\_nurt\\_staging\\_\\_%' AND relkind = 'r' ORDER BY relname",
            &[],
        )
        .await
        .expect("the catalog answers");
    let mut staging = Vec::with_capacity(tables.len());
    for table in tables {
        let (name, bytes): (String, i64) = (table.get(0), table.get(1));
        let sql = format!("SELECT count(*) FROM \"{name}\"");
        let row = admin.query_one(&sql, &[]).await;
        let rows: i64 = row.expect("the staging is counted").get(0);
        staging.push((name, rows, bytes));
    }
    staging
}

/// What the sampling saw: how many samples, the most connections in one, and when it was; and the
/// most rows and bytes a staging table held in one.
#[derive(Debug, Default)]
struct Sampled {
    samples: u64,
    most: i64,
    at: Duration,
    staged: i64,
    staging_bytes: i64,
}

/// What a soak watches: the database whose connections it counts, and whose they are.
type Watched<'a> = (&'a Database, Counted<'a>);

/// Counts the connections of `database` that `counted` names, and its staging tables, none of a
/// source's database, every [`SAMPLED_EVERY`] from the run's first commit, which `committed`
/// tells, until `ended` does.
async fn sampling(
    (database, counted): Watched<'_>,
    mut committed: watch::Receiver<bool>,
    mut ended: watch::Receiver<bool>,
) -> Sampled {
    let admin = database.admin().await;
    let mut sampled = Sampled::default();
    // From the first commit, when the connection the pipeline's check made has long ended.
    tokio::select! {
        biased;
        _ = ended.wait_for(|ended| *ended) => return sampled,
        first = committed.wait_for(|committed| *committed) => {
            first.expect("the events are read until the run ends");
        }
    }
    let began = Instant::now();
    let mut every = tokio::time::interval(SAMPLED_EVERY);
    loop {
        tokio::select! {
            biased;
            _ = ended.wait_for(|ended| *ended) => return sampled,
            _ = every.tick() => {}
        }
        let held = connections(&admin, database, counted).await;
        sampled.samples += 1;
        if held > sampled.most {
            (sampled.most, sampled.at) = (held, began.elapsed());
        }
        for (_, rows, bytes) in staging(&admin).await {
            sampled.staged = sampled.staged.max(rows);
            sampled.staging_bytes = sampled.staging_bytes.max(bytes);
        }
    }
}

/// Reads the run's events to their end, telling `committed` at its first commit; how many
/// commits it told, and how many events it missed.
async fn telling(mut events: nurt::Events, committed: watch::Sender<bool>) -> (u64, u64) {
    let (mut commits, mut missed) = (0, 0);
    while let Some(event) = events.next().await {
        match event {
            Ok(Event {
                kind: EventKind::Committed { .. },
                ..
            }) => {
                commits += 1;
                committed.send_replace(true);
            }
            Ok(_) => {}
            // A reader so far behind has missed commits among the rest.
            Err(lagged) => {
                missed += lagged.dropped;
                committed.send_replace(true);
            }
        }
    }
    (commits, missed)
}

/// What a soaked run came to: how it ended, what the sampling of what it watched saw, how many
/// commits it told and events it missed, and what the condition it was stopped on gave.
struct Soaked<T> {
    outcome: Outcome,
    sampled: Sampled,
    commits: u64,
    missed: u64,
    stopped_on: T,
}

/// Builds `builder` on `host` and runs it until `stop` comes to what it gives, then stops it after
/// a commit, sampling `watched` throughout.
async fn soaked<T>(
    (host, builder): (&Host, PipelineBuilder),
    watched: Watched<'_>,
    stop: impl Future<Output = T>,
) -> Soaked<T> {
    let pipeline = within(builder.build(host))
        .await
        .expect("the pipeline builds");
    let run = pipeline.start();
    let (events, control) = (run.events(), run.control());
    let (committed, first) = watch::channel(false);
    let (ending, ended) = watch::channel(false);
    let running = async {
        let mut run = pin!(run);
        let stopped_on = tokio::select! {
            biased;
            outcome = &mut run => panic!("the run ended before its soak did: {:?}", outcome.error),
            stopped_on = stop => stopped_on,
        };
        control.stop(StopMode::AfterCommit);
        let outcome = tokio::time::timeout(STOPPING, run)
            .await
            .unwrap_or_else(|_| panic!("the run did not stop within {STOPPING:?} of being asked"));
        ending.send_replace(true);
        (outcome, stopped_on)
    };
    let ((outcome, stopped_on), sampled, (commits, missed)) = tokio::join!(
        running,
        sampling(watched, first, ended),
        telling(events, committed)
    );
    Soaked {
        outcome,
        sampled,
        commits,
        missed,
        stopped_on,
    }
}
