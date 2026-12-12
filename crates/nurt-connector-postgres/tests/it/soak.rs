//! The soak: one pipeline following a growing log, read incrementally, into an append table and a
//! merge table, committing every half second for as long as `NURT_SOAK_SECONDS` says, a minute
//! where it is unset.
//!
//! Throughout, the destination holds no more connections than its writers and its session's; at
//! the end, each table holds every offset the run committed once, each with its value, and nothing
//! else. It shows what grows with each commit, as connections do, and only over time; it runs on
//! the real clock for as long as it is asked to, so the suite leaves it out, and `just soak` runs
//! it, nightly for an hour.

use std::collections::BTreeMap;
use std::pin::pin;
use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres};
use nurt::{
    Commit, Connector, Event, EventKind, Outcome, Pipeline, ReadMode, RunStatus, Side, StopMode,
    Stream, Until, WriteMode,
};
use nurt_connector::PartitionId;
use nurt_connector_reference::log;
use serde_json::json;
use tokio::sync::watch;
use tokio_postgres::Client;

use super::destination::loads::host;
use super::{config, within};

/// The seed of the log's messages.
const SEED: u64 = 23;

/// The destination's writers: its pool holds at most this many connections, beside its session's.
const WRITERS: u16 = 2;

/// The partitions of each stream, which the engine's writers share.
const PARTITIONS: u32 = 4;

/// Messages each partition gains a second: 1,000 rows a second into each table, some
/// 3.6 million an hour.
const PER_SECOND: u64 = 250;

/// How often a commit falls due.
const COMMITTED_EVERY: Duration = Duration::from_millis(500);

/// How often the destination's connections are counted.
const SAMPLED_EVERY: Duration = Duration::from_millis(250);

/// How long the run has to stop once asked, its last commit included.
const STOPPING: Duration = Duration::from_secs(120);

/// The rows a table is read back in at a time, so that an hour's rows are never held at once.
const READ_BACK: i32 = 10_000;

/// The streams, each into a table of its name: one appended, one merged by its key.
const STREAMS: [&str; 2] = ["appended", "merged"];

/// How long the soak loads: `NURT_SOAK_SECONDS`, or a minute where it is unset.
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

/// The pipeline: the log's two streams, followed until it is stopped, into `database`.
fn following(database: &Database) -> nurt::PipelineBuilder {
    let streams: Vec<_> = STREAMS
        .iter()
        .map(|name| {
            json!({ "name": name, "partitions": PARTITIONS, "messages": 0, "per_second": PER_SECOND })
        })
        .collect();
    let source = Side::new(Connector::new("sh.nurt.log"))
        .config(json!({ "seed": SEED, "group": "soak", "streams": streams }));
    let mut config = config(database);
    config["writers"] = json!(WRITERS);
    let destination = Side::new(Connector::new("sh.nurt.postgres")).config(config);
    Pipeline::builder("soak", source, destination)
        .stream(Stream::new(STREAMS[0]).read(ReadMode::Incremental))
        .stream(
            Stream::new(STREAMS[1])
                .read(ReadMode::Incremental)
                .write(WriteMode::merge(["partition", "offset"])),
        )
        .commit(Commit::new().every(COMMITTED_EVERY))
        .until(Until::Forever)
}

/// The destination's connections to `database` the server holds now: those of its role.
async fn connections(admin: &Client, database: &Database) -> i64 {
    admin
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND usename = $2",
            &[&database.name, &database.user],
        )
        .await
        .expect("the server's activity reads")
        .get(0)
}

/// What the sampling saw: how many samples, the most connections in one, and when it was.
#[derive(Debug, Default)]
struct Sampled {
    samples: u64,
    most: i64,
    at: Duration,
}

/// Counts the destination's connections every [`SAMPLED_EVERY`] from the run's first commit,
/// which `committed` tells, until `ended` does.
async fn sampling(
    database: &Database,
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
        let held = connections(&admin, database).await;
        sampled.samples += 1;
        if held > sampled.most {
            (sampled.most, sampled.at) = (held, began.elapsed());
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

/// The head of each partition of the log's table `stream` in `database`, where its offsets end.
///
/// The table is read back [`READ_BACK`] rows at a time and held to the source's model: each
/// partition holds its offsets from 0 up, each once and with its value, and nothing else.
async fn verified(database: &Database, stream: &str) -> BTreeMap<String, u64> {
    let mut admin = database.admin().await;
    let reading = admin.transaction().await.expect("a transaction begins");
    let sql = format!(
        "SELECT \"partition\", \"offset\", \"value\" FROM \"{stream}\" \
         ORDER BY \"partition\", \"offset\""
    );
    let statement = reading.prepare(&sql).await.expect("the read prepares");
    let portal = reading.bind(&statement, &[]).await.expect("the read binds");
    let mut heads: BTreeMap<String, u64> = BTreeMap::new();
    loop {
        let rows = reading
            .query_portal(&portal, READ_BACK)
            .await
            .expect("the table reads");
        if rows.is_empty() {
            return heads;
        }
        for row in rows {
            let (partition, offset, value): (String, i64, String) =
                (row.get(0), row.get(1), row.get(2));
            let head = heads.entry(partition.clone()).or_default();
            assert_eq!(
                u64::try_from(offset).ok(),
                Some(*head),
                "{stream}: partition {partition} holds its offsets from 0 up, each once"
            );
            let id = PartitionId::parse(&partition).expect("a partition id");
            let expected = log::message(SEED, stream, &id, *head);
            assert_eq!(value, expected, "{stream}: {partition} at {offset}");
            *head += 1;
        }
    }
}

/// The sizes, in bytes, of the staging tables of `database`, by name.
async fn staging_sizes(database: &Database) -> Vec<(String, i64)> {
    database
        .admin()
        .await
        .query(
            "SELECT relname::text, pg_total_relation_size(oid) FROM pg_class \
             WHERE relname LIKE '\\_nurt\\_staging\\_\\_%' AND relkind = 'r' ORDER BY relname",
            &[],
        )
        .await
        .expect("the catalog answers")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// Follows the log for `soaking`, then stops after a commit: how the run ended, what the
/// sampling saw, and how many commits it told and events it missed.
async fn soaked(database: &Database, soaking: Duration) -> (Outcome, Sampled, (u64, u64)) {
    let pipeline = within(following(database).build(&host()))
        .await
        .expect("the pipeline builds");
    let run = pipeline.start();
    let (events, control) = (run.events(), run.control());
    let (committed, first) = watch::channel(false);
    let (ending, ended) = watch::channel(false);
    let running = async {
        let mut run = pin!(run);
        tokio::select! {
            biased;
            outcome = &mut run => panic!("the run ended before its soak did: {:?}", outcome.error),
            () = tokio::time::sleep(soaking) => {}
        }
        control.stop(StopMode::AfterCommit);
        let outcome = tokio::time::timeout(STOPPING, run)
            .await
            .unwrap_or_else(|_| panic!("the run did not stop within {STOPPING:?} of being asked"));
        ending.send_replace(true);
        outcome
    };
    tokio::join!(
        running,
        sampling(database, first, ended),
        telling(events, committed)
    )
}

// The real clock: the log grows as time passes, and commits fall due on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "loads for as long as NURT_SOAK_SECONDS says; run it with `just soak`"]
async fn a_followed_log_lands_every_offset_once_on_a_bounded_pool() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let soaking = soaking();
    let (outcome, sampled, (commits, missed)) = soaked(&database, soaking).await;
    assert_eq!(outcome.status(), RunStatus::Stopped, "{:?}", outcome.error);
    let limit = i64::from(WRITERS) + 1;
    eprintln!(
        "soak: {soaking:?}, {} commits ({commits} told, {missed} events missed), {} rows; at \
         most {} connections of {limit}, {:?} after the first commit, in {} samples; staging \
         {:?} bytes",
        outcome.report.commits,
        outcome.report.rows,
        sampled.most,
        sampled.at,
        sampled.samples,
        staging_sizes(&database).await,
    );
    assert!(
        sampled.most <= limit,
        "the destination held {} connections {:?} after the first commit, more than its {WRITERS} \
         writers and its session's",
        sampled.most,
        sampled.at
    );
    // Not passed for want of looking: the connections were counted, and found.
    assert!(
        sampled.samples > 0 && sampled.most > 0,
        "the sampling saw {sampled:?}"
    );
    let mut landed = 0;
    for stream in STREAMS {
        let heads = verified(&database, stream).await;
        // Each partition kept up with the log, within a tenth of the rate it grows at: the run
        // committed through the soak, not only at its start.
        let least = PER_SECOND * soaking.as_secs() / 10;
        assert_eq!(heads.len(), PARTITIONS as usize, "{stream}: {heads:?}");
        assert!(
            heads.values().all(|head| *head >= least),
            "{stream}: {heads:?}, each at least {least}"
        );
        landed += heads.values().sum::<u64>();
    }
    assert_eq!(
        outcome.report.rows, landed,
        "each row committed is counted once"
    );
    let least = soaking.as_secs() / 10;
    assert!(
        outcome.report.commits >= least.max(2),
        "{} commits in {soaking:?}",
        outcome.report.commits
    );
}
