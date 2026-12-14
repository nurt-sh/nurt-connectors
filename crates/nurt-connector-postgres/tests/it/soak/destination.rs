//! The destination's soak: a growing log followed, read incrementally, into an append table and a
//! merge table.
//!
//! Throughout, the destination holds no more connections than its writers and its session's, and
//! no staging table more rows than the log writes in half a minute, nor more than
//! [`STAGING_BYTES`]; at the end, each table holds every offset the run committed once, each with
//! its value, and nothing else, and each staging table no row.

use std::collections::BTreeMap;
use std::time::Duration;

use connectors_testkit::{Database, Postgres};
use nurt::{
    Commit, Connector, Pipeline, PipelineBuilder, ReadMode, RunStatus, Side, Stream, Until,
    WriteMode,
};
use nurt_connector::PartitionId;
use nurt_connector_reference::log;
use serde_json::json;

use super::{COMMITTED_EVERY, Counted, READ_BACK, Sampled, Soaked, soaked, soaking, staging};
use crate::destination::loads::host;
use crate::{ID, config};

/// The seed of the log's messages.
const SEED: u64 = 23;

/// The destination's writers: its pool holds at most this many connections, beside its session's.
const WRITERS: u16 = 2;

/// The partitions of each stream, which the engine's writers share.
const PARTITIONS: u32 = 4;

/// Messages each partition gains a second: 1,000 rows a second into each table, some
/// 3.6 million an hour.
const PER_SECOND: u64 = 250;

/// The most rows a staging table holds at once: what the log writes into its table in half a
/// minute, sixty commits' worth, which a staging no commit cleared passes in the soak's first
/// minute, and an hour's leak many times over.
const STAGED_LIMIT: i64 = 30_000;

/// The most bytes a staging table takes at once: four times the most measured, rounded up to a
/// power of two.
///
/// A commit of the soak's few hundred rows deletes them from staging rather than emptying it, and
/// leaves them dead for autovacuum, which visits a minute apart. Each figure counts a table's
/// index among its bytes, and each soak ran on Postgres 18 beside the source's soak, on
/// 2026-12-14:
///
/// - the night's hour on CI's runner, ubuntu-24.04, nightly run 49185248273: the largest staging
///   table at any sample took 21,528,576 bytes, and none held more than 1,576 rows;
/// - a `just soak` of 120 s on a laptop: the largest took 15,343,616 bytes, the merge's, as its
///   size at the end shows, and none held more than 567 rows.
///
/// An hour of rows left dead would still take hundreds of MiB.
const STAGING_BYTES: i64 = 128 << 20;

/// The streams, each into a table of its name: one appended, one merged by its key.
const STREAMS: [&str; 2] = ["appended", "merged"];

/// The pipeline: the log's two streams, followed until it is stopped, into `database`.
fn following(database: &Database) -> PipelineBuilder {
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
    let destination = Side::new(Connector::new(ID)).config(config);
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

/// Asserts that no staging table held more rows than [`STAGED_LIMIT`], nor took more bytes than
/// [`STAGING_BYTES`], as `sampled` saw them, and that `left`, the staging tables as the run
/// stopped, one a stream, hold no row.
fn staging_bounded(sampled: &Sampled, left: &[(String, i64, i64)]) {
    assert!(
        sampled.staged <= STAGED_LIMIT,
        "a staging table held {} rows, more than {STAGED_LIMIT}",
        sampled.staged
    );
    assert!(
        sampled.staging_bytes <= STAGING_BYTES,
        "a staging table took {} bytes, more than {STAGING_BYTES}",
        sampled.staging_bytes
    );
    assert_eq!(left.len(), STREAMS.len(), "the staging tables: {left:?}");
    let staged: Vec<i64> = left.iter().map(|(_, rows, _)| *rows).collect();
    assert_eq!(
        staged,
        [0, 0],
        "rows left in staging as the run stopped: {left:?}"
    );
}

/// Asserts that each table of `database` holds every offset of each partition of its stream once,
/// each partition kept up with the log through `soaking`: how many rows they hold.
async fn every_offset_once(database: &Database, soaking: Duration) -> u64 {
    let mut landed = 0;
    for stream in STREAMS {
        let heads = verified(database, stream).await;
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
    landed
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
    let watched = (&database, Counted::Role(&database.user));
    let soak = (&host(), following(&database));
    let Soaked {
        outcome,
        sampled,
        commits,
        missed,
        stopped_on: (),
    } = soaked(soak, watched, tokio::time::sleep(soaking)).await;
    assert_eq!(outcome.status(), RunStatus::Stopped, "{:?}", outcome.error);
    let limit = i64::from(WRITERS) + 1;
    let admin = database.admin().await;
    let left = staging(&admin).await;
    eprintln!(
        "soak of the destination: {soaking:?}, {} commits ({commits} told, {missed} events \
         missed), {} rows; at most {} connections of {limit}, {:?} after the first commit, in {} \
         samples; at most {} rows and {} bytes a staging table, of {STAGED_LIMIT} and \
         {STAGING_BYTES}; staging at the end {left:?}",
        outcome.report.commits,
        outcome.report.rows,
        sampled.most,
        sampled.at,
        sampled.samples,
        sampled.staged,
        sampled.staging_bytes,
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
    staging_bounded(&sampled, &left);
    let landed = every_offset_once(&database, soaking).await;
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
