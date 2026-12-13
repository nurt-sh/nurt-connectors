//! The soaks, one for each role, each a pipeline that runs continuously for as long as
//! `NURT_SOAK_SECONDS` says, a minute where it is unset, committing every half second:
//!
//! - the destination's, a growing log followed, read incrementally, into an append table and a
//!   merge table. Throughout, the destination holds no more connections than its writers and its
//!   session's, and no staging table more rows than the log writes in half a minute, nor more than
//!   [`STAGING_BYTES`]; at the end, each table holds every offset the run committed once, each with
//!   its value, and nothing else, and each staging table no row;
//! - the source's, a table followed as a writer grows it, read incrementally by its cursor column,
//!   a key that only grows, into an append table. Throughout, the source holds no more connections
//!   than its readers. Once the soak's time is up the writer stops, and the run goes on until the
//!   table it lands holds the writer's last key, within [`CATCH_UP`]; then it stops, and the table
//!   holds every key from the first to the writer's last once, each with its body, and nothing
//!   else.
//!
//! Each shows what grows with each commit or each read, as connections and staging do, and only
//! over time; each runs on the real clock for as long as it is asked to, so the suite leaves them
//! out, and `just soak` runs them beside each other, each on a database of its own, nightly for an
//! hour.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres};
use nurt::{
    Commit, Connector, Event, EventKind, Host, Outcome, Pipeline, PipelineBuilder, ReadMode,
    RunStatus, Side, StopMode, Stream, Until, WriteMode,
};
use nurt_connector::PartitionId;
use nurt_connector_postgres::{PostgresDestination, PostgresSource};
use nurt_connector_reference::log;
use serde_json::json;
use tokio::sync::{oneshot, watch};
use tokio_postgres::Client;

use super::destination::loads::{destination, host};
use super::{ID, config, within};

/// The seed of the log's messages.
const SEED: u64 = 23;

/// The destination's writers: its pool holds at most this many connections, beside its session's.
const WRITERS: u16 = 2;

/// The partitions of each stream, which the engine's writers share.
const PARTITIONS: u32 = 4;

/// Messages each partition gains a second: 1,000 rows a second into each table, some
/// 3.6 million an hour.
const PER_SECOND: u64 = 250;

/// The most rows a staging table of the destination's soak holds at once: what the log writes into
/// its table in half a minute, sixty commits' worth, which a staging no commit cleared passes in
/// the soak's first minute, and an hour's leak many times over.
const STAGED_LIMIT: i64 = 30_000;

/// The most bytes a staging table of the destination's soak takes at once.
///
/// A commit of the soak's few hundred rows deletes them from staging rather than emptying it, and
/// leaves them dead for autovacuum, whose visits come a minute apart: a minute of the log's rows,
/// dead and live, takes some ten MiB with its index. This is several times that, and an hour of
/// rows left dead takes hundreds of MiB.
const STAGING_BYTES: i64 = 64 << 20;

/// How often a commit falls due.
const COMMITTED_EVERY: Duration = Duration::from_millis(500);

/// How often the connector's connections, and the destination's staging, are counted.
const SAMPLED_EVERY: Duration = Duration::from_millis(250);

/// How long the run has to stop once asked, its last commit included.
const STOPPING: Duration = Duration::from_secs(120);

/// The rows a table is read back in at a time, so that an hour's rows are never held at once.
const READ_BACK: i32 = 10_000;

/// The streams, each into a table of its name: one appended, one merged by its key.
const STREAMS: [&str; 2] = ["appended", "merged"];

/// The connections the source's soak reads with: its pool holds at most this many.
const READERS: i64 = 2;

/// The name the server shows for the source's connections.
const APPLICATION: &str = "nurt-postgres-source";

/// The rows the table the source follows holds as its soak begins.
const INITIAL: i64 = 10_000;

/// How many rows the writer adds to the table the source follows at a time.
const GROWN_EACH: i64 = 25;

/// How often the writer adds them: 250 rows a second, some 900,000 an hour.
const GROWN_EVERY: Duration = Duration::from_millis(100);

/// How long the source's run has, once the writer stopped, to land the writer's last key: four
/// minutes.
///
/// A following run reads a table by its cursor column again only as the engine plans its streams
/// again, every 60 s, an interval the facade does not let a test set (D70): so the writer's last
/// rows land with the first plan after they commit, at most a minute on, read in under a second
/// and committed within the half second after. Four minutes leave three plans more beside that
/// first one, for a runner the other soak and its server load.
const CATCH_UP: Duration = Duration::from_mins(4);

/// How often the table the source lands is looked at for the writer's last key.
const LOOKED_EVERY: Duration = Duration::from_secs(1);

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

/// The destination's pipeline: the log's two streams, followed until it is stopped, into
/// `database`.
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

/// The source's pipeline: `shop.growing` of `source`, read by its cursor column `id` with
/// [`READERS`] connections and followed until it is stopped, appended to `landing`.
fn following_a_table(source: &Database, landing: &Database) -> PipelineBuilder {
    let mut config = config(source);
    config["schemas"] = json!(["shop"]);
    config["tables"] = json!({ "shop": { "growing": { "cursor": "id" } } });
    config["readers"] = json!(READERS);
    config["batch_rows"] = json!(1000);
    let read = Side::new(Connector::new(ID)).config(config);
    Pipeline::builder("soak-source", read, destination(landing))
        .stream(
            Stream::new("shop.growing")
                .read(ReadMode::Incremental)
                .write(WriteMode::Append),
        )
        .commit(Commit::new().every(COMMITTED_EVERY))
        .until(Until::Forever)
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

/// Counts the connections of `database` that `counted` names, and its staging, every
/// [`SAMPLED_EVERY`] from the run's first commit, which `committed` tells, until `ended` does.
async fn sampling(
    (database, counted): (&Database, Counted<'_>),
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

/// What a soak watches: the database whose connections it counts, and whose they are.
type Watched<'a> = (&'a Database, Counted<'a>);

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
        "soak: {soaking:?}, {} commits ({commits} told, {missed} events missed), {} rows; at \
         most {} connections of {limit}, {:?} after the first commit, in {} samples; at most {} \
         rows and {} bytes a staging table, of {STAGED_LIMIT} and {STAGING_BYTES}; staging at \
         the end {left:?}",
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
    let tables: Vec<&str> = left.iter().map(|(name, _, _)| name.as_str()).collect();
    assert_eq!(tables.len(), STREAMS.len(), "the staging tables: {left:?}");
    let staged: Vec<i64> = left.iter().map(|(_, rows, _)| *rows).collect();
    assert_eq!(
        staged,
        [0, 0],
        "rows left in staging as the run stopped: {left:?}"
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

/// Makes `shop.growing` in `database`, the role's, keyed and read by `id`, of [`INITIAL`] rows,
/// each with its body, its key's `md5`.
async fn growable(database: &Database) {
    database.schema("shop").await;
    database
        .execute(&format!(
            "CREATE TABLE shop.growing (id bigint PRIMARY KEY, body text NOT NULL); \
             INSERT INTO shop.growing SELECT i, md5(i::text) \
                 FROM generate_series(1, {INITIAL}) AS i; \
             ALTER TABLE shop.growing OWNER TO \"{}\"",
            database.user
        ))
        .await;
}

/// Adds [`GROWN_EACH`] rows to `shop.growing` of `database` every [`GROWN_EVERY`], in one session
/// that commits each insert as one transaction, so its keys only grow as they commit, as a cursor
/// column's values must; until `stopping` says the soak's time is up. The table's last key then,
/// which is how many rows it holds.
async fn growing(database: &Database, mut stopping: watch::Receiver<bool>) -> i64 {
    let admin = database.admin().await;
    let mut held = INITIAL;
    let mut every = tokio::time::interval(GROWN_EVERY);
    loop {
        tokio::select! {
            biased;
            _ = stopping.wait_for(|stopping| *stopping) => return held,
            _ = every.tick() => {}
        }
        let next = held + GROWN_EACH;
        admin
            .execute(
                "INSERT INTO shop.growing SELECT i, md5(i::text) \
                 FROM generate_series($1::bigint, $2::bigint) AS i",
                &[&(held + 1), &next],
            )
            .await
            .expect("the table grows");
        held = next;
    }
}

/// How many rows `public.shop__growing` of `landing` holds, read back [`READ_BACK`] rows at a time
/// and held to the source's: the keys from 1 up, each once, each with its body, and nothing else.
async fn landed_rows(landing: &Database) -> i64 {
    let mut admin = landing.admin().await;
    let reading = admin.transaction().await.expect("a transaction begins");
    let sql = "SELECT id, body = md5(id::text) FROM public.shop__growing ORDER BY id";
    let statement = reading.prepare(sql).await.expect("the read prepares");
    let portal = reading.bind(&statement, &[]).await.expect("the read binds");
    let mut next = 1;
    loop {
        let rows = reading
            .query_portal(&portal, READ_BACK)
            .await
            .expect("the table reads");
        if rows.is_empty() {
            return next - 1;
        }
        for row in rows {
            let (id, same): (i64, bool) = (row.get(0), row.get(1));
            assert_eq!(id, next, "the keys landed run from 1 up, each once");
            assert!(same, "the row {id} landed with another body");
            next += 1;
        }
    }
}

/// Waits until `public.shop__growing` of `landing` holds the key `last`, the writer's last, looked
/// for every [`LOOKED_EVERY`]: how long it took; a panic, saying the last key it holds, where it
/// does not within [`CATCH_UP`].
async fn caught_up(landing: &Database, last: i64) -> Duration {
    let admin = landing.admin().await;
    let began = Instant::now();
    loop {
        let row = admin
            .query_one("SELECT max(id) FROM public.shop__growing", &[])
            .await
            .expect("the table landed reads");
        let held: Option<i64> = row.get(0);
        if held.is_some_and(|held| held >= last) {
            return began.elapsed();
        }
        assert!(
            began.elapsed() < CATCH_UP,
            "the table landed holds keys up to {held:?} of the writer's last, {last}, {CATCH_UP:?} \
             after the writer stopped"
        );
        tokio::time::sleep(LOOKED_EVERY).await;
    }
}

// The real clock: the writer grows the table as time passes, the engine plans the run's streams
// again on it, and commits fall due on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "loads for as long as NURT_SOAK_SECONDS says; run it with `just soak`"]
async fn source_follows_a_growing_table() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, postgres.database().await);
    growable(&database).await;
    let soaking = soaking();
    let host = Host::new()
        .source::<PostgresSource>()
        .destination::<PostgresDestination>();
    let watched = (&database, Counted::Application(APPLICATION));
    let (stopping, stopped) = watch::channel(false);
    let (told, last) = oneshot::channel();
    // The run stops once the soak's time is up, the writer has stopped, and the table landed holds
    // the writer's last key.
    let stop = async {
        tokio::time::sleep(soaking).await;
        stopping.send_replace(true);
        let last = last.await.expect("the writer tells its last key");
        (last, caught_up(&landing, last).await)
    };
    let writing = async {
        let last = growing(&database, stopped).await;
        told.send(last)
            .expect("the run waits for the writer's last key");
    };
    let soak = (&host, following_a_table(&database, &landing));
    let (soaked, ()) = tokio::join!(soaked(soak, watched, stop), writing);
    let Soaked {
        outcome,
        sampled,
        commits,
        missed,
        stopped_on: (written, catching_up),
    } = soaked;
    assert_eq!(outcome.status(), RunStatus::Stopped, "{:?}", outcome.error);
    let landed = landed_rows(&landing).await;
    eprintln!(
        "soak of the source: {soaking:?}, {} commits ({commits} told, {missed} events missed), \
         {landed} rows landed of {written} written, the writer's last landed {catching_up:?} \
         after it stopped; at most {} connections of {READERS}, {:?} after the first commit, in \
         {} samples",
        outcome.report.commits, sampled.most, sampled.at, sampled.samples,
    );
    assert!(
        sampled.most <= READERS,
        "the source held {} connections {:?} after the first commit, more than its {READERS} \
         readers",
        sampled.most,
        sampled.at
    );
    // Not passed for want of looking: the connections were counted, and found.
    assert!(
        sampled.samples > 0 && sampled.most > 0,
        "the sampling saw {sampled:?}"
    );
    // Every key from the first to the writer's last, each once, as `landed_rows` holds them.
    assert_eq!(landed, written, "the rows landed, of the rows written");
    assert_eq!(
        outcome.report.rows,
        u64::try_from(landed).expect("a count"),
        "each row committed is counted once"
    );
}
