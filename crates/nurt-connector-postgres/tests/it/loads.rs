//! Loads through the engine's facade: a pipeline of a reference source and the destination, run
//! in this process, and the table it leaves read by SQL as the database's superuser and compared
//! with what the source's own model says.
//!
//! The destination is never told a stream's read mode, only its write mode and what each commit
//! carries, so its loads are tested by write mode: append, replace and merge here, history,
//! change merges and the change log in `changes`, nested values in `nested`. A read mode is
//! chosen where a write mode's test needs one: incremental where a second run resumes, continuous
//! where commits fall due on a clock. The cells of read mode by write mode that no code of the
//! destination tells apart are the engine's to test; a continuous incremental read into an
//! append table and a merge table, for as long as a pipeline runs, is the soak's (`soak`).

mod changes;
mod differential;
mod identities;
mod nested;
mod publications;
mod shared;

use std::future::IntoFuture;
use std::ops::Range;
use std::time::Duration;

use connectors_testkit::{Database, Postgres};
use nurt::{
    Commit, Connector, Event, EventKind, Host, Outcome, Pipeline, PipelineBuilder, ReadMode,
    RunStatus, Side, StopMode, Stream, Until, WriteMode,
};
use nurt_connector::PartitionId;
use nurt_connector_postgres::PostgresDestination;
use nurt_connector_reference::{
    ChangesSource, FilesSource, GeneratorSource, LogSource, MemorySource, log,
};
use nurt_testkit::draw::mix;
use serde_json::{Value, json};

use super::config;

/// A host running the reference sources and the destination in its own process.
pub(super) fn host() -> Host {
    Host::new()
        .source::<GeneratorSource>()
        .source::<ChangesSource>()
        .source::<FilesSource>()
        .source::<LogSource>()
        .source::<MemorySource>()
        .destination::<PostgresDestination>()
}

/// The destination, loading into `database`.
pub(super) fn destination(database: &Database) -> Side {
    Side::new(Connector::new("sh.nurt.postgres")).config(config(database))
}

/// `work`, which must end within two minutes.
///
/// A run computes on its host's pool, beyond the test's runtime, so each wait is bounded on the
/// real clock.
pub(super) async fn within<F: IntoFuture>(work: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(120), work)
        .await
        .expect("it ends within two minutes")
}

/// Builds `builder` on `host`, and runs the pipeline once to its end.
pub(super) async fn run(host: &Host, builder: PipelineBuilder) -> Outcome {
    let pipeline = within(builder.build(host))
        .await
        .expect("the pipeline builds");
    within(pipeline.start()).await
}

/// `outcome`, of a run that succeeded.
pub(super) fn succeeded(outcome: Outcome) -> Outcome {
    assert_eq!(
        outcome.status(),
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    outcome
}

/// The generator under `seed`, making `streams`, each a name and how many rows it holds, in four
/// partitions.
pub(super) fn generator(seed: u64, streams: &[(&str, u64)]) -> Side {
    let streams: Vec<Value> = streams
        .iter()
        .map(|(name, rows)| {
            json!({ "name": name, "rows": rows, "partitions": 4, "batch_rows": 250 })
        })
        .collect();
    Side::new(Connector::new("sh.nurt.generator"))
        .config(json!({ "seed": seed, "streams": streams }))
}

/// A row of a generated table: its id, value and name.
pub(super) type Generated = (i64, i64, String);

/// The rows the generator makes of `ids` under `seed`, as it documents them: each id, the
/// `SplitMix64` hash of the seed and the id, which the testkit's `mix` is, and `row-<id>`.
pub(super) fn generated(seed: u64, ids: Range<u64>) -> Vec<Generated> {
    ids.map(|id| {
        let value = mix(seed ^ id).cast_signed();
        (id.cast_signed(), value, format!("row-{id}"))
    })
    .collect()
}

/// Each row of the generated table `table` in `database`, by id and value.
pub(super) async fn generated_rows(database: &Database, table: &str) -> Vec<Generated> {
    let sql = format!("SELECT id, value, name FROM \"{table}\" ORDER BY id, value");
    database
        .admin()
        .await
        .query(&sql, &[])
        .await
        .expect("the table reads")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

/// The columns of `table` in `database` that the stream gave it, the destination's own left
/// out, in order, as `format_type` prints their types.
async fn columns(database: &Database, table: &str) -> Vec<(String, String)> {
    database
        .admin()
        .await
        .query(
            "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod) \
             FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
             WHERE c.relname = $1 AND c.relnamespace = 'public'::regnamespace \
             AND a.attnum > 0 AND NOT a.attisdropped AND a.attname NOT LIKE '\\_nurt\\_%' \
             ORDER BY a.attnum",
            &[&table],
        )
        .await
        .expect("the catalog answers")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// The names of the relations of `database` that are like `pattern`, sorted.
async fn relations(database: &Database, pattern: &str) -> Vec<String> {
    database
        .admin()
        .await
        .query(
            "SELECT relname::text FROM pg_class WHERE relname LIKE $1 \
             AND relnamespace = 'public'::regnamespace ORDER BY relname",
            &[&pattern],
        )
        .await
        .expect("the catalog answers")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// The log source under `seed`, keeping its offsets in the consumer group `group`, whose only
/// stream is `stream`.
fn logs(seed: u64, group: &str, stream: &Value) -> Side {
    Side::new(Connector::new("sh.nurt.log"))
        .config(json!({ "seed": seed, "group": group, "streams": [stream] }))
}

/// A message of a log's table: its partition, offset and value.
type Message = (String, i64, String);

/// The messages the log stream `stream` holds under `seed`, as the source documents them: those
/// before `heads[p]` of each partition `p`, sorted.
fn logged(seed: u64, stream: &str, heads: &[u64]) -> Vec<Message> {
    let mut messages = Vec::new();
    for (index, head) in heads.iter().enumerate() {
        let name = format!("p{index}");
        let partition = PartitionId::parse(&name).expect("a partition id");
        for offset in 0..*head {
            let value = log::message(seed, stream, &partition, offset);
            messages.push((name.clone(), offset.cast_signed(), value));
        }
    }
    messages.sort();
    messages
}

/// Each message of the log's table `table` in `database`, sorted.
async fn messages(database: &Database, table: &str) -> Vec<Message> {
    let sql = format!(
        "SELECT \"partition\", \"offset\", \"value\" FROM \"{table}\" \
         ORDER BY \"partition\", \"offset\", \"value\""
    );
    database
        .admin()
        .await
        .query(&sql, &[])
        .await
        .expect("the table reads")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

/// The head of each of `partitions` partitions of the log stream `stream` under `seed`, as its
/// table in `database` holds them: the offsets before it, each once, and no other.
async fn heads(database: &Database, seed: u64, (stream, partitions): (&str, u64)) -> Vec<u64> {
    let held = messages(database, stream).await;
    let heads: Vec<u64> = (0..partitions)
        .map(|index| {
            let name = format!("p{index}");
            let count = held.iter().filter(|message| message.0 == name).count();
            u64::try_from(count).expect("a count of messages")
        })
        .collect();
    assert_eq!(held, logged(seed, stream, &heads), "each offset once");
    heads
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_loads_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    // Read in full, a second run appends every row again.
    let full = || {
        Pipeline::builder(
            "appended",
            generator(1, &[("events", 300)]),
            destination(&database),
        )
        .stream(Stream::new("events"))
    };
    succeeded(run(&host, full()).await);
    let once = generated(1, 0..300);
    assert_eq!(generated_rows(&database, "events").await, once);
    succeeded(run(&host, full()).await);
    let twice: Vec<Generated> = once
        .iter()
        .flat_map(|row| [row.clone(), row.clone()])
        .collect();
    assert_eq!(generated_rows(&database, "events").await, twice);
    // Read incrementally, a second run finds nothing past the log's head, and commits no row.
    let stream = json!({ "name": "messages", "partitions": 2, "messages": 120, "bounded": true });
    let incremental = || {
        Pipeline::builder(
            "logged",
            logs(2, "appended", &stream),
            destination(&database),
        )
        .stream(Stream::new("messages").read(ReadMode::Incremental))
    };
    let first = succeeded(run(&host, incremental()).await);
    assert_eq!(first.report.rows, 240);
    let expected = logged(2, "messages", &[120, 120]);
    assert_eq!(messages(&database, "messages").await, expected);
    let second = succeeded(run(&host, incremental()).await);
    assert_eq!(second.report.rows, 0, "{:?}", second.report);
    assert_eq!(messages(&database, "messages").await, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replace_swaps_the_table_whole() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    let replaced = |seed: u64, rows: u64| {
        Pipeline::builder(
            "replaced",
            generator(seed, &[("events", rows)]),
            destination(&database),
        )
        .stream(Stream::new("events").write(WriteMode::Replace))
    };
    succeeded(run(&host, replaced(3, 200)).await);
    assert_eq!(
        generated_rows(&database, "events").await,
        generated(3, 0..200)
    );
    // Fewer rows of other values: none of the first run's is left.
    succeeded(run(&host, replaced(4, 50)).await);
    assert_eq!(
        generated_rows(&database, "events").await,
        generated(4, 0..50)
    );
    let generations = relations(&database, "\\_nurt\\_generation\\_%").await;
    assert_eq!(generations, [] as [String; 0], "a generation is left");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merge_keeps_one_row_a_key() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    let merged = |seed: u64, rows: u64| {
        Pipeline::builder(
            "merged",
            generator(seed, &[("events", rows)]),
            destination(&database),
        )
        .stream(Stream::new("events").write(WriteMode::merge(["id"])))
    };
    succeeded(run(&host, merged(5, 300)).await);
    assert_eq!(
        generated_rows(&database, "events").await,
        generated(5, 0..300)
    );
    // Values of another seed: the keys both runs read take the second's, the rest are added.
    succeeded(run(&host, merged(6, 500)).await);
    assert_eq!(
        generated_rows(&database, "events").await,
        generated(6, 0..500)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_continuous_run_commits_and_stops() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    // Two partitions of a log that grows by forty messages a second.
    let stream = json!({ "name": "ticks", "partitions": 2, "messages": 10, "per_second": 40 });
    let followed = |until: Until| {
        Pipeline::builder(
            "continuous",
            logs(9, "continuous", &stream),
            destination(&database),
        )
        .stream(Stream::new("ticks").read(ReadMode::Incremental))
        .commit(Commit::new().every(Duration::from_millis(200)))
        .until(until)
    };
    let pipeline = within(followed(Until::Forever).build(&host))
        .await
        .expect("the pipeline builds");
    let following = pipeline.start();
    let (mut events, control) = (following.events(), following.control());
    let watching = tokio::spawn(async move {
        let mut commits = 0;
        while let Some(event) = events.next().await {
            if let Ok(Event {
                kind: EventKind::Committed { .. },
                ..
            }) = event
            {
                commits += 1;
                if commits == 3 {
                    control.stop(StopMode::AfterCommit);
                }
            }
        }
    });
    let outcome = within(following).await;
    within(watching).await.expect("the watcher ends");
    assert_eq!(outcome.status(), RunStatus::Stopped, "{:?}", outcome.error);
    assert!(outcome.report.commits >= 3, "{:?}", outcome.report);
    let stopped = heads(&database, 9, ("ticks", 2)).await;
    // The log grows while no run reads it; a second run reads on from where the first stopped.
    tokio::time::sleep(Duration::from_millis(250)).await;
    succeeded(run(&host, followed(Until::Exhausted)).await);
    let later = heads(&database, 9, ("ticks", 2)).await;
    assert!(
        later
            .iter()
            .zip(&stopped)
            .all(|(later, stopped)| later > stopped),
        "{stopped:?} then {later:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schema_evolves() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    // The engine types a column by what its source sends: the generator's types never change, and
    // a column a hint fixes never widens, so a file of JSON lines, which the engine types by the
    // numbers as written, evolves.
    let files = tempfile::tempdir().expect("a temporary directory");
    let lines = files.path().join("events.jsonl");
    let evolving = || {
        let source =
            Side::new(Connector::new("sh.nurt.files")).config(json!({ "root": files.path() }));
        Pipeline::builder("evolving", source, destination(&database)).stream(Stream::new("events"))
    };
    let declared = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(name, declared)| ((*name).to_owned(), (*declared).to_owned()))
            .collect()
    };
    // An integer past the signed 64-bit range is a decimal of twenty digits.
    let first = r#"{"id": 1, "amount": 18446744073709551615}"#;
    std::fs::write(&lines, format!("{first}\n")).expect("the file is written");
    succeeded(run(&host, evolving()).await);
    let narrow = [("id", "bigint"), ("amount", "numeric(20,0)")];
    assert_eq!(columns(&database, "events").await, declared(&narrow));
    // One of thirty-one digits widens it to thirty-eight in place; the second run's new column is
    // added after the others.
    let second = r#"{"id": 2, "amount": 1000000000000000000000000000000, "note": "second"}"#;
    std::fs::write(&lines, format!("{second}\n")).expect("the file is written");
    succeeded(run(&host, evolving()).await);
    let widened = [
        ("id", "bigint"),
        ("amount", "numeric(38,0)"),
        ("note", "text"),
    ];
    assert_eq!(columns(&database, "events").await, declared(&widened));
    let held: Vec<(i64, String, Option<String>)> = database
        .admin()
        .await
        .query("SELECT id, amount::text, note FROM events ORDER BY id", &[])
        .await
        .expect("the table reads")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    let sent = [
        (1, "18446744073709551615".to_owned(), None),
        (
            2,
            "1000000000000000000000000000000".to_owned(),
            Some("second".to_owned()),
        ),
    ];
    assert_eq!(held, sent);
}
