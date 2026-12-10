//! A table read by its cursor column: one partition, `cursor:<tag>:<column>`, read in the column's
//! order and then its key's, checkpointed only between rows of different values, by the type's
//! own equality, and read again from its last checkpoint, which every read that reads a row ends
//! at.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use connectors_testkit::{Database, Postgres};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::limits::MIN_CURSOR_BYTES;
use nurt_connector::{
    ConnectorErrorKind, Cursor, Exclusion, LIMIT_EXCEEDED, Limits, Partition, PartitionId,
    PartitionState, Push, ReadMode, ReadRequest, Source, SourceEvent, StreamState,
    admitted_partition_channel, partition_channel,
};
use serde_json::{Value, json};
use tokio::time;
use tokio_postgres::Client;

use super::reads::Lowered;
use super::{
    MOVABLE, Read, connected, drained, given, named_once, names, numbers, range, read, stream,
};

/// The partition of `public`.`name`, read by its cursor column, as a plan of it from empty state
/// names it: `cursor:<tag>:<column>`.
async fn by(source: &dyn Source, name: &str) -> String {
    let mut ids = planned(source, name, &StreamState::default()).await;
    assert_eq!(ids.len(), 1, "{ids:?}");
    ids.remove(0)
}

/// A read of `public`.`name` by its cursor column, past the cursor value `past`, or from its
/// start.
async fn polled(source: &dyn Source, name: &str, past: Option<&str>) -> ReadRequest {
    let cursor = past.map(|value| Cursor::encode(1, &json!({ "value": value })).expect("a cursor"));
    ReadRequest::new(
        stream("public", name),
        Partition::new(PartitionId::parse(by(source, name).await).expect("a partition id")),
        cursor,
    )
}

/// What a read by a cursor column sent, which ended well: its batches, in order, and each
/// checkpoint, after how many of them it came and the value it names.
///
/// A read that pushed a batch ends at a checkpoint.
struct Polled {
    batches: Vec<RecordBatch>,
    checkpoints: Vec<(usize, String)>,
}

impl Polled {
    fn of(read: Read) -> Self {
        if let Err(error) = read.ended {
            panic!("the read failed: {error}");
        }
        let ended_at_a_checkpoint = matches!(
            read.events.last(),
            None | Some(SourceEvent::Checkpoint { .. })
        );
        let mut batches = Vec::new();
        let mut checkpoints = Vec::new();
        for event in read.events {
            match event {
                SourceEvent::Push(Push::Arrow(batch)) => batches.push(batch),
                SourceEvent::Checkpoint { cursor, .. } => {
                    let position: Value = cursor.decode(1).expect("a position");
                    let value = position["value"]
                        .as_str()
                        .unwrap_or_else(|| panic!("a checkpoint past a value: {position}"))
                        .to_owned();
                    checkpoints.push((batches.len(), value));
                }
                other => panic!("a read sends batches and checkpoints alone: {other:?}"),
            }
        }
        assert!(ended_at_a_checkpoint, "a read ends at a checkpoint");
        Self {
            batches,
            checkpoints,
        }
    }

    /// The `bigint` column `n` of the rows sent, in order.
    fn numbers(&self) -> Vec<i64> {
        numbers(&self.batches)
    }

    /// The `n` of the rows sent after each checkpoint, and the checkpoint's value.
    fn tails(&self) -> Vec<(String, Vec<i64>)> {
        self.checkpoints
            .iter()
            .map(|(after, value)| (value.clone(), numbers(&self.batches[*after..])))
            .collect()
    }

    /// The value of the read's last checkpoint.
    fn last(&self) -> &str {
        &self.checkpoints.last().expect("a checkpoint").1
    }
}

/// The settings of a source of `batch_rows` rows a batch whose `tables` give each of `cursors`,
/// a table of `public` and its column, as its cursor.
fn cursors(batch_rows: u32, cursors: &[(&str, &str)]) -> Value {
    let tables: serde_json::Map<String, Value> = cursors
        .iter()
        .map(|(table, column)| ((*table).to_owned(), json!({ "cursor": column })))
        .collect();
    json!({"batch_rows": batch_rows, "tables": {"public": tables}})
}

/// The ids of the partitions a plan of `public`.`name` from `state` names, each one that ends.
async fn planned(source: &dyn Source, name: &str, state: &StreamState) -> Vec<String> {
    let plan = source
        .plan(&stream("public", name), state)
        .await
        .unwrap_or_else(|error| panic!("a plan of {name}: {error}"));
    assert!(
        plan.partitions
            .iter()
            .all(|partition| !partition.is_unbounded())
    );
    plan.partitions
        .iter()
        .map(|partition| partition.id().as_str().to_owned())
        .collect()
}

/// State that names each of `ids`, each left at the cursor value `"x"`, or done where it says.
fn state(ids: &[(&str, bool)]) -> StreamState {
    let partitions: BTreeMap<PartitionId, PartitionState> = ids
        .iter()
        .map(|(id, done)| {
            let state = if *done {
                PartitionState::Done
            } else {
                PartitionState::Cursor(Cursor::encode(1, &json!({"value": "x"})).expect("a cursor"))
            };
            (PartitionId::parse(id).expect("an id"), state)
        })
        .collect();
    StreamState {
        partitions,
        ..StreamState::default()
    }
}

/// A table `events` of the role's, of `n` keys whose cursor column `at` takes one value for each
/// two keys: `n` 1 at the first second, 2 and 3 at the next, 4 and 5 at the third.
async fn events(database: &Database) {
    given(
        database,
        "CREATE TABLE events (n bigint PRIMARY KEY, at timestamptz NOT NULL, note text); \
         INSERT INTO events SELECT i, '2026-12-08 00:00:00+00'::timestamptz \
             + (i / 2) * interval '1 second', 'event ' || i FROM generate_series(1, 5) AS i",
        &["events"],
    )
    .await;
}

/// A table given a cursor column is one partition, `cursor:<tag>:<column>`, which every plan names,
/// from empty state and from its own, and which its stream reads in full and incrementally.
///
/// A read from its start reads every row once, in the cursor's order and then the key's, and
/// checkpoints only after the last row of a value, and after its last row; a read from its last
/// checkpoint reads each row inserted since with a greater value once, and none it read before. A
/// row committed later with a value already read past is not read: values must only grow.
#[tokio::test]
async fn a_full_read_then_incremental_reads_read_each_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    events(&database).await;
    let source = connected(&database, cursors(2, &[("events", "at")])).await;
    let catalog = source.discover().await.expect("a catalog");
    let spec = catalog
        .get(&stream("public", "events"))
        .expect("the events");
    assert_eq!(spec.read_modes(), [ReadMode::Full, ReadMode::Incremental]);
    let at = by(&*source, "events").await;
    assert!(at.starts_with("cursor:") && at.ends_with(":at"), "{at}");
    let full = Polled::of(read(&*source, polled(&*source, "events", None).await).await);
    assert_eq!(full.numbers(), [1, 2, 3, 4, 5]);
    assert_eq!(names(&full.batches[0]), ["n", "at", "note"]);
    // Batches of two rows, [1, 2], [3, 4] and [5]: each pushes up to its last row of a value.
    let second = |at: u32| format!("2026-12-08 00:00:0{at}+00");
    assert_eq!(
        full.checkpoints,
        [(1, second(0)), (3, second(1)), (5, second(2))]
    );
    database
        .execute(
            "INSERT INTO events VALUES \
                 (6, '2026-12-08 00:00:03+00', 'six'), (7, '2026-12-08 00:00:03+00', 'seven'), \
                 (8, '2026-12-08 00:00:04+00', 'eight'), (0, '2026-12-08 00:00:02+00', 'late')",
        )
        .await;
    let left = state(&[(at.as_str(), false)]);
    assert_eq!(planned(&*source, "events", &left).await, [at]);
    let next = Polled::of(
        read(
            &*source,
            polled(&*source, "events", Some(full.last())).await,
        )
        .await,
    );
    assert_eq!(next.numbers(), [6, 7, 8], "past {}", full.last());
    assert_eq!(next.last(), second(4));
    let again = Polled::of(
        read(
            &*source,
            polled(&*source, "events", Some(next.last())).await,
        )
        .await,
    );
    assert!(again.batches.is_empty() && again.checkpoints.is_empty());
}

/// A read with nothing past its cursor value sends nothing at all, no batch and no checkpoint:
/// the engine records the partition at the cursor it read from again.
#[tokio::test]
async fn a_read_with_nothing_new_ends_at_its_cursor() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    events(&database).await;
    let source = connected(&database, cursors(100, &[("events", "at")])).await;
    let read_out = read(
        &*source,
        polled(&*source, "events", Some("2026-12-08 00:00:02+00")).await,
    )
    .await;
    read_out.ended.expect("a read of nothing new");
    assert!(read_out.events.is_empty(), "{:?}", read_out.events);
    let later = read(
        &*source,
        polled(&*source, "events", Some("2027-01-01 00:00:00+00")).await,
    )
    .await;
    later.ended.expect("a read past every value");
    assert!(later.events.is_empty(), "{:?}", later.events);
}

/// Each cursor type whose equal values print apart, or which its type takes as equal where their
/// texts differ, and a table of each: its statements, made as the superuser, and its cursor
/// column `c`, of rows `n` in an order whose runs of equal values straddle batches of two.
const SHARED: [(&str, &str); 8] = [
    (
        "t_numeric",
        "CREATE TABLE t_numeric (n bigint PRIMARY KEY, c numeric NOT NULL); \
         INSERT INTO t_numeric VALUES (1, 0.5), (2, 1.0), (3, 1.00), (4, 1.000), (5, 1.0000), \
             (6, 2), (7, 2.0), (8, 'NaN')",
    ),
    (
        "t_citext",
        "CREATE EXTENSION IF NOT EXISTS citext; \
         CREATE TABLE t_citext (n bigint PRIMARY KEY, c citext NOT NULL); \
         INSERT INTO t_citext VALUES (1, 'a'), (2, 'B'), (3, 'b'), (4, 'b'), (5, 'C'), \
             (6, 'c'), (7, 'd')",
    ),
    (
        "t_loose",
        "CREATE COLLATION loose (provider = icu, locale = 'und-u-kn-ks-level2', \
             deterministic = false); \
         CREATE TABLE t_loose (n bigint PRIMARY KEY, c text COLLATE loose NOT NULL); \
         INSERT INTO t_loose VALUES (1, 'a9'), (2, 'A9'), (3, 'a10'), (4, 'A10'), (5, 'a10'), \
             (6, 'B2'), (7, 'b2')",
    ),
    (
        "t_tstz",
        "CREATE TABLE t_tstz (n bigint PRIMARY KEY, c timestamptz NOT NULL); \
         INSERT INTO t_tstz VALUES (1, '2026-12-07 00:00:00+00'), (2, '2026-12-08 10:00:00+00'), \
             (3, '2026-12-08 11:00:00+01'), (4, '2026-12-08 05:00:00-05'), \
             (5, '2026-12-08 10:00:00.000001+00'), (6, '2026-12-09 00:00:00+00')",
    ),
    (
        "t_date",
        "CREATE TABLE t_date (n bigint PRIMARY KEY, c date NOT NULL); \
         INSERT INTO t_date VALUES (1, '2026-12-01'), (2, '2026-12-08'), (3, '2026-12-08'), \
             (4, '2026-12-08'), (5, '2026-12-09'), (6, '2026-12-31')",
    ),
    (
        "t_span",
        "CREATE TABLE t_span (n bigint PRIMARY KEY, c int4range NOT NULL); \
         INSERT INTO t_span VALUES (1, '[1,2)'), (2, '[3,5)'), (3, '[3,4]'), (4, '[3,5)'), \
             (5, '[7,9)')",
    ),
    (
        "t_domain",
        "CREATE DOMAIN posint AS integer CHECK (VALUE > 0); \
         CREATE TABLE t_domain (n bigint PRIMARY KEY, c posint NOT NULL); \
         INSERT INTO t_domain VALUES (1, 1), (2, 5), (3, 5), (4, 5), (5, 9)",
    ),
    (
        "t_folded",
        "CREATE DOMAIN folded AS citext; \
         CREATE TABLE t_folded (n bigint PRIMARY KEY, c folded NOT NULL); \
         INSERT INTO t_folded VALUES (1, 'a'), (2, 'X'), (3, 'x'), (4, 'X'), (5, 'y')",
    ),
];

/// Rows that share a value, by the type's own equality, are never split across a resume: for
/// `numeric`'s `1.0` and `1.00`, `citext`'s `B` and `b`, a nondeterministic collation's `a10` and
/// `A10`, one instant in three zones, a date, a range written two ways and a domain's value, each a
/// run that straddles batches of two, a read resumed from each checkpoint a full read sent reads
/// exactly the rows the full read sent after it, none read twice and none passed over.
#[tokio::test]
async fn rows_sharing_a_value_are_never_split_across_a_resume() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut tables = Vec::new();
    for (name, made) in SHARED {
        database.execute(made).await;
        database
            .execute(&format!("GRANT SELECT ON {name} TO \"{}\"", database.user))
            .await;
        tables.push((name, "c"));
    }
    let source = connected(&database, cursors(2, &tables)).await;
    for (name, _) in SHARED {
        let full = Polled::of(read(&*source, polled(&*source, name, None).await).await);
        let all = full.numbers();
        let mut sorted = all.clone();
        sorted.sort_unstable();
        let every: Vec<i64> = (1..=i64::try_from(sorted.len()).unwrap()).collect();
        assert_eq!(sorted, every, "{name}: each row once");
        assert!(
            full.checkpoints.len() >= 2,
            "{name}: {:?}",
            full.checkpoints
        );
        for (value, tail) in full.tails() {
            let resumed =
                Polled::of(read(&*source, polled(&*source, name, Some(&value)).await).await);
            assert_eq!(resumed.numbers(), tail, "{name}: past {value}");
        }
    }
}

/// A table with no key is read by its cursor column alone, checkpointed after the last row of
/// each value as a keyed one is, and read again from each checkpoint.
///
/// The rows of a run come in any order, but a run is never split. Its column of a domain, which
/// refuses no null here, takes a row of the table as its bounds' base, its first by the cursor
/// column.
#[tokio::test]
async fn a_keyless_table_with_a_cursor_column_reads_incrementally() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute("CREATE DOMAIN tag AS text CHECK (VALUE <> '')")
        .await;
    given(
        &database,
        "CREATE TABLE log (n bigint NOT NULL, c integer NOT NULL, label tag); \
         INSERT INTO log VALUES (1, 1, 'a'), (2, 2, NULL), (3, 2, 'c'), (4, 2, 'd'), \
             (5, 3, 'e'), (6, 3, 'f'), (7, 4, 'g')",
        &["log"],
    )
    .await;
    let source = connected(&database, cursors(2, &[("log", "c")])).await;
    let full = Polled::of(read(&*source, polled(&*source, "log", None).await).await);
    let runs = [vec![1], vec![2, 3, 4], vec![5, 6], vec![7]];
    let mut at = 0;
    let all = full.numbers();
    for run in &runs {
        let mut read_out = all[at..at + run.len()].to_vec();
        read_out.sort_unstable();
        assert_eq!(&read_out, run, "{all:?}");
        at += run.len();
    }
    let values: Vec<&str> = full
        .checkpoints
        .iter()
        .map(|(_, value)| value.as_str())
        .collect();
    assert_eq!(values, ["1", "2", "3", "4"]);
    for (value, tail) in full.tails() {
        let mut resumed =
            Polled::of(read(&*source, polled(&*source, "log", Some(&value)).await).await).numbers();
        let mut tail = tail;
        resumed.sort_unstable();
        tail.sort_unstable();
        assert_eq!(resumed, tail, "past {value}");
    }
}

/// A run of equal values longer than a batch is pushed a batch at a time with no checkpoint
/// between its pieces, and checkpointed once it ends.
#[tokio::test]
async fn a_run_longer_than_a_batch_is_checkpointed_once_it_ends() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE runs (n bigint PRIMARY KEY, c integer NOT NULL); \
         INSERT INTO runs VALUES (1, 1), (2, 5), (3, 5), (4, 5), (5, 5), (6, 5), (7, 9)",
        &["runs"],
    )
    .await;
    let source = connected(&database, cursors(2, &[("runs", "c")])).await;
    let full = Polled::of(read(&*source, polled(&*source, "runs", None).await).await);
    assert_eq!(full.numbers(), [1, 2, 3, 4, 5, 6, 7]);
    let sizes: Vec<usize> = full.batches.iter().map(RecordBatch::num_rows).collect();
    assert!(sizes.iter().all(|rows| *rows <= 2), "{sizes:?}");
    let pushed_before = |value: &str| {
        let (after, _) = full
            .checkpoints
            .iter()
            .find(|(_, at)| at == value)
            .expect("a checkpoint");
        numbers(&full.batches[..*after]).len()
    };
    let values: Vec<&str> = full
        .checkpoints
        .iter()
        .map(|(_, value)| value.as_str())
        .collect();
    assert_eq!(values, ["1", "5", "9"]);
    assert_eq!((pushed_before("1"), pushed_before("5")), (1, 6));
}

/// A table whose rows a `DELETE` emptied since its last checkpoint, of a column of a domain that
/// holds no nulls, which takes a row of the table as its bounds' base, resumes with no row to
/// base them on: it reads none, and fails nothing.
#[tokio::test]
async fn a_table_emptied_since_its_checkpoint_resumes_with_no_row() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute("CREATE DOMAIN strict_text AS text NOT NULL")
        .await;
    given(
        &database,
        "CREATE TABLE kept (n bigint PRIMARY KEY, c integer NOT NULL, note strict_text); \
         INSERT INTO kept VALUES (1, 1, 'a'), (2, 2, 'b')",
        &["kept"],
    )
    .await;
    let source = connected(&database, cursors(10, &[("kept", "c")])).await;
    let full = Polled::of(read(&*source, polled(&*source, "kept", None).await).await);
    assert_eq!(full.numbers(), [1, 2]);
    database.execute("DELETE FROM kept").await;
    let emptied = read(&*source, polled(&*source, "kept", Some(full.last())).await).await;
    emptied.ended.expect("a read of an emptied table");
    assert!(emptied.events.is_empty(), "{:?}", emptied.events);
}

/// A table whose columns bear the names a read's statement gives its own expressions and
/// functions is read in its cursor's order, and resumed from each checkpoint: a cursor named
/// `format`, whose values' texts order apart from the values, a key named `to_json`, and columns
/// named as the read's bounds, its marks and the window it marks rows by.
#[tokio::test]
async fn a_table_of_the_statement_s_own_names_is_read_by_its_cursor() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE nurt_bounds (nurt_row integer, low text, \"from\" text, \"row\" text, \
             texts text, nurt_rank text, dense_rank text, format bigint NOT NULL, \
             to_json bigint PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO nurt_bounds (format, to_json, n) VALUES (10, 1, 3), (5, 2, 1), (10, 3, 4), \
             (20, 4, 6), (5, 9, 2), (10, 10, 5)",
        &["nurt_bounds"],
    )
    .await;
    let source = connected(&database, cursors(2, &[("nurt_bounds", "format")])).await;
    let full = Polled::of(read(&*source, polled(&*source, "nurt_bounds", None).await).await);
    assert_eq!(full.numbers(), [1, 2, 3, 4, 5, 6]);
    let values: Vec<&str> = full
        .checkpoints
        .iter()
        .map(|(_, value)| value.as_str())
        .collect();
    assert_eq!(values, ["5", "10", "20"]);
    for (value, tail) in full.tails() {
        let resumed = Polled::of(
            read(
                &*source,
                polled(&*source, "nurt_bounds", Some(&value)).await,
            )
            .await,
        );
        assert_eq!(resumed.numbers(), tail, "past {value}");
    }
}

/// A cursor column the stream excludes is still read by: its rows come in its order, and the
/// read checkpoints at its values, while the batches leave it out.
#[tokio::test]
async fn an_excluded_cursor_column_is_read_by_and_left_out() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    events(&database).await;
    let source = connected(&database, cursors(2, &[("events", "at")])).await;
    let (sink, feed) = partition_channel(NonZeroUsize::new(16).expect("sixteen is not zero"));
    let sink = sink.excluding(Exclusion::new(["at"]));
    let full =
        Polled::of(drained(&*source, polled(&*source, "events", None).await, sink, feed).await);
    assert_eq!(full.numbers(), [1, 2, 3, 4, 5]);
    assert_eq!(names(&full.batches[0]), ["n", "note"]);
    assert_eq!(full.checkpoints.len(), 3);
}

/// A cursor value whose cursor is too long for the cursors whoever takes the read takes has its
/// checkpoint passed over where a later value's follows, as a key's is.
///
/// The later checkpoint stands for the rows before it. The read's last value must fit, since a
/// read by a cursor column ends at a checkpoint or leaves its partition done; one too long is
/// refused, `limit_exceeded`, naming the table and the column and no value, before the rows it
/// would checkpoint after are pushed.
#[tokio::test]
async fn a_cursor_value_too_long_is_passed_over_but_at_the_read_s_end() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE notes (n bigint PRIMARY KEY, c text NOT NULL); \
         INSERT INTO notes VALUES (1, 'a'), (2, 'b'), (3, 'c' || repeat('x', 5120)), (4, 'd'); \
         CREATE TABLE ends (n bigint PRIMARY KEY, c text NOT NULL); \
         INSERT INTO ends VALUES (1, 'a'), (2, 'b'), (3, 'c' || repeat('x', 5120))",
        &["notes", "ends"],
    )
    .await;
    let source = connected(&database, cursors(1, &[("notes", "c"), ("ends", "c")])).await;
    let lowered = Limits {
        cursor_bytes: MIN_CURSOR_BYTES,
        ..Limits::default()
    };
    let events = NonZeroUsize::new(16).expect("sixteen is not zero");
    let (sink, feed) = admitted_partition_channel(events, Arc::new(Lowered(lowered)));
    let passed =
        Polled::of(drained(&*source, polled(&*source, "notes", None).await, sink, feed).await);
    assert_eq!(passed.numbers(), [1, 2, 3, 4]);
    let values: Vec<&str> = passed
        .checkpoints
        .iter()
        .map(|(_, value)| value.as_str())
        .collect();
    assert_eq!(values, ["a", "b", "d"], "c's checkpoint passed over");
    let (sink, feed) = admitted_partition_channel(events, Arc::new(Lowered(lowered)));
    let read_out = drained(&*source, polled(&*source, "ends", None).await, sink, feed).await;
    let error = read_out.ended.as_ref().expect_err("a last value too long");
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some(LIMIT_EXCEEDED), "{error}");
    let limit = error.limit().expect("the limit");
    assert_eq!(
        (limit.name, limit.limit),
        ("cursor bytes", MIN_CURSOR_BYTES)
    );
    named_once(error, "public", "ends");
    let message = error.to_string();
    assert!(message.contains("the cursor column \"c\""), "{message}");
    assert!(!message.contains("xxxx"), "{message}");
    let sent = Polled::of(Read {
        ended: Ok(()),
        events: read_out.events,
    });
    assert_eq!(
        sent.numbers(),
        [1, 2],
        "nothing pushed past the last checkpoint"
    );
}

/// A value a read resumes past that its column's type does not read, as a value no timestamp is
/// or one a domain refuses, is no cursor a read sends.
///
/// It is refused before any row, `cursor_invalid`, naming the table and no value. So is a key, and
/// so are `whole` and a range of the table.
#[tokio::test]
async fn a_cursor_of_another_shape_is_refused_before_any_push() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute("CREATE DOMAIN posint AS integer CHECK (VALUE > 0)")
        .await;
    given(
        &database,
        "CREATE TABLE events (n bigint PRIMARY KEY, at timestamptz NOT NULL); \
         CREATE TABLE counted (n bigint PRIMARY KEY, c posint NOT NULL); \
         INSERT INTO events VALUES (1, now()); INSERT INTO counted VALUES (1, 1)",
        &["events", "counted"],
    )
    .await;
    let source = connected(
        &database,
        cursors(10, &[("events", "at"), ("counted", "c")]),
    )
    .await;
    for (name, value) in [
        ("events", "secret-7f"),
        ("events", "2026-13-45 99:00:00+00"),
        ("counted", "0"),
        ("counted", "secret-7f"),
    ] {
        let error = read(&*source, polled(&*source, name, Some(value)).await)
            .await
            .refused();
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{value}: {error}");
        assert_eq!(error.code(), Some("cursor_invalid"), "{value}: {error}");
        named_once(&error, "public", name);
        assert!(!error.to_string().contains(value), "{value}: {error}");
    }
    let key = ReadRequest::new(
        stream("public", "events"),
        Partition::new(PartitionId::parse(by(&*source, "events").await).unwrap()),
        Some(Cursor::encode(1, &json!({"key": ["1"]})).unwrap()),
    );
    let error = read(&*source, key).await.refused();
    assert_eq!(error.code(), Some("cursor_invalid"), "{error}");
    for id in ["whole".to_owned(), range(Some("1"), Some("9"))] {
        let other = ReadRequest::new(
            stream("public", "events"),
            Partition::new(PartitionId::parse(&id).unwrap()),
            None,
        );
        let error = read(&*source, other).await.refused();
        assert_eq!(error.code(), Some("partition_invalid"), "{id}: {error}");
        named_once(&error, "public", "events");
    }
}

/// The state of a table read by its cursor column that names another partition than its cursor's,
/// as `whole` or a range a run before the configuration named the cursor left, the partition a
/// read by another cursor column wrote, or one of no tag, is refused, naming the partition the
/// table is read in.
///
/// It is refused before anything is read, `partition_invalid`: the engine plans an incremental
/// read, and a full one it resumes, from the state it holds, and reading the table from its start
/// beside it could land rows twice. State of the cursor's partition alone, left at a value or
/// done, plans it.
#[tokio::test]
async fn a_state_of_another_shape_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    events(&database).await;
    let source = connected(&database, cursors(10, &[("events", "at")])).await;
    let ranged = range(Some("1"), Some("9"));
    let at = by(&*source, "events").await;
    // The partition a read writes where `tables` gives the table the cursor column `note`.
    let noted = connected(&database, cursors(10, &[("events", "note")])).await;
    let other = by(&*noted, "events").await;
    assert!(other.ends_with(":note"), "{other}");
    for ids in [
        vec![("whole", true)],
        vec![(ranged.as_str(), false)],
        vec![(at.as_str(), false), ("whole", true)],
        vec![(other.as_str(), false)],
        vec![("cursor:at", false)],
    ] {
        let error = source
            .plan(&stream("public", "events"), &state(&ids))
            .await
            .expect_err("a state of another plan");
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{ids:?}: {error}");
        assert_eq!(error.code(), Some("partition_invalid"), "{ids:?}: {error}");
        named_once(&error, "public", "events");
        let message = error.to_string();
        assert_eq!(
            error.hint(),
            Some("reset the stream, so a new full read plans it again"),
            "{message}"
        );
        assert!(
            message.contains(&format!(
                "it is read by its cursor column, as the partition \"{at}\""
            )),
            "{message}"
        );
    }
    for done in [false, true] {
        let ids = state(&[(at.as_str(), done)]);
        assert_eq!(
            planned(&*source, "events", &ids).await,
            std::slice::from_ref(&at)
        );
    }
}

/// A cursor column that may hold nulls is a cursor, a view's among them, whose columns the catalog
/// never says hold none, and reads as any other while it holds none.
///
/// A read refuses a table whose cursor column holds a null anywhere, past the value it resumes
/// from or not, before any push, `cursor_null`, naming the table and the column, its hint the ways
/// out: a read past a value never reads a null, so its row would be passed over for good.
#[tokio::test]
async fn a_null_cursor_value_is_refused_before_any_push() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute(&format!(
            "CREATE TABLE loose (n bigint PRIMARY KEY, c integer); \
             INSERT INTO loose VALUES (1, 1), (2, 2), (3, 3); \
             CREATE VIEW seen AS SELECT n, c FROM loose; \
             GRANT SELECT ON loose, seen TO \"{}\"",
            database.user
        ))
        .await;
    let source = connected(&database, cursors(10, &[("loose", "c"), ("seen", "c")])).await;
    for name in ["loose", "seen"] {
        let full = Polled::of(read(&*source, polled(&*source, name, None).await).await);
        assert_eq!(full.numbers(), [1, 2, 3], "{name}");
        assert_eq!(full.last(), "3", "{name}");
    }
    database.execute("INSERT INTO loose VALUES (0, NULL)").await;
    for name in ["loose", "seen"] {
        for past in [None, Some("2")] {
            let error = read(&*source, polled(&*source, name, past).await)
                .await
                .refused();
            assert_eq!(error.kind(), ConnectorErrorKind::Data, "{name}: {error}");
            assert_eq!(error.code(), Some("cursor_null"), "{name}: {error}");
            named_once(&error, "public", name);
            let message = error.to_string();
            assert!(message.contains("the cursor column \"c\""), "{message}");
            assert_eq!(
                error.hint(),
                Some("make the column NOT NULL, fill its nulls, or name another cursor column"),
                "{message}"
            );
        }
    }
}

/// Whether a read asks for a null in its cursor column is decided as the column stands under the
/// read's lock, never as the source found it.
///
/// A column found `NOT NULL` that let nulls in since, and holds one, is refused before any push,
/// as `check` refuses it: its field holds no nulls. On Postgres 18 and later, a column whose
/// not-null constraint is not validated may hold a null, and a read asks for one, finding it.
#[tokio::test]
async fn a_cursor_s_nulls_are_judged_as_it_stands() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE held (n bigint PRIMARY KEY, c integer NOT NULL); \
         INSERT INTO held VALUES (1, 1), (2, 2)",
        &["held"],
    )
    .await;
    let source = connected(&database, cursors(10, &[("held", "c")])).await;
    database
        .execute("ALTER TABLE held ALTER COLUMN c DROP NOT NULL; INSERT INTO held VALUES (3, NULL)")
        .await;
    let error = read(&*source, polled(&*source, "held", None).await)
        .await
        .refused();
    assert_eq!(error.code(), Some("stream_changed"), "{error}");
    assert!(error.to_string().contains("may hold nulls"), "{error}");
    let major: i32 = database
        .admin()
        .await
        .query_one(
            "SELECT current_setting('server_version_num')::int / 10000",
            &[],
        )
        .await
        .expect("the server's major")
        .get(0);
    if major < 18 {
        eprintln!("skipped: Postgres {major} has no not-null constraint NOT VALID");
        return;
    }
    given(
        &database,
        "CREATE TABLE loose (n bigint PRIMARY KEY, c integer); \
         INSERT INTO loose VALUES (1, 1), (2, NULL); \
         ALTER TABLE loose ADD CONSTRAINT c_held NOT NULL c NOT VALID",
        &["loose"],
    )
    .await;
    let source = connected(&database, cursors(10, &[("loose", "c")])).await;
    let error = read(&*source, polled(&*source, "loose", None).await)
        .await
        .refused();
    assert_eq!(error.code(), Some("cursor_null"), "{error}");
}

/// An operator of a cursor's ordering moved to another schema since the source connected, which
/// no lock of the table holds off, refuses a read past a value as the table changed, before any
/// push: the read names the operator where the source found it, and the server finds none.
///
/// The cursor is a `citext` of the database's default collation, one of whose operators, `>`,
/// moves alone.
#[tokio::test]
async fn a_cursor_s_operator_moved_since_connect_is_refused_as_a_change() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.execute(MOVABLE).await;
    given(
        &database,
        "CREATE TABLE marks (n bigint PRIMARY KEY, c citext NOT NULL); \
         INSERT INTO marks VALUES (1, 'a'), (2, 'b'), (3, 'B'), (4, 'c')",
        &["marks"],
    )
    .await;
    let source = connected(&database, cursors(10, &[("marks", "c")])).await;
    let full = Polled::of(read(&*source, polled(&*source, "marks", None).await).await);
    assert_eq!(full.numbers(), [1, 2, 3, 4]);
    let rest = Polled::of(read(&*source, polled(&*source, "marks", Some("a")).await).await);
    assert_eq!(rest.numbers(), [2, 3, 4], "past a by citext's >");
    database
        .execute("ALTER OPERATOR public.> (citext, citext) SET SCHEMA other")
        .await;
    let error = read(&*source, polled(&*source, "marks", Some("a")).await)
        .await
        .refused();
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("stream_changed"), "{error}");
    named_once(&error, "public", "marks");
    assert!(
        error
            .to_string()
            .contains("no longer where the source found it"),
        "{error}"
    );
}

/// Waits until a session's read of the orderings, the statement that starts
/// `WITH RECURSIVE asked`, waits for a lock on `pg_opclass`, as the lock `holder` holds makes it;
/// at most 8 seconds by the clock, however long each look takes, within the 10 the test gives the
/// read, so a read that never waits there fails with this wait's own words.
///
/// `holder` asks within the transaction that holds the lock, where the activity of every session
/// is read once and kept: so it lets that go before each look, and sees each statement as it
/// runs. A statement's text shows its start alone, as `track_activity_query_size` cuts it.
async fn reading_orderings_waits(holder: &Client) {
    let waiting = "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks l \
        JOIN pg_catalog.pg_stat_activity a ON a.pid = l.pid \
        WHERE l.relation = 'pg_catalog.pg_opclass'::pg_catalog.regclass AND NOT l.granted \
            AND a.query LIKE 'WITH RECURSIVE asked%')";
    let polled = time::timeout(Duration::from_secs(8), async {
        loop {
            holder
                .batch_execute("SELECT pg_catalog.pg_stat_clear_snapshot()")
                .await
                .expect("the activity let go");
            let row = holder.query_one(waiting, &[]).await.expect("the locks");
            if row.get::<_, bool>(0) {
                return;
            }
            time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    polled.expect("a read of the orderings waits for the lock on pg_opclass within 8 seconds");
}

/// A read stopped while it reads its orderings again, after the server refused an operator of
/// one as naming none, ends cleanly, as it does wherever else it waits on the server: here a lock
/// on the catalog of operator classes holds the second read, on the connection an earlier read
/// opened, since a new one waits on it as it starts.
///
/// The stop comes once the read of the orderings waits for that lock, so it reaches the read
/// there, never at an earlier wait.
#[tokio::test]
async fn a_read_stopped_while_it_reads_its_orderings_again_ends_cleanly() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.execute(MOVABLE).await;
    given(
        &database,
        "CREATE TABLE marks (n bigint PRIMARY KEY, c citext NOT NULL); \
         INSERT INTO marks VALUES (1, 'a'), (2, 'b')",
        &["marks"],
    )
    .await;
    let mut config = cursors(10, &[("marks", "c")]);
    config["readers"] = json!(1);
    let source = connected(&database, config).await;
    let full = Polled::of(read(&*source, polled(&*source, "marks", None).await).await);
    assert_eq!(full.numbers(), [1, 2]);
    let past = polled(&*source, "marks", Some("a")).await;
    database
        .execute("ALTER OPERATOR public.> (citext, citext) SET SCHEMA other")
        .await;
    let admin = database.admin().await;
    admin
        .batch_execute(
            "START TRANSACTION; LOCK TABLE pg_catalog.pg_opclass IN ACCESS EXCLUSIVE MODE",
        )
        .await
        .expect("a lock on the catalog of operator classes");
    let (sink, feed) = partition_channel(NonZeroUsize::MIN);
    let stopping = async {
        reading_orderings_waits(&admin).await;
        feed.stop();
    };
    let ended = time::timeout(Duration::from_secs(10), async {
        tokio::join!(source.read(past, sink), stopping).0
    })
    .await
    .expect("a read stopped while it reads its orderings again ends");
    ended.expect("a read stopped while it reads its orderings again ends cleanly");
    admin
        .batch_execute("ROLLBACK")
        .await
        .expect("the lock let go");
    let error = read(&*source, polled(&*source, "marks", Some("a")).await)
        .await
        .refused();
    assert_eq!(error.code(), Some("stream_changed"), "{error}");
}
