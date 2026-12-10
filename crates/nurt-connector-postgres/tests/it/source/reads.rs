//! What a read of a table sends: each row once, in batches the source's settings and the
//! engine's limits bound, without the columns its stream excludes, and no checkpoint, so its one
//! partition is done.

use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use connectors_testkit::Postgres;
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::arrow_array::cast::AsArray;
use nurt_connector::arrow_array::types::Int32Type;
use nurt_connector::limits::{MIN_BATCH_ROWS, MIN_FRAME_BYTES};
use nurt_connector::{
    Admission, BoxFuture, ConnectorError, ConnectorErrorKind, Exclusion, LIMIT_EXCEEDED,
    LimitExceeded, Limits, PartitionFeed, PartitionSink, Permit, SourceEvent, StreamState,
    VALUE_UNREPRESENTABLE, admitted_partition_channel, partition_channel,
};
use serde_json::json;
use tokio::time;

use super::{Sent, connected, drained, given, named_once, names, read, stream, whole};

/// Admits every event at once, within `limits`: a peer's, lowered.
pub(super) struct Lowered(pub(super) Limits);

impl Admission for Lowered {
    fn admit(&self, _: &SourceEvent) -> BoxFuture<'_, nurt_connector::Result<Option<Permit>>> {
        Box::pin(async { Ok(None) })
    }

    fn charge(&self, _: u64) -> nurt_connector::Result<Permit> {
        Ok(Box::new(()))
    }

    fn limits(&self) -> Limits {
        self.0
    }
}

/// Each value of the `integer` column `name` of `batches`, in order; a null as none.
fn integers(batches: &[RecordBatch], name: &str) -> Vec<Option<i32>> {
    let mut values = Vec::new();
    for batch in batches {
        let column = batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("a column {name}"))
            .as_primitive::<Int32Type>();
        values.extend(column.iter());
    }
    values
}

/// A table with no key is planned as one partition that ends, `whole`, and read whole: every row,
/// in one transaction that holds the table's lock while its rows go, and no checkpoint, so the
/// engine records the partition done.
#[tokio::test]
async fn a_keyless_table_is_read_whole_in_one_transaction_with_no_checkpoint() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE log (i integer, said text); \
         INSERT INTO log VALUES (1, 'a'), (2, NULL), (NULL, 'c')",
        &["log"],
    )
    .await;
    let source = connected(&database, json!({"batch_rows": 1})).await;
    let plan = source
        .plan(&stream("public", "log"), &StreamState::default())
        .await
        .expect("a plan");
    assert_eq!(plan.partitions.len(), 1);
    assert_eq!(plan.partitions[0].id().as_str(), "whole");
    assert!(!plan.partitions[0].is_unbounded(), "the partition ends");

    // A channel of one event: the read waits on its third batch while the first is unread.
    let (sink, mut feed) = partition_channel(NonZeroUsize::MIN);
    let reading = source.read(whole(&*source, "public", "log").await, sink);
    let held = async {
        let first = feed.recv().await.expect("a first batch");
        let locked = database.admin().await;
        let refused = locked
            .batch_execute("BEGIN; LOCK TABLE public.log IN ACCESS EXCLUSIVE MODE NOWAIT")
            .await
            .expect_err("the read holds its lock while its rows go");
        assert_eq!(
            refused.code().map(tokio_postgres::error::SqlState::code),
            Some("55P03")
        );
        let mut events = vec![first];
        while let Some(event) = feed.recv().await {
            events.push(event);
        }
        events
    };
    let (ended, events) = tokio::join!(reading, held);
    ended.expect("a whole read");
    let batches = super::Read {
        ended: Ok(()),
        events,
    }
    .batches();
    assert_eq!(batches.len(), 3, "one row a batch");
    assert_eq!(integers(&batches, "i"), [Some(1), Some(2), None]);
    assert_eq!(names(&batches[0]), ["i", "said"]);
}

/// A batch holds at most the source's `batch_rows` rows, and a keyed table's rows each come once,
/// in its key's order, without the key's text the read selects to name a row, and a checkpoint
/// at the key of the last row of each batch but the last.
#[tokio::test]
async fn rows_land_as_batches_of_at_most_batch_rows() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE kept (k integer PRIMARY KEY, v text); \
         INSERT INTO kept SELECT i, 'row ' || i FROM generate_series(1, 1050) AS i",
        &["kept"],
    )
    .await;
    let source = connected(&database, json!({"batch_rows": 100})).await;
    let sent = Sent::of(read(&*source, whole(&*source, "public", "kept").await).await);
    let batches = &sent.batches;
    assert_eq!(batches.len(), 11);
    assert!(batches.iter().all(|batch| batch.num_rows() <= 100));
    assert_eq!(names(&batches[0]), ["k", "v"]);
    let keys: Vec<i32> = integers(batches, "k").into_iter().flatten().collect();
    assert_eq!(keys, (1..=1050).collect::<Vec<i32>>());
    let checkpoints: Vec<(usize, Vec<String>)> = (1..=10)
        .map(|after| (after, vec![(after * 100).to_string()]))
        .collect();
    assert_eq!(sent.checkpoints, checkpoints);
}

/// A peer that takes fewer rows a batch than the source's `batch_rows` gets batches of no more:
/// the engine would refuse a batch of more.
#[tokio::test]
async fn a_peer_s_fewer_rows_a_batch_bound_each_batch() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE kept (k integer PRIMARY KEY); \
         INSERT INTO kept SELECT i FROM generate_series(1, 3000) AS i",
        &["kept"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let lowered = Limits {
        batch_rows: MIN_BATCH_ROWS,
        ..Limits::default()
    };
    let events = NonZeroUsize::new(16).expect("sixteen is not zero");
    let (sink, feed) = admitted_partition_channel(events, Arc::new(Lowered(lowered)));
    let sent = Sent::of(
        drained(
            &*source,
            whole(&*source, "public", "kept").await,
            sink,
            feed,
        )
        .await,
    );
    let rows: Vec<usize> = sent.batches.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(rows, [1024, 1024, 952]);
}

/// The bytes `batch`'s rows take in its arrays, its values and their bitmaps of nulls, whatever
/// more its buffers keep.
fn data_bytes(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .map(|column| {
            column
                .to_data()
                .get_slice_memory_size()
                .expect("an array's size")
        })
        .sum()
}

/// A channel whose taker takes frames of `frame` bytes.
fn framed(frame: u64) -> (PartitionSink, PartitionFeed) {
    let lowered = Limits {
        frame_bytes: frame,
        ..Limits::default()
    };
    let events = NonZeroUsize::new(16).expect("sixteen is not zero");
    admitted_partition_channel(events, Arc::new(Lowered(lowered)))
}

/// A frame smaller than a table's rows take bounds each batch: the read ends a batch at half a
/// frame of values, so the SDK takes each whole, never cutting it into pieces it copies, and
/// every row goes once.
#[tokio::test]
async fn a_small_frame_reads_in_batches_the_sdk_takes_whole() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    // A null among the rows gives each batch a bitmap, which the read's count of values leaves
    // out.
    given(
        &database,
        "CREATE TABLE counted (i integer, pad text); \
         INSERT INTO counted SELECT CASE WHEN i % 1000 = 0 THEN NULL ELSE i END, \
             repeat('x', 500) FROM generate_series(1, 20000) AS i",
        &["counted"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let frame = MIN_FRAME_BYTES;
    let (sink, feed) = framed(frame);
    let batches = drained(
        &*source,
        whole(&*source, "public", "counted").await,
        sink,
        feed,
    )
    .await
    .batches();
    let rows: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
    // Five batches of half a frame each but the last, and none cut: a piece the SDK cut a batch
    // into would hold another count of rows.
    let (full, last) = rows.split_at(rows.len() - 1);
    assert_eq!(full.len(), 4, "{rows:?}");
    assert!(full.iter().all(|count| *count == full[0]), "{rows:?}");
    assert!(last[0] <= full[0], "{rows:?}");
    for batch in &batches {
        let taken = data_bytes(batch);
        assert!(
            taken <= usize::try_from(frame).unwrap(),
            "{taken} of {rows:?}"
        );
    }
    let mut values = integers(&batches, "i");
    assert_eq!(values.iter().filter(|value| value.is_none()).count(), 20);
    values.sort_unstable();
    let mut expected: Vec<Option<i32>> =
        (1..=20000).map(|i| (i % 1000 != 0).then_some(i)).collect();
    expected.sort_unstable();
    assert_eq!(values, expected);
}

/// The limit `error` refuses the row of `notes` keyed `7` past, naming the table, the column and
/// the key, each once, and no value.
fn too_long(error: &ConnectorError) -> LimitExceeded {
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some(LIMIT_EXCEEDED), "{error}");
    let message = error.to_string();
    for part in ["table \"public\".\"notes\"", "column \"note\"", "(\"7\")"] {
        assert_eq!(message.matches(part).count(), 1, "{part} in {message}");
    }
    assert!(!message.contains("xxx"), "{message}");
    let limit = error.limit().expect("the limit a row passed");
    assert_eq!(limit.name, "row bytes");
    limit
}

/// A row may take a frame of values less what a frame keeps beside them: a row that takes as
/// many goes, which the SDK takes, and one a byte larger is refused by the read as the engine's
/// limit, naming the table, the column and the row's key, and is never cut.
#[tokio::test]
async fn a_row_as_large_as_a_row_may_be_goes_and_a_larger_one_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let frame = MIN_FRAME_BYTES;
    given(
        &database,
        &format!(
            "CREATE TABLE notes (k integer PRIMARY KEY, note text); \
             INSERT INTO notes VALUES (7, repeat('x', {frame}))"
        ),
        &["notes"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let notes = whole(&*source, "public", "notes").await;
    let (sink, feed) = framed(frame);
    let limit = too_long(&drained(&*source, notes.clone(), sink, feed).await.refused());
    assert!(limit.limit < frame, "{limit:?}");

    // The row's pushed values take its note's bytes and eight more, the key's and the note's
    // offset: the key's text, `7`, which names the row and is never pushed, takes none of them.
    let most = limit.limit - 8;
    database
        .execute(&format!("UPDATE notes SET note = repeat('x', {most})"))
        .await;
    let (sink, feed) = framed(frame);
    let batches = drained(&*source, notes.clone(), sink, feed).await.batches();
    let [batch] = &batches[..] else {
        panic!("one batch, not {}", batches.len());
    };
    assert_eq!(batch.num_rows(), 1);
    let note = batch
        .column_by_name("note")
        .expect("a note")
        .as_string::<i32>();
    assert_eq!(u64::try_from(note.value(0).len()).unwrap(), most);

    database
        .execute(&format!(
            "UPDATE notes SET note = repeat('x', {})",
            most + 1
        ))
        .await;
    let (sink, feed) = framed(frame);
    let past = too_long(&drained(&*source, notes.clone(), sink, feed).await.refused());
    assert_eq!((past.limit, past.actual), (limit.limit, limit.limit + 1));
}

/// A column the stream excludes is not read, so a value its type cannot land as is never met.
///
/// With every column of a keyless table excluded, its rows still go, each of no column.
#[tokio::test]
async fn excluded_columns_are_not_read() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE dated (k integer PRIMARY KEY, d date, note text); \
         INSERT INTO dated VALUES (7, 'infinity', 'a'), (8, '2026-12-08', 'b'); \
         CREATE TABLE log (said text); INSERT INTO log VALUES ('a'), ('b'), ('c')",
        &["dated", "log"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let error = read(&*source, whole(&*source, "public", "dated").await)
        .await
        .refused();
    named_once(&error, "public", "dated");
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some(VALUE_UNREPRESENTABLE), "{error}");
    let message = error.to_string();
    for part in ["table \"public\".\"dated\"", "column \"d\"", "(\"7\")"] {
        assert!(message.contains(part), "{part} in {message}");
    }

    let excluding = |columns: &[&str]| {
        let (sink, feed) = partition_channel(NonZeroUsize::new(16).unwrap());
        (
            sink.excluding(Exclusion::new(columns.iter().copied())),
            feed,
        )
    };
    let (sink, feed) = excluding(&["d"]);
    let batches = drained(
        &*source,
        whole(&*source, "public", "dated").await,
        sink,
        feed,
    )
    .await
    .batches();
    assert_eq!(names(&batches[0]), ["k", "note"]);
    assert_eq!(integers(&batches, "k"), [Some(7), Some(8)]);

    let (sink, feed) = excluding(&["said"]);
    let batches = drained(&*source, whole(&*source, "public", "log").await, sink, feed)
        .await
        .batches();
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(rows, 3);
    assert!(batches.iter().all(|batch| batch.num_columns() == 0));
}

/// An empty table read no row, and is found by its name as it was: a dot, quotes and capitals in
/// its names find it as SQL names it, never another relation or none.
#[tokio::test]
async fn an_empty_table_of_a_quoted_name_reads_no_batch() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.schema("a.b").await;
    let table = r#""a.b"."Quoted ""Name""""#;
    given(
        &database,
        &format!("CREATE TABLE {table} (k integer PRIMARY KEY)"),
        &[table],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let batches = read(&*source, whole(&*source, "a.b", "Quoted \"Name\"").await)
        .await
        .batches();
    assert!(batches.is_empty(), "{batches:?}");
}

/// A table is read alone: a table that inherits from it is a stream of its own, and its rows are
/// not the parent's.
#[tokio::test]
async fn a_table_is_read_without_the_tables_that_inherit_from_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE parent (i integer); CREATE TABLE child () INHERITS (parent); \
         INSERT INTO parent VALUES (1); INSERT INTO child VALUES (2), (3)",
        &["parent", "child"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let parent = read(&*source, whole(&*source, "public", "parent").await)
        .await
        .batches();
    assert_eq!(integers(&parent, "i"), [Some(1)]);
    let child = read(&*source, whole(&*source, "public", "child").await)
        .await
        .batches();
    assert_eq!(integers(&child, "i"), [Some(2), Some(3)]);
}

/// A partitioned table is read with its partitions, a view as its query runs, and a materialized
/// view, which Postgres does not lock, as it holds.
#[tokio::test]
async fn a_partitioned_table_a_view_and_a_materialized_view_are_read_whole() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE measured (i integer) PARTITION BY RANGE (i); \
         CREATE TABLE low PARTITION OF measured FOR VALUES FROM (0) TO (10); \
         CREATE TABLE high PARTITION OF measured FOR VALUES FROM (10) TO (20); \
         INSERT INTO measured VALUES (1), (11); \
         CREATE VIEW seen AS SELECT i FROM measured WHERE i > 5; \
         CREATE MATERIALIZED VIEW kept AS SELECT i FROM measured",
        &["measured", "low", "high", "seen", "kept"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    for (name, values) in [
        ("measured", vec![Some(1), Some(11)]),
        ("seen", vec![Some(11)]),
        ("kept", vec![Some(1), Some(11)]),
    ] {
        let batches = read(&*source, whole(&*source, "public", name).await)
            .await
            .batches();
        let mut read = integers(&batches, "i");
        read.sort_unstable();
        assert_eq!(read, values, "{name}");
    }
}

/// A read's `COPY` runs as long as its rows take, whatever the session's statement timeout: a
/// view whose rows take two seconds is read whole under a timeout of one.
#[tokio::test]
async fn a_long_read_is_not_cut_by_the_statement_timeout() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE VIEW slow AS SELECT i FROM generate_series(1, 4) AS i \
             CROSS JOIN LATERAL (SELECT pg_catalog.pg_sleep(0.5 + i * 0)) AS s",
        &["slow"],
    )
    .await;
    let source = connected(&database, json!({"timeouts": {"statement": "1s"}})).await;
    let batches = read(&*source, whole(&*source, "public", "slow").await)
        .await
        .batches();
    assert_eq!(
        integers(&batches, "i"),
        [Some(1), Some(2), Some(3), Some(4)]
    );
}

/// A read whose rows have all come waits on the engine as long as the engine takes, whatever the
/// session's timeout of a transaction left idle: a read of one row a batch, into a channel of one
/// event that is not taken from for three seconds, outlasts an idle timeout of one.
#[tokio::test]
async fn a_read_waiting_on_the_engine_outlasts_the_idle_timeout() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE kept (i integer); INSERT INTO kept VALUES (1), (2), (3)",
        &["kept"],
    )
    .await;
    let settings = json!({"batch_rows": 1, "timeouts": {"idle_in_transaction": "1s"}});
    let source = connected(&database, settings).await;
    let (sink, mut feed) = partition_channel(NonZeroUsize::MIN);
    let slow = async move {
        let first = feed.recv().await.expect("a first batch");
        time::sleep(Duration::from_secs(3)).await;
        let mut events = vec![first];
        while let Some(event) = feed.recv().await {
            events.push(event);
        }
        events
    };
    let (ended, events) = tokio::join!(
        source.read(whole(&*source, "public", "kept").await, sink),
        slow
    );
    let batches = super::Read { ended, events }.batches();
    assert_eq!(integers(&batches, "i"), [Some(1), Some(2), Some(3)]);
}

/// A read runs as long as its rows take, whatever a timeout of a whole transaction a role is
/// given on Postgres 17 and later, which earlier majors do not have.
#[tokio::test]
async fn a_long_read_is_not_cut_by_a_transaction_timeout() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    if postgres.major() < 17 {
        return;
    }
    let database = postgres.database().await;
    given(
        &database,
        "CREATE VIEW slow AS SELECT i FROM generate_series(1, 4) AS i \
             CROSS JOIN LATERAL (SELECT pg_catalog.pg_sleep(0.5 + i * 0)) AS s",
        &["slow"],
    )
    .await;
    database
        .execute(&format!(
            "ALTER ROLE \"{}\" IN DATABASE \"{}\" SET transaction_timeout TO '1s'",
            database.user, database.name
        ))
        .await;
    let source = connected(&database, json!({})).await;
    let batches = read(&*source, whole(&*source, "public", "slow").await)
        .await
        .batches();
    assert_eq!(
        integers(&batches, "i"),
        [Some(1), Some(2), Some(3), Some(4)]
    );
}

/// A read the engine stops ends cleanly wherever it waits: for a connection the pool has none of,
/// for rows the server has not sent, and for a batch the engine has not taken.
///
/// Its connection is ended, and the next read reads.
#[tokio::test]
async fn a_stopped_read_ends_cleanly_while_it_waits_for_a_connection_and_while_it_reads() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE VIEW slow AS SELECT 1 AS i FROM pg_catalog.pg_sleep(60); \
         CREATE TABLE kept (i integer); \
         INSERT INTO kept SELECT i FROM generate_series(1, 10) AS i",
        &["slow", "kept"],
    )
    .await;
    let source = connected(&database, json!({"readers": 1, "batch_rows": 1})).await;
    let kept = whole(&*source, "public", "kept").await;
    let bound = Duration::from_secs(10);

    // The slow read takes the pool's only place as it is first polled, and waits for its rows.
    let (slow_sink, slow_feed) = partition_channel(NonZeroUsize::MIN);
    let mut slow = pin!(source.read(whole(&*source, "public", "slow").await, slow_sink));
    let early = time::timeout(Duration::from_secs(1), &mut slow).await;
    assert!(early.is_err(), "the slow read waits for its rows");

    // A second read waits for a place, and ends once stopped, while the slow read holds it.
    let (waiting_sink, waiting_feed) = partition_channel(NonZeroUsize::MIN);
    let waiting = async {
        let stopping = async {
            time::sleep(Duration::from_millis(300)).await;
            waiting_feed.stop();
        };
        tokio::join!(source.read(kept.clone(), waiting_sink), stopping).0
    };
    let waited = tokio::select! {
        biased;
        ended = &mut slow => panic!("the slow read ended before it was stopped: {ended:?}"),
        waited = time::timeout(bound, waiting) => waited,
    };
    waited
        .expect("a read stopped while it waits for a connection ends")
        .expect("a read stopped while it waits for a connection ends cleanly");

    slow_feed.stop();
    time::timeout(bound, slow)
        .await
        .expect("a read stopped while it waits for rows ends")
        .expect("a read stopped while it waits for rows ends cleanly");

    // A read waiting for the engine to take a batch.
    let (sink, mut feed) = partition_channel(NonZeroUsize::MIN);
    let stopping = async {
        feed.recv().await.expect("a first batch");
        time::sleep(Duration::from_millis(200)).await;
        feed.stop();
        feed
    };
    let (ended, _feed) = time::timeout(bound, async {
        tokio::join!(source.read(kept.clone(), sink), stopping)
    })
    .await
    .expect("the stopped read ends");
    ended.expect("a read stopped while it waits to push ends cleanly");

    let batches = time::timeout(bound, read(&*source, kept.clone()))
        .await
        .expect("a read after the stops")
        .batches();
    assert_eq!(integers(&batches, "i").len(), 10);
}
