//! A table read by its key: planned in ranges of its key's leading column whose bounds the
//! partitions' ids carry, from statistics or from state, each range read in its key's order and
//! checkpointed at each key it pushes past, and resumed from any of those keys.

use std::collections::BTreeMap;
use std::time::Duration;

use connectors_testkit::{Database, Postgres};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::limits::MIN_CURSOR_BYTES;
use nurt_connector::testing::{Drain, Drained, Emitted};
use nurt_connector::{
    ConnectorError, ConnectorErrorKind, Cursor, Limits, Partition, PartitionId, PartitionState,
    ReadRequest, Source, StreamState,
};
use serde_json::{Value, json};

use super::{
    MOVABLE, ODD, PastKey, connected, given, keyed, keys, named_once, numbers, range, stream,
    tagged,
};

/// A request to read the partition `id` of `public`.`name` from `cursor`, `id` written bare, as
/// `whole` or a range's `r:<low>:<high>`, and named as `source` names the table's partitions, with
/// the tag of its key's ordering.
async fn request(source: &dyn Source, name: &str, id: &str, cursor: Option<&Value>) -> ReadRequest {
    let id = tagged(source, "public", name, id).await;
    ReadRequest::new(
        stream("public", name),
        Partition::new(PartitionId::parse(id).expect("a partition id")),
        cursor.map(|cursor| Cursor::encode(1, cursor).expect("a cursor")),
    )
}

/// What a read by `source` of the partition `id` of `public`.`name` from `cursor` came to and
/// sent, as [`request`] names the partition.
async fn reading(source: &dyn Source, name: &str, id: &str, cursor: Option<&Value>) -> Drained {
    Drain::new(request(source, name, id, cursor).await)
        .run(source)
        .await
}

/// How long a read of the whole of a table of 300,000 rows, 70 to 80 MB of `COPY`, may take: some
/// thirty times what each of the tests that hold one took under coverage on a CI runner, 2.5 to
/// 4 s, its table's filling with it, well within each nextest profile's bound of a test.
const WHOLE_TABLE_WAIT: Duration = Duration::from_secs(120);

/// What a read by `source` of the whole of `public`.`name`, a table of 300,000 rows, came to and
/// sent, within [`WHOLE_TABLE_WAIT`] in place of the SDK's drain timeout.
async fn reading_whole(source: &dyn Source, name: &str) -> Drained {
    Drain::new(request(source, name, "whole", None).await)
        .with_timeout(WHOLE_TABLE_WAIT)
        .run(source)
        .await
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
            .all(|partition| !partition.is_unbounded()),
        "every partition ends"
    );
    plan.partitions
        .iter()
        .map(|partition| partition.id().as_str().to_owned())
        .collect()
}

/// State that names each of `ids`, done.
fn done(ids: &[&str]) -> StreamState {
    let partitions: BTreeMap<PartitionId, PartitionState> = ids
        .iter()
        .map(|id| (PartitionId::parse(id).expect("an id"), PartitionState::Done))
        .collect();
    StreamState {
        partitions,
        ..StreamState::default()
    }
}

/// The `n` of every row each of `ids`, partitions of `public`.`name`, reads, in turn.
async fn read_all(source: &dyn Source, name: &str, ids: &[String]) -> Vec<Vec<i64>> {
    let mut read_out = Vec::with_capacity(ids.len());
    for id in ids {
        let sent = keyed(&reading(source, name, id, None).await);
        read_out.push(numbers(sent.batches()));
    }
    read_out
}

/// Each key type a range is read by, as the leading column of a table's key: the statement that
/// makes a table `t` of it of `rows` rows, its key `k` and `n` each row's place.
fn key_types(rows: u64) -> Vec<(&'static str, String)> {
    vec![
        (
            "bigint",
            format!(
                "CREATE TABLE t (k bigint PRIMARY KEY, n bigint NOT NULL, pad text); \
                 INSERT INTO t SELECT i, i, repeat('x', 40) FROM generate_series(1, {rows}) AS i"
            ),
        ),
        (
            "uuid",
            format!(
                "CREATE TABLE t (k uuid PRIMARY KEY, n bigint NOT NULL, pad text); \
                 INSERT INTO t SELECT md5(i::text)::uuid, i, repeat('x', 40) \
                 FROM generate_series(1, {rows}) AS i"
            ),
        ),
        (
            "text",
            format!(
                "CREATE TABLE t (k text COLLATE \"en-x-icu\" PRIMARY KEY, n bigint NOT NULL, \
                 pad text); \
                 INSERT INTO t SELECT CASE i % 3 WHEN 0 THEN upper(md5(i::text)) \
                     WHEN 1 THEN 'ä' || md5(i::text) ELSE md5(i::text) END, i, repeat('x', 40) \
                 FROM generate_series(1, {rows}) AS i"
            ),
        ),
        (
            "timestamptz",
            format!(
                "CREATE TABLE t (k timestamptz PRIMARY KEY, n bigint NOT NULL, pad text); \
                 INSERT INTO t SELECT timestamptz '2026-12-08 00:00:00.123456+05:30' \
                     + i * interval '1.000001 second', i, repeat('x', 40) \
                 FROM generate_series(1, {rows}) AS i"
            ),
        ),
        (
            "a key of two columns",
            format!(
                "CREATE TABLE t (k integer, l text, n bigint NOT NULL, pad text, \
                     PRIMARY KEY (k, l)); \
                 INSERT INTO t SELECT i / 7, md5(i::text), i, repeat('x', 40) \
                 FROM generate_series(1, {rows}) AS i"
            ),
        ),
    ]
}

/// `rows` rows of each key type, analysed, are planned in ranges, at least two, which read every
/// row once between them, more than one of them rows; a million of `bigint`.
#[tokio::test]
async fn a_large_table_splits_into_ranges_that_cover_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for index in 0..key_types(0).len() {
        let rows: u64 = if index == 0 { 1_000_000 } else { 400_000 };
        let (kind, made) = key_types(rows).swap_remove(index);
        let rows = i64::try_from(rows).unwrap();
        let database = postgres.database().await;
        given(&database, &format!("{made}; ANALYZE t"), &["t"]).await;
        let source = connected(&database, json!({})).await;
        let ids = planned(&*source, "t", &StreamState::default()).await;
        assert!(ids.len() >= 2, "{kind}: {ids:?}");
        assert!(ids.iter().all(|id| id.starts_with("r:")), "{kind}: {ids:?}");
        let read_out = read_all(&*source, "t", &ids).await;
        let filled = read_out
            .iter()
            .filter(|numbers| !numbers.is_empty())
            .count();
        assert!(
            filled >= 2,
            "{kind}: {filled} of {} ranges hold rows",
            ids.len()
        );
        let mut every: Vec<i64> = read_out.into_iter().flatten().collect();
        every.sort_unstable();
        assert_eq!(every.len(), usize::try_from(rows).unwrap(), "{kind}");
        assert!(
            every.iter().copied().eq(1..=rows),
            "{kind}: each row once between the ranges"
        );
    }
}

/// A partitioned table whose leaves alone are analysed, as autovacuum analyses them and never it,
/// is planned in ranges by its leaves' histograms, which read every row once between them.
#[tokio::test]
async fn a_partitioned_table_whose_leaves_alone_are_analysed_splits_by_them() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE t (k bigint PRIMARY KEY, n bigint NOT NULL, pad text) \
             PARTITION BY RANGE (k); \
         CREATE TABLE t_low PARTITION OF t FOR VALUES FROM (MINVALUE) TO (50000) \
             WITH (autovacuum_enabled = false); \
         CREATE TABLE t_high PARTITION OF t FOR VALUES FROM (50000) TO (MAXVALUE) \
             WITH (autovacuum_enabled = false); \
         INSERT INTO t SELECT i, i, repeat('x', 250) FROM generate_series(1, 300000) AS i; \
         ANALYZE t_low, t_high",
        &["t", "t_low", "t_high"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let ids = planned(&*source, "t", &StreamState::default()).await;
    assert!(ids.len() >= 2, "{ids:?}");
    assert!(ids.iter().all(|id| id.starts_with("r:")), "{ids:?}");
    let mut every: Vec<i64> = read_all(&*source, "t", &ids)
        .await
        .into_iter()
        .flatten()
        .collect();
    every.sort_unstable();
    assert!(
        every.iter().copied().eq(1..=300_000),
        "each row once between the ranges"
    );
}

/// A table whose histogram holds a bound its key's type now refuses, as where a domain's
/// constraint was added `NOT VALID` over rows that break it, is not split: its plan is `whole`,
/// whose read binds no bound and reads every row.
///
/// The same histogram splits the table before the constraint comes, so the plan after it is
/// whole for the refusal alone.
#[tokio::test]
async fn a_histogram_its_key_s_type_refuses_leaves_a_table_whole() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.execute("CREATE DOMAIN signed AS bigint").await;
    given(
        &database,
        "CREATE TABLE t (k signed PRIMARY KEY, n bigint NOT NULL, pad text) \
             WITH (autovacuum_enabled = false); \
         INSERT INTO t SELECT i - 150000, i, repeat('x', 250) \
             FROM generate_series(1, 300000) AS i; \
         ANALYZE t",
        &["t"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let split = planned(&*source, "t", &StreamState::default()).await;
    assert!(split.len() >= 2, "a split before the constraint: {split:?}");
    database
        .execute("ALTER DOMAIN signed ADD CONSTRAINT positive CHECK (VALUE > 0) NOT VALID")
        .await;
    let ids = planned(&*source, "t", &StreamState::default()).await;
    assert_eq!(ids, [tagged(&*source, "public", "t", "whole").await]);
    assert!(ids[0].starts_with("whole:"), "{ids:?}");
    let sent = keyed(&reading_whole(&*source, "t").await);
    assert_eq!(numbers(sent.batches()), (1..=300_000).collect::<Vec<i64>>());
}

/// A table never analysed has no statistics to split by, and is one partition, `whole`, which a
/// read reads in its key's order and checkpoints, and which a plan from its state names again.
#[tokio::test]
async fn an_unanalysed_table_is_one_partition() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE t (k bigint PRIMARY KEY, n bigint NOT NULL, pad text) \
             WITH (autovacuum_enabled = false); \
         INSERT INTO t SELECT i, i, repeat('x', 200) FROM generate_series(1, 300000) AS i",
        &["t"],
    )
    .await;
    let source = connected(&database, json!({"batch_rows": 100_000})).await;
    let ids = planned(&*source, "t", &StreamState::default()).await;
    assert_eq!(ids, [tagged(&*source, "public", "t", "whole").await]);
    assert!(ids[0].starts_with("whole:"), "{ids:?}");
    let sent = keyed(&reading_whole(&*source, "t").await);
    assert_eq!(numbers(sent.batches()), (1..=300_000).collect::<Vec<i64>>());
    let at: Vec<Vec<String>> = keys(&sent).into_iter().map(|(_, key)| key).collect();
    assert_eq!(at, [["100000".to_owned()], ["200000".to_owned()]]);
    let mut state = StreamState::default();
    state.partitions.insert(
        PartitionId::parse(ids[0].clone()).unwrap(),
        PartitionState::Cursor(Cursor::encode(1, &json!({"key": ["200000"]})).unwrap()),
    );
    assert_eq!(planned(&*source, "t", &state).await, ids);
    let rest = keyed(&reading(&*source, "t", "whole", Some(&json!({"key": ["200000"]}))).await);
    assert_eq!(
        numbers(rest.batches()),
        (200_001..=300_000).collect::<Vec<i64>>()
    );
}

/// A table of about three ranges' bytes, analysed: `t`, keyed by `k`, each row's `n` its key.
async fn three_ranges(database: &Database) {
    given(
        database,
        "CREATE TABLE t (k bigint PRIMARY KEY, n bigint NOT NULL, pad text) \
             WITH (autovacuum_enabled = false); \
         INSERT INTO t SELECT i, i, repeat('x', 250) FROM generate_series(1, 300000) AS i; \
         ANALYZE t",
        &["t"],
    )
    .await;
}

/// A plan from state that names the first and third of three ranges names them again, and covers
/// the second's stretch with one range of its own, its bounds those two ranges'; the rows of the
/// plan's ranges are a full read's, each once.
#[tokio::test]
async fn a_plan_from_state_keeps_its_ranges_and_covers_the_rest() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    three_ranges(&database).await;
    let source = connected(&database, json!({})).await;
    let fresh = planned(&*source, "t", &StreamState::default()).await;
    assert_eq!(fresh.len(), 3, "{fresh:?}");
    let kept = done(&[&fresh[0], &fresh[2]]);
    let replanned = planned(&*source, "t", &kept).await;
    assert_eq!(
        replanned, fresh,
        "the gap between them is the second's stretch"
    );
    // A state that names the second alone is covered before it and after it.
    let middle = planned(&*source, "t", &done(&[&fresh[1]])).await;
    assert_eq!(middle, fresh);
    let mut every: Vec<i64> = read_all(&*source, "t", &replanned)
        .await
        .into_iter()
        .flatten()
        .collect();
    every.sort_unstable();
    let whole = numbers(keyed(&reading_whole(&*source, "t").await).batches());
    assert_eq!(every, whole, "the plan's rows are a full read's");
    assert_eq!(whole.len(), 300_000);
}

/// A plan from state never splits again from statistics: once rows and a new `ANALYZE` move them
/// so that a fresh split differs, a plan from the same state names the same ranges and gaps.
#[tokio::test]
async fn a_plan_from_state_ignores_statistics_that_moved() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    three_ranges(&database).await;
    let source = connected(&database, json!({})).await;
    let fresh = planned(&*source, "t", &StreamState::default()).await;
    let kept = done(&[&fresh[0], &fresh[2]]);
    database
        .execute(
            "INSERT INTO t SELECT i, i, repeat('x', 250) \
                 FROM generate_series(1000001, 1600000) AS i; \
             ANALYZE t",
        )
        .await;
    let moved = planned(&*source, "t", &StreamState::default()).await;
    assert_ne!(moved, fresh, "a fresh split moved with the statistics");
    assert_eq!(planned(&*source, "t", &kept).await, fresh);
}

/// Of each key type, a read of a range resumed from each checkpoint it sent reads exactly the rows
/// of the range after it, in the key's order.
#[tokio::test]
async fn a_read_resumed_from_a_key_reads_the_rest_of_its_range() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for (kind, made) in key_types(60) {
        let database = postgres.database().await;
        given(&database, &made, &["t"]).await;
        let source = connected(&database, json!({"batch_rows": 7})).await;
        let whole = keyed(&reading(&*source, "t", "whole", None).await);
        // The range from the leading value of the tenth row to that of the fiftieth.
        let key_at = |row: usize| {
            let checkpoint = whole
                .checkpoints
                .iter()
                .find(|checkpoint| checkpoint.after * 7 >= row)
                .expect("a checkpoint");
            checkpoint.cursor.key[0].clone()
        };
        let (low, high) = (key_at(10), key_at(50));
        let range = range(Some(&low), Some(&high));
        let sent = keyed(&reading(&*source, "t", &range, None).await);
        let rows = numbers(sent.batches());
        assert!(rows.len() >= 20, "{kind}: {rows:?}");
        assert!(!sent.checkpoints.is_empty(), "{kind}: no checkpoint");
        // The range's rows are a run of the whole table's, in the key's order.
        let all = numbers(whole.batches());
        let start = all
            .iter()
            .position(|number| *number == rows[0])
            .expect("the range's first row");
        assert_eq!(all[start..start + rows.len()], rows, "{kind}");
        resumed(&*source, "t", &range, &sent).await;
    }
}

/// Holds the read of the partition `id` of `public`.`name` that sent `sent`, resumed from each
/// checkpoint it sent, to read exactly the rows it sent after that checkpoint.
async fn resumed(source: &dyn Source, name: &str, id: &str, sent: &Emitted<PastKey>) {
    let rows = numbers(sent.batches());
    for (after, key) in keys(sent) {
        let cursor = json!({ "key": key });
        let rest = keyed(&reading(source, name, id, Some(&cursor)).await);
        let read_before: usize = sent.batches().take(after).map(RecordBatch::num_rows).sum();
        assert_eq!(
            numbers(rest.batches()),
            rows[read_before..],
            "{name} {id}: past {key:?}"
        );
    }
}

/// A `money` key is read whole, by no ordering, as `whole`, its rows pushed with no checkpoint:
/// its text, which a range's bounds and a resumed key would carry, follows the server's
/// `lc_monetary`, which no stream's state holds, and under another locale of the same symbol reads
/// back as another amount.
#[tokio::test]
async fn a_money_key_is_read_whole() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE t (k money PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO t SELECT i::numeric::money, i FROM generate_series(1, 40) AS i",
        &["t"],
    )
    .await;
    let source = connected(&database, json!({"batch_rows": 3})).await;
    let ids = planned(&*source, "t", &StreamState::default()).await;
    assert_eq!(ids, ["whole"]);
    let whole = keyed(&reading(&*source, "t", "whole", None).await);
    let mut read_out = numbers(whole.batches());
    read_out.sort_unstable();
    assert_eq!(read_out, (1..=40).collect::<Vec<i64>>());
    assert!(whole.checkpoints.is_empty(), "{:?}", whole.checkpoints);
}

/// A key column named as the read names one of its outputs, `format` beside a column read by its
/// text, or `to_json` beside an array and a composite, is read in the key's order, whole and in a
/// range whose bounds the read sets, and resumed from each checkpoint.
#[tokio::test]
async fn a_key_named_as_an_output_of_the_read_is_read_in_its_order() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for made in [
        "CREATE TYPE pair AS (a integer, b text); \
         CREATE TABLE t (to_json integer PRIMARY KEY, n bigint NOT NULL, list integer[], \
             two pair); \
         INSERT INTO t SELECT i, i, ARRAY[i, 31 - i], ROW(31 - i, 'x')::pair \
             FROM generate_series(1, 30) AS i",
        "CREATE TABLE t (format text PRIMARY KEY, n bigint NOT NULL, span interval); \
         INSERT INTO t SELECT lpad(i::text, 3, '0'), i, i * interval '1 hour' \
             FROM generate_series(1, 30) AS i",
    ] {
        let database = postgres.database().await;
        given(&database, made, &["t"]).await;
        let source = connected(&database, json!({"batch_rows": 4})).await;
        let whole = keyed(&reading(&*source, "t", "whole", None).await);
        assert_eq!(
            numbers(whole.batches()),
            (1..=30).collect::<Vec<i64>>(),
            "{made}"
        );
        resumed(&*source, "t", "whole", &whole).await;
        // From the key of the eighth row to that of the twentieth.
        let checkpoints = &whole.checkpoints;
        let (low, high) = (&checkpoints[1].cursor.key[0], &checkpoints[4].cursor.key[0]);
        let range = range(Some(low), Some(high));
        let sent = keyed(&reading(&*source, "t", &range, None).await);
        assert_eq!(
            numbers(sent.batches()),
            (8..20).collect::<Vec<i64>>(),
            "{made}"
        );
        resumed(&*source, "t", &range, &sent).await;
    }
}

/// A key of a type whose order hangs on a collation inside it, which the tag of an id does not
/// hold, is read whole, by no ordering, as `whole`, its rows pushed with no checkpoint: a range
/// over `text`, a composite holding a `text`, a domain over either and a multirange over such a
/// range.
///
/// A key of a range of `pg_catalog` the source's list names, over a type of no collation, as
/// `int4range`, or of a domain over `text`, whose collation is its own, is still read by its key.
#[tokio::test]
async fn a_key_ordered_by_a_collation_inside_its_type_is_read_whole() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let unordered = ["spans", "pairs", "boxed", "couples", "multis"];
    let ordered = ["ints", "labels"];
    given(
        &database,
        "CREATE TYPE textrange AS RANGE (subtype = text); \
         CREATE TYPE named AS (a integer, b text); \
         CREATE DOMAIN span AS textrange; \
         CREATE DOMAIN couple AS named; \
         CREATE DOMAIN label AS text; \
         CREATE TABLE spans (k textrange PRIMARY KEY, n bigint NOT NULL); \
         CREATE TABLE pairs (k named PRIMARY KEY, n bigint NOT NULL); \
         CREATE TABLE boxed (k span PRIMARY KEY, n bigint NOT NULL); \
         CREATE TABLE couples (k couple PRIMARY KEY, n bigint NOT NULL); \
         CREATE TABLE multis (k textmultirange PRIMARY KEY, n bigint NOT NULL); \
         CREATE TABLE ints (k int4range PRIMARY KEY, n bigint NOT NULL); \
         CREATE TABLE labels (k label PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO pairs VALUES (ROW(1, 'a'), 1), (ROW(1, 'B'), 2), (ROW(2, 'c'), 3)",
        &[unordered.as_slice(), ordered.as_slice()].concat(),
    )
    .await;
    let source = connected(&database, json!({"batch_rows": 1})).await;
    for name in unordered {
        let ids = planned(&*source, name, &StreamState::default()).await;
        assert_eq!(ids, ["whole"], "{name}");
    }
    for name in ordered {
        let ids = planned(&*source, name, &StreamState::default()).await;
        assert!(
            matches!(ids.as_slice(), [id] if id.starts_with("whole:")),
            "{name}: {ids:?}"
        );
    }
    let sent = keyed(&reading(&*source, "pairs", "whole", None).await);
    let mut read_out = numbers(sent.batches());
    read_out.sort_unstable();
    assert_eq!(read_out, [1, 2, 3]);
    assert!(sent.checkpoints.is_empty(), "{:?}", sent.checkpoints);
}

/// The tables of [`a_key_whose_order_no_id_holds_is_read_whole`], each keyed by `k`, with `n`
/// naming its rows.
const UNHELD: &str = "CREATE EXTENSION IF NOT EXISTS citext; \
     CREATE DOMAIN casing AS citext COLLATE \"C\"; \
     CREATE TABLE cased (k citext COLLATE \"C\" PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE recased (k casing PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE odds (k odd PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE registered (k regclass PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE nodes (k pg_node_tree PRIMARY KEY, n bigint NOT NULL); \
     INSERT INTO nodes SELECT r.ev_action, r.oid::bigint FROM pg_catalog.pg_rewrite AS r \
         ORDER BY r.oid LIMIT 3; \
     CREATE DOMAIN document AS jsonb; \
     CREATE TYPE jsonspan AS RANGE (subtype = jsonb); \
     CREATE TYPE duo AS (a integer, b integer); \
     CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy'); \
     CREATE TYPE step AS RANGE (subtype = integer); \
     CREATE TABLE documents (k jsonb PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE filed (k document PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE spanned (k jsonspan PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE duos (k duo PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE moods (k mood PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE steps (k step PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE lists (k integer[] PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE ids (k uuid PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE ints (k int4range PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE notes (k text PRIMARY KEY, n bigint NOT NULL); \
     CREATE TABLE folded (k citext PRIMARY KEY, n bigint NOT NULL); \
     INSERT INTO documents VALUES ('\"a\"', 1), ('\"B\"', 2), ('\"c\"', 3)";

/// A key of a type whose order hangs on what no partition's id holds is read whole, by no
/// ordering, as `whole`: `jsonb`, which compares its strings by the database's default collation,
/// a domain over it and a range over it; `citext` of another collation than the default, and a
/// domain over such a one, which the default lower-cases; a type whose own definition orders it,
/// which can change under its name: a composite, even of two `integer`s, an enum, a range outside
/// `pg_catalog`, even over `integer`, and a user's own collatable type; a type of the server's own
/// internals, as `pg_node_tree`, which keys a table through its cast to `text`, filled from
/// `pg_rewrite`; and a type of `pg_catalog` the source does not know the order of, as `regclass`.
///
/// A key of a type of `pg_catalog` that the source knows the order of, as `uuid` and
/// `int4range`, and of a collatable type, whose collation the id holds, as `text` and `citext` of
/// the default, is read by its key; an `integer[]` is read whole, as every array key is.
#[tokio::test]
async fn a_key_whose_order_no_id_holds_is_read_whole() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let unordered = [
        "documents",
        "filed",
        "spanned",
        "duos",
        "moods",
        "steps",
        "lists",
        "cased",
        "recased",
        "odds",
        "registered",
        "nodes",
    ];
    let ordered = ["ids", "ints", "notes", "folded"];
    database.execute(ODD).await;
    given(
        &database,
        UNHELD,
        &[unordered.as_slice(), ordered.as_slice()].concat(),
    )
    .await;
    let source = connected(&database, json!({"batch_rows": 1})).await;
    let mut tagged = Vec::new();
    for name in unordered {
        let ids = planned(&*source, name, &StreamState::default()).await;
        if ids != ["whole"] {
            tagged.push((name, ids));
        }
    }
    assert!(tagged.is_empty(), "planned under a tag: {tagged:?}");
    for name in ordered {
        let ids = planned(&*source, name, &StreamState::default()).await;
        assert!(
            matches!(ids.as_slice(), [id] if id.starts_with("whole:")),
            "{name}: {ids:?}"
        );
    }
    let sent = keyed(&reading(&*source, "documents", "whole", None).await);
    let mut read_out = numbers(sent.batches());
    read_out.sort_unstable();
    assert_eq!(read_out, [1, 2, 3]);
    assert!(sent.checkpoints.is_empty(), "{:?}", sent.checkpoints);
}

/// A small table `t` keyed by `k`, a `bigint`, of rows 1 to 100, each row's `n` its key.
async fn hundred(database: &Database) {
    given(
        database,
        "CREATE TABLE t (k bigint PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO t SELECT i, i FROM generate_series(1, 100) AS i",
        &["t"],
    )
    .await;
}

/// A range that holds no row pushes nothing and records nothing; one of a whole number of
/// batches ends on its last batch, with no checkpoint after it, so the engine records it done.
#[tokio::test]
async fn a_range_with_no_rows_records_nothing_and_a_full_one_ends_on_a_batch() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    hundred(&database).await;
    let source = connected(&database, json!({"batch_rows": 10})).await;
    let empty = reading(&*source, "t", &range(Some("1000"), Some("2000")), None).await;
    empty.ended.expect("a read of no row");
    assert!(empty.events.is_empty(), "{:?}", empty.events);
    let sent = keyed(&reading(&*source, "t", &range(Some("11"), Some("41")), None).await);
    assert_eq!(numbers(sent.batches()), (11..=40).collect::<Vec<i64>>());
    assert_eq!(sent.pushes.len(), 3);
    assert_eq!(
        keys(&sent),
        [(1, vec!["20".to_owned()]), (2, vec!["30".to_owned()])]
    );
    let open = keyed(&reading(&*source, "t", &range(None, Some("11")), None).await);
    assert_eq!(numbers(open.batches()), (1..=10).collect::<Vec<i64>>());
    assert!(open.checkpoints.is_empty());
}

/// A read populates its bounds over the table as it stands as the read locks it: a column of a
/// domain added since the source connected, or one retyped to a domain, neither of which holds a
/// null, takes a row of the table as their base, so `check` lets either through and a range and a
/// resume read their rows; and once the domain's column is gone again, the read still reads them.
#[tokio::test]
async fn a_domain_since_connect_bounds_a_read_over_the_table_as_it_stands() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    hundred(&database).await;
    let source = connected(&database, json!({})).await;
    let twenty = range(Some("20"), Some("60"));
    let cursor = json!({ "key": ["30"] });
    for change in [
        "CREATE DOMAIN tag AS text NOT NULL; ALTER TABLE t ADD COLUMN tag tag DEFAULT 'x'",
        "ALTER TABLE t DROP COLUMN tag",
        "CREATE DOMAIN counted AS bigint NOT NULL; ALTER TABLE t ALTER COLUMN n TYPE counted",
    ] {
        database.execute(change).await;
        source
            .check()
            .await
            .unwrap_or_else(|error| panic!("{change}: {error}"));
        let sent = keyed(&reading(&*source, "t", &twenty, None).await);
        assert_eq!(
            numbers(sent.batches()),
            (20..60).collect::<Vec<i64>>(),
            "{change}"
        );
        let rest = keyed(&reading(&*source, "t", &twenty, Some(&cursor)).await);
        assert_eq!(
            numbers(rest.batches()),
            (31..60).collect::<Vec<i64>>(),
            "{change}"
        );
    }
}

/// A key a read of a range resumes past is refused before anything is pushed, `cursor_invalid`,
/// naming the table and no value, where it lies outside the range, its high bound among it, or is
/// no text its column's type reads; one at the range's low bound is the start of the rest.
#[tokio::test]
async fn a_resume_key_outside_its_range_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    hundred(&database).await;
    let source = connected(&database, json!({})).await;
    let twenty = range(Some("20"), Some("60"));
    for key in ["70", "10", "60", "abc", "99999999999999999999", "-0x"] {
        let cursor = json!({ "key": [key] });
        let error = reading(&*source, "t", &twenty, Some(&cursor))
            .await
            .refused();
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{key}: {error}");
        assert_eq!(error.code(), Some("cursor_invalid"), "{key}: {error}");
        named_once(&error, "public", "t");
        assert!(!error.to_string().contains(key), "{key}: {error}");
    }
    let cursor = json!({ "key": ["20"] });
    let rest = keyed(&reading(&*source, "t", &twenty, Some(&cursor)).await);
    assert_eq!(numbers(rest.batches()), (21..60).collect::<Vec<i64>>());
    // The whole table past a key its type does not read is refused too, as is a key its domain
    // refuses.
    let cursor = json!({ "key": ["abc"] });
    let error = reading(&*source, "t", "whole", Some(&cursor))
        .await
        .refused();
    assert_eq!(error.code(), Some("cursor_invalid"), "{error}");
    database
        .execute("CREATE DOMAIN positive AS bigint CHECK (VALUE > 0)")
        .await;
    given(
        &database,
        "CREATE TABLE d (k positive PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO d VALUES (1, 1), (2, 2)",
        &["d"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let cursor = json!({ "key": ["0"] });
    let error = reading(&*source, "d", "whole", Some(&cursor))
        .await
        .refused();
    assert_eq!(error.code(), Some("cursor_invalid"), "{error}");
    let cursor = json!({ "key": ["1"] });
    let rest = keyed(&reading(&*source, "d", "whole", Some(&cursor)).await);
    assert_eq!(numbers(rest.batches()), [2]);
}

/// A key whose cursor is too long for the cursors whoever takes the read takes has its
/// checkpoint passed over, never cut: the read checkpoints at the keys that fit, and reads on.
#[tokio::test]
async fn a_key_too_long_for_a_cursor_skips_its_checkpoint() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE t (k text PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO t VALUES ('a', 1), ('b', 2), ('c' || repeat('x', 5120), 3), ('d', 4), \
             ('e', 5)",
        &["t"],
    )
    .await;
    let source = connected(&database, json!({"batch_rows": 1})).await;
    let limits = Limits {
        cursor_bytes: MIN_CURSOR_BYTES,
        ..Limits::default()
    };
    let whole = request(&*source, "t", "whole", None).await;
    let sent = keyed(&Drain::new(whole).within(limits).run(&*source).await);
    assert_eq!(numbers(sent.batches()), [1, 2, 3, 4, 5]);
    assert_eq!(
        keys(&sent),
        [
            (1, vec!["a".to_owned()]),
            (2, vec!["b".to_owned()]),
            (4, vec!["d".to_owned()]),
        ]
    );
}

/// The state of a stream that names a partition no plan of its table names is refused before
/// anything is read, `partition_invalid`: an id of another shape, `whole` beside ranges, ranges
/// that overlap, a gap between ranges whose bounds no id holds, and a range of a table with no
/// key.
#[tokio::test]
async fn a_plan_from_state_of_another_plan_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    hundred(&database).await;
    given(
        &database,
        "CREATE TABLE log (n bigint); CREATE TABLE named (k text PRIMARY KEY, n bigint)",
        &["log", "named"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let long = |head: char| format!("{head}{}", "x".repeat(199));
    let (low, high) = (range(None, Some(&long('a'))), range(Some(&long('m')), None));
    let one = range(Some("1"), Some("20"));
    let (ten, thirty) = (range(Some("10"), Some("30")), range(None, Some("30")));
    let abc = range(Some("abc"), None);
    for (name, ids) in [
        ("t", vec!["cursor"]),
        ("t", vec!["whole", &one]),
        ("t", vec![&one, &ten]),
        ("t", vec![&one, &thirty]),
        ("t", vec![&abc]),
        ("named", vec![&low, &high]),
        ("log", vec![&one]),
    ] {
        let mut named_ids = Vec::with_capacity(ids.len());
        for id in ids {
            named_ids.push(tagged(&*source, "public", name, id).await);
        }
        let ids: Vec<&str> = named_ids.iter().map(String::as_str).collect();
        let error = source
            .plan(&stream("public", name), &done(&ids))
            .await
            .expect_err("a state no plan makes");
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{ids:?}: {error}");
        assert_eq!(error.code(), Some("partition_invalid"), "{ids:?}: {error}");
        named_once(&error, "public", name);
        // A range's id carries key values, which a refusal never quotes.
        assert!(!error.to_string().contains("\"r:"), "{error}");
        assert_eq!(error.hint(), Some(RESET), "{ids:?}: {error}");
    }
    // A state of whole alone, of a table with no key or one read by its key, names it again; a
    // table read by its key names its whole with its key's tag, and its whole of no tag is none.
    for name in ["t", "log"] {
        let whole = tagged(&*source, "public", name, "whole").await;
        assert_eq!(planned(&*source, name, &done(&[&whole])).await, [whole]);
    }
    let error = source
        .plan(&stream("public", "t"), &done(&["whole"]))
        .await
        .expect_err("a whole of no tag");
    assert_eq!(error.code(), Some("partition_invalid"), "{error}");
    assert_eq!(error.hint(), Some(RESET), "{error}");
}

/// How a refusal of a state no plan of its table names says to mend it.
const RESET: &str = "reset the stream, so a new full read plans it again";

/// A table keyed by an array is read whole, as a table with no key is: one partition, from its
/// start, with no checkpoint, and no cursor past a key, which its key's text, an array, cannot be
/// bound as an element of an array of its type.
#[tokio::test]
async fn a_table_keyed_by_an_array_is_read_whole() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE t (k integer[] PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO t VALUES ('{1,2}', 1), ('{3}', 2), ('{}', 3), ('{{1,2},{3,4}}', 4); \
         ANALYZE t",
        &["t"],
    )
    .await;
    let source = connected(&database, json!({"batch_rows": 1})).await;
    assert_eq!(
        planned(&*source, "t", &StreamState::default()).await,
        ["whole"]
    );
    let sent = keyed(&reading(&*source, "t", "whole", None).await);
    assert_eq!(sent.pushes.len(), 4);
    assert!(sent.checkpoints.is_empty(), "{:?}", sent.checkpoints);
    let cursor = json!({ "key": ["{1,2}"] });
    let error = reading(&*source, "t", "whole", Some(&cursor))
        .await
        .refused();
    assert_eq!(error.code(), Some("cursor_invalid"), "{error}");
}

/// A plan of a table read by its key refuses it where `check` would, as a read does, naming it.
#[tokio::test]
async fn a_plan_of_a_table_changed_since_connect_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    hundred(&database).await;
    let source = connected(&database, json!({})).await;
    database
        .execute("ALTER TABLE t ALTER COLUMN n TYPE integer")
        .await;
    let error: ConnectorError = source
        .plan(&stream("public", "t"), &StreamState::default())
        .await
        .expect_err("a table that changed");
    assert_eq!(error.code(), Some("stream_changed"), "{error}");
    named_once(&error, "public", "t");
}

/// A key of an extension's type, `citext`, of the database's default collation, is read in its own
/// order and resumed from each checkpoint, alone, as the second column of a key, and as the first
/// of `(citext, integer)`, in a database whose default collation is `C`.
///
/// Its bounds compare by its own operators, which order its rows: a bare `>` in the source's
/// sessions, whose `search_path` is `pg_catalog` alone, would compare it as `text`, by bytes, and
/// pass over `B` past `a`; and a bare `=` past `(a, 1)` would tell `A` from `a`, and pass over
/// `(A, 2)`, which the key's own order puts after it.
#[tokio::test]
async fn a_citext_key_is_read_and_resumed_in_its_own_order() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database_in("LOCALE 'C'").await;
    given(
        &database,
        "CREATE EXTENSION citext SCHEMA public; \
         CREATE TABLE t (k citext PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO t VALUES ('a', 1), ('B', 2), ('c', 3), ('D', 4), ('e', 5); \
         CREATE TABLE pair (a integer, b citext, n bigint NOT NULL, PRIMARY KEY (a, b)); \
         INSERT INTO pair VALUES (1, 'a', 1), (1, 'B', 2), (1, 'c', 3), (2, 'a', 4), \
             (2, 'B', 5); \
         CREATE TABLE ci (b citext, k integer, n bigint NOT NULL, PRIMARY KEY (b, k)); \
         INSERT INTO ci VALUES ('a', 1, 1), ('A', 2, 2), ('B', 1, 3), ('c', 1, 4)",
        &["t", "pair", "ci"],
    )
    .await;
    let source = connected(&database, json!({"batch_rows": 1})).await;
    for (table, rows) in [("t", 5), ("pair", 5), ("ci", 4)] {
        let whole = keyed(&reading(&*source, table, "whole", None).await);
        assert_eq!(
            numbers(whole.batches()),
            (1..=rows).collect::<Vec<i64>>(),
            "{table}"
        );
        assert_eq!(
            whole.checkpoints.len(),
            usize::try_from(rows - 1).unwrap(),
            "{table}"
        );
        resumed(&*source, table, "whole", &whole).await;
    }
}

/// A `citext` key, lower case in its first half and upper case in its second, is split into ranges
/// whose reads hold every row once, and so is a key of an `integer` and a `citext`, in a database
/// whose default collation is `C`, where `text` orders every upper-case key before every lower-case
/// one, and `citext` orders them by their numbers.
///
/// Postgres ranks a split's bounds by the key's own type, and each range's read bounds the key by
/// its own operators; a range of the second key, resumed from each of its checkpoints, reads the
/// rest of it.
#[tokio::test]
async fn a_citext_key_splits_into_ranges_that_hold_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database_in("LOCALE 'C'").await;
    given(
        &database,
        "CREATE EXTENSION citext SCHEMA public; \
         CREATE TABLE t (k citext PRIMARY KEY, n bigint NOT NULL, pad text) \
             WITH (autovacuum_enabled = false); \
         INSERT INTO t SELECT CASE WHEN i <= 150000 THEN 'x' ELSE 'X' END \
             || pg_catalog.lpad(i::text, 7, '0'), i, repeat('p', 250) \
             FROM generate_series(1, 300000) AS i; \
         CREATE TABLE pair (a integer, b citext, n bigint NOT NULL, pad text, \
             PRIMARY KEY (a, b)) WITH (autovacuum_enabled = false); \
         INSERT INTO pair SELECT i / 2, CASE WHEN i % 2 = 0 THEN 'B' ELSE 'a' END, i, \
             repeat('p', 250) FROM generate_series(1, 300000) AS i; \
         ANALYZE t, pair",
        &["t", "pair"],
    )
    .await;
    let source = connected(&database, json!({"batch_rows": 100_000})).await;
    for table in ["t", "pair"] {
        let ids = planned(&*source, table, &StreamState::default()).await;
        assert!(ids.len() >= 2, "{table}: {ids:?}");
        let mut every: Vec<i64> = read_all(&*source, table, &ids)
            .await
            .into_iter()
            .flatten()
            .collect();
        every.sort_unstable();
        assert!(
            every.iter().copied().eq(1..=300_000),
            "{table}: each row once"
        );
    }
    let resumable = connected(&database, json!({"batch_rows": 3})).await;
    let small = range(Some("10"), Some("20"));
    let pair = request(&*source, "pair", &small, None).await;
    let sent = keyed(&Drain::new(pair).run(&*resumable).await);
    // From the key (10, 'a'), the row 21, to (19, 'B'), the row 38: `a` sorts before `B`.
    let order: Vec<i64> = (10..20).flat_map(|a| [2 * a + 1, 2 * a]).collect();
    assert_eq!(numbers(sent.batches()), order);
    resumed(&*resumable, "pair", &small, &sent).await;
}

/// An operator of a key's ordering moved to another schema since the source connected, which no
/// lock of the table holds off, refuses a read of a range resumed past a key as the table changed,
/// before any push: the check of where it resumes names the operator where the source found it,
/// and the server finds none.
#[tokio::test]
async fn a_key_s_operator_moved_since_connect_is_refused_as_a_change() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.execute(MOVABLE).await;
    given(
        &database,
        "CREATE TABLE marks (k citext PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO marks VALUES ('a', 1), ('b', 2), ('c', 3), ('d', 4)",
        &["marks"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let id = range(Some("a"), Some("z"));
    let past = json!({"key": ["b"]});
    let rest = keyed(&reading(&*source, "marks", &id, Some(&past)).await);
    assert_eq!(numbers(rest.batches()), [3, 4], "past b by citext's >");
    database
        .execute("ALTER OPERATOR public.>= (citext, citext) SET SCHEMA other")
        .await;
    let error = reading(&*source, "marks", &id, Some(&past)).await.refused();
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

/// What makes `posint`, a domain over `integer` whose check calls `positive(integer)`, a
/// `LANGUAGE sql` function that calls `held(integer)`, and which its `SET` keeps the planner from
/// inlining, so the server reads its body each time a statement calls it: `held` dropped, which no
/// dependency holds off, leaves every call of `positive` one the server refuses, 42883.
const POSITIVE: &str = "CREATE FUNCTION held(integer) RETURNS boolean IMMUTABLE LANGUAGE sql \
         AS 'SELECT $1 > 0'; \
     CREATE FUNCTION positive(integer) RETURNS boolean IMMUTABLE LANGUAGE sql \
         SET search_path = public AS 'SELECT held($1)'; \
     CREATE DOMAIN posint AS integer CHECK (positive(VALUE))";

/// A function a key's domain calls dropped since the source connected is no moved operator: the
/// server's refusal of the check of where a read resumes, 42883, stands as the source's failure,
/// since the operators of the key's ordering are where the source found them.
///
/// The check of the whole table past a key names no operator of an ordering, and its refusal is
/// the server's as it is; that of a range does, and the source reads the key's ordering again
/// before it lets the server's refusal stand.
#[tokio::test]
async fn a_missing_function_a_key_s_domain_calls_is_no_moved_operator() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.execute(POSITIVE).await;
    given(
        &database,
        "CREATE TABLE checked (k posint PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO checked VALUES (1, 1), (2, 2), (3, 3)",
        &["checked"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let past = json!({"key": ["1"]});
    let ids = [
        tagged(&*source, "public", "checked", "whole").await,
        tagged(&*source, "public", "checked", &range(Some("1"), Some("9"))).await,
    ];
    for id in &ids {
        let rest = keyed(&reading(&*source, "checked", id, Some(&past)).await);
        assert_eq!(numbers(rest.batches()), [2, 3], "{id}");
    }
    database.execute("DROP FUNCTION held(integer)").await;
    for id in &ids {
        let error = reading(&*source, "checked", id, Some(&past))
            .await
            .refused();
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{id}: {error}");
        let message = error.to_string();
        assert!(
            message.contains("held(integer) does not exist"),
            "{message}"
        );
        assert!(!message.contains("no longer where"), "{message}");
    }
}

/// A view whose `LANGUAGE sql` function lost a function it calls is no moved operator: the
/// server's refusal of the read's `COPY` past a value, 42883, stands as the source's failure,
/// since the operators of the cursor's ordering are where the source found them.
///
/// The function is not inlined, so the view's probe as `check` runs it, for no row, calls it not,
/// and neither does the question of the cursor's nulls, which reads no column it computes.
#[tokio::test]
async fn a_view_whose_function_lost_a_function_is_no_moved_operator() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.execute(POSITIVE).await;
    given(
        &database,
        "CREATE TABLE seen (n bigint PRIMARY KEY, c integer NOT NULL); \
         INSERT INTO seen VALUES (1, 1), (2, 2), (3, 3); \
         CREATE VIEW sighted AS SELECT n, c, positive(c) AS fine FROM seen",
        &["seen", "sighted"],
    )
    .await;
    let settings = json!({"tables": {"public": {"sighted": {"cursor": "c"}}}});
    let source = connected(&database, settings).await;
    let ids = planned(&*source, "sighted", &StreamState::default()).await;
    let past = json!({"value": "1"});
    let rest = reading(&*source, "sighted", &ids[0], Some(&past)).await;
    rest.ended.expect("a read past 1 before the drop");
    database.execute("DROP FUNCTION held(integer)").await;
    let error = reading(&*source, "sighted", &ids[0], Some(&past))
        .await
        .refused();
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert_eq!(error.code(), None, "{error}");
    let message = error.to_string();
    assert!(
        message.contains("held(integer) does not exist"),
        "{message}"
    );
    assert!(!message.contains("no longer where"), "{message}");
}
