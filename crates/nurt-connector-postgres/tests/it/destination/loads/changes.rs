//! Change streams through the facade: a snapshot and then its changes, merged by key with each way
//! of deleting, kept as every version of each key, and appended as a log of every change.

use std::collections::BTreeMap;

use connectors_testkit::{Database, Postgres};
use nurt::{Connector, DeleteMode, Pipeline, ReadMode, Side, Stream, WriteMode};
use nurt_connector::ChangeOp;
use nurt_connector_reference::changes::{
    Change, ChangedStream, Row, Version, change, expected, history, snapshot,
};
use serde_json::json;

use super::{destination, host};
use crate::{run, succeeded};

/// A table of forty keys read in three snapshot partitions, then two hundred changes, partial
/// updates among them, which truncate it at each of `truncates`.
pub(super) fn orders(truncates: &[u64]) -> ChangedStream {
    ChangedStream {
        name: "orders".into(),
        keys: 40,
        snapshot_partitions: 3,
        changes: 200,
        batch_rows: 7,
        truncates: truncates.to_vec(),
        captured: 0,
        replayable: true,
        changed_at: false,
        partial: true,
    }
}

/// The change source under `seed`, keeping its positions in the slot `slot`, whose only stream is
/// `stream`.
pub(super) fn source(seed: u64, slot: &str, stream: &ChangedStream) -> Side {
    let stream = json!({
        "name": stream.name, "keys": stream.keys,
        "snapshot_partitions": stream.snapshot_partitions, "changes": stream.changes,
        "batch_rows": stream.batch_rows, "truncates": stream.truncates,
        "captured": stream.captured, "replayable": stream.replayable,
        "changed_at": stream.changed_at, "partial": stream.partial,
    });
    Side::new(Connector::new("sh.nurt.changes"))
        .config(json!({ "seed": seed, "slot": slot, "streams": [stream] }))
}

/// A row of a table that merges changes: its value and counter, and whether it is marked deleted.
pub(super) type Merged = (Row, bool);

/// Each row of the table `orders` in `database` by key, marked deleted where `soft` says the
/// table marks its deletes and the row's deletion time is set; a key held twice fails.
pub(super) async fn merged(database: &Database, soft: bool) -> BTreeMap<i64, Merged> {
    let deleted = if soft {
        "_nurt_deleted_at IS NOT NULL"
    } else {
        "false"
    };
    let sql = format!("SELECT id, value, n, {deleted} FROM orders");
    let mut held = BTreeMap::new();
    for row in database
        .admin()
        .await
        .query(&sql, &[])
        .await
        .expect("the table reads")
    {
        let (id, value, n) = (row.get(0), row.get(1), row.get(2));
        let previous = held.insert(id, (Row { value, n }, row.get(3)));
        assert!(previous.is_none(), "key {id} is held twice");
    }
    held
}

/// The table `stream`'s snapshot and changes leave under `seed` where deletes do as `deletes`
/// says and truncates apply, by key.
///
/// Hard deletes are [`expected`]'s model. A soft delete or a truncate marks a row and keeps its
/// values, which a partial update of it keeps too; an ignored delete leaves its row as it was.
pub(super) fn modeled(
    seed: u64,
    stream: &ChangedStream,
    deletes: DeleteMode,
) -> BTreeMap<i64, Merged> {
    let soft = deletes == DeleteMode::Soft;
    let mut table: BTreeMap<i64, Merged> = snapshot(seed, stream)
        .into_iter()
        .map(|(id, row)| (id, (row, false)))
        .collect();
    for position in 1..=stream.changes {
        match change(seed, stream, position) {
            Change::Upsert { id, value, n } => {
                let kept = table.get(&id).and_then(|(row, _)| row.value.clone());
                let value = value.or(kept);
                table.insert(id, (Row { value, n }, false));
            }
            Change::Delete { id } if deletes == DeleteMode::Hard => {
                table.remove(&id);
            }
            Change::Delete { id } if soft => {
                if let Some((_, deleted)) = table.get_mut(&id) {
                    *deleted = true;
                }
            }
            Change::Delete { .. } => {}
            Change::Truncate if soft => {
                for (_, deleted) in table.values_mut() {
                    *deleted = true;
                }
            }
            Change::Truncate => table.clear(),
        }
    }
    table
}

/// Merges `stream` of the change source under `seed` into the table `orders` of `database`,
/// its deletes doing as `deletes` says, in a pipeline of the name `pipeline`.
async fn merge(
    database: &Database,
    (seed, pipeline): (u64, &str),
    stream: &ChangedStream,
    deletes: DeleteMode,
) -> nurt::Outcome {
    let merged = Stream::new("orders")
        .read(ReadMode::Cdc)
        .write(WriteMode::merge(["id"]))
        .deletes(deletes);
    let builder = Pipeline::builder(
        pipeline,
        source(seed, pipeline, stream),
        destination(database),
    )
    .stream(merged);
    succeeded(run(&host(), builder).await)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_stream_merges_with_hard_deletes() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let stream = orders(&[120]);
    merge(&database, (21, "hard"), &stream, DeleteMode::Hard).await;
    let held: BTreeMap<i64, Row> = merged(&database, false)
        .await
        .into_iter()
        .map(|(id, (row, _))| (id, row))
        .collect();
    assert_eq!(held, expected(21, &stream));
    // The fold the other ways of deleting are held to is the source's own model here.
    let folded: BTreeMap<i64, Row> = modeled(21, &stream, DeleteMode::Hard)
        .into_iter()
        .map(|(id, (row, _))| (id, row))
        .collect();
    assert_eq!(folded, expected(21, &stream), "the test's model");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_stream_merges_with_soft_deletes() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let stream = orders(&[120]);
    merge(&database, (22, "soft"), &stream, DeleteMode::Soft).await;
    let held = merged(&database, true).await;
    assert_eq!(held, modeled(22, &stream, DeleteMode::Soft));
    // The rows no delete marked are the keys hard deletes leave, at the same changes; only a value
    // a partial update kept from a marked row differs.
    let live: BTreeMap<i64, i64> = held
        .iter()
        .filter(|(_, (_, deleted))| !deleted)
        .map(|(id, (row, _))| (*id, row.n))
        .collect();
    let hard: BTreeMap<i64, i64> = expected(22, &stream)
        .into_iter()
        .map(|(id, row)| (id, row.n))
        .collect();
    assert_eq!(live, hard, "the rows no delete marked");
    assert!(held.len() > live.len(), "no row is marked deleted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_stream_merges_ignoring_deletes() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let stream = orders(&[120]);
    let outcome = merge(&database, (23, "ignoring"), &stream, DeleteMode::Ignore).await;
    let ignored = outcome.report.streams["orders"].deletes_ignored;
    assert!(ignored > 0, "{:?}", outcome.report.streams);
    let held = merged(&database, false).await;
    assert_eq!(held, modeled(23, &stream, DeleteMode::Ignore));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_keeps_every_version() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    // Changes that say when they happened and set whole rows, as history needs, truncated at 90.
    let stream = ChangedStream {
        captured: 10,
        changed_at: true,
        partial: false,
        keys: 20,
        ..orders(&[90])
    };
    let kept = Stream::new("orders")
        .read(ReadMode::Cdc)
        .write(WriteMode::history(["id"]));
    let builder = Pipeline::builder(
        "history",
        source(24, "history", &stream),
        destination(&database),
    )
    .stream(kept);
    succeeded(run(&host(), builder).await);
    let micros = |column: &str| format!("(extract(epoch FROM {column}) * 1000000)::bigint");
    let sql = format!(
        "SELECT id, value, n, {}, {}, _nurt_is_current FROM orders",
        micros("_nurt_valid_from"),
        micros("_nurt_valid_to")
    );
    let rows = database
        .admin()
        .await
        .query(&sql, &[])
        .await
        .expect("the table reads");
    let mut versions: Vec<Version> = rows
        .iter()
        .map(|row| {
            let at = |micros: i64| u64::try_from(micros).expect("an instant after the epoch");
            Version {
                id: row.get(0),
                from: at(row.get(3)),
                value: row.get(1),
                n: row.get(2),
                to: row.get::<_, Option<i64>>(4).map(at),
                current: row.get(5),
                deleted: false,
            }
        })
        .collect();
    versions.sort();
    assert_eq!(versions, history(24, &stream, false));
}

/// A change as a log holds it: its position, op, key, value and counter.
type Logged = (u64, i16, Option<i64>, Option<String>, Option<i64>);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_log_appends_every_change() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let stream = orders(&[50]);
    let logged = Stream::new("orders").read(ReadMode::Cdc);
    let builder =
        Pipeline::builder("log", source(25, "log", &stream), destination(&database)).stream(logged);
    succeeded(run(&host(), builder).await);
    let rows = database
        .admin()
        .await
        .query("SELECT _nurt_seq, _nurt_op, id, value, n FROM orders", &[])
        .await
        .expect("the table reads");
    let mut held: Vec<Logged> = rows
        .iter()
        .map(|row| {
            let seq: Vec<u8> = row.get(0);
            let position = seq[8..].try_into().expect("a sequence of 16 bytes");
            (
                u64::from_be_bytes(position),
                row.get(1),
                row.get(2),
                row.get(3),
                row.get(4),
            )
        })
        .collect();
    held.sort();
    // The snapshot's rows, inserted at the position it was taken at, then each change once.
    let code = |op: ChangeOp| i16::from(op.code());
    let mut log: Vec<Logged> = snapshot(25, &stream)
        .into_iter()
        .map(|(id, row)| (0, code(ChangeOp::Insert), Some(id), row.value, Some(row.n)))
        .collect();
    log.extend(
        (1..=stream.changes).map(|position| match change(25, &stream, position) {
            Change::Upsert { id, value, n } => {
                (position, code(ChangeOp::Update), Some(id), value, Some(n))
            }
            Change::Delete { id } => (position, code(ChangeOp::Delete), Some(id), None, None),
            Change::Truncate => (position, code(ChangeOp::Truncate), None, None, None),
        }),
    );
    log.sort();
    assert_eq!(held, log);
}
