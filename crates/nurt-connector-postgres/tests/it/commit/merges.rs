//! What a commit makes of a table that merges: one row a key, a change stream's deletes guarded
//! by sequence, every version of a history, and a child table that follows its root.
//!
//! Each is one small case, which certification covers in depth.

use std::sync::Arc;

use connectors_testkit::Postgres;
use nurt_connector::arrow_array::{
    BinaryArray, BooleanArray, Int8Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use nurt_connector::{
    ChangeColumns, ChangeOp, ChildTable, ConnectorErrorKind, Deletion, GenerationId,
    HistoryColumns, LogicalType, MergeKey, RootKey, TableRef, TimeUnit,
};

use super::{Committing, SEQUENCED, batch, execute, keyed, refused, seq, sequenced};

/// A batch of `rows` of an id, a name and a sequence.
fn named(rows: &[(i64, Option<&str>, u8)]) -> RecordBatch {
    let ids = rows.iter().map(|(id, _, _)| *id);
    let names: Vec<Option<&str>> = rows.iter().map(|(_, name, _)| *name).collect();
    let seqs = rows.iter().map(|(_, _, last)| seq(*last));
    batch(vec![
        ("id", Arc::new(Int64Array::from_iter_values(ids))),
        ("name", Arc::new(StringArray::from(names))),
        ("seq", Arc::new(BinaryArray::from_iter_values(seqs))),
    ])
}

/// [`named`]'s rows, each with the op `ops` gives it.
fn changes(rows: &[(ChangeOp, i64, Option<&str>, u8)]) -> RecordBatch {
    let named = named(
        &rows
            .iter()
            .map(|(_, id, name, last)| (*id, *name, *last))
            .collect::<Vec<_>>(),
    );
    let ops: Vec<i8> = rows.iter().map(|(op, ..)| op.code()).collect();
    let mut columns: Vec<(&str, _)> = ["id", "name", "seq"]
        .into_iter()
        .zip(named.columns().iter().cloned())
        .collect();
    columns.push(("op", Arc::new(Int8Array::from(ops)) as _));
    batch(columns)
}

/// The columns of the tables [`named`] fills.
const NAMED: [(&str, LogicalType); 3] = [
    ("id", LogicalType::Int64),
    ("name", LogicalType::Utf8),
    ("seq", LogicalType::Binary),
];

#[tokio::test]
async fn a_merge_keeps_one_row_a_key() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let merged = keyed("merged");
    committing.create(&merged, &NAMED).await;
    let first = named(&[(1, Some("a"), 1), (2, Some("b"), 1), (1, Some("a2"), 2)]);
    committing.stage(&merged, 1, first).await;
    committing.publish(&[1]).await;
    let shown = || committing.table("merged", "id, name", "id");
    assert_eq!(shown().await, ["(1,a2)", "(2,b)"]);
    let second = named(&[(2, Some("b2"), 1), (3, Some("c"), 1)]);
    committing.stage(&merged, 2, second).await;
    committing.publish(&[2]).await;
    let shown = committing.table("merged", "id, name", "id").await;
    assert_eq!(shown, ["(1,a2)", "(2,b2)", "(3,c)"]);
}

/// A table `orders` that merges a change stream, whose deletes remove rows.
fn orders() -> TableRef {
    let mut orders = keyed("orders");
    if let Some(key) = &mut orders.merge {
        key.changes = Some(ChangeColumns {
            op: "op".into(),
            unchanged: None,
            deletion: Deletion::Hard,
        });
    }
    orders
}

#[tokio::test]
async fn a_change_merge_applies_deletes_and_guards_by_sequence() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let orders = orders();
    committing.create(&orders, &NAMED).await;
    let (insert, update, delete) = (ChangeOp::Insert, ChangeOp::Update, ChangeOp::Delete);
    let first = changes(&[(insert, 1, Some("a"), 1), (insert, 2, Some("b"), 2)]);
    committing.stage(&orders, 1, first).await;
    committing.publish(&[1]).await;
    let second = changes(&[(update, 1, Some("a2"), 5), (delete, 2, None, 6)]);
    committing.stage(&orders, 2, second).await;
    committing.publish(&[2]).await;
    assert_eq!(
        committing.table("orders", "id, name", "id").await,
        ["(1,a2)"]
    );
    // Changes from before what was published, or before a key's delete, change nothing.
    let stale = changes(&[
        (update, 1, Some("stale"), 3),
        (insert, 2, Some("back"), 4),
        (insert, 3, Some("c"), 7),
    ]);
    committing.stage(&orders, 3, stale).await;
    committing.publish(&[3]).await;
    let shown = committing.table("orders", "id, name", "id").await;
    assert_eq!(shown, ["(1,a2)", "(3,c)"]);
}

#[tokio::test]
async fn a_swap_forgets_the_tombstones_of_the_table_it_replaces() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let orders = orders();
    committing.create(&orders, &NAMED).await;
    let (insert, delete) = (ChangeOp::Insert, ChangeOp::Delete);
    let inserted = changes(&[(insert, 1, Some("a"), 1)]);
    committing.stage(&orders, 1, inserted).await;
    committing.publish(&[1]).await;
    committing
        .stage(&orders, 2, changes(&[(delete, 1, None, 6)]))
        .await;
    committing.publish(&[2]).await;
    let buried = "SELECT id::text FROM \"_nurt_tombstones__orders\"";
    assert_eq!(committing.rows(buried).await, ["1"]);
    // A replace generation is a snapshot, which merges by key with no change stream.
    let generation = TableRef {
        generation: Some(GenerationId(2)),
        ..keyed("orders")
    };
    let replacing = named(&[(2, Some("b"), 1)]);
    committing.stage(&generation, 3, replacing).await;
    let mut meta = committing.meta(&[3]);
    meta.finish_generations = vec![(orders.path.clone(), GenerationId(2))];
    committing.commit(&meta).await.expect("the commit lands");
    assert!(committing.rows(buried).await.is_empty());
    // A change of key 1 from before its delete applies to the table swapped in.
    committing
        .stage(&orders, 4, changes(&[(insert, 1, Some("again"), 4)]))
        .await;
    committing.publish(&[4]).await;
    let shown = committing.table("orders", "id, name", "id").await;
    assert_eq!(shown, ["(1,again)", "(2,b)"]);
}

/// A table `versions` that keeps every version of each key.
pub(super) fn versions() -> TableRef {
    let mut versions = keyed("versions");
    if let Some(key) = &mut versions.merge {
        key.history = Some(HistoryColumns {
            valid_from: "valid_from".into(),
            valid_to: "valid_to".into(),
            is_current: "is_current".into(),
            row_hash: "row_hash".into(),
        });
    }
    versions
}

/// The columns of [`versions`]: [`NAMED`]'s, then those of its history.
pub(super) fn versioned() -> Vec<(&'static str, LogicalType)> {
    let instant = LogicalType::Timestamp(TimeUnit::Microsecond, None);
    let mut columns = NAMED.to_vec();
    columns.extend([
        ("valid_from", instant.clone()),
        ("valid_to", instant),
        ("is_current", LogicalType::Bool),
        ("row_hash", LogicalType::Binary),
    ]);
    columns
}

/// Upserts of an id, a name and a sequence, each taking effect at `at` seconds, as the engine
/// writes a history: open, current, and hashed by the name.
pub(super) fn upserts(rows: &[(i64, &str, u8)], at: i64) -> RecordBatch {
    let named = named(
        &rows
            .iter()
            .map(|(id, name, last)| (*id, Some(*name), *last))
            .collect::<Vec<_>>(),
    );
    let count = rows.len();
    let hashes = rows.iter().map(|(_, name, _)| {
        let mut hash = [0; 32];
        hash[..name.len()].copy_from_slice(name.as_bytes());
        hash
    });
    let mut columns: Vec<(&str, _)> = ["id", "name", "seq"]
        .into_iter()
        .zip(named.columns().iter().cloned())
        .collect();
    columns.extend([
        (
            "valid_from",
            Arc::new(TimestampMicrosecondArray::from(vec![at * 1_000_000; count])) as _,
        ),
        (
            "valid_to",
            Arc::new(TimestampMicrosecondArray::from(vec![None; count])) as _,
        ),
        (
            "is_current",
            Arc::new(BooleanArray::from(vec![true; count])) as _,
        ),
        (
            "row_hash",
            Arc::new(BinaryArray::from_iter_values(hashes)) as _,
        ),
    ]);
    batch(columns)
}

#[tokio::test]
async fn a_history_keeps_every_version() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let versions = versions();
    committing.create(&versions, &versioned()).await;
    committing
        .stage(&versions, 1, upserts(&[(1, "a", 1), (2, "b", 2)], 10))
        .await;
    committing.publish(&[1]).await;
    // Key 1 changes and opens a version; key 2's equal row changes nothing.
    committing
        .stage(&versions, 2, upserts(&[(1, "a2", 3), (2, "b", 4)], 20))
        .await;
    committing.publish(&[2]).await;
    let shown = committing
        .table(
            "versions",
            "id, name, extract(epoch FROM valid_from)::bigint, \
             extract(epoch FROM valid_to)::bigint, is_current",
            "id, valid_from",
        )
        .await;
    assert_eq!(shown, ["(1,a,10,20,f)", "(1,a2,20,,t)", "(2,b,10,,t)"]);
}

#[tokio::test]
async fn a_child_table_follows_its_root() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let roots = keyed("roots");
    let root = RootKey {
        table: "roots".into(),
        id: "id".into(),
        seq: "seq".into(),
    };
    let child = |name: &str| TableRef {
        merge: Some(MergeKey {
            columns: vec!["id".into()],
            seq: "seq".into(),
            root: Some(root.clone()),
            changes: None,
            history: None,
        }),
        ..super::table(name)
    };
    let items = child("items");
    committing.create(&roots, &SEQUENCED).await;
    committing.create(&items, &NAMED).await;
    committing.stage(&roots, 1, sequenced(&[1, 2])).await;
    let children = named(&[(1, Some("old"), 1), (2, Some("kept"), 2)]);
    committing.stage(&items, 1, children).await;
    committing.publish(&[1]).await;
    assert_eq!(
        committing.table("items", "id, name", "id").await,
        ["(1,old)", "(2,kept)"]
    );
    // Root 2 staged again, where its child table staged nothing: the commit lists the child
    // table, whose rows of root 2 are replaced by none, and one no row has reached.
    committing.stage(&roots, 2, sequenced(&[2])).await;
    let mut meta = committing.meta(&[2]);
    meta.child_tables = ["items", "unreached"]
        .map(|name| ChildTable {
            table: name.into(),
            merge: child(name).merge.expect("a child's key"),
        })
        .to_vec();
    committing.commit(&meta).await.expect("the commit lands");
    assert_eq!(
        committing.table("items", "id, name", "id").await,
        ["(1,old)"]
    );
    assert!(!committing.exists("unreached").await);
}

/// A child table the commit names where the database holds a table of that name no pipeline owns:
/// it is no table of the pipeline's to replace rows in, so the commit is refused as
/// `table_unowned`, and changes nothing.
#[tokio::test]
async fn a_child_table_no_pipeline_owns_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let roots = keyed("roots");
    committing.create(&roots, &SEQUENCED).await;
    committing.stage(&roots, 1, sequenced(&[1])).await;
    execute(
        &committing.database,
        "CREATE TABLE items (id int8); INSERT INTO items VALUES (1)",
    )
    .await;
    let mut meta = committing.meta(&[1]);
    meta.child_tables = vec![ChildTable {
        table: "items".into(),
        merge: MergeKey {
            columns: vec!["id".into()],
            seq: "seq".into(),
            root: Some(RootKey {
                table: "roots".into(),
                id: "id".into(),
                seq: "seq".into(),
            }),
            changes: None,
            history: None,
        },
    }];
    let error = refused(committing.commit(&meta).await);
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("table_unowned"));
    assert_eq!(committing.table("items", "id", "id").await, ["(1)"]);
    assert!(committing.table("roots", "id", "id").await.is_empty());
    assert_eq!(committing.reopen().await.landed, None);
}
