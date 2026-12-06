//! What a commit clears from staging once it has published every table: the rows it published
//! and those its abandoned segments staged, whatever the table's write mode, and never the rows
//! of a segment staged after it, which the next commit publishes once.

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, Int8Array, Int64Array, RecordBatch, StringArray};
use connectors_testkit::Postgres;
use nurt_connector::{ChangeColumns, ChangeOp, Deletion, LogicalType, TableRef};

use super::{Committing, batch, keyed, table};

/// The rows a segment of these tests stages: as many as a staging alone in a commit must hold to
/// be emptied rather than deleted from.
const ROWS: i64 = 10_000;

/// How a table of these tests takes its rows.
#[derive(Clone, Copy, Debug)]
enum Kind {
    /// Each row appended.
    Append,
    /// One row a key, the newest by sequence.
    Merge,
    /// A change stream, its deletes removing rows.
    HardChanges,
    /// A change stream, its deletes marking rows deleted.
    SoftChanges,
}

/// Every kind, each a staging the commit counts differently.
const KINDS: [Kind; 4] = [
    Kind::Append,
    Kind::Merge,
    Kind::HardChanges,
    Kind::SoftChanges,
];

impl Kind {
    /// The table `name`, taking its rows as this kind does.
    fn table(self, name: &str) -> TableRef {
        let deletion = match self {
            Self::Append => return table(name),
            Self::Merge => return keyed(name),
            Self::HardChanges => Deletion::Hard,
            Self::SoftChanges => Deletion::Soft {
                at: "deleted_at".into(),
            },
        };
        let mut changes = keyed(name);
        if let Some(key) = &mut changes.merge {
            key.changes = Some(ChangeColumns {
                op: "op".into(),
                unchanged: None,
                deletion,
            });
        }
        changes
    }

    /// The columns of the table, every one nullable.
    fn columns(self) -> Vec<(&'static str, LogicalType)> {
        let mut columns = vec![("id", LogicalType::Int64), ("name", LogicalType::Utf8)];
        if !matches!(self, Self::Append) {
            columns.push(("seq", LogicalType::Binary));
        }
        if matches!(self, Self::SoftChanges) {
            columns.push(("deleted_at", LogicalType::Int64));
        }
        columns
    }

    /// A batch of a row each of `ids`, each a key's first, inserted where the table takes
    /// changes.
    fn rows(self, ids: std::ops::Range<i64>) -> RecordBatch {
        let ids: Vec<i64> = ids.collect();
        let names = ids.iter().map(|id| format!("n{id}"));
        let mut columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int64Array::from(ids.clone()))),
            ("name", Arc::new(StringArray::from_iter_values(names))),
        ];
        if !matches!(self, Self::Append) {
            let seqs = ids.iter().map(|id| sequence(*id));
            columns.push(("seq", Arc::new(BinaryArray::from_iter_values(seqs))));
        }
        if matches!(self, Self::HardChanges | Self::SoftChanges) {
            let inserts = vec![ChangeOp::Insert.code(); ids.len()];
            columns.push(("op", Arc::new(Int8Array::from(inserts))));
        }
        if matches!(self, Self::SoftChanges) {
            let undeleted: Vec<Option<i64>> = vec![None; ids.len()];
            columns.push(("deleted_at", Arc::new(Int64Array::from(undeleted))));
        }
        batch(columns)
    }
}

/// The 16-byte sequence of the row of `id`: its id, big-endian, in its last eight bytes.
fn sequence(id: i64) -> [u8; 16] {
    let mut sequence = [0; 16];
    sequence[8..].copy_from_slice(&id.to_be_bytes());
    sequence
}

/// The integer the query `sql` answers, its only value.
async fn counted(committing: &Committing, sql: &str) -> i64 {
    let rows = committing.rows(&format!("SELECT ({sql})::text")).await;
    rows[0].parse().expect("a count")
}

/// What the staging of `t` holds: its rows of each of the segments `segments`, then all of its
/// rows.
async fn staged(committing: &Committing, segments: &[u64]) -> Vec<i64> {
    let mut held = Vec::new();
    for segment in segments {
        let sql = format!(
            "SELECT count(*) FROM \"_nurt_staging__t\" WHERE \"_nurt_segment\" = {segment}"
        );
        held.push(counted(committing, &sql).await);
    }
    held.push(counted(committing, "SELECT count(*) FROM \"_nurt_staging__t\"").await);
    held
}

#[tokio::test]
async fn a_commit_keeps_the_segments_staged_after_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for kind in KINDS {
        let mut committing = Committing::new(postgres).await;
        let t = kind.table("t");
        committing.create(&t, &kind.columns()).await;
        committing.stage(&t, 1, kind.rows(0..ROWS)).await;
        committing.stage(&t, 2, kind.rows(ROWS..2 * ROWS)).await;
        let first = committing.publish(&[1]).await;
        assert_eq!(i64::try_from(first.rows), Ok(ROWS), "{kind:?}");
        assert_eq!(counted(&committing, "SELECT count(*) FROM t").await, ROWS);
        // Only the segment staged after it, whole.
        assert_eq!(
            staged(&committing, &[2]).await,
            [ROWS, ROWS],
            "{kind:?}: the staging after the first commit"
        );
        assert_eq!(committing.recorded().await, ["(2,t)"], "{kind:?}");
        committing.publish(&[2]).await;
        let published = "SELECT count(DISTINCT id) FROM t WHERE id >= 0 AND id < 20000";
        assert_eq!(counted(&committing, published).await, 2 * ROWS, "{kind:?}");
        assert_eq!(
            counted(&committing, "SELECT count(*) FROM t").await,
            2 * ROWS,
            "{kind:?}: each row published once"
        );
        assert_eq!(staged(&committing, &[]).await, [0], "{kind:?}");
        assert!(committing.recorded().await.is_empty(), "{kind:?}");
    }
}
