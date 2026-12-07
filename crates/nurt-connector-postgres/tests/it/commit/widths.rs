//! A change stream's merge at the widest table Postgres merges one into, its flagged columns read
//! by number, where deletes remove rows and where they mark them; and one column wider, refused
//! before anything is staged.
//!
//! A table at the widest its staging leaves room for in Postgres's limit of a table's columns,
//! and one column wider, refused before anything is written.

use std::sync::Arc;

use connectors_testkit::Postgres;
use nurt_connector::arrow_array::{ArrayRef, BinaryArray, Int8Array, Int64Array, RecordBatch};
use nurt_connector::{
    ChangeColumns, ChangeOp, ConnectorErrorKind, Deletion, Field, HistoryColumns, LimitExceeded,
    LogicalType, TableChange, TableRef, TimeUnit,
};

use super::{Committing, batch, creating, keyed, seq, table};

/// The widest table, in columns, whose change stream Postgres merges with a one-column key,
/// where it deletes as `deletion` says: the engine's figures (its ADR 0027), the widest whose
/// merge's select list holds no more than the 1,664 columns Postgres takes in one.
fn widest(deletion: &Deletion) -> usize {
    match deletion {
        Deletion::Hard => 829,
        Deletion::Soft { .. } => 826,
    }
}

/// Deleting by marking rows deleted in `deleted_at`.
fn marking() -> Deletion {
    Deletion::Soft {
        at: "deleted_at".into(),
    }
}

/// The table `orders` that merges a change stream by `id`, deleting as `deletion` says, whose
/// rows flag the columns they leave unchanged.
fn orders(deletion: Deletion) -> TableRef {
    let mut orders = keyed("orders");
    if let Some(key) = &mut orders.merge {
        key.changes = Some(ChangeColumns {
            op: "op".into(),
            unchanged: Some("unchanged".into()),
            deletion,
        });
    }
    orders
}

/// The names of the `width` columns of `orders`: its key, its sequence, its deletion time, and
/// integers `c0`, `c1`, … to the last, which [`last`] names.
fn names(width: usize) -> Vec<String> {
    let mut names = vec!["id".to_owned(), "seq".to_owned(), "deleted_at".to_owned()];
    names.extend((0..width - names.len()).map(|column| format!("c{column}")));
    names
}

/// The name of the last column of `orders` of `width` columns.
fn last(width: usize) -> String {
    format!("c{}", width - 4)
}

/// Creates `orders` of `width` columns, every one an integer but its sequence.
async fn create(committing: &mut Committing, orders: &TableRef, width: usize) {
    let names = names(width);
    let columns: Vec<(&str, LogicalType)> = names
        .iter()
        .map(|name| {
            let logical = if name == "seq" {
                LogicalType::Binary
            } else {
                LogicalType::Int64
            };
            (name.as_str(), logical)
        })
        .collect();
    committing.create(orders, &columns).await;
}

/// A change of a key of `orders`, which sets its first column and its last, or flags the last
/// unchanged; every other column is null.
struct Change {
    op: ChangeOp,
    id: i64,
    seq: u8,
    first: Option<i64>,
    last: Last,
    deleted_at: Option<i64>,
}

/// What a change does to the last column of `orders`.
#[derive(Clone, Copy)]
enum Last {
    Set(Option<i64>),
    Unchanged,
}

impl Change {
    /// An upsert of `id` at `seq` setting the first column to `first` and the last as `last` says.
    fn upsert(op: ChangeOp, id: i64, seq: u8, first: i64, last: Last) -> Self {
        Self {
            op,
            id,
            seq,
            first: Some(first),
            last,
            deleted_at: None,
        }
    }

    /// A delete of `id` at `seq`, which says it deleted at `at`.
    fn delete(id: i64, seq: u8, at: i64) -> Self {
        Self {
            op: ChangeOp::Delete,
            id,
            seq,
            first: None,
            last: Last::Set(None),
            deleted_at: Some(at),
        }
    }
}

/// A batch of `changes` of `orders` of `width` columns, each with its op and its flags.
fn changes(width: usize, changes: &[Change]) -> RecordBatch {
    let names = names(width);
    let rows = changes.len();
    let integers = |value: fn(&Change) -> Option<i64>| -> ArrayRef {
        Arc::new(Int64Array::from_iter(changes.iter().map(value)))
    };
    let nulls: ArrayRef = Arc::new(Int64Array::new_null(rows));
    let mut columns: Vec<(&str, ArrayRef)> = vec![
        ("id", integers(|change| Some(change.id))),
        (
            "seq",
            Arc::new(BinaryArray::from_iter_values(
                changes.iter().map(|change| seq(change.seq)),
            )),
        ),
        ("deleted_at", integers(|change| change.deleted_at)),
        ("c0", integers(|change| change.first)),
    ];
    for name in &names[4..width - 1] {
        columns.push((name, Arc::clone(&nulls)));
    }
    let lasts = integers(|change| match change.last {
        Last::Set(value) => value,
        Last::Unchanged => None,
    });
    columns.push((&names[width - 1], lasts));
    let ops: Vec<i8> = changes.iter().map(|change| change.op.code()).collect();
    columns.push(("op", Arc::new(Int8Array::from(ops))));
    // A bitmap over the batch's fields, the last column's set: its ordinal in the batch is its
    // ordinal in the table.
    let mut flagged = vec![0_u8; (width - 1) / 8 + 1];
    flagged[(width - 1) / 8] = 1 << ((width - 1) % 8);
    let flags: Vec<Option<&[u8]>> = changes
        .iter()
        .map(|change| matches!(change.last, Last::Unchanged).then_some(flagged.as_slice()))
        .collect();
    columns.push(("unchanged", Arc::new(BinaryArray::from(flags))));
    batch(columns)
}

/// The rows of `orders` of `width` columns, as its key, its first and last columns and its
/// deletion time, by key.
async fn merged(committing: &Committing, width: usize) -> Vec<String> {
    let columns = format!("id, c0, {}, deleted_at", last(width));
    committing.table("orders", &columns, "id").await
}

/// Commits to `orders` of its widest, deleting as `deletion` says, inserts in one commit, and in
/// another an update flagging its last column unchanged, a delete, and a key's insert and update
/// flagging it; returns the session and the table's width.
async fn merged_at_widest(postgres: &Postgres, deletion: Deletion) -> (Committing, usize) {
    let mut committing = Committing::new(postgres).await;
    let width = widest(&deletion);
    let orders = orders(deletion);
    create(&mut committing, &orders, width).await;
    let (insert, update) = (ChangeOp::Insert, ChangeOp::Update);
    let inserted = [
        Change::upsert(insert, 1, 1, 1, Last::Set(Some(1))),
        Change::upsert(insert, 2, 2, 2, Last::Set(Some(2))),
    ];
    committing
        .stage(&orders, 1, changes(width, &inserted))
        .await;
    committing.publish(&[1]).await;
    let changed = [
        Change::upsert(update, 1, 3, 10, Last::Unchanged),
        Change::delete(2, 4, 7),
        Change::upsert(insert, 3, 5, 3, Last::Set(Some(30))),
        Change::upsert(update, 3, 6, 31, Last::Unchanged),
    ];
    committing.stage(&orders, 2, changes(width, &changed)).await;
    committing.publish(&[2]).await;
    (committing, width)
}

#[tokio::test]
async fn a_change_stream_removing_deleted_rows_merges_into_the_widest_table() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (committing, width) = merged_at_widest(postgres, Deletion::Hard).await;
    // A flagged column keeps the table's value, or that of its key's last upsert setting it.
    let merged = merged(&committing, width).await;
    assert_eq!(merged, ["(1,10,1,)", "(3,31,30,)"]);
}

#[tokio::test]
async fn a_change_stream_marking_deleted_rows_merges_into_the_widest_table() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (committing, width) = merged_at_widest(postgres, marking()).await;
    let merged = merged(&committing, width).await;
    assert_eq!(merged, ["(1,10,1,)", "(2,2,2,7)", "(3,31,30,)"]);
}

#[tokio::test]
async fn a_change_stream_one_column_wider_is_refused_before_anything_is_staged() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for deletion in [Deletion::Hard, marking()] {
        let (mut committing, width) = merged_at_widest(postgres, deletion.clone()).await;
        let kept = merged(&committing, width).await;
        let orders = orders(deletion.clone());
        let wider = TableChange::AddColumn {
            table: orders.clone(),
            field: Field::new(format!("c{}", width - 3), LogicalType::Int64, true),
        };
        committing
            .opened
            .session
            .apply_schema(&wider)
            .await
            .expect("the column is added");
        let Err(error) = committing.opened.session.writer(&orders).await else {
            panic!(
                "a table writer of {} columns, deleting {deletion:?}",
                width + 1
            );
        };
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
        assert_eq!(error.code(), Some("limit_exceeded"), "{error}");
        // Refused as wider than the widest table it merges into, by its columns.
        let refused = LimitExceeded {
            name: "columns of a change stream's table",
            limit: u64::try_from(width).expect("a width"),
            actual: u64::try_from(width + 1).expect("a width"),
        };
        assert_eq!(error.limit(), Some(refused), "{error}");
        assert_eq!(merged(&committing, width).await, kept, "{deletion:?}");
        assert_eq!(committing.staged("orders").await, 0, "{deletion:?}");
        assert!(committing.recorded().await.is_empty(), "{deletion:?}");
    }
}

/// The table `name` of `width` columns, plain, or keeping a change stream's history where
/// `history` is set: its key, sequence and versions' columns first, then integers to the last.
fn wide(name: &str, history: bool, width: usize) -> (TableRef, Vec<(String, LogicalType)>) {
    let mut wide = table(name);
    let mut columns = Vec::new();
    if history {
        wide = keyed(name);
        if let Some(key) = &mut wide.merge {
            key.changes = Some(ChangeColumns {
                op: "op".into(),
                unchanged: None,
                deletion: Deletion::Hard,
            });
            key.history = Some(HistoryColumns {
                valid_from: "valid_from".into(),
                valid_to: "valid_to".into(),
                is_current: "is_current".into(),
                row_hash: "row_hash".into(),
            });
        }
        let instant = LogicalType::Timestamp(TimeUnit::Microsecond, None);
        columns.extend([
            ("id".to_owned(), LogicalType::Int64),
            ("seq".to_owned(), LogicalType::Binary),
            ("valid_from".to_owned(), instant.clone()),
            ("valid_to".to_owned(), instant),
            ("is_current".to_owned(), LogicalType::Bool),
            ("row_hash".to_owned(), LogicalType::Binary),
        ]);
    }
    let first = columns.len();
    columns.extend((first..width).map(|column| (format!("c{column}"), LogicalType::Int64)));
    (wide, columns)
}

/// `columns` as a table's creation takes them.
fn borrowed(columns: &[(String, LogicalType)]) -> Vec<(&str, LogicalType)> {
    let borrowed = columns
        .iter()
        .map(|(name, logical)| (name.as_str(), logical.clone()));
    borrowed.collect()
}

#[tokio::test]
async fn a_table_too_wide_for_its_staging_is_refused_before_anything_is_written() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    // Postgres holds 1,600 columns a table: a staging adds four of its own, and a change stream's
    // history the op of each change besides.
    for (name, history, widest) in [("plain", false, 1_596), ("versions", true, 1_595)] {
        let refused = |actual: usize| LimitExceeded {
            name: "columns of a table",
            limit: u64::try_from(widest).expect("a width"),
            actual: u64::try_from(actual).expect("a width"),
        };
        let (at_widest, columns) = wide(name, history, widest);
        committing.create(&at_widest, &borrowed(&columns)).await;
        let added = TableChange::AddColumn {
            table: at_widest.clone(),
            field: Field::new("past", LogicalType::Int64, true),
        };
        let session = &mut committing.opened.session;
        let error = session.apply_schema(&added).await.expect_err("refused");
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{name}: {error}");
        assert_eq!(error.code(), Some("limit_exceeded"), "{name}: {error}");
        assert_eq!(error.limit(), Some(refused(widest + 1)), "{name}");
        let wider = format!("{name}_wider");
        let (created, columns) = wide(&wider, history, widest + 1);
        let creating = creating(&created, &borrowed(&columns));
        let error = session.apply_schema(&creating).await.expect_err("refused");
        assert_eq!(error.code(), Some("limit_exceeded"), "{name}: {error}");
        assert_eq!(error.limit(), Some(refused(widest + 1)), "{name}");
        for written in [wider.clone(), format!("_nurt_staging__{wider}")] {
            assert!(!committing.exists(&written).await, "{written}");
        }
        let held = format!(
            "SELECT count(*)::text FROM pg_attribute WHERE attrelid = '\"{name}\"'::regclass \
             AND attnum > 0 AND NOT attisdropped"
        );
        assert_eq!(committing.rows(&held).await, [widest.to_string()], "{name}");
    }
}
