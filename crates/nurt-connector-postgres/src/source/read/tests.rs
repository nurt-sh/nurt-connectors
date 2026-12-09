//! What a read's batches hold, from the source's settings and the limits of whoever takes them,
//! when a read asks which relation its table's name finds, when its `COPY` says the table is
//! gone, and where it checkpoints.

use std::num::NonZeroU32;
use std::sync::Arc;

use nurt_connector::arrow_array::{
    ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray,
};
use nurt_connector::arrow_schema::Schema;
use nurt_connector::{Cursor, Limits, StreamName};
use tokio_postgres::error::SqlState;

use super::{Changed, batch_limits, changed, fits, last_key, lost, nothing};
use crate::source::catalog::{Table, TableKind};
use crate::source::cursor::Position;
use crate::types::BatchLimits;

/// A checkpoint is passed over where its cursor, as the SDK encodes it, passes the cursors whoever
/// takes the read takes; one of as many bytes goes.
#[test]
fn a_checkpoint_goes_where_its_cursor_fits() {
    let position = Position::Key(vec!["x".repeat(100)]);
    let bytes = Cursor::encode(1, &position).unwrap().bytes().len();
    let limit = u64::try_from(bytes).unwrap();
    assert!(fits(&position, limit));
    assert!(fits(&position, limit + 1));
    assert!(!fits(&position, limit - 1));
}

/// A read stands, after a batch, past the key of its last row, its texts in the key's order.
#[test]
fn a_batch_ends_at_the_key_of_its_last_row() {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec!["1", "2", "3"])),
        Arc::new(StringArray::from(vec!["a", "b", "c\"d"])),
        Arc::new(Int64Array::from(vec![1, 2, 3])),
    ];
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::clone(&columns[0])),
        ("l", Arc::clone(&columns[1])),
        ("n", Arc::clone(&columns[2])),
    ])
    .unwrap();
    assert_eq!(
        last_key(&batch, &[0, 1]).unwrap(),
        Position::Key(vec!["3".to_owned(), "c\"d".to_owned()])
    );
    // A key's text read as anything but text, or a batch of no row, is the read's mistake.
    assert!(last_key(&batch, &[2]).is_err());
    assert!(last_key(&batch.slice(0, 0), &[0]).is_err());
    let nulled: ArrayRef = Arc::new(StringArray::from(vec![Some("1"), None]));
    let nulled = RecordBatch::try_from_iter([("k", nulled)]).unwrap();
    assert!(last_key(&nulled, &[0]).is_err());
}

fn rows(rows: u32) -> NonZeroU32 {
    NonZeroU32::new(rows).expect("rows")
}

/// A batch is ended at half a frame of values, so the SDK takes a full one whole rather than
/// cutting it and copying its pieces; a row may take a frame less what a frame keeps beside its
/// values, so the SDK takes every row the read does.
#[test]
fn a_batch_aims_at_half_a_frame_and_a_row_may_take_a_frame_less_what_it_keeps_beside() {
    let limits = batch_limits(rows(65_536), &Limits::default(), 10);
    assert_eq!(
        limits,
        BatchLimits {
            rows: 65_536,
            aim: 32 << 20,
            row_bytes: (64 << 20) - (64 << 10) - 10 * 768,
        }
    );
    let small = Limits {
        frame_bytes: 4 << 20,
        ..Limits::default()
    };
    let limits = batch_limits(rows(65_536), &small, 3);
    assert_eq!(
        (limits.aim, limits.row_bytes),
        (2 << 20, (4 << 20) - (64 << 10) - 3 * 768)
    );
    // A frame smaller than what it keeps beside a row holds no row.
    let tiny = Limits {
        frame_bytes: 1 << 10,
        ..Limits::default()
    };
    assert_eq!(batch_limits(rows(1), &tiny, 1).row_bytes, 0);
}

/// A batch holds no more rows than the source's `batch_rows`, the rows a batch of whoever takes it
/// holds, or the rows whose values a batch of theirs holds, a value a column; the SDK refuses a
/// batch of more rows, and cuts and copies one of more values.
#[test]
fn a_batch_holds_no_more_rows_than_its_taker_takes_or_its_values_allow() {
    let peer = Limits {
        batch_rows: 1_024,
        ..Limits::default()
    };
    assert_eq!(batch_limits(rows(65_536), &peer, 2).rows, 1_024);
    assert_eq!(batch_limits(rows(1_000), &peer, 2).rows, 1_000);
    let values = Limits {
        batch_values: 1 << 20,
        ..Limits::default()
    };
    assert_eq!(batch_limits(rows(65_536), &values, 100).rows, 10_485);
    assert_eq!(batch_limits(rows(65_536), &values, 16).rows, 65_536);
    // Rows of no column hold no value.
    let few = Limits {
        batch_values: 100,
        ..Limits::default()
    };
    assert_eq!(batch_limits(rows(65_536), &few, 0).rows, 65_536);
    assert_eq!(batch_limits(rows(65_536), &few, 1).rows, 100);
}

/// A read asks which relation its table's name finds only where it read no row: none pushed, and
/// none left for the last batch.
#[test]
fn a_read_of_no_row_is_one_that_pushed_none_and_holds_none() {
    let row = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        Vec::new(),
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .expect("a batch of a row");
    assert!(nothing(false, None));
    assert!(!nothing(true, None));
    assert!(!nothing(false, Some(&row)));
    assert!(!nothing(true, Some(&row)));
}

/// The relation `public`.`r` of `kind`, of no column.
fn relation(kind: TableKind) -> Table {
    Table {
        schema: "public".to_owned(),
        name: "r".to_owned(),
        oid: 1,
        stream: StreamName::with_namespace("public", "r").unwrap(),
        kind,
        columns: Vec::new(),
        key: Vec::new(),
        compared: Vec::new(),
        cursor: None,
    }
}

/// A read's `COPY` refused as it starts says why its relation is not what the read checked only of
/// a relation no lock holds, a materialized view, in words true of each change that refuses it so:
/// none found by its name, a column it selects gone from what its name finds, or a view that holds
/// no data, in `check`'s words; any other refusal is the server's own.
#[test]
fn a_copy_refused_as_it_starts_says_why_of_a_relation_no_lock_holds() {
    let view = relation(TableKind::Materialized);
    for (code, why) in [
        (SqlState::UNDEFINED_TABLE, "it is gone"),
        (
            SqlState::UNDEFINED_COLUMN,
            "a column the read selects is gone from the relation its name finds",
        ),
        (
            SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE,
            "it is a materialized view that holds no data until refreshed",
        ),
    ] {
        assert_eq!(lost(&view, Some(&code)), Some(why), "{code:?}");
        for kind in [TableKind::Table, TableKind::Partitioned, TableKind::View] {
            assert_eq!(lost(&relation(kind), Some(&code)), None, "{kind:?}");
        }
    }
    assert_eq!(lost(&view, Some(&SqlState::INSUFFICIENT_PRIVILEGE)), None);
    assert_eq!(lost(&view, None), None);
}

/// A refusal of a read's statement as it starts is a change of the table as [`lost`] says, and
/// one to confirm, 42883, only of a statement that names an operator of an ordering: of one that
/// names none, and any other refusal of a table a lock holds, it is none.
#[test]
fn a_missing_operator_is_a_change_to_confirm_only_where_a_statement_names_one() {
    let undefined = SqlState::UNDEFINED_FUNCTION;
    for kind in [TableKind::Table, TableKind::Partitioned, TableKind::View] {
        let held = relation(kind);
        assert_eq!(
            changed(&held, Some(&undefined), true),
            Some(Changed::Unnamed)
        );
        assert_eq!(changed(&held, Some(&undefined), false), None, "{kind:?}");
        for code in [
            SqlState::UNDEFINED_TABLE,
            SqlState::UNDEFINED_COLUMN,
            SqlState::INSUFFICIENT_PRIVILEGE,
            SqlState::DIVISION_BY_ZERO,
        ] {
            assert_eq!(changed(&held, Some(&code), true), None, "{kind:?} {code:?}");
        }
        assert_eq!(changed(&held, None, true), None);
    }
    let view = relation(TableKind::Materialized);
    assert_eq!(
        changed(&view, Some(&SqlState::UNDEFINED_TABLE), true),
        Some(Changed::Lost("it is gone"))
    );
    assert_eq!(changed(&view, Some(&undefined), false), None);
    assert_eq!(
        changed(&view, Some(&undefined), true),
        Some(Changed::Unnamed)
    );
}
