//! What a read by a cursor column pushes of each batch, and where it checkpoints: only after the
//! last row of a value, whatever batch the value's rows come in, as the rank of each row's value
//! says.

mod server;

use std::sync::Arc;

use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::Int64Type;
use nurt_connector::arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use nurt_connector::arrow_schema::{DataType, Field, Schema};
use nurt_connector::{ConnectorErrorKind, Result};

use super::{Boundaries, Taken};
use crate::source::cursor::Position;
use crate::source::query::ByCursor;

/// Where the batches of these tests hold a row's value, as its text, and its rank; the row's
/// place is the column `n`.
const BY: ByCursor = ByCursor { text: 0, rank: 1 };

/// A batch of `rows`, each its value's text, its value's rank and its place.
fn batch(rows: &[(&str, i64, i64)]) -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("rank", DataType::Int64, false),
        Field::new("n", DataType::Int64, false),
    ]);
    let texts: ArrayRef = Arc::new(StringArray::from_iter_values(
        rows.iter().map(|(text, _, _)| *text),
    ));
    let ranks: ArrayRef = Arc::new(Int64Array::from_iter_values(
        rows.iter().map(|(_, rank, _)| *rank),
    ));
    let places: ArrayRef = Arc::new(Int64Array::from_iter_values(
        rows.iter().map(|(_, _, place)| *place),
    ));
    RecordBatch::try_new(Arc::new(schema), vec![texts, ranks, places]).unwrap()
}

/// The places of the rows of each batch `taken` pushes, and the value it checkpoints at after.
fn pushed(taken: Result<Taken>) -> (Vec<Vec<i64>>, Option<Position>) {
    let taken = taken.expect("a batch taken");
    let places = taken
        .pushed
        .iter()
        .map(|batch| {
            batch
                .column(2)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect();
    (places, taken.reached)
}

fn value(text: &str) -> Position {
    Position::Value(text.to_owned())
}

/// A run of equal values a batch ends in the middle of is never split by a checkpoint: the rows of
/// the batch up to the last row whose next row's rank differs go, then the checkpoint at its value,
/// and the run's rows are held until the batch that ends it; the read's end ends its last run.
#[test]
fn a_run_split_across_two_batches_is_never_split_by_a_checkpoint() {
    let mut boundaries = Boundaries::new(BY);
    let first = batch(&[("1", 1, 1), ("2.0", 2, 2), ("2.00", 2, 3)]);
    assert_eq!(
        pushed(boundaries.take(first)),
        (vec![vec![1]], Some(value("1")))
    );
    let second = batch(&[("2", 2, 4), ("3", 3, 5), ("3", 3, 6)]);
    assert_eq!(
        pushed(boundaries.take(second)),
        (vec![vec![2, 3], vec![4]], Some(value("2")))
    );
    assert_eq!(
        pushed(boundaries.end()),
        (vec![vec![5, 6]], Some(value("3")))
    );
    assert_eq!(pushed(boundaries.end()), (vec![], None), "nothing held");
}

/// A run longer than a batch is pushed in pieces, a batch at a time, with no checkpoint between
/// them, and checkpointed once the next batch's first rank shows it ended.
#[test]
fn a_run_longer_than_a_batch_is_pushed_in_pieces_and_checkpointed_once_it_ends() {
    let mut boundaries = Boundaries::new(BY);
    let run = |places: [i64; 2]| batch(&[("7", 1, places[0]), ("7", 1, places[1])]);
    assert_eq!(pushed(boundaries.take(run([1, 2]))), (vec![], None));
    assert_eq!(
        pushed(boundaries.take(run([3, 4]))),
        (vec![vec![1, 2]], None)
    );
    assert_eq!(
        pushed(boundaries.take(run([5, 6]))),
        (vec![vec![3, 4]], None)
    );
    let next = batch(&[("8", 2, 7)]);
    assert_eq!(
        pushed(boundaries.take(next)),
        (vec![vec![5, 6]], Some(value("7")))
    );
    assert_eq!(pushed(boundaries.end()), (vec![vec![7]], Some(value("8"))));
}

/// The last rows a read reads end their run as the read ends, so the read's last checkpoint is at
/// their value; a batch of no row pushes nothing and moves nothing held, and a read of no row
/// sends nothing as it ends.
#[test]
fn the_last_row_s_value_is_the_last_checkpoint() {
    let mut boundaries = Boundaries::new(BY);
    assert_eq!(pushed(boundaries.end()), (vec![], None), "a read of no row");
    let first = batch(&[("a", 1, 1)]);
    assert_eq!(pushed(boundaries.take(first)), (vec![], None));
    assert_eq!(pushed(boundaries.take(batch(&[]))), (vec![], None));
    let last = batch(&[("a", 1, 2), ("b", 2, 3)]);
    assert_eq!(
        pushed(boundaries.take(last)),
        (vec![vec![1], vec![2]], Some(value("a")))
    );
    assert_eq!(pushed(boundaries.end()), (vec![vec![3]], Some(value("b"))));
}

/// Rows of one value end their run where the rank changes, whatever order they come in and
/// whatever their texts: a batch whose rows all hold the rank of the rows held before it ends no
/// run, and one whose first rank differs ends theirs.
#[test]
fn a_run_ends_where_its_rank_changes_whatever_the_order_of_its_rows() {
    let mut boundaries = Boundaries::new(BY);
    let first = batch(&[("A", 1, 2), ("a", 1, 1)]);
    assert_eq!(pushed(boundaries.take(first)), (vec![], None));
    let second = batch(&[("a", 1, 3)]);
    assert_eq!(pushed(boundaries.take(second)), (vec![vec![2, 1]], None));
    let third = batch(&[("B", 2, 4), ("b", 2, 5)]);
    assert_eq!(
        pushed(boundaries.take(third)),
        (vec![vec![3]], Some(value("a")))
    );
}

/// A batch whose rows do not hold their values' ranks, or give no value's text where one is, is
/// refused as the source's own failure.
#[test]
fn a_batch_without_its_ranks_is_refused() {
    let mut boundaries = Boundaries::new(ByCursor { text: 0, rank: 0 });
    let error = boundaries.take(batch(&[("a", 1, 1)])).expect_err("no rank");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    let mut boundaries = Boundaries::new(ByCursor { text: 2, rank: 1 });
    let error = boundaries
        .take(batch(&[("a", 1, 1), ("b", 2, 2)]))
        .expect_err("no text");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
}
