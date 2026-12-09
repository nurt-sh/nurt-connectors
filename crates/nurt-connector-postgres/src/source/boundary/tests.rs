//! What a read by a cursor column pushes of each batch, and where it checkpoints: only after the
//! last row of a value, whatever batch the value's rows come in.

mod server;

use std::sync::Arc;

use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::Int64Type;
use nurt_connector::arrow_array::{ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use nurt_connector::arrow_schema::{DataType, Field, Schema};
use nurt_connector::{ConnectorErrorKind, Result};

use super::{Boundaries, Taken};
use crate::source::cursor::Position;
use crate::source::query::ByCursor;

/// Where the batches of these tests hold a row's value, as its text, and whether the row is the
/// last of it; the row's place is the column `n`.
const BY: ByCursor = ByCursor { text: 0, last: 1 };

/// A batch of `rows`, each its value's text, whether it is the last of its value, and its place.
fn batch(rows: &[(&str, bool, i64)]) -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("last", DataType::Boolean, false),
        Field::new("n", DataType::Int64, false),
    ]);
    let texts: ArrayRef = Arc::new(StringArray::from_iter_values(
        rows.iter().map(|(text, _, _)| *text),
    ));
    let lasts: ArrayRef = Arc::new(BooleanArray::from_iter(
        rows.iter().map(|(_, last, _)| Some(*last)),
    ));
    let places: ArrayRef = Arc::new(Int64Array::from_iter_values(
        rows.iter().map(|(_, _, place)| *place),
    ));
    RecordBatch::try_new(Arc::new(schema), vec![texts, lasts, places]).unwrap()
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
/// the batch up to the last row of a value go, then the checkpoint at that value, and the run's
/// rows are held until the batch that ends it.
#[test]
fn a_run_split_across_two_batches_is_never_split_by_a_checkpoint() {
    let mut boundaries = Boundaries::new(BY);
    let first = batch(&[("1", true, 1), ("2", false, 2), ("2", false, 3)]);
    assert_eq!(
        pushed(boundaries.take(first)),
        (vec![vec![1]], Some(value("1")))
    );
    let second = batch(&[("2", true, 4), ("3", false, 5), ("3", true, 6)]);
    assert_eq!(
        pushed(boundaries.take(second)),
        (vec![vec![2, 3], vec![4, 5, 6]], Some(value("3")))
    );
    boundaries.finished().expect("nothing held");
}

/// A run longer than a batch is pushed in pieces, a batch at a time, with no checkpoint between
/// them, and checkpointed once it ends; the last row read is the last of its value, so the read's
/// last checkpoint is at its value.
#[test]
fn a_run_longer_than_a_batch_is_pushed_in_pieces_and_checkpointed_once_it_ends() {
    let mut boundaries = Boundaries::new(BY);
    let run = |places: [i64; 2]| batch(&[("7", false, places[0]), ("7", false, places[1])]);
    assert_eq!(pushed(boundaries.take(run([1, 2]))), (vec![], None));
    assert_eq!(
        pushed(boundaries.take(run([3, 4]))),
        (vec![vec![1, 2]], None)
    );
    assert_eq!(
        pushed(boundaries.take(run([5, 6]))),
        (vec![vec![3, 4]], None)
    );
    let end = batch(&[("7", true, 7)]);
    assert_eq!(
        pushed(boundaries.take(end)),
        (vec![vec![5, 6], vec![7]], Some(value("7")))
    );
    boundaries.finished().expect("nothing held");
}

/// The last row of a read is the last of its value, so the read ends at a checkpoint at the last
/// row's value; a batch of no row pushes nothing and moves nothing held.
#[test]
fn the_last_row_s_value_is_the_last_checkpoint() {
    let mut boundaries = Boundaries::new(BY);
    let first = batch(&[("a", false, 1)]);
    assert_eq!(pushed(boundaries.take(first)), (vec![], None));
    assert_eq!(pushed(boundaries.take(batch(&[]))), (vec![], None));
    let last = batch(&[("a", false, 2), ("b", true, 3)]);
    assert_eq!(
        pushed(boundaries.take(last)),
        (vec![vec![1], vec![2, 3]], Some(value("b")))
    );
    boundaries.finished().expect("nothing held");
}

/// A read whose rows end with no row the last of its value holds rows it never pushes: its end is
/// refused as the source's own failure, never left without a checkpoint, which would finish its
/// partition for good.
#[test]
fn a_read_ending_on_held_rows_is_refused() {
    let mut boundaries = Boundaries::new(BY);
    let held = batch(&[("a", true, 1), ("b", false, 2)]);
    assert_eq!(
        pushed(boundaries.take(held)),
        (vec![vec![1]], Some(value("a")))
    );
    let error = boundaries.finished().expect_err("a row held");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert!(error.to_string().contains("holding 1 rows"), "{error}");
}

/// A batch whose rows do not say whether each is the last of its value, or give no value's text
/// where one is, is refused as the source's own failure.
#[test]
fn a_batch_without_its_marks_is_refused() {
    let mut boundaries = Boundaries::new(ByCursor { text: 0, last: 2 });
    let error = boundaries
        .take(batch(&[("a", true, 1)]))
        .expect_err("no flag");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    let mut boundaries = Boundaries::new(ByCursor { text: 2, last: 1 });
    let error = boundaries
        .take(batch(&[("a", true, 1)]))
        .expect_err("no text");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
}
