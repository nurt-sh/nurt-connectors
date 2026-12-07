//! The rows the cases load, built through `nurt-testkit`'s value model: the engine's passthrough
//! bench's ten mixed columns, named, typed and valued as the engine's fixtures make them, and the
//! columns the engine adds to each row it hands a destination.
//!
//! The merge's rows are the engine's SQLite bench's: the first tenth of the table's ids again,
//! their values shifted, and new ids for the rest, in a fixed scatter so every batch holds both.
//! The changes are 300 inserts of new ids, 500 updates and 200 deletes of ids spread over the
//! table, each id changed once.

use std::sync::Arc;

use nurt_connector::arrow_array::{
    ArrayRef, BinaryArray, Int8Array, Int64Array, RecordBatch, TimestampMicrosecondArray,
};
use nurt_connector::{
    ChangeColumns, ChangeOp, DELETED_AT_COLUMN, Deletion, Field, LOAD_EPOCH_COLUMN,
    LOADED_AT_COLUMN, LogicalType, MergeKey, OP_COLUMN, SEQ_COLUMN, SchemaVersion, TablePath,
    TableRef, TableSchema, TimeUnit, UNCHANGED_COLUMN,
};
use nurt_testkit::drawn::{Encoding, Scalar, Shape, array};

/// Rows of each append and of the merge, and of the table the merge and the changes go into.
pub(crate) const ROWS: i64 = 1_000_000;

/// Rows of each append's batches, each batch a segment.
pub(crate) const APPEND_BATCH: usize = 10_000;

/// Rows of the merge's batches, each batch a segment.
const MERGE_BATCH: usize = 50_000;

/// Changes the changes cases commit.
pub(crate) const CHANGES: i64 = 1_000;

/// The table every case loads into.
pub(crate) const TABLE: &str = "events";

/// The ten mixed columns' names, in the order the engine's fixtures make them.
const MIXED: [&str; 10] = ["id", "a", "b", "x", "y", "name", "city", "at", "flag", "n"];

/// The epoch the rows say loaded them, which the destination stores as given: the engine stamps
/// its session's, which the bench cannot know before it opens one.
const LOAD_EPOCH: i64 = 1;

/// When the rows say their load started, and when a soft delete marks a row deleted.
const LOADED_AT: i64 = 1_790_000_000_000_000;

/// How a table's rows are written: appended, merged by key, or a change stream merged by key
/// whose deletes remove rows or mark them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Written {
    Appended,
    Merged,
    Changed(Deletes),
}

/// Whether a change stream's deletes remove rows or mark them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Deletes {
    Hard,
    Soft,
}

/// The logical type of the mixed column of `kind`: three 64-bit integers, two floats, two short
/// strings, a timestamp, a boolean and a 32-bit integer.
fn mixed_type(kind: usize) -> LogicalType {
    match kind {
        0..=2 => LogicalType::Int64,
        3 | 4 => LogicalType::Float64,
        5 | 6 => LogicalType::Utf8,
        7 => utc(),
        8 => LogicalType::Bool,
        _ => LogicalType::Int32,
    }
}

/// A timestamp in microseconds, in UTC.
fn utc() -> LogicalType {
    LogicalType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

/// The value of the mixed column of `kind` in the row `id`, every value but the id shifted by
/// `shift`, as the engine's fixtures make it.
fn mixed_value(kind: usize, shift: u8, id: i64) -> Scalar {
    let round = i64::from(shift);
    let float = |factor: f64| {
        Scalar::Float64(f64::from(u32::try_from(id).unwrap_or(0)) * factor + f64::from(shift))
    };
    let text = |prefix: &str| match shift {
        0 => Scalar::Utf8(format!("{prefix}-{id:08}")),
        _ => Scalar::Utf8(format!("{prefix}{shift}-{id:08}")),
    };
    match kind {
        0 => Scalar::Int(id),
        1 => Scalar::Int(id * 7 + round),
        2 => Scalar::Int(id * 13 + round),
        3 => float(0.5),
        4 => float(1.25),
        5 => text("user"),
        6 => text("city"),
        7 => Scalar::Temporal(1_790_000_000_000_000 + id + round),
        8 => Scalar::Bool((id + round) % 3 == 0),
        _ => Scalar::Int((id + round) % 1000),
    }
}

/// The mixed columns of the rows `ids`, each shifted by `shift`; a row whose shift is `None` holds
/// its id alone.
fn mixed(ids: &[i64], shifts: &[Option<u8>]) -> Vec<(String, ArrayRef)> {
    let mut columns = Vec::with_capacity(MIXED.len());
    for (kind, name) in MIXED.iter().enumerate() {
        let shape = Shape {
            logical: mixed_type(kind),
            encoding: Encoding::Plain,
            children: Vec::new(),
        };
        let values: Vec<Scalar> = ids
            .iter()
            .zip(shifts)
            .map(|(id, shift)| match (kind, shift) {
                (0, _) => Scalar::Int(*id),
                (_, Some(shift)) => mixed_value(kind, *shift, *id),
                (_, None) => Scalar::Null,
            })
            .collect();
        let values: Vec<&Scalar> = values.iter().collect();
        columns.push(((*name).to_owned(), array(&shape, &values)));
    }
    columns
}

/// The columns the engine adds to `rows` rows: the epoch and the time of their load.
fn stamped(rows: usize) -> [(String, ArrayRef); 2] {
    let loaded_at = TimestampMicrosecondArray::from_value(LOADED_AT, rows).with_timezone("UTC");
    [
        (
            LOAD_EPOCH_COLUMN.to_owned(),
            Arc::new(Int64Array::from_value(LOAD_EPOCH, rows)),
        ),
        (LOADED_AT_COLUMN.to_owned(), Arc::new(loaded_at)),
    ]
}

/// 16 bytes, big-endian: `high`, then `low`.
fn sequence(high: u64, low: u64) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&high.to_be_bytes());
    bytes[8..].copy_from_slice(&low.to_be_bytes());
    bytes
}

/// A merge's sequence of `rows` rows of `segment`, as the engine orders them: the segment, then
/// each row's place among its rows.
fn merge_sequence(segment: u64, rows: usize) -> ArrayRef {
    let places = 0..u64::try_from(rows).expect("rows fit in 64 bits");
    Arc::new(BinaryArray::from_iter_values(
        places.map(|place| sequence(segment, place)),
    ))
}

/// The table every case loads into, written as `written` says.
pub(crate) fn table(written: Written) -> TableRef {
    named(TABLE, written)
}

/// The table `name`, written as `written` says.
pub(crate) fn named(name: &str, written: Written) -> TableRef {
    let key = |changes: Option<ChangeColumns>| MergeKey {
        columns: vec!["id".into()],
        seq: SEQ_COLUMN.into(),
        root: None,
        changes,
        history: None,
    };
    let merge = match written {
        Written::Appended => None,
        Written::Merged => Some(key(None)),
        Written::Changed(deletes) => Some(key(Some(ChangeColumns {
            op: OP_COLUMN.into(),
            unchanged: Some(UNCHANGED_COLUMN.into()),
            deletion: match deletes {
                Deletes::Hard => Deletion::Hard,
                Deletes::Soft => Deletion::Soft {
                    at: DELETED_AT_COLUMN.into(),
                },
            },
        }))),
    };
    TableRef {
        path: TablePath::new([name]).expect("a table path"),
        name: name.into(),
        version: SchemaVersion(1),
        generation: None,
        merge,
    }
}

/// The columns the table written as `written` stores, each with its type, as the destination
/// declares it: the mixed columns, the engine's, and the sequence and deletion time where the
/// table merges.
pub(crate) fn stored(written: Written) -> Vec<(String, LogicalType)> {
    let mut columns: Vec<(String, LogicalType)> = MIXED
        .iter()
        .enumerate()
        .map(|(kind, name)| ((*name).to_owned(), mixed_type(kind)))
        .collect();
    columns.push((LOAD_EPOCH_COLUMN.to_owned(), LogicalType::Int64));
    columns.push((LOADED_AT_COLUMN.to_owned(), utc()));
    if written != Written::Appended {
        columns.push((SEQ_COLUMN.to_owned(), LogicalType::Binary));
    }
    if written == Written::Changed(Deletes::Soft) {
        columns.push((DELETED_AT_COLUMN.to_owned(), utc()));
    }
    columns
}

/// The schema the table written as `written` is created with, its key required where it merges.
pub(crate) fn schema(written: Written) -> TableSchema {
    let keyed = written != Written::Appended;
    let fields = stored(written)
        .into_iter()
        .map(|(name, logical)| {
            let required = keyed && name == "id";
            Field::new(name, logical, !required)
        })
        .collect();
    TableSchema::new(fields).expect("a schema")
}

/// The rows every case starts from: ids from zero, in batches of [`APPEND_BATCH`] rows, with the
/// engine's columns: what each append loads.
pub(crate) fn appended() -> Vec<RecordBatch> {
    let ids: Vec<i64> = (0..ROWS).collect();
    ids.chunks(APPEND_BATCH)
        .map(|ids| {
            let mut columns = mixed(ids, &vec![Some(0); ids.len()]);
            columns.extend(stamped(ids.len()));
            RecordBatch::try_from_iter(columns).expect("a batch")
        })
        .collect()
}

/// `batch` with `extra` after its columns.
fn extended(batch: &RecordBatch, extra: Vec<(String, ArrayRef)>) -> RecordBatch {
    let names = batch
        .schema_ref()
        .fields()
        .iter()
        .map(|field| field.name().clone());
    let mut columns: Vec<(String, ArrayRef)> =
        names.zip(batch.columns().iter().map(Arc::clone)).collect();
    columns.extend(extra);
    RecordBatch::try_from_iter(columns).expect("a batch")
}

/// `batches`, the rows of segments numbered from `first`, as a table that merges takes them: with
/// the engine's sequence of a merge's rows.
pub(crate) fn as_merged(batches: &[RecordBatch], first: u64) -> Vec<RecordBatch> {
    (first..)
        .zip(batches)
        .map(|(segment, batch)| {
            let seq = merge_sequence(segment, batch.num_rows());
            extended(batch, vec![(SEQ_COLUMN.to_owned(), seq)])
        })
        .collect()
}

/// `batches` as a change stream's table whose deletes are as `deletes` says stores them, each
/// row at its id's place in the stream and none deleted: what a merge of their inserts leaves.
pub(crate) fn as_changed(batches: &[RecordBatch], deletes: Deletes) -> Vec<RecordBatch> {
    let mut stored = Vec::with_capacity(batches.len());
    for batch in batches {
        let ids = batch
            .column_by_name("id")
            .and_then(|ids| ids.as_any().downcast_ref::<Int64Array>())
            .expect("an id column");
        let seqs = ids.values().iter().map(|id| {
            let place = u64::try_from(*id).expect("ids from zero");
            sequence(0, place)
        });
        let seqs: ArrayRef = Arc::new(BinaryArray::from_iter_values(seqs));
        let mut extra = vec![(SEQ_COLUMN.to_owned(), seqs)];
        if deletes == Deletes::Soft {
            let at = TimestampMicrosecondArray::new_null(ids.len()).with_timezone("UTC");
            extra.push((DELETED_AT_COLUMN.to_owned(), Arc::new(at)));
        }
        stored.push(extended(batch, extra));
    }
    stored
}

/// A change stream's columns of `changes`, each an op at its place in the stream: the sequence,
/// where deletes mark rows the time each delete marks one, then the op and the columns each
/// leaves unchanged, none.
fn change_columns(changes: &[(ChangeOp, [u8; 16])], deletes: Deletes) -> Vec<(String, ArrayRef)> {
    let seqs = BinaryArray::from_iter_values(changes.iter().map(|(_, seq)| seq));
    let mut columns: Vec<(String, ArrayRef)> = vec![(SEQ_COLUMN.to_owned(), Arc::new(seqs))];
    if deletes == Deletes::Soft {
        let at = changes
            .iter()
            .map(|(op, _)| (*op == ChangeOp::Delete).then_some(LOADED_AT));
        let at = TimestampMicrosecondArray::from_iter(at).with_timezone("UTC");
        columns.push((DELETED_AT_COLUMN.to_owned(), Arc::new(at)));
    }
    let ops = Int8Array::from_iter_values(changes.iter().map(|(op, _)| op.code()));
    columns.push((OP_COLUMN.to_owned(), Arc::new(ops)));
    let unchanged = BinaryArray::new_null(changes.len());
    columns.push((UNCHANGED_COLUMN.to_owned(), Arc::new(unchanged)));
    columns
}

/// The changes the changes cases commit, each an op and the id it changes: of every ten, three
/// insert a new id, two delete an id the table holds and five update one, each id changed once.
pub(crate) fn change_ops() -> Vec<(ChangeOp, i64)> {
    // 999 983 is prime, so its multiples spread over the table's ids without meeting.
    let held = |index: i64| index * 999_983 % ROWS;
    (0..CHANGES)
        .map(|index| match index % 10 {
            0..=2 => (ChangeOp::Insert, ROWS + index),
            3 | 4 => (ChangeOp::Delete, held(index)),
            _ => (ChangeOp::Update, held(index)),
        })
        .collect()
}

/// The changes of [`change_ops`] as one batch a change stream's table whose deletes are as
/// `deletes` says takes: an insert or an update holds its id's every value shifted, a delete its
/// id alone; each change sits past every row the table starts with.
pub(crate) fn changes(deletes: Deletes) -> RecordBatch {
    let ops = change_ops();
    let ids: Vec<i64> = ops.iter().map(|(_, id)| *id).collect();
    let shifts: Vec<Option<u8>> = ops
        .iter()
        .map(|(op, _)| (*op != ChangeOp::Delete).then_some(1))
        .collect();
    let mut columns = mixed(&ids, &shifts);
    columns.extend(stamped(ids.len()));
    let places = 0..u64::try_from(ops.len()).expect("few changes");
    let changes: Vec<(ChangeOp, [u8; 16])> = ops
        .iter()
        .zip(places)
        .map(|((op, _), place)| (*op, sequence(1, place)))
        .collect();
    columns.extend(change_columns(&changes, deletes));
    RecordBatch::try_from_iter(columns).expect("a batch")
}

/// The rows of the merge, in batches of [`MERGE_BATCH`] rows, segments numbered from `first`:
/// the first tenth of the table's ids again, their values shifted, and new ids for the rest, in a
/// fixed scatter so every batch holds both.
pub(crate) fn merged(first: u64) -> Vec<RecordBatch> {
    let updates = ROWS / 10;
    let mut ids: Vec<i64> = (0..updates).chain(ROWS..2 * ROWS - updates).collect();
    ids.sort_by_key(|id| (id * 2_654_435_761) % 1_000_003);
    let batches: Vec<RecordBatch> = ids
        .chunks(MERGE_BATCH)
        .map(|ids| {
            let mut columns = mixed(ids, &vec![Some(1); ids.len()]);
            columns.extend(stamped(ids.len()));
            RecordBatch::try_from_iter(columns).expect("a batch")
        })
        .collect();
    as_merged(&batches, first)
}
