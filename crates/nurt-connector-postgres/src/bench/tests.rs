mod server;

use std::sync::Arc;

use nurt_connector::arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};

use super::copy;
use crate::types::{COPY_HEADER, COPY_TRAILER};

fn batch(ids: &[i64], names: &[Option<&str>]) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
    let names: ArrayRef = Arc::new(StringArray::from(names.to_vec()));
    RecordBatch::try_from_iter([("id", ids), ("name", names)]).expect("a batch")
}

/// The tuple of a `bigint` and a `text`, or a null for none.
fn tuple(id: i64, name: Option<&str>) -> Vec<u8> {
    let mut tuple = 2_i16.to_be_bytes().to_vec();
    tuple.extend(8_i32.to_be_bytes());
    tuple.extend(id.to_be_bytes());
    match name {
        Some(name) => {
            tuple.extend(i32::try_from(name.len()).expect("short").to_be_bytes());
            tuple.extend(name.as_bytes());
        }
        None => tuple.extend((-1_i32).to_be_bytes()),
    }
    tuple
}

#[test]
fn the_rows_of_every_batch_are_one_copy_between_a_header_and_a_trailer() {
    let batches = [
        batch(&[1, 2], &[Some("a"), None]),
        batch(&[3], &[Some("ccc")]),
    ];
    let copied = copy(&batches, &["bigint", "text"]).expect("storable rows");
    let mut expected = COPY_HEADER.to_vec();
    expected.extend(tuple(1, Some("a")));
    expected.extend(tuple(2, None));
    expected.extend(tuple(3, Some("ccc")));
    expected.extend(COPY_TRAILER);
    assert_eq!(copied.as_ref(), expected.as_slice());
}

#[test]
fn no_batch_is_a_copy_of_no_rows() {
    let copied = copy(&[], &["bigint"]).expect("no rows");
    assert_eq!(
        copied.as_ref(),
        [COPY_HEADER, COPY_TRAILER].concat().as_slice()
    );
}

#[test]
fn a_type_the_destination_does_not_write_is_refused() {
    let error = copy(&[batch(&[1], &[None])], &["bigint", "point"]).unwrap_err();
    assert_eq!(error.code(), Some("type_unstorable"), "{error}");
}

#[test]
fn a_value_the_destination_does_not_store_is_refused() {
    let error = copy(&[batch(&[1], &[Some("a\0b")])], &["bigint", "text"]).unwrap_err();
    assert_eq!(error.code(), Some("text_unstorable"), "{error}");
}
