mod server;

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::{Bytes, BytesMut};
use futures_util::Sink;
use nurt_connector::arrow_array::types::Int32Type;
use nurt_connector::arrow_array::{
    ArrayRef, BinaryArray, Date32Array, DictionaryArray, Int64Array, RecordBatch, StringArray,
};
use nurt_connector::arrow_schema::{Field, Schema};
use nurt_connector::sqlgen::{BulkStage, Column, SqlValue};
use nurt_connector::{
    ChangeColumns, ConnectorError, ConnectorErrorKind, Deletion, MergeKey, SchemaVersion,
    SegmentId, TablePath, TableRef,
};

use super::{
    CHUNK, LEADING_FIELDS, Prepared, copy_lock, copy_statement, in_table, leading, natives,
    rows_within, send,
};
use crate::JsonColumn;
use crate::destination::dialect::Postgres;
use crate::types::{COPY_HEADER, COPY_TRAILER, Native, encode};

fn table(merge: Option<MergeKey>) -> TableRef {
    TableRef {
        path: TablePath::new(["t"]).expect("a table path"),
        name: "t".into(),
        version: SchemaVersion(1),
        generation: None,
        merge,
    }
}

/// A table whose change stream says each row's op in `op` and its unchanged flags in `unchanged`.
fn changing() -> TableRef {
    table(Some(MergeKey {
        columns: vec!["id".into()],
        seq: "seq".into(),
        root: None,
        changes: Some(ChangeColumns {
            op: "op".into(),
            unchanged: Some("unchanged".into()),
            deletion: Deletion::Hard,
        }),
        history: None,
    }))
}

fn columns(declared: &[(&str, &str)]) -> Vec<Column> {
    declared
        .iter()
        .map(|(name, declared)| Column {
            name: (*name).to_owned(),
            declared: (*declared).to_owned(),
        })
        .collect()
}

#[test]
fn leading_values_are_the_fields_copy_reads() {
    let fields = leading(&[
        SqlValue::Text("pipe".to_owned()),
        SqlValue::Integer(7),
        SqlValue::Integer(-2),
        SqlValue::Null,
    ])
    .expect("fields");
    let mut expected = vec![0, 0, 0, 4];
    expected.extend_from_slice(b"pipe");
    expected.extend_from_slice(&[0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 7]);
    expected.extend_from_slice(&[0, 0, 0, 8]);
    expected.extend_from_slice(&(-2_i64).to_be_bytes());
    expected.extend_from_slice(&[0xff; 4]);
    assert_eq!(fields.as_ref(), expected.as_slice());
}

#[test]
fn a_staging_column_of_bytes_is_refused() {
    let error = leading(&[
        SqlValue::Blob(Bytes::from_static(b"x")),
        SqlValue::Null,
        SqlValue::Null,
        SqlValue::Null,
    ])
    .expect_err("no staging column holds bytes");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
}

#[test]
fn a_copy_names_its_table_and_columns_quoted() {
    let bulk = BulkStage {
        table: "_nurt_staging__a\"b".to_owned(),
        columns: vec!["_nurt_pipeline".to_owned(), "Mixed \"Case\"".to_owned()],
        leading: [
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Null,
        ],
    };
    assert_eq!(
        copy_statement(Postgres::new(JsonColumn::Jsonb), &bulk),
        "COPY \"_nurt_staging__a\"\"b\" (\"_nurt_pipeline\", \"Mixed \"\"Case\"\"\") \
         FROM STDIN (FORMAT binary)"
    );
}

#[test]
fn a_flush_locks_its_staging_table_as_a_copy_does() {
    let lock = copy_lock(Postgres::new(JsonColumn::Jsonb), "_nurt_staging__a\"b");
    assert_eq!(
        lock.sql,
        "LOCK TABLE \"_nurt_staging__a\"\"b\" IN ROW EXCLUSIVE MODE"
    );
    assert!(lock.params.is_empty());
}

#[test]
fn a_column_is_stored_as_its_table_declares_it_and_staged_as_its_staging_does() {
    let target = columns(&[("id", "integer"), ("name", "text")]);
    let staging = columns(&[
        ("_nurt_epoch", "bigint"),
        ("name", "text"),
        ("id", "bigint"),
    ]);
    let [stored, staged] =
        natives(&table(None), [&target, &staging], &["name", "id"]).expect("natives");
    assert_eq!(stored, [Native::Text, Native::Integer]);
    assert_eq!(staged, [Native::Text, Native::BigInt]);
}

#[test]
fn a_change_streams_flags_are_stored_as_they_are_staged() {
    let target = columns(&[("id", "bigint")]);
    let staging = columns(&[("id", "bigint"), ("op", "bigint"), ("unchanged", "bytea")]);
    let names = ["unchanged", "id", "op"];
    let [stored, staged] = natives(&changing(), [&target, &staging], &names).expect("natives");
    assert_eq!(stored, [Native::Bytea, Native::BigInt, Native::BigInt]);
    assert_eq!(stored, staged);
}

#[test]
fn a_column_the_table_lacks_is_missing() {
    let target = columns(&[("id", "bigint")]);
    let staging = columns(&[("id", "bigint"), ("op", "bigint"), ("unchanged", "bytea")]);
    for (table, name) in [
        (table(None), "extra"),
        (table(None), "op"),
        (table(None), "unchanged"),
        (changing(), "extra"),
    ] {
        let error = natives(&table, [&target, &staging], &["id", name]).expect_err("missing");
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{name}");
        assert_eq!(error.code(), Some("column_missing"), "{name}");
    }
    let unstaged = natives(&table(None), [&target, &[]], &["id"]).expect_err("missing");
    assert_eq!(unstaged.code(), Some("column_missing"));
    assert_eq!(
        unstaged.to_string(),
        "table t: its staging table lacks column id"
    );
}

#[test]
fn a_column_of_a_type_the_destination_does_not_write_is_refused() {
    let declared = columns(&[("id", "character varying(10)")]);
    let written = columns(&[("id", "bigint")]);
    for pair in [[&declared[..], &written[..]], [&written[..], &declared[..]]] {
        let error = natives(&table(None), pair, &["id"]).expect_err("refused");
        assert_eq!(error.kind(), ConnectorErrorKind::Data);
        assert_eq!(error.code(), Some("type_unstorable"));
    }
}

#[test]
fn a_refused_batch_names_its_table() {
    let refusal = ConnectorError::data("column \"c\", row 3: the value holds a NUL")
        .with_code("text_unstorable");
    let named = in_table(&table(None), &refusal);
    assert_eq!(named.kind(), ConnectorErrorKind::Data);
    assert_eq!(named.code(), Some("text_unstorable"));
    assert_eq!(
        named.to_string(),
        "table t: column \"c\", row 3: the value holds a NUL"
    );
    let uncoded = in_table(
        &table(None),
        &ConnectorError::internal("a batch is cut short"),
    );
    assert_eq!(uncoded.kind(), ConnectorErrorKind::Internal);
    assert_eq!(uncoded.code(), None);
    assert_eq!(uncoded.to_string(), "table t: a batch is cut short");
}

#[test]
fn a_slice_is_about_the_room_left_in_its_chunk() {
    assert_eq!(rows_within(CHUNK, 10, CHUNK), 10);
    assert_eq!(rows_within(CHUNK, 1, 100), CHUNK / 100);
    assert_eq!(rows_within(1_000, 4, 2_000), 2);
    assert_eq!(rows_within(50, 1, 300), 1);
    assert_eq!(rows_within(7, 3, 0), 21);
}

/// A batch of `columns`, each nullable.
fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect();
    let arrays = columns.into_iter().map(|(_, array)| array).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("a valid batch")
}

/// `batch`, staged as `staged`, each row starting with `leading`.
fn prepared(batch: RecordBatch, staged: Vec<Native>, leading: &[u8]) -> Prepared {
    Prepared {
        segment: SegmentId(1),
        batch,
        bulk: BulkStage {
            table: "s".to_owned(),
            columns: Vec::new(),
            leading: [
                SqlValue::Null,
                SqlValue::Null,
                SqlValue::Null,
                SqlValue::Null,
            ],
        },
        staged,
        leading: Bytes::copy_from_slice(leading),
    }
}

/// A sink keeping every message sent into it.
#[derive(Debug, Default)]
struct Messages(Vec<Bytes>);

impl Sink<Bytes> for Messages {
    type Error = Infallible;

    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(self: Pin<&mut Self>, message: Bytes) -> Result<(), Infallible> {
        self.get_mut().0.push(message);
        Ok(())
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }
}

/// What `run` is sent as, in messages, with the bytes of each batch, or the error that ended it.
async fn sent(run: &[Prepared]) -> (Vec<Bytes>, nurt_connector::Result<Vec<u64>>) {
    let mut messages = Messages::default();
    let sizes = send(
        Pin::new(&mut messages),
        run,
        |never: Infallible| match never {},
    )
    .await;
    (messages.0, sizes)
}

/// `run` as binary `COPY` data, encoded whole.
fn whole(run: &[Prepared]) -> Vec<u8> {
    let mut data = BytesMut::from(COPY_HEADER);
    for prepared in run {
        let (batch, staged) = (&prepared.batch, &prepared.staged);
        encode(batch, staged, &prepared.leading, LEADING_FIELDS, &mut data).expect("encoded");
    }
    data.extend_from_slice(COPY_TRAILER);
    data.to_vec()
}

#[tokio::test]
async fn rows_are_sent_in_chunks_of_their_whole_encoding() {
    let leading = [0, 0, 0, 1, b'p', 0xff, 0xff, 0xff, 0xff];
    let wide: Vec<Vec<u8>> = (0..3_000_u32)
        .map(|row| vec![row.to_le_bytes()[0]; 900])
        .collect();
    let names: DictionaryArray<Int32Type> = (0..3_000).map(|row| ["x", "yy"][row % 2]).collect();
    let first = batch(vec![
        (
            "id",
            Arc::new(Int64Array::from_iter(
                (0..3_000).map(|row| (row % 7 != 0).then_some(row)),
            )),
        ),
        ("blob", Arc::new(BinaryArray::from_iter_values(&wide))),
        ("name", Arc::new(names)),
    ]);
    let second = batch(vec![("text", Arc::new(StringArray::from(vec!["a", "bc"])))]);
    let run = [
        prepared(
            first,
            vec![Native::BigInt, Native::Bytea, Native::Text],
            &leading,
        ),
        prepared(second, vec![Native::Text], &leading),
    ];
    let (messages, sizes) = sent(&run).await;
    let sizes = sizes.expect("sent");
    let data: Vec<u8> = messages
        .iter()
        .flat_map(|message| message.to_vec())
        .collect();
    assert_eq!(data, whole(&run));
    let (last, full) = messages.split_last().expect("messages");
    assert!(full.len() >= 2, "{} messages", messages.len());
    assert!(full.iter().all(|message| message.len() == CHUNK));
    assert!(!last.is_empty() && last.len() <= CHUNK);
    let tuples = data.len() - COPY_HEADER.len() - COPY_TRAILER.len();
    assert_eq!(sizes.len(), 2);
    assert_eq!(usize::try_from(sizes.iter().sum::<u64>()).unwrap(), tuples);
    assert_eq!(
        sizes[1],
        2 * (2 + 9 + 4) + 1 + 2,
        "two rows of one text field each"
    );
}

/// One row of a `bytea` of `length` bytes, staged with no leading fields: a tuple of
/// `2 + 4 + length` bytes.
fn blob_of(length: usize) -> Prepared {
    let value = vec![7; length];
    let rows = batch(vec![(
        "blob",
        Arc::new(BinaryArray::from_iter_values([value])),
    )]);
    prepared(rows, vec![Native::Bytea], &[])
}

#[tokio::test]
async fn the_trailer_past_a_chunk_is_sent_in_a_message_of_its_own() {
    let tuple = CHUNK - 1 - COPY_HEADER.len();
    let run = [blob_of(tuple - 6)];
    let (messages, sizes) = sent(&run).await;
    let lengths: Vec<usize> = messages.iter().map(Bytes::len).collect();
    assert_eq!(lengths, [CHUNK, 1]);
    assert_eq!(sizes.expect("sent"), [u64::try_from(tuple).unwrap()]);
}

#[tokio::test]
async fn a_whole_chunk_is_sent_before_the_next_slice_is_encoded() {
    // The first row fills the first chunk to its end; the second is refused as it is encoded.
    let length = CHUNK - COPY_HEADER.len() - 2 - 4 - 4 - 4;
    let rows = batch(vec![
        (
            "blob",
            Arc::new(BinaryArray::from_iter_values([vec![1; length], vec![2]])),
        ),
        ("day", Arc::new(Date32Array::from(vec![0, i32::MAX]))),
    ]);
    let run = [prepared(rows, vec![Native::Bytea, Native::Date], &[])];
    let (messages, sizes) = sent(&run).await;
    let error = sizes.expect_err("the second row is refused");
    assert_eq!(error.code(), Some("value_out_of_range"));
    let lengths: Vec<usize> = messages.iter().map(Bytes::len).collect();
    assert_eq!(lengths, [CHUNK]);
}

#[tokio::test]
async fn a_slice_takes_no_more_rows_than_its_chunk_has_room_for() {
    // The first row leaves five bytes of the first chunk; the second, of fifteen, is all that room
    // takes, and fills the chunk; the third is refused as it is encoded.
    let length = CHUNK - COPY_HEADER.len() - 2 - 4 - 4 - 4 - 5;
    let rows = batch(vec![
        (
            "blob",
            Arc::new(BinaryArray::from_iter_values([
                vec![1; length],
                vec![2],
                vec![3],
            ])),
        ),
        ("day", Arc::new(Date32Array::from(vec![0, 0, i32::MAX]))),
    ]);
    let run = [prepared(rows, vec![Native::Bytea, Native::Date], &[])];
    let (messages, sizes) = sent(&run).await;
    let error = sizes.expect_err("the third row is refused");
    assert_eq!(error.code(), Some("value_out_of_range"));
    let lengths: Vec<usize> = messages.iter().map(Bytes::len).collect();
    assert_eq!(
        lengths,
        [CHUNK],
        "the full chunk is sent before the third row is encoded"
    );
}
