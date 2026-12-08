mod server;

use std::sync::Arc;

use bytes::Bytes;
use futures_util::stream;
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::Int64Type;
use nurt_connector::arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use nurt_connector::prelude::*;
use nurt_connector::sqlgen::Column;
use nurt_connector::{SchemaVersion, TablePath};
use serde_json::json;

use super::{copied, decoded, reading, typed};
use crate::destination::dialect::Postgres;
use crate::destination::{PostgresDestination, PostgresDestinationConfig};
use crate::types::Column as Decoded;
use crate::types::{BatchLimits, COPY_HEADER, COPY_TRAILER, Decoder, Native};

fn column(name: &str, declared: &str) -> Column {
    Column {
        name: name.to_owned(),
        declared: declared.to_owned(),
    }
}

#[test]
fn a_read_dials_as_the_destination_does_and_reads_only() {
    let reading = reading("sales");
    let writing = crate::destination::purpose("sales");
    assert!(reading.read_only && !writing.read_only);
    assert_eq!(reading.search_path, writing.search_path);
    assert_eq!(reading.application_name, writing.application_name);
}

#[test]
fn a_copy_names_the_columns_in_order_and_the_table_as_quoted_identifiers() {
    let columns = [column("id", "bigint"), column("a \"b\"", "text")];
    assert_eq!(
        copied(Postgres::default(), "t\"x", &columns),
        "COPY (SELECT \"id\", \"a \"\"b\"\"\" FROM \"t\"\"x\") TO STDOUT (FORMAT binary)"
    );
}

#[test]
fn a_column_is_read_into_the_type_its_own_type_names() {
    let columns = [
        column("id", "bigint"),
        column("at", "timestamp with time zone"),
        column("amount", "numeric(40,2)"),
    ];
    let (schema, read) = typed("t", &columns).expect("types the destination declares");
    let natives: Vec<Native> = read.iter().map(|column| column.native).collect();
    assert_eq!(
        natives,
        [
            Native::BigInt,
            Native::TimestampTz,
            Native::Numeric {
                precision: 40,
                scale: 2
            },
        ]
    );
    let utc = Some(Arc::from("UTC"));
    let expected = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("at", DataType::Timestamp(TimeUnit::Microsecond, utc), true),
        Field::new("amount", DataType::Decimal256(40, 2), true),
    ]);
    assert_eq!(*schema, expected);
    // The decoder reads into the schema's own fields, which name no extension, and refuses no
    // special value: what is read back is what the destination wrote.
    for (column, field) in read.iter().zip(expected.fields()) {
        assert_eq!(&column.field, field.as_ref());
        assert_eq!(column.special, None);
    }
}

#[test]
fn a_column_of_a_type_the_destination_never_declares_is_refused() {
    let columns = [column("id", "bigint"), column("spot", "point")];
    let refused = typed("places", &columns).expect_err("a point is not read");
    assert_eq!(refused.kind(), ConnectorErrorKind::Unsupported);
    assert!(
        refused
            .to_string()
            .contains("column spot of table places is of type point"),
        "{refused}"
    );
}

/// Binary `COPY` data of one `bigint` column holding `ids`.
fn data(ids: impl IntoIterator<Item = i64>) -> Vec<u8> {
    let mut data = COPY_HEADER.to_vec();
    for id in ids {
        data.extend(1_i16.to_be_bytes());
        data.extend(8_i32.to_be_bytes());
        data.extend(id.to_be_bytes());
    }
    data.extend(COPY_TRAILER);
    data
}

fn bigints() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]))
}

/// A decoder of the ids of [`bigints`], as the read-back makes one, into batches of at most
/// `rows` rows.
fn ids_decoder(rows: usize) -> Decoder {
    let id = Decoded {
        field: bigints().field(0).clone(),
        native: Native::BigInt,
        special: None,
    };
    Decoder::new(
        vec![id],
        BatchLimits {
            rows,
            aim: usize::MAX,
            row_bytes: usize::MAX,
        },
        Vec::new(),
    )
}

fn ids(batch: &RecordBatch) -> Vec<i64> {
    batch
        .column(0)
        .as_primitive::<Int64Type>()
        .values()
        .to_vec()
}

/// What [`decoded`] answers of `chunks` read into batches of at most `rows` rows, and the ids
/// of each batch it sent, in order.
async fn read(chunks: Vec<Result<Bytes>>, rows: usize) -> (Result<usize>, Vec<Vec<i64>>) {
    let (sent, mut batches) = PublishedRows::channel();
    let decoder = ids_decoder(rows);
    let reading = async move { decoded(stream::iter(chunks), decoder, &sent).await };
    let gathering = async {
        let mut gathered = Vec::new();
        while let Some(batch) = batches.recv().await {
            gathered.push(ids(&batch));
        }
        gathered
    };
    tokio::join!(reading, gathering)
}

#[tokio::test]
async fn rows_a_message_holds_past_a_full_batch_are_sent_in_batches_of_their_own() {
    let (answered, batches) = read(vec![Ok(Bytes::from(data(1..=5)))], 2).await;
    assert_eq!(answered.expect("valid data"), 3);
    assert_eq!(batches, [vec![1, 2], vec![3, 4], vec![5]]);
}

#[tokio::test]
async fn data_cut_at_every_byte_is_read_alike() {
    let chunks = data(1..=5)
        .into_iter()
        .map(|byte| Ok(Bytes::from(vec![byte])))
        .collect();
    let (answered, batches) = read(chunks, 2).await;
    assert_eq!(answered.expect("valid data"), 3);
    assert_eq!(batches, [vec![1, 2], vec![3, 4], vec![5]]);
}

#[tokio::test]
async fn a_last_batch_alone_is_counted() {
    let (answered, batches) = read(vec![Ok(Bytes::from(data([7])))], 2).await;
    assert_eq!(answered.expect("valid data"), 1);
    assert_eq!(batches, [vec![7]]);
}

#[tokio::test]
async fn data_of_no_rows_sends_no_batch() {
    let (answered, batches) = read(vec![Ok(Bytes::from(data([])))], 2).await;
    assert_eq!(answered.expect("valid data"), 0);
    assert!(batches.is_empty());
}

#[tokio::test]
async fn a_message_that_failed_ends_the_read_with_its_error() {
    let lost = ConnectorError::new(ConnectorErrorKind::Transient, "the connection was lost");
    let whole = data(1..=5);
    let chunks = vec![Ok(Bytes::copy_from_slice(&whole[..30])), Err(lost)];
    let (answered, _) = read(chunks, 2).await;
    let failed = answered.expect_err("the read fails");
    assert_eq!(failed.kind(), ConnectorErrorKind::Transient);
}

#[tokio::test]
async fn data_that_ends_inside_a_row_is_refused() {
    let whole = data(1..=5);
    let cut = Bytes::copy_from_slice(&whole[..whole.len() - 5]);
    let (answered, _) = read(vec![Ok(cut)], 10).await;
    let refused = answered.expect_err("the data is cut short");
    assert_eq!(refused.kind(), ConnectorErrorKind::Internal);
}

#[tokio::test]
async fn a_read_whose_reader_has_gone_stops() {
    let (sent, batches) = PublishedRows::channel();
    drop(batches);
    let decoder = ids_decoder(2);
    let chunks = stream::iter(vec![Ok(Bytes::from(data(1..=5)))]);
    let stopped = decoded(chunks, decoder, &sent)
        .await
        .expect_err("no one reads");
    assert_eq!(stopped.kind(), ConnectorErrorKind::Stopped);
}

#[tokio::test]
async fn a_name_the_destination_keeps_is_refused_before_anything_is_dialed() {
    // Nothing listens on the discard port: a read that dialed would fail to connect.
    let config: PostgresDestinationConfig = serde_json::from_value(json!({
        "host": "localhost",
        "port": 9,
        "database": "none",
        "user": "none",
        "allow_plaintext": true,
        "tls": { "mode": "disable" },
    }))
    .expect("a configuration");
    let destination = PostgresDestination::connect(config, &ConnectContext::new())
        .await
        .expect("connecting dials nothing");
    for name in ["_nurt_owners", "pg_class"] {
        let table = TableRef {
            path: TablePath::new([name]).expect("a table path"),
            name: name.into(),
            version: SchemaVersion(1),
            generation: None,
            merge: None,
        };
        let (rows, _batches) = PublishedRows::channel();
        let refused = destination
            .published(&table, rows)
            .await
            .expect_err("a name the destination keeps");
        assert_eq!(refused.kind(), ConnectorErrorKind::Config, "{name}");
        assert_eq!(refused.code(), Some("table_name_reserved"), "{name}");
    }
}
