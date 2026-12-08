//! Binary `COPY` against a server, the testkit's, which these skip where none can run: what is
//! encoded is what Postgres stores, and what Postgres writes back decodes to what was sent.

mod drawn;
mod edges;
mod model;

use std::mem;
use std::pin::pin;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use connectors_testkit::{Database, Postgres as Server};
use futures_util::{SinkExt as _, StreamExt as _};
use nurt_connector::arrow_array::{Array as _, ArrayRef, Int64Array, RecordBatch};
use nurt_connector::arrow_schema::{DataType, Field, Schema, SchemaRef};
use nurt_connector::{DecimalType, LogicalType};
use nurt_testkit::drawn::{Encoding, Shape};
use tokio::runtime::Runtime;
use tokio_postgres::Client;

use super::super::{
    BatchLimits, COPY_HEADER, COPY_TRAILER, Column, Decoder, Native, encode, storable,
};
use crate::connect::tests::server::connected;

/// The settings the expected texts are written for.
const SETTINGS: &str = "SET TimeZone = 'UTC'; SET DateStyle = 'ISO, MDY'; \
                        SET bytea_output = 'hex'; SET extra_float_digits = 1";

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime")
}

/// A connection of a fresh database's destination role, with [`SETTINGS`], the server's major,
/// and the database, which goes as it does.
async fn client() -> Option<(Client, u32, Database)> {
    let server = Server::shared().await?;
    let database = server.database().await;
    let client = connected(&database).await;
    client.batch_execute(SETTINGS).await.expect("the settings");
    Some((client, server.major(), database))
}

/// Starts a transaction holding an empty table `t` of a `bigint` column `n`, then `v` of `native`,
/// first ending any a failed case left open.
async fn table(client: &Client, native: Native) -> Result<(), tokio_postgres::Error> {
    client
        .batch_execute(&format!(
            "ROLLBACK; BEGIN; CREATE TABLE t (n bigint, v {native})"
        ))
        .await
}

/// `data` as binary COPY data, with its header and trailer.
fn framed(data: &[u8]) -> Bytes {
    let mut framed = BytesMut::from(COPY_HEADER);
    framed.extend_from_slice(data);
    framed.extend_from_slice(COPY_TRAILER);
    framed.freeze()
}

/// Sends `batch`, as `columns`, into `t` by binary COPY.
async fn copy_in(
    client: &Client,
    batch: &RecordBatch,
    columns: &[Native],
) -> Result<u64, tokio_postgres::Error> {
    let mut tuples = BytesMut::new();
    encode(batch, columns, &[], 0, &mut tuples).expect("an encodable batch");
    copy_raw(client, &framed(&tuples)).await
}

/// Sends binary COPY `data` into `t`'s `n` and `v`.
async fn copy_raw(client: &Client, data: &Bytes) -> Result<u64, tokio_postgres::Error> {
    let sink = client
        .copy_in("COPY t (n, v) FROM STDIN (FORMAT binary)")
        .await?;
    let mut sink = pin!(sink);
    sink.send(data.clone()).await?;
    sink.as_mut().finish().await
}

/// `t`'s rows, in order of `n`, read back by binary COPY into `schema`, as `columns`, in batches
/// of at most `rows`.
async fn copy_out(
    client: &Client,
    schema: &SchemaRef,
    columns: &[Native],
    rows: usize,
) -> Vec<RecordBatch> {
    let stream = client
        .copy_out("COPY (SELECT n, v FROM t ORDER BY n) TO STDOUT (FORMAT binary)")
        .await
        .expect("a COPY out");
    let mut stream = pin!(stream);
    let fields = schema.fields().iter();
    let read: Vec<Column> = fields
        .zip(columns)
        .map(|(field, native)| Column {
            field: field.as_ref().clone(),
            native: *native,
            special: None,
        })
        .collect();
    let mut decoder = Decoder::new(
        read,
        BatchLimits {
            rows,
            aim: usize::MAX,
            row_bytes: usize::MAX,
        },
        Vec::new(),
    );
    let mut batches = Vec::new();
    while let Some(chunk) = stream.next().await {
        let mut chunk = chunk.expect("a chunk");
        while let Some(batch) = decoder.push(mem::take(&mut chunk)).expect("COPY data") {
            batches.push(batch);
        }
    }
    batches.extend(decoder.finish().expect("COPY data"));
    batches
}

/// `t`'s values of `v` as text, in order of `n`.
async fn texts(client: &Client) -> Vec<Option<String>> {
    client
        .query("SELECT v::text FROM t ORDER BY n", &[])
        .await
        .expect("a query")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

fn leaf(logical: LogicalType, encoding: Encoding) -> Shape {
    Shape {
        logical,
        encoding,
        children: Vec::new(),
    }
}

fn numeric(precision: u8, scale: u8) -> Native {
    Native::Numeric { precision, scale }
}

fn decimal(precision: u8, scale: u8) -> LogicalType {
    LogicalType::Decimal(DecimalType::new(precision, scale).expect("a valid decimal"))
}

/// A batch of `n`, each row's index, then `v` of `array`, of the extension `extension` names.
fn batch_of(array: ArrayRef, extension: Option<&LogicalType>) -> RecordBatch {
    let rows = i64::try_from(array.len()).expect("a short batch");
    let field = Field::new("v", array.data_type().clone(), true);
    let field = match extension {
        Some(logical) => nurt_connector::Field::carrying_extension(field, logical),
        None => field,
    };
    let fields = vec![Field::new("n", DataType::Int64, false), field];
    let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(0..rows)), array];
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("a valid batch")
}

/// Stores `batch`, of `native` values, in a new `t`, through `storable` and `encode`.
async fn store(client: &Client, native: Native, batch: &RecordBatch) {
    storable(batch, &[Native::BigInt, native]).expect("a storable batch");
    table(client, native).await.expect("a table");
    let rows = copy_in(client, batch, &[Native::BigInt, native])
        .await
        .expect("a COPY");
    assert_eq!(
        rows,
        u64::try_from(batch.num_rows()).expect("a short batch")
    );
}

/// `t`'s `v`, of `native`, read back into `data_type` in one batch.
async fn read_back(client: &Client, native: Native, data_type: DataType) -> ArrayRef {
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("v", data_type, true),
    ]));
    let batches = copy_out(client, &schema, &[Native::BigInt, native], 1_000).await;
    let [batch] = batches.as_slice() else {
        panic!("{} batches, where one was expected", batches.len());
    };
    Arc::clone(batch.column(1))
}

/// Whether the server takes binary COPY `data` into a new `t` of `native`.
async fn takes(client: &Client, native: Native, data: &Bytes) -> bool {
    table(client, native).await.expect("a table");
    copy_raw(client, data).await.is_ok()
}

/// One row of `n` 0 and `v` `value`, as binary COPY data.
fn one_row(value: &[u8]) -> Bytes {
    let mut tuple = BytesMut::new();
    tuple.extend_from_slice(&2_i16.to_be_bytes());
    tuple.extend_from_slice(&8_i32.to_be_bytes());
    tuple.extend_from_slice(&0_i64.to_be_bytes());
    tuple.extend_from_slice(&i32::try_from(value.len()).expect("short").to_be_bytes());
    tuple.extend_from_slice(value);
    framed(&tuple)
}
