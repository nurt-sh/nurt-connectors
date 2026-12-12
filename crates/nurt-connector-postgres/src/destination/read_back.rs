//! Reading back what the destination published, for certification: a table a pipeline owns, on
//! a read-only connection, by binary `COPY`, a batch at a time.
//!
//! A read takes none of the sessions' locks and creates nothing: in a schema no pipeline opened
//! there is nothing to read.

#[cfg(test)]
mod tests;

use std::pin::pin;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::{Stream, StreamExt as _};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::arrow_schema::{Field, Schema, SchemaRef};
use nurt_connector::sqlgen::{Column, SqlDialect as _, SqlPlanner};
use nurt_connector::{ConnectorError, ConnectorErrorKind, PublishedRows, Result};
use tokio_postgres::IsolationLevel;

use super::database::{Tx, columns};
use super::dialect::Postgres;
use super::session::owners;
use crate::connect::{Dialer, Purpose, Statements, destination_failed};
use crate::types::Column as Decoded;
use crate::types::{BatchLimits, Decoder, declared};

/// The most rows a batch read back holds.
const BATCH_ROWS: usize = 8_192;

/// Sends every row of the published table `table` in `schema` to `rows`, in batches of at most
/// [`BATCH_ROWS`] rows, and a table with no rows as one batch of none; nothing where the table
/// is missing.
///
/// The ownership check, the columns and the rows are read in one transaction, which sees one
/// snapshot. A name the destination keeps is refused before anything is dialed, as a `Config`
/// error coded `table_name_reserved`, and a table no pipeline owns as one coded `table_unowned`.
pub(super) async fn published(
    dialer: &Dialer,
    planner: &SqlPlanner<Postgres>,
    schema: &str,
    table: &str,
    rows: &PublishedRows,
) -> Result<()> {
    planner.named(table)?;
    let mut client = dialer.dial(&reading(schema)).await?;
    let transaction = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .start()
        .await
        .map_err(destination_failed("starting a read"))?;
    let kept = Statements::default();
    let tx = Tx::new(transaction, &kept);
    let Some(name) = owners::published(&tx, planner, table).await? else {
        return Ok(());
    };
    // An owner record outlives a table dropped outside the pipeline.
    let columns = columns(&tx, planner.dialect(), &name).await?;
    if columns.is_empty() {
        return Ok(());
    }
    let (schema, read) = typed(&name, &columns)?;
    let chunks = tx
        .copy_out(&copied(*planner.dialect(), &name, &columns))
        .await
        .map_err(destination_failed("reading a table back"))?;
    let chunks = chunks.map(|chunk| chunk.map_err(destination_failed("reading a table back")));
    // No limit but Arrow's: the batches stay in this process, and a refused row has no key to
    // name, since only the destination wrote it.
    let decoder = Decoder::new(
        read,
        BatchLimits {
            rows: BATCH_ROWS,
            aim: usize::MAX,
            row_bytes: usize::MAX,
        },
        Vec::new(),
    );
    if decoded(chunks, decoder, rows).await? == 0 {
        rows.send(RecordBatch::new_empty(schema)).await?;
    }
    tx.commit()
        .await
        .map_err(destination_failed("ending a read"))
}

/// How a read's connection is made: as the destination's in `schema`, its transactions read
/// only.
fn reading(schema: &str) -> Purpose {
    Purpose {
        read_only: true,
        ..super::purpose(schema)
    }
}

/// The schema of batches of `columns`, the columns of `table`, each of the Arrow type its own
/// type is read into, and the columns the decoder reads them as, refusing no special value; an
/// `Unsupported` error naming a column of a type the destination never declares, which only a
/// writer outside the pipeline adds.
fn typed(table: &str, columns: &[Column]) -> Result<(SchemaRef, Vec<Decoded>)> {
    let mut fields = Vec::with_capacity(columns.len());
    let mut read = Vec::with_capacity(columns.len());
    for column in columns {
        let Some(native) = declared(&column.declared) else {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                format!(
                    "column {} of table {table} is of type {}, which the destination does not read",
                    column.name, column.declared
                ),
            ));
        };
        let field = Field::new(&column.name, native.data_type(), true);
        fields.push(field.clone());
        read.push(Decoded {
            field,
            native,
            special: None,
        });
    }
    Ok((Arc::new(Schema::new(fields)), read))
}

/// The `COPY` that writes `columns` of `table`, in their order, as binary data: each name a
/// quoted identifier, and no value in the text.
fn copied(dialect: Postgres, table: &str, columns: &[Column]) -> String {
    let names: Vec<String> = columns
        .iter()
        .map(|column| dialect.quote(&column.name))
        .collect();
    format!(
        "COPY (SELECT {} FROM {}) TO STDOUT (FORMAT binary)",
        names.join(", "),
        dialect.quote(table)
    )
}

/// Reads `chunks`, the messages of binary `COPY` data, through `decoder`, sending each batch to
/// `rows` as it fills and the last once the data ends; the number of batches sent.
async fn decoded(
    chunks: impl Stream<Item = Result<Bytes>>,
    mut decoder: Decoder,
    rows: &PublishedRows,
) -> Result<usize> {
    let mut chunks = pin!(chunks);
    let mut sent = 0;
    while let Some(chunk) = chunks.next().await {
        drained(&mut decoder, chunk?, rows, &mut sent).await?;
    }
    drained(&mut decoder, Bytes::new(), rows, &mut sent).await?;
    if let Some(last) = decoder.finish()? {
        rows.send(last).await?;
        sent += 1;
    }
    Ok(sent)
}

/// Pushes `chunk` into `decoder`, then empty chunks until it answers none, sending each batch it
/// answers to `rows` and counting it in `sent`: a chunk may hold rows past the batch it filled,
/// which wait for an empty push.
async fn drained(
    decoder: &mut Decoder,
    chunk: Bytes,
    rows: &PublishedRows,
    sent: &mut usize,
) -> Result<()> {
    let mut answered = decoder.push(chunk)?;
    while let Some(batch) = answered {
        rows.send(batch).await?;
        *sent += 1;
        answered = decoder.push(Bytes::new())?;
    }
    Ok(())
}
