//! One read of a partition: a transaction of one snapshot that locks the table, refuses it where
//! it no longer stands as the source found it, and runs the partition's `COPY`, decoding its rows
//! into batches it pushes as they fill.
//!
//! The transaction is `REPEATABLE READ` and read only. Its lock comes first, before anything
//! takes its snapshot, so no change to the table's columns comes between the snapshot the
//! catalog is read in and the `COPY`: binary `COPY` carries no types, and a column retyped since
//! the source connected would otherwise be decoded as its old type. A read waits on its stop
//! wherever it waits on the server, and a stopped read drops its connection, which ends it.

#[cfg(test)]
mod tests;

use std::future::Future;
use std::num::NonZeroU32;
use std::pin::pin;

use bytes::Bytes;
use futures_util::StreamExt as _;
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::{ConnectorError, Emitter, Limits, Result};
use serde::Serialize;
use tokio_postgres::{Client, IsolationLevel, Transaction};

use super::PostgresSource;
use super::catalog::{Table, holds, named};
use super::cursor::Position;
use super::query::{Part, lock, query};
use crate::connect::{commit, failed};
use crate::types::{BatchLimits, Decoder};

/// What a frame keeps beside the values of one row, as the decoder counts them, at most: its
/// schema, its buffers' padding and bitmaps, and the spare capacity of the batch it came from;
/// [`COLUMN_BESIDE`] more for each column.
///
/// A margin of the connector's own, taken wide, until the SDK says what a frame keeps beside a
/// row's values, whose figure then stands in for both.
const FRAME_BESIDE: u64 = 64 << 10;

/// What a frame keeps beside the values of one row for each of its columns, at most, beside
/// [`FRAME_BESIDE`].
const COLUMN_BESIDE: u64 = 128;

/// What lifts, for a read's transaction alone, each timeout of the session's that a read's length
/// is no reason to end it at: of a statement, as its `COPY`, of a transaction idle between
/// statements while the engine takes the rows it has, and of a whole transaction, which Postgres
/// 17 and later have and earlier majors do not know.
const UNTIMED: &str = "SET LOCAL statement_timeout TO 0; \
    SET LOCAL idle_in_transaction_session_timeout TO 0; \
    SELECT pg_catalog.set_config('transaction_timeout', '0', true) \
        WHERE pg_catalog.current_setting('transaction_timeout', true) IS NOT NULL";

/// Reads `part` of `table` from `from`, pushing its rows to `out` in batches of at most the
/// source's `batch_rows` rows and about a frame's bytes, and no checkpoint: a read that pushes
/// rows finishes its partition, and one that pushes none records nothing.
///
/// A cursor no read of `part` sends is refused before anything else. A table that no longer
/// stands as the source found it, or that the role may no longer read whole, is refused before
/// any row, as `check` refuses it. Every error names the table once, its kind, code and limit
/// kept, a batch the SDK refuses among them.
pub(crate) async fn read(
    source: &PostgresSource,
    table: &Table,
    part: &Part,
    from: &Position,
    out: &mut Emitter<Position>,
) -> Result<()> {
    let named = named(&table.schema, &table.name);
    copied(source, table, part, from, out)
        .await
        .map_err(|error| about(error, &named))
}

/// `error`, of a read of the table `named`, naming the table where it does not already.
fn about(error: ConnectorError, named: &str) -> ConnectorError {
    if error.to_string().contains(named) {
        return error;
    }
    error.context(format_args!("table {named}"))
}

/// Reads `part` of `table` from `from` into `out`, as [`read`] says, its errors naming what
/// they name.
async fn copied(
    source: &PostgresSource,
    table: &Table,
    part: &Part,
    from: &Position,
    out: &mut Emitter<Position>,
) -> Result<()> {
    from.starts(table, part)?;
    let query = query(table, out.excluded());
    let visible: Vec<usize> = (query.hidden..query.columns.len()).collect();
    let limits = batch_limits(source.batch_rows, &out.limits(), visible.len());
    let mut pooled = stoppable(out, source.readers.get()).await?;
    let ticket = pooled.ticket();
    let tx = stoppable(out, begin(&mut pooled)).await?;
    stoppable(out, locked(&tx, table)).await?;
    stoppable(out, holds(&tx, &[table])).await?;
    stoppable(out, async {
        tx.batch_execute(UNTIMED)
            .await
            .map_err(failed("lifting the session's timeouts"))
    })
    .await?;
    let chunks = stoppable(out, async {
        tx.copy_out(query.sql.as_str())
            .await
            .map_err(failed("reading the rows"))
    })
    .await?;
    let mut chunks = pin!(chunks);
    let mut decoder = Decoder::new(query.columns, limits, query.key);
    loop {
        let chunk = tokio::select! {
            biased;
            () = out.stopped() => return Err(ConnectorError::stopped()),
            chunk = chunks.next() => chunk,
        };
        let Some(chunk) = chunk else { break };
        let mut answered = decoder.push(chunk.map_err(failed("reading the rows"))?)?;
        while let Some(batch) = answered {
            push(out, batch, &visible).await?;
            answered = decoder.push(Bytes::new())?;
        }
    }
    // The transaction ends as its rows do, before the last batch waits to be taken: a session
    // idle in a transaction past its timeout is ended.
    let committed = stoppable(out, async {
        commit(tx, ticket).await.map_err(failed("ending the read"))
    })
    .await?;
    pooled.release(committed);
    if let Some(last) = decoder.finish()? {
        push(out, last, &visible).await?;
    }
    Ok(())
}

/// What a batch of `columns` columns, as a read pushes it, holds, which `peer`, the limits of
/// whoever takes it, take whole.
///
/// Its rows are the source's `batch_rows`, or the fewer `peer` takes in a batch, or whose values,
/// a value a column, a batch of `peer`'s holds: the SDK refuses a batch of more rows, and cuts one
/// of more values. It ends at half a frame of values, which the SDK takes whole, where a batch
/// ended at a frame is past one by what the frame keeps beside its values, and is cut into pieces
/// the SDK copies. A row may take a frame less what the frame keeps beside its values, so that
/// every row the read takes the SDK takes too, and a row past it is refused by the read, naming
/// its column and its key.
fn batch_limits(batch_rows: NonZeroU32, peer: &Limits, columns: usize) -> BatchLimits {
    let columns = u64::try_from(columns).unwrap_or(u64::MAX);
    let mut rows = u64::from(batch_rows.get()).min(peer.batch_rows);
    if let Some(values) = peer.batch_values.checked_div(columns) {
        rows = rows.min(values);
    }
    let beside = FRAME_BESIDE.saturating_add(COLUMN_BESIDE.saturating_mul(columns));
    let bytes = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
    BatchLimits {
        rows: bytes(rows),
        aim: bytes(peer.frame_bytes / 2),
        row_bytes: bytes(peer.frame_bytes.saturating_sub(beside)),
    }
}

/// What `future` comes to, or a stop, once the engine asks `out`'s read to stop first.
async fn stoppable<C: Serialize, T>(
    out: &Emitter<C>,
    future: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::select! {
        biased;
        () = out.stopped() => Err(ConnectorError::stopped()),
        done = future => done,
    }
}

/// A transaction of `client` that reads one snapshot and writes nothing.
async fn begin(client: &mut Client) -> Result<Transaction<'_>> {
    client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .map_err(failed("starting the read"))
}

/// Locks `table` in `tx`, as [`lock`] says, before anything takes the transaction's snapshot.
///
/// The lock goes by the table's name, and a lock the server refuses is told as `check` tells why:
/// the table is gone or renamed, or the role may no longer read it. Where the catalog says
/// nothing of the sort, the server's refusal is the error, as a lock not had in time.
async fn locked(tx: &Transaction<'_>, table: &Table) -> Result<()> {
    let Some(lock) = lock(table) else {
        return Ok(());
    };
    let locking = format!("SAVEPOINT nurt_lock; {lock}; RELEASE SAVEPOINT nurt_lock");
    let Err(error) = tx.batch_execute(&locking).await else {
        return Ok(());
    };
    let answered = error.code().is_some();
    let refused = failed("locking the table")(error);
    if !answered {
        return Err(refused);
    }
    tx.batch_execute("ROLLBACK TO SAVEPOINT nurt_lock; RELEASE SAVEPOINT nurt_lock")
        .await
        .map_err(failed("locking the table"))?;
    holds(tx, &[table]).await?;
    Err(refused)
}

/// Pushes `batch` to `out` with only its `visible` columns, the key's and the cursor's text
/// dropped first.
async fn push(out: &mut Emitter<Position>, batch: RecordBatch, visible: &[usize]) -> Result<()> {
    out.batch(shown(batch, visible)?).await
}

/// `batch` with only its `visible` columns: what it drops goes with it, so the batch pushed holds
/// nothing else alive.
fn shown(batch: RecordBatch, visible: &[usize]) -> Result<RecordBatch> {
    if visible.len() == batch.num_columns() {
        return Ok(batch);
    }
    batch.project(visible).map_err(|error| {
        ConnectorError::internal(format!(
            "dropping the key's and the cursor's text from a batch: {error}"
        ))
    })
}
