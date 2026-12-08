//! One read of a partition: a transaction of one snapshot that locks the table, refuses it where
//! it no longer stands as the source found it, and runs the partition's `COPY`, decoding its rows
//! into batches it pushes as they fill.
//!
//! The transaction is `REPEATABLE READ` and read only. Its lock comes first, before anything
//! takes its snapshot, so no change to the table's columns comes between the snapshot the
//! catalog is read in and the `COPY`: binary `COPY` carries no types, and a column retyped since
//! the source connected would otherwise be decoded as its old type. A read waits on its stop
//! wherever it waits on the server, and a stopped read drops its connection, which ends it.
//!
//! A table read by its key is read in its key's order, and checkpointed, at the key of the last
//! row of each batch, as the next batch is pushed: the last batch goes with no checkpoint after
//! it, so the engine records the partition done.

#[cfg(test)]
mod tests;

use std::future::Future;
use std::num::NonZeroU32;
use std::pin::pin;

use bytes::Bytes;
use futures_util::{Stream, StreamExt as _};
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::Int64Type;
use nurt_connector::arrow_array::{Array as _, RecordBatch};
use nurt_connector::{ConnectorError, Emitter, Limits, Result};
use serde::Serialize;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, IsolationLevel, Transaction};

use super::PostgresSource;
use super::catalog::{Table, UNPOPULATED, changed, in_sql, named, standing};
use super::cursor::{Position, outside, unread};
use super::query::{Part, SET_BOUNDS, Text, array, lock, query, within};
use crate::connect::{VALUE_REFUSED, commit, failed_on};
use crate::types::{BatchLimits, Decoder};

/// Why the relation a read's `COPY` read is not the relation it checked: a materialized view,
/// which Postgres does not lock, dropped and made again under its name.
const MADE_AGAIN: &str =
    "it was dropped since the read checked it, and another stands under its name";

/// Why the relation a read reads is not the relation it checked: none bears its name, as `check`
/// says of a table it no longer finds.
const GONE: &str = "it is gone";

/// Why the relation a read's `COPY` found by its name is not the relation the read checked, where
/// a column it selects is not one of the found relation's: a materialized view made again without
/// it, a view made under its name, or the column renamed.
const COLUMN_GONE: &str = "a column the read selects is gone from the relation its name finds";

/// Which relation a name, bound as SQL names a table, finds as the server stands: its oid, or
/// none.
const RESOLVED: &str = "SELECT pg_catalog.to_regclass($1)::pg_catalog.oid";

/// What a frame keeps beside the values of one row, as the decoder counts them, at most: its
/// schema, its buffers' padding and bitmaps, and the spare capacity of the batch it came from;
/// [`COLUMN_BESIDE`] more for each column.
///
/// A margin of the connector's own, taken wide, until the SDK says what a frame keeps beside a
/// row's values, whose figure then stands in for both.
const FRAME_BESIDE: u64 = 64 << 10;

/// What a frame keeps beside the values of one row for each of its columns, at most, beside
/// [`FRAME_BESIDE`]: a column's buffers, its node and its field in the schema, which the SDK's
/// own counts put at about 330 bytes, and about 600 where the field names an extension type.
///
/// It stands until the SDK says its figure, as [`FRAME_BESIDE`] does.
const COLUMN_BESIDE: u64 = 768;

/// What lifts, for a read's transaction alone, each timeout of the session's that a read's length
/// is no reason to end it at: of a statement, as its `COPY`, of a transaction idle between
/// statements while the engine takes the rows it has, and of a whole transaction, which Postgres
/// 17 and later have and earlier majors do not know.
const UNTIMED: &str = "SET LOCAL statement_timeout TO 0; \
    SET LOCAL idle_in_transaction_session_timeout TO 0; \
    SELECT pg_catalog.set_config('transaction_timeout', '0', true) \
        WHERE pg_catalog.current_setting('transaction_timeout', true) IS NOT NULL";

/// Reads `part` of `table` from `from`, pushing its rows to `out` in batches of at most the
/// source's `batch_rows` rows and about half a frame's bytes: a read that pushes rows finishes its
/// partition, and one that pushes none records nothing.
///
/// A table read by its key is checkpointed after each batch but the last, at the key of its last
/// row, where that key's cursor fits the limit of whoever takes it; a table read otherwise, never.
///
/// A cursor no read of `part` sends is refused before anything else, and a key its columns' types
/// do not read, or outside its range, before any row. A table that no longer stands as the source
/// found it, or that the role may no longer read whole, is refused before any row, as `check`
/// refuses it. Every error names the table once, its kind, code and limit kept, a batch the SDK
/// refuses among them: the refusals of the cursor and of `check` in their own words, and every
/// other where it arises.
pub(crate) async fn read(
    source: &PostgresSource,
    table: &Table,
    part: &Part,
    from: &Position,
    out: &mut Emitter<Position>,
) -> Result<()> {
    from.starts(table, part)?;
    let subject = format!("table {}", named(&table.schema, &table.name));
    let query = query(table, part, from, out.excluded())?;
    let mut pushing = Pushing {
        visible: (query.hidden..query.columns.len()).collect(),
        relation: query.relation.map(|index| (index, i64::from(table.oid))),
        key: table.ranged().then(|| query.key.clone()),
        reached: None,
        named: named(&table.schema, &table.name),
        subject: &subject,
    };
    let limits = batch_limits(source.batch_rows, &out.limits(), pushing.visible.len());
    let mut pooled = stoppable(out, source.readers.get())
        .await
        .map_err(|error| error.context(&subject))?;
    let ticket = pooled.ticket();
    let tx = stoppable(out, begin(&mut pooled, &subject)).await?;
    stoppable(out, locked(&tx, table, &subject)).await?;
    stoppable(out, checked(&tx, table, &subject)).await?;
    stoppable(out, async {
        tx.batch_execute(UNTIMED)
            .await
            .map_err(failed_on(&subject, "lifting the session's timeouts"))
    })
    .await?;
    if let Some(bounds) = &query.bounds {
        stoppable(out, bounded(&tx, table, part, from, bounds, &subject)).await?;
    }
    let chunks = stoppable(out, async {
        tx.copy_out(query.sql.as_str())
            .await
            .map_err(|error| match lost(table, error.code()) {
                Some(why) => changed(&pushing.named, why),
                None => failed_on(&subject, "reading the rows")(error),
            })
    })
    .await?;
    let mut decoder = Decoder::new(query.columns, limits, query.key).hiding(query.hidden);
    let pushed = pushing.copied(out, chunks, &mut decoder).await?;
    let last = decoder.finish().map_err(|error| error.context(&subject))?;
    if nothing(pushed, last.as_ref()) {
        stoppable(out, resolved(&tx, table, &subject)).await?;
    }
    // The transaction ends as its rows do, before the last batch waits to be taken.
    let committed = stoppable(out, async {
        commit(tx, ticket)
            .await
            .map_err(failed_on(&subject, "ending the read"))
    })
    .await?;
    pooled.release(committed);
    if let Some(last) = last {
        pushing.push(out, last).await?;
    }
    Ok(())
}

/// Whether a read read no row: it pushed no batch, as `pushed` says, and holds none, `last`.
fn nothing(pushed: bool, last: Option<&RecordBatch>) -> bool {
    !pushed && last.is_none()
}

/// Why `table`, a relation no lock holds, as none holds a materialized view, is not the relation
/// the read checked, where `code`, the server's refusal of the read's `COPY` as it starts, says
/// so, in words true of every change that refuses it with that code: its name finds none, a
/// column it selects is not one of the relation's its name finds, or it holds no data, in
/// `check`'s words; none for a relation a lock holds, or another refusal.
fn lost(table: &Table, code: Option<&SqlState>) -> Option<&'static str> {
    if lock(table).is_some() {
        return None;
    }
    match code? {
        code if *code == SqlState::UNDEFINED_TABLE => Some(GONE),
        code if *code == SqlState::UNDEFINED_COLUMN => Some(COLUMN_GONE),
        code if *code == SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE => Some(UNPOPULATED),
        _ => None,
    }
}

/// Refuses `table` where its name, by which the read's `COPY` found it, finds another relation
/// now than the source found, or none, as `stream_changed`, never a table reported empty.
///
/// So is a materialized view made again since the read's check, whose rows the read's snapshot
/// does not hold, or which holds none. A failure to ask is named by `subject`. The name is bound,
/// as SQL names the table, and the server looks it up as it stands.
async fn resolved(tx: &Transaction<'_>, table: &Table, subject: &str) -> Result<()> {
    let row = tx
        .query_one(RESOLVED, &[&in_sql(&table.schema, &table.name)])
        .await
        .map_err(failed_on(subject, "finding the table by its name"))?;
    let named = named(&table.schema, &table.name);
    match row.get::<_, Option<u32>>(0) {
        Some(oid) if oid == table.oid => Ok(()),
        Some(_) => Err(changed(&named, MADE_AGAIN)),
        None => Err(changed(&named, GONE)),
    }
}

/// Sets, in `tx`, the bounds a read of `part` of `table` from `from` holds its rows to, `bounds`,
/// for its `COPY` to read.
///
/// It refuses first, as `Data` coded `cursor_invalid`, a `from` that is a key its columns' types
/// do not read, or one outside `part`'s range. A failure is named by `subject`.
async fn bounded(
    tx: &Transaction<'_>,
    table: &Table,
    part: &Part,
    from: &Position,
    bounds: &str,
    subject: &str,
) -> Result<()> {
    if let Position::Key(key) = from {
        let mut texts: Vec<&String> = key.iter().collect();
        if let Part::Range(range) = part {
            texts.extend(range.low.iter().chain(&range.high));
        }
        // Each an array of its text alone, as the statement's parameters are typed.
        let arrays: Vec<String> = texts.iter().map(|text| array(&[text.as_str()])).collect();
        let texts: Vec<Text<'_>> = arrays.iter().map(|array| Text(array)).collect();
        let parameters: Vec<&(dyn ToSql + Sync)> = texts
            .iter()
            .map(|text| text as &(dyn ToSql + Sync))
            .collect();
        let checked = tx
            .query_one(&within(table, part), &parameters)
            .await
            .map_err(|error| {
                let failed = failed_on(subject, "checking where the read resumes")(error);
                refusing_values(failed, || unread(table))
            })?;
        if !checked.get::<_, bool>(0) {
            return Err(outside(table));
        }
    }
    tx.execute(SET_BOUNDS, &[&bounds])
        .await
        .map_err(failed_on(subject, "setting the read's bounds"))?;
    Ok(())
}

/// `error`, the failure of a statement that read texts a read was given by their columns' types; or
/// `refusal`, where it is the server's refusal of one of them, `value_refused`: a data exception,
/// or a constraint, as a domain's, the value broke.
pub(super) fn refusing_values(
    error: ConnectorError,
    refusal: impl FnOnce() -> ConnectorError,
) -> ConnectorError {
    if error.code() == Some(VALUE_REFUSED) {
        refusal()
    } else {
        error
    }
}

/// How a read pushes the batches it decodes, checkpoints where it stands after them, and names
/// its errors.
struct Pushing<'a> {
    /// The columns a batch is pushed with: all but the hidden ones, first.
    visible: Vec<usize>,
    /// The column of the oid of the relation each row comes from, and the oid of the relation the
    /// source found, which each must be: a materialized view's.
    relation: Option<(usize, i64)>,
    /// The columns of a batch that hold its key's text, where a read checkpoints at the key of
    /// the last row of each batch but the last: a read of a table by its key.
    key: Option<Vec<usize>>,
    /// Where the read stands after the batches it pushed, which it checkpoints at as it pushes
    /// the next: none before the first, or where it never checkpoints.
    reached: Option<Position>,
    /// The table, as a message names it.
    named: String,
    /// What the read's errors are named by: its table.
    subject: &'a str,
}

impl Pushing<'_> {
    /// Decodes `chunks`, the messages of the read's `COPY`, through `decoder`, pushing each batch
    /// to `out` as it fills, until the data ends: whether it pushed any.
    ///
    /// The last batch is left in `decoder`.
    async fn copied(
        &mut self,
        out: &mut Emitter<Position>,
        chunks: impl Stream<Item = Result<Bytes, tokio_postgres::Error>>,
        decoder: &mut Decoder,
    ) -> Result<bool> {
        let mut chunks = pin!(chunks);
        let mut pushed = false;
        loop {
            let chunk = tokio::select! {
                biased;
                () = out.stopped() => return Err(ConnectorError::stopped()),
                chunk = chunks.next() => chunk,
            };
            let Some(chunk) = chunk else {
                return Ok(pushed);
            };
            let chunk = chunk.map_err(failed_on(self.subject, "reading the rows"))?;
            let mut answered = self.decoded(decoder.push(chunk))?;
            while let Some(batch) = answered {
                self.push(out, batch).await?;
                pushed = true;
                answered = self.decoded(decoder.push(Bytes::new()))?;
            }
        }
    }

    /// What a push of a chunk to the decoder came to, its error named.
    fn decoded(&self, answered: Result<Option<RecordBatch>>) -> Result<Option<RecordBatch>> {
        answered.map_err(|error| error.context(self.subject))
    }

    /// Pushes `batch` to `out` with only its visible columns, its error named, after a checkpoint
    /// at where the read stood after the batch before it, where it checkpoints; refused, as
    /// `check` refuses a table that changed, where a row comes from another relation than the
    /// source found.
    async fn push(&mut self, out: &mut Emitter<Position>, batch: RecordBatch) -> Result<()> {
        if let Some((index, oid)) = self.relation {
            let values = batch
                .column(index)
                .as_primitive_opt::<Int64Type>()
                .ok_or_else(|| {
                    ConnectorError::internal("the relation's oid was not read as a bigint")
                        .context(self.subject)
                })?;
            if values.values().iter().any(|value| *value != oid) {
                return Err(changed(&self.named, MADE_AGAIN));
            }
        }
        let reached = match &self.key {
            Some(key) => Some(last_key(&batch, key).map_err(|error| error.context(self.subject))?),
            None => None,
        };
        if let Some(position) = self.reached.take()
            && fits(&position, out.limits().cursor_bytes)
        {
            out.checkpoint(&position)
                .await
                .map_err(|error| error.context(self.subject))?;
        }
        let pushed = match shown(batch, &self.visible) {
            Ok(batch) => out.batch(batch).await,
            Err(error) => Err(error),
        };
        pushed.map_err(|error| error.context(self.subject))?;
        self.reached = reached;
        Ok(())
    }
}

/// The key of the last row of `batch`, whose columns `key` hold its texts.
fn last_key(batch: &RecordBatch, key: &[usize]) -> Result<Position> {
    let row = batch
        .num_rows()
        .checked_sub(1)
        .ok_or_else(|| ConnectorError::internal("a batch of no row has no key to checkpoint at"))?;
    let mut texts = Vec::with_capacity(key.len());
    for &index in key {
        let text = batch
            .column(index)
            .as_string_opt::<i32>()
            .filter(|column| column.is_valid(row))
            .ok_or_else(|| ConnectorError::internal("a key's text was not read as text"))?;
        texts.push(text.value(row).to_owned());
    }
    Ok(Position::Key(texts))
}

/// Whether a checkpoint at `position` fits a cursor of whoever takes it, of at most `limit`
/// bytes, as the SDK encodes it: one that does not is passed over, never cut, and the read's next
/// checkpoint, or its end, stands for it.
fn fits(position: &Position, limit: u64) -> bool {
    serde_json::to_vec(position)
        .is_ok_and(|cursor| u64::try_from(cursor.len()).is_ok_and(|bytes| bytes <= limit))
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

/// A transaction of `client` that reads one snapshot and writes nothing, its refusal named by
/// `subject`.
pub(super) async fn begin<'a>(client: &'a mut Client, subject: &str) -> Result<Transaction<'a>> {
    client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .map_err(failed_on(subject, "starting the read"))
}

/// Locks `table` in `tx`, as [`lock`] says, before anything takes the transaction's snapshot.
///
/// The lock goes by the table's name, and a lock the server refuses is told as `check` tells why:
/// the table is gone or renamed, or the role may no longer read it. Where the catalog says
/// nothing of the sort, the server's refusal is the error, as a lock not had in time, named by
/// `subject`; so is a refusal that ended the session, as a transaction's timeout does, which
/// leaves no catalog to read.
pub(super) async fn locked(tx: &Transaction<'_>, table: &Table, subject: &str) -> Result<()> {
    let Some(lock) = lock(table) else {
        return Ok(());
    };
    let locking = format!("SAVEPOINT nurt_lock; {lock}; RELEASE SAVEPOINT nurt_lock");
    let Err(error) = tx.batch_execute(&locking).await else {
        return Ok(());
    };
    let answered = error.code().is_some();
    let refused = failed_on(subject, "locking the table")(error);
    if !answered {
        return Err(refused);
    }
    let rolled_back = tx
        .batch_execute("ROLLBACK TO SAVEPOINT nurt_lock; RELEASE SAVEPOINT nurt_lock")
        .await;
    if rolled_back.is_err() {
        return Err(refused);
    }
    checked(tx, table, subject).await?;
    Err(refused)
}

/// Refuses `table` in `tx` where `check` would, in `check`'s words, which name it; a failure to
/// read the catalog named by `subject`.
pub(super) async fn checked(tx: &Transaction<'_>, table: &Table, subject: &str) -> Result<()> {
    let standing = standing(tx, &[table])
        .await
        .map_err(|error| error.context(subject))?;
    match standing {
        Some(refusal) => Err(refusal),
        None => Ok(()),
    }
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
