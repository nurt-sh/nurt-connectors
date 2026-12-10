//! One read of a partition: a transaction of one snapshot that locks the table, refuses it where
//! it no longer stands as the source found it, and runs the partition's `COPY`, decoding its rows
//! into batches it pushes as they fill.
//!
//! A read waits on its stop wherever it waits on the server, and a stopped read drops its
//! connection, which ends it.
//!
//! A table read by its key is read in its key's order, and checkpointed, at the key of the last
//! row of each batch, as the next batch is pushed: the last batch goes with no checkpoint after
//! it, so the engine records the partition done. A table read by its cursor column is read in
//! that column's order, and checkpointed only after the last row of a value, as [`Boundaries`]
//! says, so every read of it that reads a row ends at a checkpoint, and the engine reads it again
//! from there.

mod changed;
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
use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{ConnectorError, Emitter, LimitExceeded, Limits, Result, text};
use serde::Serialize;
use tokio_postgres::types::ToSql;
use tokio_postgres::{CopyOutStream, Transaction};

use super::PostgresSource;
use super::boundary::{Boundaries, Taken};
use super::catalog::{self, Table};
use super::cursor::{self, Position};
use super::part::Part;
use super::query::{self, Query, SET_BOUNDS, Text};
use super::snapshot;
use crate::connect::{commit, failed_on};
use crate::types::{BatchLimits, Decoder};
use changed::{Changed, MADE_AGAIN, changed, confirmed, lost, resolved};

/// What a frame keeps beside the values of one row, as the decoder counts them, at most: its
/// schema, its buffers' padding and bitmaps, and the spare capacity of the batch it came from;
/// [`COLUMN_BESIDE`] more for each column.
///
/// A margin of the connector's own, taken wide, until the SDK says what a frame keeps beside a
/// row's values, whose figure then stands in for both: the engine's gap D37, a batch's aim by the
/// SDK's own measure.
const FRAME_BESIDE: u64 = 64 << 10;

/// What a frame keeps beside the values of one row for each of its columns, at most, beside
/// [`FRAME_BESIDE`]: a column's buffers, its node and its field in the schema, which the SDK's
/// own counts put at about 330 bytes, and about 600 where the field names an extension type.
///
/// It stands until the SDK says its figure, D37, as [`FRAME_BESIDE`] does.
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
/// source's `batch_rows` rows and about half a frame's bytes: a read that pushes rows and no
/// checkpoint after them finishes its partition, and one that pushes none records nothing.
///
/// A table read by its key is checkpointed after each batch but the last, at the key of its last
/// row, where that key's cursor fits the limit of whoever takes it. A table read by its cursor
/// column is checkpointed after the last row of a value, at that value, and so after its last
/// row, which ends its read: a value whose cursor passes the limit of whoever takes it has its
/// checkpoint passed over where the read goes on, as a key's is, and only the value the read ends
/// at is refused, as `limit_exceeded`, before the rows it would checkpoint after are pushed.
/// A table read otherwise is never checkpointed.
///
/// A cursor no read of `part` sends, and an exclusion of a column of the key, are refused before
/// anything else, and a key its columns' types do not read, or outside its range, a cursor value
/// its column's type does not read, or a cursor column that holds a null, before any row. A
/// table that no longer stands as the
/// source found it, or that the role may no longer read whole, is refused before any row, as
/// `check` refuses it. Every error names the table once, its kind, code and limit kept, a batch
/// the SDK refuses among them: the refusals of the cursor and of `check` in their own words, and
/// every other where it arises.
pub(crate) async fn read(
    source: &PostgresSource,
    table: &Table,
    part: &Part,
    from: &Position,
    out: &mut Emitter<Position>,
) -> Result<()> {
    from.starts(table, part)?;
    query::key_kept(table, out.excluded())?;
    let subject = format!("table {}", catalog::named(&table.schema, &table.name));
    let mut pooled = stoppable(out, source.readers.get())
        .await
        .map_err(|error| error.context(&subject))?;
    let ticket = pooled.ticket();
    let snapshot::Taken { tx, base, nullable } =
        stoppable(out, snapshot::taken(&mut pooled, table, &subject)).await?;
    let query = query::query(table, part, from, out.excluded(), base);
    let mut pushing = Pushing::new(table, &query, &subject);
    let limits = batch_limits(source.batch_rows, &out.limits(), pushing.visible.len());
    stoppable(out, async {
        tx.batch_execute(UNTIMED)
            .await
            .map_err(failed_on(&subject, "lifting the session's timeouts"))
    })
    .await?;
    if nullable && let Some(nulls) = query::nulls(table) {
        stoppable(out, nulled(&tx, table, &nulls, &subject)).await?;
    }
    let started = started(&tx, (table, part, from), &query, &subject);
    let chunks = match stoppable(out, started).await? {
        Ok(chunks) => chunks,
        Err(unnamed) => {
            // The refused statement aborted the transaction, whose snapshot is older than the
            // catalog the server named by: the orderings are read again in a fresh one. Each
            // waits on the read's stop, as the read's other waits on the server do.
            stoppable(out, async {
                drop(tx.rollback().await);
                Ok(())
            })
            .await?;
            let confirming = async { Ok(confirmed(&mut pooled, table, unnamed).await) };
            return Err(stoppable(out, confirming).await?);
        }
    };
    let mut decoder = Decoder::new(query.columns, limits, query.key).hiding(query.hidden);
    let read_any = pushing.copied(out, chunks, &mut decoder).await?;
    let last = decoder.finish().map_err(|error| error.context(&subject))?;
    if nothing(read_any, last.as_ref()) {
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
        pushing.taken(out, last).await?;
    }
    pushing.ended(out).await
}

/// Whether a read read no row: it decoded no batch before its last, as `read_any` says, and holds
/// none, `last`.
fn nothing(read_any: bool, last: Option<&RecordBatch>) -> bool {
    !read_any && last.is_none()
}

/// Sets, in `tx`, the bounds `query`, a read of `part` of `table` from `from`, holds its rows to,
/// as [`bounded`] does, and starts its `COPY`, as [`copying`] does: the stream of its messages, or
/// the server's refusal of a statement that names an operator of an ordering as naming one it
/// finds not, for [`confirmed`] to judge.
async fn started(
    tx: &Transaction<'_>,
    read: (&Table, &Part, &Position),
    query: &Query,
    subject: &str,
) -> Result<std::result::Result<CopyOutStream, ConnectorError>> {
    if let Some(bounds) = &query.bounds
        && let Err(unnamed) = bounded(tx, read, bounds, query.check.as_deref(), subject).await?
    {
        return Ok(Err(unnamed));
    }
    copying(tx, read.0, query, subject).await
}

/// Starts the `COPY` of `query`, a read of `table`, in `tx`: the stream of its messages.
///
/// Where the query has bounds, whose comparisons name the operators of its columns' orderings, and
/// the server refuses it as naming one it finds not, it answers the server's refusal, for
/// [`confirmed`] to judge. A failure is named by `subject`, but where [`changed`] finds the table
/// lost.
async fn copying(
    tx: &Transaction<'_>,
    table: &Table,
    query: &Query,
    subject: &str,
) -> Result<std::result::Result<CopyOutStream, ConnectorError>> {
    let error = match tx.copy_out(query.sql.as_str()).await {
        Ok(chunks) => return Ok(Ok(chunks)),
        Err(error) => error,
    };
    let named = catalog::named(&table.schema, &table.name);
    match changed(table, error.code(), query.bounds.is_some()) {
        Some(Changed::Lost(why)) => Err(catalog::changed(&named, why)),
        Some(Changed::Unnamed) => Ok(Err(failed_on(subject, "reading the rows")(error))),
        None => Err(failed_on(subject, "reading the rows")(error)),
    }
}

/// Refuses `table`, read by its cursor column, where `nulls`, the statement that asks it, finds a
/// null in the column anywhere in the table, in `tx`'s snapshot, as `Data` coded `cursor_null`.
///
/// A read past a value never reads a null, so a row of one would be passed over for good, whatever
/// value the read resumes past. A failure is named by `subject`, but where [`lost`] finds in it
/// that the relation is not what the read checked.
async fn nulled(tx: &Transaction<'_>, table: &Table, nulls: &str, subject: &str) -> Result<()> {
    let row = tx.query_one(nulls, &[]).await.map_err(|error| {
        if let Some(why) = lost(table, error.code()) {
            return catalog::changed(&catalog::named(&table.schema, &table.name), why);
        }
        failed_on(subject, "asking whether the cursor column holds a null")(error)
    })?;
    if row
        .try_get::<_, bool>(0)
        .map_err(failed_on(subject, "reading the answer"))?
    {
        return Err(cursor::null(table));
    }
    Ok(())
}

/// Sets, in `tx`, the bounds a read of `part` of `table` from `from` holds its rows to, `bounds`,
/// for its `COPY` to read, and runs `check`, the statement that reads them alone, where there is
/// one.
///
/// It refuses, as `Data` coded `cursor_invalid`, a `from` that is a key its columns' types do not
/// read, or one outside `part`'s range, before it sets the bounds; and a cursor value its
/// column's type does not read, as `check` finds it. A failure is named by `subject`, but where
/// [`changed`] finds in it that the table is not as the read checked it; where the check of a key
/// within a range, which names the operators of the range's ordering, is refused as naming one
/// the server finds not, its refusal is answered, for [`confirmed`] to judge.
async fn bounded(
    tx: &Transaction<'_>,
    (table, part, from): (&Table, &Part, &Position),
    bounds: &str,
    check: Option<&str>,
    subject: &str,
) -> Result<std::result::Result<(), ConnectorError>> {
    if let Position::Key(key) = from {
        let mut texts: Vec<&String> = key.iter().collect();
        if let Part::Range(range) = part {
            texts.extend(range.low.iter().chain(&range.high));
        }
        // Each an array of its text alone, as the statement's parameters are typed.
        let arrays: Vec<String> = texts
            .iter()
            .map(|text| query::array(&[text.as_str()]))
            .collect();
        let texts: Vec<Text<'_>> = arrays.iter().map(|array| Text(array)).collect();
        let parameters: Vec<&(dyn ToSql + Sync)> = texts
            .iter()
            .map(|text| text as &(dyn ToSql + Sync))
            .collect();
        let failed = |error| {
            let failed = failed_on(subject, "checking where the read resumes")(error);
            query::refusing_values(failed, || cursor::unread(table))
        };
        let checked = match tx.query_one(&query::within(table, part), &parameters).await {
            Ok(checked) => checked,
            Err(error) => {
                let named = matches!(part, Part::Range(_));
                return match changed(table, error.code(), named) {
                    Some(Changed::Lost(why)) => Err(catalog::changed(
                        &catalog::named(&table.schema, &table.name),
                        why,
                    )),
                    Some(Changed::Unnamed) => Ok(Err(failed(error))),
                    None => Err(failed(error)),
                };
            }
        };
        if !checked.get::<_, bool>(0) {
            return Err(cursor::outside(table));
        }
    }
    tx.execute(SET_BOUNDS, &[&bounds])
        .await
        .map_err(failed_on(subject, "setting the read's bounds"))?;
    if let Some(check) = check {
        tx.batch_execute(check).await.map_err(|error| {
            if let Some(why) = lost(table, error.code()) {
                return catalog::changed(&catalog::named(&table.schema, &table.name), why);
            }
            let failed = failed_on(subject, "checking where the read resumes")(error);
            query::refusing_values(failed, || cursor::unread(table))
        })?;
    }
    Ok(Ok(()))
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
    /// What a read by a cursor column pushes of each batch, and where it checkpoints after: none
    /// for any other read.
    boundaries: Option<Boundaries>,
    /// The cursor column, as a message names it: none for a table with none.
    cursor: Option<String>,
    /// The table, as a message names it.
    named: String,
    /// What the read's errors are named by: its table.
    subject: &'a str,
}

impl<'a> Pushing<'a> {
    /// How a read of `table` by `query` pushes its batches, its errors named by `subject`.
    fn new(table: &Table, query: &Query, subject: &'a str) -> Self {
        Self {
            visible: (query.hidden..query.columns.len()).collect(),
            relation: query.relation.map(|index| (index, i64::from(table.oid))),
            key: table.ranged().then(|| query.key.clone()),
            reached: None,
            boundaries: query.by_cursor.map(Boundaries::new),
            cursor: table
                .cursor
                .as_ref()
                .map(|cursor| text::quoted(&table.columns[cursor.column].0.name, QUOTED_BYTES)),
            named: catalog::named(&table.schema, &table.name),
            subject,
        }
    }

    /// Decodes `chunks`, the messages of the read's `COPY`, through `decoder`, pushing each batch
    /// to `out` as it fills, as [`taken`](Self::taken) pushes it, until the data ends: whether it
    /// decoded any.
    ///
    /// The last batch is left in `decoder`.
    async fn copied(
        &mut self,
        out: &mut Emitter<Position>,
        chunks: impl Stream<Item = Result<Bytes, tokio_postgres::Error>>,
        decoder: &mut Decoder,
    ) -> Result<bool> {
        let mut chunks = pin!(chunks);
        let mut read_any = false;
        loop {
            let chunk = tokio::select! {
                biased;
                () = out.stopped() => return Err(ConnectorError::stopped()),
                chunk = chunks.next() => chunk,
            };
            let Some(chunk) = chunk else {
                return Ok(read_any);
            };
            let chunk = chunk.map_err(failed_on(self.subject, "reading the rows"))?;
            let mut answered = self.decoded(decoder.push(chunk))?;
            while let Some(batch) = answered {
                self.taken(out, batch).await?;
                read_any = true;
                answered = self.decoded(decoder.push(Bytes::new()))?;
            }
        }
    }

    /// Pushes what of `batch` the read pushes, and checkpoints where it stands after: for a read
    /// by a cursor column, as its [`Boundaries`] say, a value too long for a cursor passed over;
    /// for any other read, `batch` whole, as [`push`](Self::push) pushes it.
    async fn taken(&mut self, out: &mut Emitter<Position>, batch: RecordBatch) -> Result<()> {
        let taken = match self.boundaries.as_mut() {
            Some(boundaries) => boundaries.take(batch),
            None => return self.push(out, batch).await,
        };
        let taken = taken.map_err(|error| error.context(self.subject))?;
        self.pushed(out, taken, false).await
    }

    /// Pushes `taken`'s batches, then checkpoints where it says the read stands after them.
    ///
    /// A value too long for a cursor has its checkpoint passed over, as a key's is, where the
    /// read goes on, since the checkpoint of a later run stands for the rows before it; at the
    /// read's end, `last`, which no checkpoint follows, it is refused before the rows go, as
    /// [`held_to`](Self::held_to) says.
    async fn pushed(
        &mut self,
        out: &mut Emitter<Position>,
        taken: Taken,
        last: bool,
    ) -> Result<()> {
        let Taken {
            pushed,
            mut reached,
        } = taken;
        let limit = out.limits().cursor_bytes;
        if let Some(position) = &reached {
            if last {
                self.held_to(position, limit)?;
            } else if !fits(position, limit) {
                reached = None;
            }
        }
        for batch in pushed {
            self.push(out, batch).await?;
        }
        if let Some(position) = reached {
            out.checkpoint(&position)
                .await
                .map_err(|error| error.context(self.subject))?;
        }
        Ok(())
    }

    /// Refuses `position`, the cursor value a read by a cursor column would end at, where its
    /// cursor passes `limit` bytes, as the SDK encodes it, as `Data` coded `limit_exceeded`,
    /// naming the table and the column and no value: a read by a cursor column must end at a
    /// checkpoint, or the engine records its partition done, and no read reads it again.
    fn held_to(&self, position: &Position, limit: u64) -> Result<()> {
        if fits(position, limit) {
            return Ok(());
        }
        let exceeded = LimitExceeded {
            name: "cursor bytes",
            limit,
            actual: encoded(position),
        };
        let column = self.cursor.as_deref().unwrap_or_default();
        Err(ConnectorError::exceeds(exceeded)
            .context(format_args!("the cursor column {column}"))
            .context(self.subject))
    }

    /// Pushes what a read by a cursor column holds as the read ends, the rows of its last run,
    /// and checkpoints at their value, as [`Boundaries::end`] says, a value too long for a cursor
    /// refused before they go; nothing for any other read.
    async fn ended(&mut self, out: &mut Emitter<Position>) -> Result<()> {
        let taken = match self.boundaries.as_mut() {
            Some(boundaries) => boundaries.end(),
            None => return Ok(()),
        };
        let taken = taken.map_err(|error| error.context(self.subject))?;
        self.pushed(out, taken, true).await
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
                return Err(catalog::changed(&self.named, MADE_AGAIN));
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
///
/// It measures the cursor as `Cursor::encode` does, which a test holds it to, until the SDK says
/// whether a cursor fits, as `Emitter::checkpoint` only refuses one that does not: the engine's
/// gap D42.
fn fits(position: &Position, limit: u64) -> bool {
    encoded(position) <= limit
}

/// The bytes of the cursor at `position`, as the SDK encodes it, as [`fits`] measures it: past
/// any limit where it does not encode.
fn encoded(position: &Position) -> u64 {
    serde_json::to_vec(position).map_or(u64::MAX, |cursor| {
        u64::try_from(cursor.len()).unwrap_or(u64::MAX)
    })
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
