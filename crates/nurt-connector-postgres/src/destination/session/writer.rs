//! A Postgres session's table writer, which stages a table's batches by binary `COPY`, each flush
//! one transaction on a connection of the destination's pool.

#[cfg(test)]
mod tests;

use std::pin::{Pin, pin};
use std::sync::Arc;

use arrow_array::RecordBatch;
use bytes::{BufMut as _, Bytes, BytesMut};
use futures_util::{Sink, SinkExt as _};
use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{
    self, BulkStage, Column, Owned, SqlDialect as _, SqlPlanner, SqlValue, Statement,
};
use nurt_connector::{COLUMN_MISSING, Epoch, PipelineId, SegmentId};
use tokio_postgres::error::{Severity, SqlState};

use super::super::database::{Flight, Tx, columns, copy_in, listed, run_all};
use super::super::dialect::Postgres;
use super::names::TABLES;
use super::owners::{changed, derived, distinct};
use super::publications::{Change, Changed, identified};
use super::{Written, begin};
use crate::connect::{Pool, commit, failed};
use crate::types::{self, COPY_HEADER, COPY_TRAILER, Native, TYPE_UNSTORABLE, encode, storable};

/// The most bytes one message of `COPY` data carries; a flush holds at most one, and one slice of
/// rows, beyond its batches.
const CHUNK: usize = 1 << 20;

/// The fields every staged row starts with: pipeline, epoch, segment and generation.
const LEADING_FIELDS: u16 = 4;

/// The code of a table no pipeline owns, as the engine's planner refuses one.
const TABLE_UNOWNED: &str = "table_unowned";

/// Readies `table`, which its pipeline created in `schema`, for a table writer of `pipeline`'s
/// session: readies a change stream's tables, checks that it holds its merge key, creates the
/// generation table it fills where that is missing, and refuses it where it merges into a table a
/// publication needs a replica identity of; returns its witness, which [`index`] takes.
///
/// Each statement creates or adds only what is missing, so on a table readied before it changes
/// nothing and waits for no flush. It may change the schema, so the caller holds the schema's
/// lock. Notes in `changes` the registration a generation's readying updates.
pub(super) async fn ready<'t>(
    tx: &'t Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (schema, pipeline, epoch): (&str, &PipelineId, Epoch),
    table: &TableRef,
    changes: &mut Changed,
) -> Result<Owned<'t>> {
    let table_owner = changed(tx, planner, pipeline, epoch, &table.name).await?;
    derived(tx, planner, table).await?;
    let dialect = planner.dialect();
    let target = columns(tx, dialect, &planner.target(table)).await?;
    let staging = columns(tx, dialect, &planner.staging_table(&table.name)).await?;
    let tombstones = columns(tx, dialect, &planner.tombstone_table(&table.name)).await?;
    run_all(
        tx,
        &planner.change_tables(&table_owner, table, [&target, &staging, &tombstones])?,
    )
    .await?;
    let base = columns(tx, dialect, &table.name).await?;
    if !base.is_empty() {
        planner.merges(table, &base)?;
    }
    if table.generation.is_some() && target.is_empty() {
        distinct(tx, planner, table).await?;
        // The generation's registration replaces the table's, which a conflict updates.
        changes.note(TABLES, Change::Update);
        run_all(
            tx,
            &planner.generation(&table_owner, table, [&target, &base])?,
        )
        .await?;
    }
    identified(tx, planner, schema, table).await?;
    Ok(table_owner)
}

/// Indexes what a commit finds the rows of `table`, which `table_owner` names, in, which a commit
/// never does itself: the staging by who staged its rows while the table appends, and by key
/// where it merges.
///
/// Its statements lock the staging table against every flush of it in flight, even where an
/// index exists, so a session runs them once a table.
pub(super) async fn index(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    table_owner: &Owned<'_>,
    table: &TableRef,
) -> Result<()> {
    let mut indexes = vec![planner.staged_index(table_owner, table)?];
    indexes.extend(planner.key_indexes(table_owner, table)?);
    indexes.extend(planner.root_index(table_owner, table)?);
    run_all(tx, &indexes).await
}

/// Stages a table's batches: buffers them, and copies them to its staging table on flush.
///
/// A flush keeps its batches until its transaction commits, so a flush that failed stages them
/// again when it is retried. Where no answer to the commit came, whether they were staged is
/// unknown, and every later flush fails.
#[derive(Debug)]
pub struct PostgresWriter {
    pool: Pool,
    planner: Arc<SqlPlanner<Postgres>>,
    pipeline: PipelineId,
    epoch: Epoch,
    table: TableRef,
    buffered: Vec<(SegmentId, RecordBatch)>,
    written: Written,
    /// Whether a commit went unanswered.
    unanswered: bool,
}

impl PostgresWriter {
    /// A table writer of `table` for `pipeline`'s session at `epoch`, which notes in `written`
    /// what it stages on connections of `pool`.
    pub(super) fn new(
        pool: Pool,
        planner: Arc<SqlPlanner<Postgres>>,
        pipeline: PipelineId,
        epoch: Epoch,
        table: TableRef,
        written: Written,
    ) -> Self {
        Self {
            pool,
            planner,
            pipeline,
            epoch,
            table,
            buffered: Vec::new(),
            written,
            unanswered: false,
        }
    }
}

impl TableWriter for PostgresWriter {
    async fn write(&mut self, segment: SegmentId, batch: RecordBatch) -> Result<()> {
        self.buffered.push((segment, batch));
        Ok(())
    }

    async fn flush(&mut self) -> Result<WriteStats> {
        if self.unanswered {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Transient,
                format!(
                    "table {}: an earlier flush had no answer to its commit, so whether it \
                     staged its rows is unknown",
                    self.table.name
                ),
            ));
        }
        if self.buffered.is_empty() {
            return Ok(WriteStats::default());
        }
        // A connection that fails is dropped, not released, which ends it.
        let mut client = self.pool.get().await?;
        let ticket = client.ticket();
        let (connection, kept) = client.split();
        let tx = begin(connection, kept).await?;
        let stats = stage(&tx, self).await?;
        self.unanswered = true;
        let committed = match commit(tx.into_transaction(), ticket).await {
            Ok(committed) => committed,
            Err(error) => {
                // A commit the server answered with an error rolled back.
                self.unanswered = unanswered(&error);
                return Err(failed("committing staged rows")(error));
            }
        };
        // What the commit staged leaves the buffer before anything else awaits, so a flush
        // cancelled from here on stages none of it again.
        self.unanswered = false;
        for (segment, batch) in self.buffered.drain(..) {
            let fields = batch.schema_ref().fields().iter();
            let names = fields.map(|field| field.name().clone());
            self.written.note(&self.table, segment, names);
        }
        client.release(committed);
        Ok(stats)
    }
}

/// One buffered batch, as its staging table takes it.
struct Prepared {
    segment: SegmentId,
    /// The batch as [`sqlgen::staged_batch`] returns it.
    batch: RecordBatch,
    bulk: BulkStage,
    /// The type each column is staged as.
    staged: Vec<Native>,
    /// The staging columns' values, as the fields every row starts with.
    leading: Bytes,
}

/// Takes the lock a `COPY` into `table`'s staging table takes, then reads its owner record and
/// the columns of the table and of its staging table, at once: the table may have been dropped,
/// and claimed by another pipeline, since the table writer opened, and neither commits once the
/// lock is held.
///
/// A staging table that is gone is refused as a table no pipeline owns.
async fn locked<'t>(
    tx: &'t Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    table: &TableRef,
) -> Result<Locked<'t>> {
    let name = Arc::clone(&table.name);
    let gone = move |_| {
        ConnectorError::config(format!(
            "table {name}: its staging table is gone, as where the table was dropped since the \
             table writer opened"
        ))
        .with_code(TABLE_UNOWNED)
    };
    let dialect = planner.dialect();
    let (target, staging) = (planner.target(table), planner.staging_table(&table.name));
    let check = planner.check(&table.name)?;
    let mut reading = Flight::default();
    reading.answered_kept(
        copy_lock(*dialect, &staging),
        SqlState::UNDEFINED_TABLE,
        gone,
    );
    let owner = reading.query(check.owner().clone());
    let resolved = reading.query(check.resolved().clone());
    let columns = reading.query(dialect.columns_of([&target, &staging]));
    let mut read = reading.send(tx).await?;
    let (owner, resolved) = (read.rows(owner), read.rows(resolved));
    let staging_owner = check.answered(tx, &owner, &resolved)?.owned(pipeline)?;
    let [target_columns, staging_columns] = listed([&target, &staging], &read.rows(columns))?;
    Ok(Locked {
        owned: staging_owner,
        target: target_columns,
        staging: staging_columns,
    })
}

/// What a flush read once it took its staging table's lock.
struct Locked<'t> {
    /// The witness that the pipeline owns the table.
    owned: Owned<'t>,
    /// The table's columns.
    target: Vec<Column>,
    /// The columns of its staging table.
    staging: Vec<Column>,
}

/// Stages `writer`'s batches in `tx`: refuses them all, before anything is sent, where one is
/// refused, then copies each run of batches of the same columns in one `COPY`, and records each
/// batch's segment as the last `COPY` ends.
async fn stage(tx: &Tx<'_>, writer: &PostgresWriter) -> Result<WriteStats> {
    let PostgresWriter {
        planner,
        pipeline,
        epoch,
        table,
        ..
    } = writer;
    let dialect = planner.dialect();
    let read = locked(tx, planner, pipeline, table).await?;
    let mut prepared = Vec::with_capacity(writer.buffered.len());
    for (segment, batch) in &writer.buffered {
        let batch = sqlgen::staged_batch(batch, table, &read.target)?;
        let schema = batch.schema();
        let fields = schema.fields().iter();
        let names: Vec<&str> = fields.map(|field| field.name().as_str()).collect();
        let bulk = planner.stage_bulk(&read.owned, table, *epoch, *segment, &names)?;
        let [stored, staged] = natives(table, [&read.target, &read.staging], &names)?;
        storable(&batch, &stored).map_err(|refusal| in_table(table, &refusal))?;
        let leading = leading(&bulk.leading)?;
        prepared.push(Prepared {
            segment: *segment,
            batch,
            bulk,
            staged,
            leading,
        });
    }
    let copying = failed("staging rows by COPY");
    let mut sizes = Vec::with_capacity(prepared.len());
    let mut stats = WriteStats::default();
    let mut runs = prepared
        .chunk_by(|one, next| one.bulk.columns == next.bulk.columns)
        .peekable();
    while let Some(run) = runs.next() {
        let sink = copy_in(tx, &copy_statement(*dialect, &run[0].bulk)).await?;
        let mut sink = pin!(sink);
        sizes.extend(send(sink.as_mut(), run, &copying).await?);
        if runs.peek().is_some() {
            sink.finish().await.map_err(&copying)?;
            continue;
        }
        // The last `COPY` ends, and every batch's segment is recorded, at once.
        let mut recording = Flight::default();
        for (staged, &bytes) in prepared.iter().zip(&sizes) {
            let rows = count(staged.batch.num_rows());
            let segment = staged.segment;
            let record =
                planner.record_segment(&read.owned, table, *epoch, segment, [rows, bytes])?;
            recording.run_kept(record);
            stats.rows += rows;
            stats.bytes += bytes;
        }
        let ending = async { sink.as_mut().finish().await.map_err(&copying) };
        recording.send_after(tx, ending).await?;
    }
    Ok(stats)
}

/// The types the columns `names` are stored as, in the table, and staged as, in its staging
/// table, which `target` and `staging` list: a change stream's flags, which only its staging
/// table holds, are stored as they are staged.
///
/// A column the table lacks is a `Data` error coded `column_missing`, and one declared as a type
/// the destination does not write is coded `type_unstorable`.
fn natives(
    table: &TableRef,
    [target, staging]: [&[Column]; 2],
    names: &[&str],
) -> Result<[Vec<Native>; 2]> {
    let changes = table.merge.as_ref().and_then(|key| key.changes.as_ref());
    let flag = |name: &str| {
        changes.is_some_and(|changes| {
            *changes.op == *name || changes.unchanged.as_deref() == Some(name)
        })
    };
    let missing = |name: &str| {
        ConnectorError::data(format!(
            "table {}: a batch holds column {name}, which the table lacks",
            table.name
        ))
        .with_code(COLUMN_MISSING)
    };
    let (mut stored, mut staged) = (Vec::new(), Vec::new());
    for &name in names {
        let in_target = target.iter().find(|column| column.name == name);
        if in_target.is_none() && !flag(name) {
            return Err(missing(name));
        }
        let Some(in_staging) = staging.iter().find(|column| column.name == name) else {
            return Err(ConnectorError::data(format!(
                "table {}: its staging table lacks column {name}",
                table.name
            ))
            .with_code(COLUMN_MISSING));
        };
        let staged_as = native(table, in_staging)?;
        staged.push(staged_as);
        stored.push(in_target.map_or(Ok(staged_as), |column| native(table, column))?);
    }
    Ok([stored, staged])
}

/// `refusal`, of a batch of `table`, naming the table, of the kind and with the code it had.
fn in_table(table: &TableRef, refusal: &ConnectorError) -> ConnectorError {
    let named = ConnectorError::new(refusal.kind(), format!("table {}: {refusal}", table.name));
    match refusal.code() {
        Some(code) => named.with_code(code),
        None => named,
    }
}

/// The type `column` of `table` is declared as, where the destination writes it.
fn native(table: &TableRef, column: &Column) -> Result<Native> {
    types::declared(&column.declared).ok_or_else(|| {
        ConnectorError::data(format!(
            "table {}: column {} is declared {}, which the destination does not write",
            table.name, column.name, column.declared
        ))
        .with_code(TYPE_UNSTORABLE)
    })
}

/// `leading`, the staging columns' values, as the binary `COPY` fields of the staging table's
/// columns: text for the pipeline, then 64-bit integers, a null for no generation.
fn leading(leading: &[SqlValue; 4]) -> Result<Bytes> {
    let mut fields = BytesMut::new();
    for value in leading {
        match value {
            SqlValue::Null => fields.put_i32(-1),
            SqlValue::Integer(integer) => {
                fields.put_i32(8);
                fields.put_i64(*integer);
            }
            SqlValue::Text(text) => {
                let length = i32::try_from(text.len()).map_err(|_| {
                    ConnectorError::internal("a staging column's text is longer than a field")
                })?;
                fields.put_i32(length);
                fields.put_slice(text.as_bytes());
            }
            SqlValue::Blob(_) => {
                return Err(ConnectorError::internal(
                    "a staging column's value is bytes, which no staging column holds",
                ));
            }
        }
    }
    Ok(fields.freeze())
}

/// The statement taking the lock a `COPY` into `table` takes, which a flush takes first, before it
/// reads the table's owner record and columns, so a schema change or a drop in flight commits
/// first.
fn copy_lock(dialect: Postgres, table: &str) -> Statement {
    Statement {
        sql: format!("LOCK TABLE {} IN ROW EXCLUSIVE MODE", dialect.quote(table)),
        params: Vec::new(),
    }
}

/// The `COPY` that reads the binary rows of `bulk`'s columns into its staging table.
fn copy_statement(dialect: Postgres, bulk: &BulkStage) -> String {
    let columns: Vec<String> = bulk
        .columns
        .iter()
        .map(|name| dialect.quote(name))
        .collect();
    format!(
        "COPY {} ({}) FROM STDIN (FORMAT binary)",
        dialect.quote(&bulk.table),
        columns.join(", ")
    )
}

/// Sends `run`'s rows into `sink` as binary `COPY` data, header and trailer included, in messages
/// of [`CHUNK`] bytes but for the last; returns the bytes of each batch's rows.
///
/// Each batch is encoded a slice of rows at a time, each slice sized from the rows before it to
/// what the chunk being built has room for. A slice of rows longer than those before it can pass
/// that room, so the most held at once is a chunk and one slice.
async fn send<S: Sink<Bytes>>(
    mut sink: Pin<&mut S>,
    run: &[Prepared],
    lost: impl Fn(S::Error) -> ConnectorError,
) -> Result<Vec<u64>> {
    let mut data = BytesMut::with_capacity(CHUNK);
    data.put_slice(COPY_HEADER);
    let mut sizes = Vec::with_capacity(run.len());
    for prepared in run {
        let (batch, mut size) = (&prepared.batch, 0);
        let (mut row, mut slice) = (0, 1);
        loop {
            let rows = slice.min(batch.num_rows() - row);
            if rows == 0 {
                break;
            }
            let before = data.len();
            encode(
                &batch.slice(row, rows),
                &prepared.staged,
                &prepared.leading,
                LEADING_FIELDS,
                &mut data,
            )?;
            let encoded = data.len() - before;
            size += encoded;
            row += rows;
            while data.len() >= CHUNK {
                let chunk = data.split_to(CHUNK).freeze();
                sink.as_mut().send(chunk).await.map_err(&lost)?;
            }
            slice = rows_within(CHUNK - data.len(), rows, encoded);
        }
        sizes.push(count(size));
    }
    data.put_slice(COPY_TRAILER);
    while !data.is_empty() {
        let chunk = data.split_to(data.len().min(CHUNK)).freeze();
        sink.as_mut().send(chunk).await.map_err(&lost)?;
    }
    Ok(sizes)
}

/// Whether `error`, which ended a commit, leaves its outcome unknown: the server answered none,
/// or ended the session in answering, as it does where it is shut down, after the commit may
/// have taken effect.
fn unanswered(error: &tokio_postgres::Error) -> bool {
    error
        .as_db_error()
        .is_none_or(|answer| answer.parsed_severity() != Some(Severity::Error))
}

/// How many rows the next slice encodes to fill about `room` bytes, where `rows` rows encoded to
/// `encoded` bytes: at least one.
fn rows_within(room: usize, rows: usize, encoded: usize) -> usize {
    (room.saturating_mul(rows) / encoded.max(1)).max(1)
}

/// `value` as a count.
fn count(value: usize) -> u64 {
    u64::try_from(value).expect("a count of rows or bytes fits 64 bits")
}
