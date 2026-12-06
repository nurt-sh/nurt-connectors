//! What a commit's transaction does: reading the fence row, then reading every table it publishes
//! at once, analyzing the staging of what merges, publishing, swapping generations in, and
//! dropping tables, each table checked against its owner record before anything of it is locked
//! or changed.

mod schema;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nurt_connector::sqlgen::{
    self, Column, SqlDialect as _, SqlPlanner, SqlValue, Staged, Standing,
};
use nurt_connector::{
    CommitMeta, ConnectorError, Epoch, Fence, GenerationId, PipelineId, Receipt, Result, SegmentSet,
};

use super::super::database::{Flight, Tx, integer, listed, query, run, run_kept, text};
use super::super::dialect::Postgres;
use super::names::{EPOCHS, SEGMENTS, STATE};
use super::owners::owned;
use super::publications::{Change, Changed};
use super::{Columns, pipeline_lock, schema_lock};
use schema::{drop_tables, finish};

/// `pipeline`'s fence row: its epoch and the receipt of its last commit that landed, read under
/// the transaction's row lock.
pub(super) async fn fence(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
) -> Result<Fence> {
    fence_of(pipeline, &query(tx, &planner.fence(pipeline)).await?)
}

/// `pipeline`'s fence row, as `rows`, what [`SqlPlanner::fence`] returned, hold it.
fn fence_of(pipeline: &PipelineId, rows: &[Vec<SqlValue>]) -> Result<Fence> {
    let Some(row) = rows.first() else {
        return Err(ConnectorError::internal(format!(
            "pipeline {pipeline} has no fence row"
        )));
    };
    let [epoch, landed @ ..] = &row[..] else {
        return Err(ConnectorError::internal("a fence row has no epoch"));
    };
    let epoch = Epoch(sqlgen::unsigned(integer(epoch)?));
    let landed = match landed {
        [
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Null,
        ] => None,
        [key, seq, at, rows, bytes] => Some(sqlgen::receipt(
            integer(key)?,
            integer(seq)?,
            integer(at)?,
            integer(rows)?,
            integer(bytes)?,
        )),
        _ => {
            return Err(ConnectorError::internal("a fence row has missing fields"));
        }
    };
    Ok(Fence { epoch, landed })
}

/// The statement that has a commit's transaction answered only once Postgres says it is durable,
/// as `synchronous_commit` `on` has it, where the server's own setting waits for less; one that
/// waits for more, until a standby applies the commit, is kept.
const DURABLE: &str = "SELECT pg_catalog.set_config('synchronous_commit', 'on', true) \
                       WHERE pg_catalog.current_setting('synchronous_commit') \
                       IN ('off', 'local', 'remote_write')";

/// Decides `meta` in `tx` by the fence row of `pipeline`'s session at `epoch` in `schema`, and
/// applies it where it did not land, with the columns `noted` holds: the receipt, and the tables
/// it changed where it applied.
///
/// Notes in `changes` what it deletes from or updates.
pub(super) async fn committed(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (schema, pipeline, epoch): (&str, &PipelineId, Epoch),
    (meta, noted): (&CommitMeta, &Columns),
    changes: &mut Changed,
) -> Result<(Receipt, Option<Vec<String>>)> {
    // A commit that drops or swaps tables changes the schema, so it takes the schema's lock too,
    // as every change of the schema does.
    let changes_schema = !meta.drop_tables.is_empty() || !meta.finish_generations.is_empty();
    // The commit made durable, its locks taken, and its fence row and what it staged read, at
    // once, in that order.
    let mut opening = Flight::default();
    opening.simple(DURABLE.to_owned(), "making a commit durable");
    opening.run_kept(pipeline_lock(schema, pipeline));
    if changes_schema {
        opening.run_kept(schema_lock(schema));
    }
    let fenced = opening.query(planner.fence(pipeline));
    // More segments than one statement names are refused as the commit publishes them.
    let staged = planner.staged(pipeline, epoch, &meta.segments);
    let staged_at = staged
        .as_ref()
        .ok()
        .map(|staged| opening.query(staged.clone()));
    let mut opened = opening.send(tx).await?;
    if let Some(landed) = fence_of(pipeline, &opened.rows(fenced))?.decide(meta)? {
        return Ok((landed, None));
    }
    if meta.key.epoch != epoch {
        return Err(ConnectorError::fenced(format!(
            "a session of epoch {epoch} cannot apply {}",
            meta.key
        )));
    }
    let staged = match staged_at {
        Some(place) => opened.rows(place),
        None => query(tx, &staged?).await?,
    };
    let Applied { receipt, changed } = apply(
        tx,
        planner,
        (pipeline, epoch),
        (meta, noted),
        &staged,
        changes,
    )
    .await?;
    Ok((receipt, Some(changed)))
}

/// What applying a commit did.
struct Applied {
    receipt: Receipt,
    /// The names of the tables it swapped or dropped.
    changed: Vec<String>,
}

/// Applies the commit `meta` in `tx`: publishes what this session staged in its segments, which
/// `staged`, the rows of [`SqlPlanner::staged`], lists, with the columns `noted` holds, removes
/// what it abandoned, swaps generations in, drops tables, writes its state and lands it.
///
/// Abandoned segments, swaps and drops each read what they change: where the commit has any, what
/// comes before them is sent first, and what ends the commit after them. Each part notes in
/// `changes` what it deletes from or updates as it is planned.
async fn apply(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    (meta, noted): (&CommitMeta, &Columns),
    staged: &[Vec<SqlValue>],
    changes: &mut Changed,
) -> Result<Applied> {
    let published = publish(
        tx,
        planner,
        (pipeline, epoch),
        (meta, noted),
        staged,
        changes,
    );
    let Published {
        rows,
        bytes,
        mut flight,
    } = published.await?;
    let mut gone = Vec::new();
    let changes_schema = !meta.drop_tables.is_empty() || !meta.finish_generations.is_empty();
    if !meta.abandoned.is_empty() || changes_schema {
        flight.send(tx).await?;
        abandon(tx, planner, (pipeline, epoch), &meta.abandoned, changes).await?;
        gone = finish(tx, planner, pipeline, meta, changes).await?;
        gone.extend(drop_tables(tx, planner, pipeline, meta, changes).await?);
        flight = Flight::default();
    }
    // A state record is the source's, so each is prepared for this commit, with the publish's.
    for state in planner.state_changes(pipeline, &meta.state_delta) {
        changes.note(STATE, Change::Delete);
        flight.run(state);
    }
    changes.note(EPOCHS, Change::Update);
    let committed_at = sqlgen::micros(SystemTime::now());
    let receipt = Receipt {
        key: meta.key,
        committed_at: UNIX_EPOCH + Duration::from_micros(committed_at),
        rows,
        bytes,
    };
    flight.run_kept(planner.land(pipeline, &receipt));
    flight.send(tx).await?;
    Ok(Applied {
        receipt,
        changed: gone,
    })
}

/// What a commit publishes: the rows and bytes of its segments, and the statements that publish
/// them, which the commit sends with those it ends with.
struct Published {
    rows: u64,
    bytes: u64,
    /// The analyses of the staging of what merges, the publish of each table, then the segments
    /// forgotten.
    flight: Flight,
}

/// The statements that publish what this session staged in `meta`'s segments, which `staged`, the
/// rows of [`SqlPlanner::staged`], lists, into each table its pipeline owns, the child tables that
/// follow a staged root included, its rows of each table with the columns `noted` holds for it.
///
/// Every table's owner record, name and columns are read at once, and checked, before any of
/// them is locked or changed: an `ANALYZE` or the preparation of a publish locks the table it
/// names. Notes in `changes` what the statements delete from or update.
async fn publish(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    (meta, noted): (&CommitMeta, &Columns),
    staged: &[Vec<SqlValue>],
    changes: &mut Changed,
) -> Result<Published> {
    let (mut rows, mut bytes) = (0, 0);
    let mut tables = Vec::new();
    for row in staged {
        let (table, size) = staged_segment(row)?;
        rows += table.rows;
        bytes += size;
        tables.push(table);
    }
    let written: Vec<String> = tables.iter().map(|staged| staged.name.clone()).collect();
    let merging = tables.iter().filter(|staged| staged.merge.is_some());
    let merging: BTreeSet<String> = merging.map(|staged| staged.name.clone()).collect();
    let publishing = planner.publishing(tables, &meta.child_tables);
    let reads = read(tx, planner, &publishing).await?;
    let mut flight = Flight::default();
    for analysis in analyses(tx, planner, pipeline, (&merging, &publishing), &reads)? {
        flight.simple(analysis, "running a statement");
    }
    for (staged, read) in publishing.iter().zip(&reads) {
        let standing = read.standing(tx, planner, &staged.name)?;
        let [staged_columns, columns] = &read.columns;
        // A child table the commit names that no row has reached is not created yet: it holds
        // no children to replace.
        let unreached = columns.is_empty() && standing.unowned();
        if unreached && !written.contains(&staged.name) {
            continue;
        }
        let table = standing.owned(pipeline)?;
        let staging = (staged.name.clone(), staged.generation);
        let names = noted.get(&staging).into_iter().flatten();
        let names: Vec<&str> = names.map(String::as_str).collect();
        let columns = [columns.as_slice(), staged_columns.as_slice()];
        let plan = planner.publish(&table, staged, columns, &names, epoch, &meta.segments)?;
        note_published(changes, planner, staged);
        for statement in plan {
            flight.run(statement);
        }
    }
    changes.note(SEGMENTS, Change::Delete);
    flight.run_kept(planner.forget(pipeline, epoch, &meta.segments)?);
    Ok(Published {
        rows,
        bytes,
        flight,
    })
}

/// The table `staged` publishes into: its generation's, where it stages one.
fn target(planner: &SqlPlanner<Postgres>, staged: &Staged) -> String {
    match staged.generation {
        Some(generation) => planner.generation_table(&staged.name, generation),
        None => staged.name.clone(),
    }
}

/// Notes in `changes` what publishing `staged` deletes from or updates: its staging table, and
/// where it merges, its tombstones and the table it publishes into, whose rows a merge deletes
/// and whose versions a history's updates.
fn note_published(changes: &mut Changed, planner: &SqlPlanner<Postgres>, staged: &Staged) {
    changes.note(&planner.staging_table(&staged.name), Change::Delete);
    let Some(key) = &staged.merge else {
        return;
    };
    changes.note(&planner.tombstone_table(&staged.name), Change::Delete);
    let change = if key.history.is_some() {
        Change::Update
    } else {
        Change::Delete
    };
    changes.note(&target(planner, staged), change);
}

/// What a commit reads of a table it publishes: who owns it and what the database takes its name
/// for, and the columns of its staging table and of the table it publishes into.
#[derive(Debug)]
pub(super) struct Read {
    owner: Vec<Vec<SqlValue>>,
    resolved: Vec<Vec<SqlValue>>,
    /// The columns of the staging table, then those of the table published into.
    pub(super) columns: [Vec<Column>; 2],
}

impl Read {
    /// How the table `name`, which this read, stands in `tx`.
    pub(super) fn standing<'t>(
        &self,
        tx: &'t Tx<'_>,
        planner: &SqlPlanner<Postgres>,
        name: &str,
    ) -> Result<Standing<'t>> {
        planner
            .check(name)?
            .answered(tx, &self.owner, &self.resolved)
    }
}

/// What publishing each of `publishing` reads of its table, read at once.
pub(super) async fn read(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    publishing: &[Staged],
) -> Result<Vec<Read>> {
    let mut reading = Flight::default();
    let mut places = Vec::with_capacity(publishing.len());
    for staged in publishing {
        let check = planner.check(&staged.name)?;
        let tables = [planner.staging_table(&staged.name), target(planner, staged)];
        let owner = reading.query(check.owner().clone());
        let resolved = reading.query(check.resolved().clone());
        let columns = reading.query(planner.dialect().columns_of([&tables[0], &tables[1]]));
        places.push((tables, [owner, resolved, columns]));
    }
    let mut answers = reading.send(tx).await?;
    places
        .into_iter()
        .map(|([staging, target], [owner, resolved, columns])| {
            Ok(Read {
                owner: answers.rows(owner),
                resolved: answers.rows(resolved),
                columns: listed([&staging, &target], &answers.rows(columns))?,
            })
        })
        .collect()
}

/// The `ANALYZE` of the staging table of each table of `merging` that `publishing` publishes,
/// which `reads` read, so the planner knows the rows the commit staged there before anything is
/// published.
///
/// Statistics taken before the rows were staged say nothing of them: without these the planner
/// takes the commit's rows for one, and plans a merge that reads its staging whole for each row it
/// replaces. A child table, which publishes before its root, reads its root's staging too. An
/// append reads its staged rows once, whatever the planner takes them for.
///
/// `ANALYZE` locks the table it reads, so only a staging table that `pipeline` owns the table of,
/// and that has columns, is analyzed: the publish that follows refuses the others, as a table
/// another pipeline owns or one with nothing staged to publish.
pub(super) fn analyses(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    (merging, publishing): (&BTreeSet<String>, &[Staged]),
    reads: &[Read],
) -> Result<Vec<String>> {
    let mut analyses = Vec::new();
    for name in merging {
        let read = publishing
            .iter()
            .zip(reads)
            .find(|(staged, _)| staged.name == *name);
        let Some((_, read)) = read else {
            continue;
        };
        if read.standing(tx, planner, name)?.owned(pipeline).is_err() {
            continue;
        }
        if read.columns[0].is_empty() {
            continue;
        }
        let staging = planner.staging_table(name);
        analyses.push(format!("ANALYZE {}", planner.dialect().quote(&staging)));
    }
    Ok(analyses)
}

/// Removes what this session staged in `abandoned`, segments the load abandoned, which nothing
/// publishes.
async fn abandon(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    abandoned: &SegmentSet,
    changes: &mut Changed,
) -> Result<()> {
    if abandoned.is_empty() {
        return Ok(());
    }
    for row in query(tx, &planner.staged(pipeline, epoch, abandoned)?).await? {
        let (staged, _) = staged_segment(&row)?;
        let table = owned(tx, planner, pipeline, &staged.name).await?;
        let statement = planner.abandon(&table, &staged, (pipeline, epoch), abandoned)?;
        changes.note(&planner.staging_table(&staged.name), Change::Delete);
        run(tx, &statement).await?;
    }
    changes.note(SEGMENTS, Change::Delete);
    run_kept(tx, &planner.forget(pipeline, epoch, abandoned)?).await?;
    Ok(())
}

/// A row of [`SqlPlanner::staged`]: what a table staged, with its rows and bytes.
fn staged_segment(row: &[SqlValue]) -> Result<(Staged, u64)> {
    let [name, generation, key, seq, count, size] = row else {
        return Err(ConnectorError::internal(
            "a staged segment has missing fields",
        ));
    };
    let generation = match generation {
        SqlValue::Null => None,
        other => Some(GenerationId(sqlgen::unsigned(integer(other)?))),
    };
    let merge = match (key, seq) {
        (SqlValue::Text(key), SqlValue::Text(seq)) => Some(sqlgen::merge_key(key, seq)?),
        _ => None,
    };
    let staged = Staged {
        name: text(name)?,
        generation,
        merge,
        rows: sqlgen::unsigned(integer(count)?),
    };
    Ok((staged, sqlgen::unsigned(integer(size)?)))
}
