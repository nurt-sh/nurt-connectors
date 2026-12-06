//! What a commit's transaction does: reading the fence row, then reading every table it publishes
//! at once, analyzing the staging of what merges, publishing, swapping generations in, and
//! dropping tables, each table checked against its owner record before anything of it is locked
//! or changed.

mod clear;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nurt_connector::sqlgen::{
    self, Column, Owned, SqlDialect as _, SqlPlanner, SqlValue, Staged, Standing,
};
use nurt_connector::{
    CommitMeta, ConnectorError, Epoch, Fence, GenerationId, PipelineId, Receipt, Result,
};

use super::super::database::{Flight, Tx, columns, integer, listed, query, run, run_all, text};
use super::super::dialect::Postgres;
use super::owners::{owned, standing};
use super::{Columns, pipeline_lock, schema_lock};
use clear::{Staging, abandoned, cleared};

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
pub(super) async fn committed(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (schema, pipeline, epoch): (&str, &PipelineId, Epoch),
    (meta, noted): (&CommitMeta, &Columns),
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
    let Applied { receipt, changed } =
        apply(tx, planner, (pipeline, epoch), (meta, noted), &staged).await?;
    Ok((receipt, Some(changed)))
}

/// What applying a commit did.
struct Applied {
    receipt: Receipt,
    /// The names of the tables it swapped or dropped.
    changed: Vec<String>,
}

/// Applies the commit `meta` in `tx`: publishes what this session staged in its segments, which
/// `staged`, the rows of [`SqlPlanner::staged`], lists, with the columns `noted` holds, clears
/// what it published and what it abandoned from staging, swaps generations in, drops tables,
/// writes its state and lands it.
///
/// Abandoned segments, swaps and drops each read what they change: where the commit has any, what
/// comes before them is sent first, and what ends the commit after them.
async fn apply(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    (meta, noted): (&CommitMeta, &Columns),
    staged: &[Vec<SqlValue>],
) -> Result<Applied> {
    let published = publish(tx, planner, (pipeline, epoch), (meta, noted), staged);
    let Published {
        rows,
        bytes,
        mut flight,
        mut staging,
    } = published.await?;
    if !meta.abandoned.is_empty() {
        flight.send(tx).await?;
        flight = Flight::default();
        let abandoned = abandoned(
            tx,
            planner,
            (pipeline, epoch),
            &meta.abandoned,
            &mut staging,
        );
        abandoned.await?;
    }
    let mut deleting = cleared(planner, (pipeline, epoch), meta, staging, &mut flight)?;
    let mut changed = Vec::new();
    if !meta.drop_tables.is_empty() || !meta.finish_generations.is_empty() {
        let answers = flight.send(tx).await?;
        for deletes in deleting.drain(..) {
            deletes.checked(&answers)?;
        }
        changed = finish(tx, planner, pipeline, meta).await?;
        changed.extend(drop_tables(tx, planner, pipeline, meta).await?);
        flight = Flight::default();
    }
    // A state record is the source's, so each is prepared for this commit, with the publish's.
    for state in planner.state_changes(pipeline, &meta.state_delta) {
        flight.run(state);
    }
    let committed_at = sqlgen::micros(SystemTime::now());
    let receipt = Receipt {
        key: meta.key,
        committed_at: UNIX_EPOCH + Duration::from_micros(committed_at),
        rows,
        bytes,
    };
    flight.run_kept(planner.land(pipeline, &receipt));
    let answers = flight.send(tx).await?;
    for deletes in &deleting {
        deletes.checked(&answers)?;
    }
    Ok(Applied { receipt, changed })
}

/// What a commit publishes: the rows and bytes of its segments, the statements that publish them,
/// which the commit sends with those it ends with, and the staging tables it clears.
struct Published<'t> {
    rows: u64,
    bytes: u64,
    /// The analyses of the staging of what merges, then the publish of each table.
    flight: Flight,
    /// The staging of each table the commit's segments staged rows of, by the table's name.
    staging: BTreeMap<String, Staging<'t>>,
}

/// The statements that publish what this session staged in `meta`'s segments, which `staged`, the
/// rows of [`SqlPlanner::staged`], lists, into each table its pipeline owns, the child tables that
/// follow a staged root included, its rows of each table with the columns `noted` holds for it.
///
/// Every table's owner record, name and columns are read at once, and checked, before any of
/// them is locked or changed: an `ANALYZE` or the preparation of a publish locks the table it
/// names.
async fn publish<'t>(
    tx: &'t Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    (meta, noted): (&CommitMeta, &Columns),
    staged: &[Vec<SqlValue>],
) -> Result<Published<'t>> {
    let (mut rows, mut bytes) = (0, 0);
    let mut tables = Vec::new();
    let mut unclaimed: BTreeMap<String, Vec<Staged>> = BTreeMap::new();
    for row in staged {
        let (table, size) = staged_segment(row)?;
        rows += table.rows;
        bytes += size;
        unclaimed
            .entry(table.name.clone())
            .or_default()
            .push(table.clone());
        tables.push(table);
    }
    let written: Vec<String> = tables.iter().map(|staged| staged.name.clone()).collect();
    let merging = tables.iter().filter(|staged| staged.merge.is_some());
    let merging: BTreeSet<String> = merging.map(|staged| staged.name.clone()).collect();
    let publishing = planner.publishing(tables, &meta.child_tables)?;
    let reads = read(tx, planner, &publishing).await?;
    let mut flight = Flight::default();
    for analysis in analyses(tx, planner, pipeline, (&merging, &publishing), &reads)? {
        flight.simple(analysis, "running a statement");
    }
    let mut staging = BTreeMap::new();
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
        let names = noted.get(&(staged.name.clone(), staged.generation));
        let names: Vec<&str> = names.into_iter().flatten().map(String::as_str).collect();
        let columns = [columns.as_slice(), staged_columns.as_slice()];
        let plan = planner.publish(&table, staged, columns, &names, epoch, &meta.segments)?;
        for statement in plan.statements {
            flight.run(statement);
        }
        // A table's staging is cleared from the witness its first publish took.
        if let Some(rows) = unclaimed.remove(&staged.name) {
            let cleared = Staging {
                owned: table,
                staged: rows,
            };
            staging.insert(staged.name.clone(), cleared);
        }
    }
    Ok(Published {
        rows,
        bytes,
        flight,
        staging,
    })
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
        let target = match staged.generation {
            Some(generation) => planner.generation_table(&staged.name, generation),
            None => staged.name.clone(),
        };
        let tables = [planner.staging_table(&staged.name), target];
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

/// Swaps in each generation `meta` finishes as the table its pipeline registered for the path;
/// returns the names of the tables swapped.
///
/// A path the pipeline registered no table for names a table it never created, which has no
/// generation to swap in.
async fn finish(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    meta: &CommitMeta,
) -> Result<Vec<String>> {
    let mut swapped = Vec::new();
    for (path, generation) in &meta.finish_generations {
        let found = query(tx, &planner.table_name(pipeline, path)).await?;
        let Some(name) = found.first().and_then(|row| row.first()) else {
            continue;
        };
        let table = owned(tx, planner, pipeline, &text(name)?).await?;
        swap(tx, planner, &table, *generation).await?;
        swapped.push(table.name().to_owned());
    }
    Ok(swapped)
}

/// Drops each table `meta` drops, and returns the names of those it dropped.
///
/// One that no pipeline owns and that does not exist was dropped by an earlier try of the commit.
async fn drop_tables(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    meta: &CommitMeta,
) -> Result<Vec<String>> {
    let mut dropped = Vec::new();
    for name in &meta.drop_tables {
        let Some(table) = standing(tx, planner, name).await?.dropped(pipeline)? else {
            continue;
        };
        let generations = generation_tables(tx, planner, table.name())
            .await?
            .into_iter()
            .map(|(generation_table, _)| generation_table)
            .collect::<Vec<_>>();
        run_all(tx, &planner.drop_table(&table, &generations)?).await?;
        dropped.push(table.name().to_owned());
    }
    Ok(dropped)
}

/// The generation tables of the table `name`, with their generations.
async fn generation_tables(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    name: &str,
) -> Result<Vec<(String, GenerationId)>> {
    query(tx, &planner.generations(name))
        .await?
        .iter()
        .map(|row| match &row[..] {
            [table, found] => Ok((
                text(table)?,
                GenerationId(sqlgen::unsigned(integer(found)?)),
            )),
            _ => Err(ConnectorError::internal("a generation has missing fields")),
        })
        .collect()
}

/// Swaps `generation` in as `table`.
async fn swap(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    table: &Owned<'_>,
    generation: GenerationId,
) -> Result<()> {
    let generations = generation_tables(tx, planner, table.name()).await?;
    let exists = !columns(tx, planner.dialect(), table.name())
        .await?
        .is_empty();
    run_all(tx, &planner.swap(table, exists, generation, &generations)?).await?;
    // The rows a change stream removed from the table swapped out never come back to its
    // successor.
    let tombstones = planner.tombstone_table(table.name());
    if !columns(tx, planner.dialect(), &tombstones)
        .await?
        .is_empty()
    {
        run(tx, &planner.forget_tombstones(table)?).await?;
    }
    Ok(())
}
