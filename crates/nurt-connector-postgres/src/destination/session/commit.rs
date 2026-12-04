//! What a commit's transaction does: reading the fence row, then analyzing the staging of what
//! merges, publishing, swapping generations in, and dropping tables, each table checked against
//! its owner record before anything of it is locked or changed.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use nurt_connector::sqlgen::{
    self, Owned, SqlDialect as _, SqlPlanner, SqlValue, Staged, Statement,
};
use nurt_connector::{
    CommitMeta, ConnectorError, Epoch, Fence, GenerationId, PipelineId, Result, SegmentSet,
};
use tokio_postgres::Transaction;

use super::super::database::{columns, integer, query, run, run_all, text};
use super::super::dialect::Postgres;
use super::Columns;
use super::owners::{owned, standing};

/// `pipeline`'s fence row: its epoch and the receipt of its last commit that landed, read under
/// the transaction's row lock.
pub(super) async fn fence(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
) -> Result<Fence> {
    let rows = query(tx, &planner.fence(pipeline)).await?;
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

/// Publishes what this session staged in `meta`'s segments into each table its pipeline owns,
/// the child tables that follow a staged root included, its rows of each table with the columns
/// `noted` holds for it; returns the rows and bytes published.
pub(super) async fn publish(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    meta: &CommitMeta,
    noted: &Columns,
) -> Result<(u64, u64)> {
    let (mut rows, mut bytes) = (0, 0);
    let mut staged = Vec::new();
    for row in query(tx, &planner.staged(pipeline, epoch, &meta.segments)?).await? {
        let (table, size) = staged_segment(&row)?;
        rows += table.rows;
        bytes += size;
        staged.push(table);
    }
    let written: Vec<String> = staged.iter().map(|staged| staged.name.clone()).collect();
    analyze(tx, planner, pipeline, &staged).await?;
    for staged in planner.publishing(staged, &meta.child_tables) {
        let target = match staged.generation {
            Some(generation) => planner.generation_table(&staged.name, generation),
            None => staged.name.clone(),
        };
        let standing = standing(tx, planner, &staged.name).await?;
        let stage = planner.staging_table(&staged.name);
        let staged_columns = columns(tx, planner.dialect(), &stage).await?;
        let columns = columns(tx, planner.dialect(), &target).await?;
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
        let tables = [columns.as_slice(), staged_columns.as_slice()];
        let plan = planner.publish(&table, &staged, tables, &names, epoch, &meta.segments)?;
        run_all(tx, &plan).await?;
    }
    run(tx, &planner.forget(pipeline, epoch, &meta.segments)?).await?;
    abandon(tx, planner, (pipeline, epoch), &meta.abandoned).await?;
    Ok((rows, bytes))
}

/// Analyzes the staging table of each table `staged` names that merges, before anything is
/// published, so the planner knows the rows the commit staged there.
///
/// Statistics taken before the rows were staged say nothing of them: without these the planner
/// takes the commit's rows for one, and plans a merge that reads its staging whole for each row it
/// replaces. A child table, which publishes before its root, reads its root's staging too. An
/// append reads its staged rows once, whatever the planner takes them for.
///
/// `ANALYZE` locks the table it reads, so only a staging table that `pipeline` owns the table of,
/// and that has columns, is analyzed: the publish that follows refuses the others, as a table
/// another pipeline owns or one with nothing staged to publish.
async fn analyze(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    staged: &[Staged],
) -> Result<()> {
    let merging = staged.iter().filter(|staged| staged.merge.is_some());
    let names: BTreeSet<&str> = merging.map(|staged| staged.name.as_str()).collect();
    for name in names {
        if standing(tx, planner, name).await?.owned(pipeline).is_err() {
            continue;
        }
        let staging = planner.staging_table(name);
        if columns(tx, planner.dialect(), &staging).await?.is_empty() {
            continue;
        }
        let statement = Statement {
            sql: format!("ANALYZE {}", planner.dialect().quote(&staging)),
            params: Vec::new(),
        };
        run(tx, &statement).await?;
    }
    Ok(())
}

/// Removes what this session staged in `abandoned`, segments the load abandoned, which nothing
/// publishes.
async fn abandon(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    abandoned: &SegmentSet,
) -> Result<()> {
    if abandoned.is_empty() {
        return Ok(());
    }
    for row in query(tx, &planner.staged(pipeline, epoch, abandoned)?).await? {
        let (staged, _) = staged_segment(&row)?;
        let table = owned(tx, planner, pipeline, &staged.name).await?;
        let statement = planner.abandon(&table, &staged, (pipeline, epoch), abandoned)?;
        run(tx, &statement).await?;
    }
    run(tx, &planner.forget(pipeline, epoch, abandoned)?).await?;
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

/// Swaps in each generation `meta` finishes as the table its pipeline registered for the path;
/// returns the names of the tables swapped.
///
/// A path the pipeline registered no table for names a table it never created, which has no
/// generation to swap in.
pub(super) async fn finish(
    tx: &Transaction<'_>,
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
pub(super) async fn drop_tables(
    tx: &Transaction<'_>,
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
    tx: &Transaction<'_>,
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
    tx: &Transaction<'_>,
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
