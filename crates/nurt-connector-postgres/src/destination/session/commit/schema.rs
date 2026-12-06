//! What a commit changes of the schema: the generations it swaps in, and the tables it drops.

use nurt_connector::sqlgen::{self, Owned, SqlPlanner};
use nurt_connector::{CommitMeta, ConnectorError, GenerationId, PipelineId, Result};

use super::super::super::database::{Tx, columns, integer, query, run, run_all, text};
use super::super::super::dialect::Postgres;
use super::super::names::{GENERATIONS, OWNERS, SEGMENTS, TABLES};
use super::super::owners::{owned, standing};
use super::super::publications::{Change, Changed};

/// Swaps in each generation `meta` finishes as the table its pipeline registered for the path;
/// returns the names of the tables swapped.
///
/// A path the pipeline registered no table for names a table it never created, which has no
/// generation to swap in. Notes in `changes` what a swap deletes from: the table, where no
/// generation's table stands to take its place, its tombstones and its generations' records.
pub(super) async fn finish(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    meta: &CommitMeta,
    changes: &mut Changed,
) -> Result<Vec<String>> {
    let mut swapped = Vec::new();
    for (path, generation) in &meta.finish_generations {
        let found = query(tx, &planner.table_name(pipeline, path)).await?;
        let Some(name) = found.first().and_then(|row| row.first()) else {
            continue;
        };
        let table = owned(tx, planner, pipeline, &text(name)?).await?;
        let tombstones = planner.tombstone_table(table.name());
        for deleted in [table.name(), tombstones.as_str(), GENERATIONS] {
            changes.note(deleted, Change::Delete);
        }
        swap(tx, planner, &table, *generation).await?;
        swapped.push(table.name().to_owned());
    }
    Ok(swapped)
}

/// Drops each table `meta` drops, and returns the names of those it dropped.
///
/// One that no pipeline owns and that does not exist was dropped by an earlier try of the commit.
/// Notes in `changes` the catalog's records a drop deletes.
pub(super) async fn drop_tables(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    meta: &CommitMeta,
    changes: &mut Changed,
) -> Result<Vec<String>> {
    let mut dropped = Vec::new();
    for name in &meta.drop_tables {
        let Some(table) = standing(tx, planner, name).await?.dropped(pipeline)? else {
            continue;
        };
        for catalog in [TABLES, OWNERS, GENERATIONS, SEGMENTS] {
            changes.note(catalog, Change::Delete);
        }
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
