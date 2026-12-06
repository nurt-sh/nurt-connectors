//! Who owns a destination table, and how the database takes its name: the check every change of
//! a table starts from, in the transaction that makes the change.

use nurt_connector::sqlgen::{Owned, SqlPlanner, Standing};
use nurt_connector::{ConnectorError, Epoch, PipelineId, Result, TableRef};

use super::super::database::{Tx, columns, query, run_all, text};
use super::super::dialect::Postgres;
use super::commit::fence;
use super::names::{GENERATIONS, OWNERS, SEGMENTS, TABLES};
use super::publications::{Change, Changed};

/// How the table `name` stands in `tx`: who owns it and what the database takes its name for.
pub(super) async fn standing<'t>(
    tx: &'t Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    name: &str,
) -> Result<Standing<'t>> {
    let check = planner.check(name)?;
    let owner = query(tx, check.owner()).await?;
    let resolved = query(tx, check.resolved()).await?;
    check.answered(tx, &owner, &resolved)
}

/// The name of the table `name` as its rows are read back in `tx`: a table a pipeline owns; none
/// where there is no such table, or no catalog, as in a schema no pipeline opened.
///
/// The owner is asked only of a catalog that is there: a query of a missing table would end the
/// transaction, and a read creates nothing.
#[cfg(feature = "certify")]
pub(in crate::destination) async fn published(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    name: &str,
) -> Result<Option<String>> {
    let check = planner.check(name)?;
    let resolved = query(tx, check.resolved()).await?;
    let mut cataloged = true;
    for table in planner.catalog() {
        cataloged &= !columns(tx, planner.dialect(), table).await?.is_empty();
    }
    let owner = if cataloged {
        query(tx, check.owner()).await?
    } else {
        Vec::new()
    };
    check.answered(tx, &owner, &resolved)?.published()
}

/// The table `name` as `pipeline`'s session may change it: refused under a name the destination
/// keeps, without an owner record, or as `table_owned` where another pipeline owns it.
pub(super) async fn owned<'t>(
    tx: &'t Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    name: &str,
) -> Result<Owned<'t>> {
    standing(tx, planner, name).await?.owned(pipeline)
}

/// The table `name` as `pipeline`'s session at `epoch` changes or writes it.
///
/// A session a newer one fenced is refused as fenced where no pipeline owns the table: a drop
/// may have released it from that session.
pub(super) async fn changed<'t>(
    tx: &'t Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    epoch: Epoch,
    name: &str,
) -> Result<Owned<'t>> {
    let standing = standing(tx, planner, name).await?;
    if standing.unowned() && fenced_since(tx, planner, pipeline, epoch).await? {
        return Err(fenced(pipeline, epoch));
    }
    standing.owned(pipeline)
}

/// Whether a session of `pipeline` newer than `epoch` opened, as its fence row says.
async fn fenced_since(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    epoch: Epoch,
) -> Result<bool> {
    Ok(fence(tx, planner, pipeline).await?.epoch != epoch)
}

fn fenced(pipeline: &PipelineId, epoch: Epoch) -> ConnectorError {
    ConnectorError::fenced(format!(
        "pipeline {pipeline} has a session newer than epoch {epoch}"
    ))
}

/// The table `table` names as `pipeline`'s session at `epoch` creates it, which claims it where
/// no pipeline owns it and the database holds nothing under its name or the names derived from
/// it; a claim by a session a newer one fenced is refused as fenced, since a drop may have
/// released the table from it.
pub(super) async fn created<'t>(
    tx: &'t Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    epoch: Epoch,
    table: &TableRef,
) -> Result<Owned<'t>> {
    let owned = standing(tx, planner, &table.name)
        .await?
        .created(pipeline)?;
    if owned.claims() && fenced_since(tx, planner, pipeline, epoch).await? {
        return Err(fenced(pipeline, epoch));
    }
    derived(tx, planner, table).await?;
    Ok(owned)
}

/// Refuses `table` where the database takes the name of a table derived from it for a table
/// named otherwise.
pub(super) async fn derived(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    table: &TableRef,
) -> Result<()> {
    for name in planner.derived(table) {
        planner.exact(&name, &query(tx, &planner.resolves(&name)).await?)?;
    }
    Ok(())
}

/// The catalog tables the database holds; a database that takes the name of a catalog table for a
/// table named otherwise is refused.
pub(super) async fn catalog(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
) -> Result<Vec<&'static str>> {
    let mut standing = Vec::new();
    for name in planner.catalog() {
        let resolved = query(tx, &planner.resolves(name)).await?;
        planner.exact(name, &resolved)?;
        if !resolved.is_empty() {
            standing.push(name);
        }
    }
    Ok(standing)
}

/// Removes what sessions of `pipeline` older than `epoch` staged in the tables it owns, and
/// releases an owner record of its that stands for no staging table, which no create left;
/// notes in `changes` what it deletes from.
///
/// The caller holds the schema's lock, so no other discard releases a record meanwhile.
pub(super) async fn discard(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    changes: &mut Changed,
) -> Result<()> {
    let mut staged = Vec::new();
    for row in query(tx, &planner.owned_by(pipeline)).await? {
        let name = row.first().map_or(Ok(String::new()), text)?;
        // The model skips a record whose table the database takes for another; here a name is
        // compared exactly, so only a record released since `owned_by` could fail the check, and
        // the schema's lock, which the caller holds, rules that out.
        let table = owned(tx, planner, pipeline, &name).await?;
        let staging = planner.staging_table(&name);
        if columns(tx, planner.dialect(), &staging).await?.is_empty() {
            for catalog in [GENERATIONS, TABLES, OWNERS] {
                changes.note(catalog, Change::Delete);
            }
            run_all(tx, &planner.release(&table)).await?;
        } else {
            changes.note(&staging, Change::Delete);
            staged.push(table);
        }
    }
    changes.note(SEGMENTS, Change::Delete);
    run_all(tx, &planner.discard(pipeline, epoch, &staged)).await
}

/// Refuses `table` where another table's derived tables or indexes would take a name of its own.
pub(super) async fn distinct(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    table: &TableRef,
) -> Result<()> {
    let texts = |row: &Vec<_>, index: usize| row.get(index).map_or(Ok(String::new()), text);
    let owned = query(tx, &planner.owned_tables())
        .await?
        .iter()
        .map(|row| texts(row, 0))
        .collect::<Result<Vec<_>>>()?;
    let generations = query(tx, &planner.generation_tables())
        .await?
        .iter()
        .map(|row| Ok((texts(row, 0)?, texts(row, 1)?)))
        .collect::<Result<Vec<_>>>()?;
    planner.distinct(table, &owned, &generations)
}
