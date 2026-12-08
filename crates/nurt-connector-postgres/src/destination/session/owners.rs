//! Who owns a destination table, and how the database takes its name: the check every change of
//! a table starts from, in the transaction that makes the change.

use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::sqlgen::{Owned, SqlDialect as _, SqlPlanner, Standing, Statement};
use nurt_connector::{ConnectorError, Epoch, PipelineId, Result, TableRef};

use super::super::database::{Flight, Tx, columns, integer, query, run_all, text};
use super::super::dialect::{CURRENT_SCHEMA, Postgres};
use super::commit::fence;
use crate::connect::PERMISSION_DENIED;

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

/// What of the catalog the database holds, its tables and their index, which the bootstrap then
/// creates nothing of and takes no lock on, read in one round trip with what the role may do to
/// each catalog table that stands.
///
/// A database that takes the name of one for a relation named otherwise is refused, and so is a
/// catalog table that stands where the role lacks any of [`CATALOG_GRANTS`] on it, as a `Config`
/// error coded `permission_denied` that names the table, quoted in `schema`, and the `GRANT`: the
/// creation of what stands, which checks no privilege, would not, and a run would fail at its
/// first write to it.
pub(super) async fn catalog(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    schema: &str,
) -> Result<Vec<&'static str>> {
    let mut reading = Flight::default();
    let objects = planner.catalog_objects();
    let resolving = objects.map(|name| reading.query(planner.resolves(name)));
    let granting = reading.query(catalog_grants(planner.catalog()));
    let mut answers = reading.send(tx).await?;
    let mut standing = Vec::new();
    for (name, place) in objects.into_iter().zip(resolving) {
        let resolved = answers.rows(place);
        planner.exact(name, &resolved)?;
        if !resolved.is_empty() {
            standing.push(name);
        }
    }
    for row in answers.rows(granting) {
        let [table, held @ ..] = &row[..] else {
            return Err(ConnectorError::internal(
                "the answer about a catalog table's grants is not its name and its grants",
            ));
        };
        let mut lacking = Vec::new();
        for (grant, held) in CATALOG_GRANTS.iter().zip(held) {
            if integer(held)? == 0 {
                lacking.push(*grant);
            }
        }
        if !lacking.is_empty() {
            let dialect = planner.dialect();
            let table = text(table)?;
            let quoted = |name: &str| nurt_connector::text::quoted(name, QUOTED_BYTES);
            return Err(ConnectorError::config(format!(
                "the role the connection logs in as lacks {} on the destination's table {} in \
                 the schema {}: GRANT {} ON TABLE {}.{} TO it",
                lacking.join(", "),
                quoted(&table),
                quoted(schema),
                CATALOG_GRANTS.join(", "),
                dialect.quote(schema),
                dialect.quote(&table)
            ))
            .with_code(PERMISSION_DENIED));
        }
    }
    Ok(standing)
}

/// What a run does to each table of the catalog.
const CATALOG_GRANTS: [&str; 4] = ["SELECT", "INSERT", "UPDATE", "DELETE"];

/// The query of each of `tables` that stands as an ordinary table of the current schema, as rows
/// of its name and, for each of [`CATALOG_GRANTS`], 1 where the role holds it and 0 where it does
/// not: the catalog alone, so it waits for no lock on a table.
///
/// It binds nothing: `tables` are the planner's own names for its catalog, which it writes as
/// quoted literals. So the statement, kept prepared as every read is, is planned alike whatever
/// plan the server takes for it, generic or custom, as a statement bound with names is not on
/// every major.
fn catalog_grants(tables: [&str; 6]) -> Statement {
    let held = CATALOG_GRANTS.map(|grant| {
        format!(
            "CASE WHEN pg_catalog.has_table_privilege(_nurt_c.oid, '{grant}') THEN 1 ELSE 0 END"
        )
    });
    let listed: Vec<String> = tables
        .iter()
        .map(|table| format!("'{}'", table.replace('\'', "''")))
        .collect();
    Statement {
        sql: format!(
            "SELECT _nurt_c.relname::pg_catalog.text, {} FROM pg_catalog.pg_class _nurt_c \
             WHERE _nurt_c.relnamespace = {CURRENT_SCHEMA} AND _nurt_c.relkind = 'r' \
             AND _nurt_c.relname IN ({}) ORDER BY 1",
            held.join(", "),
            listed.join(", ")
        ),
        params: Vec::new(),
    }
}

/// Removes what sessions of `pipeline` older than `epoch` staged in the tables it owns, and
/// releases an owner record of its that stands for no staging table, which no create left.
///
/// The caller holds the schema's lock, so no other discard releases a record meanwhile.
pub(super) async fn discard(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    epoch: Epoch,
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
            run_all(tx, &planner.release(&table)).await?;
        } else {
            staged.push(table);
        }
    }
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
