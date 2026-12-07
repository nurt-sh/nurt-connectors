//! The relations of the catalog discovery reads, and why one of them is no stream.

#[cfg(test)]
mod tests;

use nurt_connector::{ConnectorError, Result};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Row, Transaction};

use super::TableKind;
use crate::connect::{failed, quoted};

/// The prefix the engine keeps for the names of its own tables, in any case: a destination's
/// catalog and staging tables.
///
/// It is a copy until `nurt_connector` exports the engine's reserved prefix, at the engine's commit
/// this workspace builds against, as [`LIMIT_EXCEEDED`](crate::types::LIMIT_EXCEEDED) is.
const RESERVED_PREFIX: &str = "_nurt_";

/// A relation of the catalog: a table, a partitioned table, a view or a materialized view.
#[derive(Debug)]
pub(super) struct Relation {
    pub(super) oid: u32,
    pub(super) schema: String,
    pub(super) name: String,
    pub(super) kind: TableKind,
    /// Why the relation is no stream, where it is none.
    pub(super) left_out: Option<LeftOut>,
}

/// Why a relation of the catalog is no stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LeftOut {
    /// Its name starts with the engine's reserved prefix.
    Reserved,
    /// The role may not use its schema.
    Schema,
    /// The role may not select from it.
    Select,
    /// Row-level security binds the role: a read would hold only the rows a policy lets it see.
    RowSecurity,
    /// It is a partition, which its partitioned table is read with.
    Partition,
    /// It is a materialized view that holds no data until it is refreshed.
    Unpopulated,
    /// It is a view whose query the role may not run.
    View,
}

impl LeftOut {
    /// Why a relation left out so is no stream, in words a message ends with.
    pub(super) fn why(self) -> &'static str {
        match self {
            Self::Reserved => {
                "its name starts with _nurt_, which the engine keeps for tables of its own"
            }
            Self::Schema => "the role may not use its schema",
            Self::Select => "the role may not select from it",
            Self::RowSecurity => {
                "row-level security binds the role on it, so a read would hold only the rows a \
                 policy lets the role see"
            }
            Self::Partition => "it is a partition, which its partitioned table is read with",
            Self::Unpopulated => "it is a materialized view that holds no data until refreshed",
            Self::View => "it is a view whose query the role may not run",
        }
    }
}

/// The relation `row` holds, as discovery's query of the catalog's relations reads it: its oid,
/// schema, name and `relkind`, then whether the role may use its schema and select from it,
/// whether row-level security binds the role on it, whether it is a partition, and whether it
/// holds data.
pub(super) fn relation(row: &Row) -> Result<Relation> {
    let (schema, name): (String, String) = (row.get(1), row.get(2));
    let kind = kind(row.get(3))?;
    let reserved = name
        .get(..RESERVED_PREFIX.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(RESERVED_PREFIX));
    let left_out = [
        (reserved, LeftOut::Reserved),
        (!row.get::<_, bool>(4), LeftOut::Schema),
        (!row.get::<_, bool>(5), LeftOut::Select),
        (row.get(6), LeftOut::RowSecurity),
        (row.get(7), LeftOut::Partition),
        (!row.get::<_, bool>(8), LeftOut::Unpopulated),
    ]
    .into_iter()
    .find_map(|(holds, why)| holds.then_some(why));
    Ok(Relation {
        oid: row.get(0),
        schema,
        name,
        kind,
        left_out,
    })
}

/// The kind of relation `relkind` names; any but those discovery asks for is the catalog's
/// mistake.
pub(super) fn kind(relkind: &str) -> Result<TableKind> {
    Ok(match relkind {
        "r" => TableKind::Table,
        "p" => TableKind::Partitioned,
        "v" => TableKind::View,
        "m" => TableKind::Materialized,
        other => {
            return Err(ConnectorError::internal(format!(
                "the catalog answered a relation of the kind {other:?}, which discovery does not \
                 ask for"
            )));
        }
    })
}

/// Whether the role may run the query of the view `schema`.`name`: Postgres says so as it runs
/// the view for no row, in a savepoint `tx` rolls back to where it refuses.
///
/// A view runs its query with its owner's privileges, or the role's where it is
/// `security_invoker`, so selecting from it is not enough. Any refusal but a missing privilege is
/// an error.
pub(super) async fn viewable(tx: &Transaction<'_>, schema: &str, name: &str) -> Result<bool> {
    let probe = format!(
        "SAVEPOINT nurt_view; SELECT * FROM {}.{} LIMIT 0; RELEASE SAVEPOINT nurt_view",
        quoted(schema),
        quoted(name)
    );
    let Err(error) = tx.batch_execute(&probe).await else {
        return Ok(true);
    };
    tx.batch_execute("ROLLBACK TO SAVEPOINT nurt_view; RELEASE SAVEPOINT nurt_view")
        .await
        .map_err(failed("reading a view"))?;
    if error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE) {
        return Ok(false);
    }
    Err(failed("reading a view")(error))
}
