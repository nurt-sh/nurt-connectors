//! The relations of the catalog discovery reads, and why one of them is no stream.

#[cfg(test)]
mod tests;

use nurt_connector::{ConnectorError, RESERVED_PREFIX, Result, in_quotes};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Row, Transaction};

use super::{TableKind, in_sql, named, queries};
use crate::connect::{source_failed, source_transient};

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
#[derive(Clone, Debug, PartialEq, Eq)]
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
    /// It is a view whose query the server refuses to run, for the reason it holds.
    View(String),
    /// It was dropped, or its schema was, after the snapshot that holds it began: the server's
    /// lookups no longer find it.
    Gone,
}

impl LeftOut {
    /// Why a relation left out so is no stream, in words a message ends with.
    pub(super) fn why(&self) -> &str {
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
            Self::Unpopulated => super::UNPOPULATED,
            Self::View(why) => why,
            Self::Gone => "it is gone",
        }
    }
}

/// The relation `row` holds, as discovery's query of the catalog's relations reads it: its oid,
/// schema, name and `relkind`, then whether the role may use its schema and select from it,
/// whether row-level security binds the role on it, whether it is a partition, and whether it
/// holds data.
///
/// The privileges are looked up as the server stands, past the snapshot, and are null for a
/// relation or a schema dropped since the snapshot began: such a relation is gone, unless what the
/// snapshot holds of it leaves it out anyway, as a partition or a name the engine keeps.
///
/// A value of the row the driver refuses is the source's error for reading the relations.
pub(super) fn relation(row: &Row) -> Result<Relation> {
    let reading = source_failed("reading the relations");
    let schema: String = row.try_get(1).map_err(&reading)?;
    let name: String = row.try_get(2).map_err(&reading)?;
    let kind = kind(row.try_get(3).map_err(&reading)?)?;
    let reserved = name
        .get(..RESERVED_PREFIX.len())
        .is_some_and(|start| start.eq_ignore_ascii_case(RESERVED_PREFIX));
    let usage: Option<bool> = row.try_get(4).map_err(&reading)?;
    let select: Option<bool> = row.try_get(5).map_err(&reading)?;
    let secured: bool = row.try_get(6).map_err(&reading)?;
    let partition: bool = row.try_get(7).map_err(&reading)?;
    let populated: bool = row.try_get(8).map_err(&reading)?;
    let left_out = [
        (reserved, LeftOut::Reserved),
        (usage == Some(false), LeftOut::Schema),
        (select == Some(false), LeftOut::Select),
        (secured, LeftOut::RowSecurity),
        (partition, LeftOut::Partition),
        (!populated, LeftOut::Unpopulated),
        (usage.is_none() || select.is_none(), LeftOut::Gone),
    ]
    .into_iter()
    .find_map(|(holds, why)| holds.then_some(why));
    Ok(Relation {
        oid: row.try_get(0).map_err(&reading)?,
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
                "the catalog answered a relation of the kind {}, which discovery does not ask for",
                in_quotes(other)
            )));
        }
    })
}

/// What the server says of the view `schema`.`name` as it runs it for no row, in a savepoint
/// `tx` rolls back to whether or not the server refuses: nothing where it runs, or why it refuses.
///
/// A view runs its query with its owner's privileges, or the role's where it is
/// `security_invoker`, so selecting from it is not enough. A refusal a retry mends, as a lock not
/// had in time or a connection lost, is an error, transient: the view is the source's, and
/// connecting again runs it. Any other refusal is the view's own, as a missing privilege or a
/// value its query cannot compute.
///
/// Rolling back to the savepoint releases the locks the statement took, of the view, of each
/// relation it reads and of their indexes, which `tx` would otherwise hold to its end: a catalog
/// of thousands of views would run the server out of the memory it keeps locks in.
pub(super) async fn refused(
    tx: &Transaction<'_>,
    schema: &str,
    name: &str,
) -> Result<Option<Refusal>> {
    let probe = format!(
        "SAVEPOINT nurt_view; SELECT * FROM {} LIMIT 0; ROLLBACK TO SAVEPOINT nurt_view; \
         RELEASE SAVEPOINT nurt_view",
        in_sql(schema, name)
    );
    let Err(error) = tx.batch_execute(&probe).await else {
        return Ok(None);
    };
    let running = format!("running the view {} for no row", named(schema, name));
    let Some(code) = error.code().cloned() else {
        return Err(source_failed(&running)(error));
    };
    if source_transient(code.code()) {
        return Err(source_failed(running)(error));
    }
    let said = source_failed("it is a view whose query the server refuses")(error);
    tx.batch_execute("ROLLBACK TO SAVEPOINT nurt_view; RELEASE SAVEPOINT nurt_view")
        .await
        .map_err(source_failed(&running))?;
    let why = if code == SqlState::INSUFFICIENT_PRIVILEGE {
        "it is a view whose query the role may not run: the view reads its tables as its owner, \
         or as the role where it is security_invoker, which may not select from one of them, or \
         which row security binds on one"
            .to_owned()
    } else {
        said.to_string()
    };
    Ok(Some(Refusal {
        class: code.code().get(..2).unwrap_or_default().to_owned(),
        why,
    }))
}

/// Whether the relation `oid` exists now, past `tx`'s snapshot: a relation dropped since the
/// snapshot was taken is still in it, and is gone from the server's lookups.
pub(super) async fn exists(tx: &Transaction<'_>, oid: u32) -> Result<bool> {
    let reading = source_failed("reading a view");
    let row = tx
        .query_one(queries::EXISTS, &[&oid])
        .await
        .map_err(&reading)?;
    row.try_get(0).map_err(&reading)
}

/// Why the server refuses a view's query.
#[derive(Debug)]
pub(super) struct Refusal {
    /// The class of the refusal's `SQLSTATE`, as `42` or `22`.
    pub(super) class: String,
    /// Why, in words that end a message: the condition the server names, and no value.
    pub(super) why: String,
}
