//! What `check` finds of the tables a source found as it connected: whether each still stands as
//! it was found, and whether a read can still read it whole.
//!
//! A table stands as it was found where it bears its name, each column the source found bears its
//! name, type and collation, the collation by what it is, and holds no nulls where it held none,
//! and its primary key is the same. A column
//! added since changes nothing a read of the columns found reads, and one made `NOT NULL` holds
//! what its field holds. A column's type is the type its domains resolve to: whether a column is of
//! a domain is read as it stands, where a read takes the base of its bounds from it.

use std::collections::{BTreeMap, BTreeSet};

use nurt_connector::{ConnectorError, Result, in_quotes};
use tokio_postgres::Transaction;

use super::relations::{self, LeftOut};
use super::{Attribute, Table, TableKind, queries};
use crate::connect;
use crate::source::catalog;
use crate::types::{CatalogColumn, Tree};

/// Refuses the first of `held`, the tables a source found as it connected, that no longer stands
/// as it found it, or a read could no longer read whole, as [`stands`] finds it.
pub(crate) async fn holds(tx: &Transaction<'_>, held: &[&Table]) -> Result<()> {
    stands(tx, held).await?.map(|_| ())
}

/// What a read finds of a table as it stands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Stood {
    /// Whether a column of it is of a domain now.
    pub domained: bool,
    /// The names of its columns that hold no nulls now, as the catalog says, an unvalidated
    /// constraint not counted.
    pub not_null: BTreeSet<String>,
}

/// Each of `held`, the tables a source found as it connected, as it stands, in `held`'s order,
/// where each still stands as the source found it and a read could still read it whole; or the
/// refusal of the first that does not, in words that name it: one the role may no longer read, as
/// `permission_denied`, its hint the grant, and one that is gone or changed, or a view the server
/// no longer runs, as `stream_changed`, or the server's refusal to run the view.
///
/// An error is a failure to read the catalog, which names no table, as its caller names what it
/// was reading; or a column's collation the catalog holds no provider of, which names its table.
pub(crate) async fn stands(
    tx: &Transaction<'_>,
    held: &[&Table],
) -> Result<Result<Vec<Stood>, ConnectorError>> {
    let oids: Vec<u32> = held.iter().map(|table| table.oid).collect();
    let reading = connect::source_failed("reading the tables");
    let rows = tx
        .query(queries::STANDING, &[&oids])
        .await
        .map_err(&reading)?;
    for (table, row) in held.iter().zip(&rows) {
        let named = catalog::named(&table.schema, &table.name);
        let exists: bool = row.try_get(9).map_err(&reading)?;
        if !exists {
            return Ok(Err(catalog::changed(&named, "it is gone")));
        }
        let mut relation = relations::relation(row)?;
        if relation.schema != table.schema || relation.name != table.name {
            return Ok(Err(catalog::changed(&named, "it was renamed")));
        }
        if relation.left_out.is_none() && relation.kind == TableKind::View {
            // The probe's errors name the view.
            match relations::refused(tx, &relation.schema, &relation.name).await {
                Ok(refusal) => {
                    relation.left_out = refusal.map(|refusal| LeftOut::View(refusal.why));
                }
                Err(error) => return Ok(Err(error)),
            }
        }
        if let Some(left_out) = relation.left_out {
            return Ok(Err(refused(table, &left_out)));
        }
    }
    let mut by_table: BTreeMap<u32, Vec<Attribute>> = BTreeMap::new();
    for attribute in catalog::columns(tx, &oids).await? {
        by_table.entry(attribute.table).or_default().push(attribute);
    }
    let mut stood = Vec::with_capacity(held.len());
    for table in held {
        let now = by_table.remove(&table.oid).unwrap_or_default();
        if let Err(refusal) = unchanged(table, &now) {
            return Ok(Err(refusal));
        }
        stood.push(Stood {
            domained: now.iter().any(|attribute| attribute.column.domain),
            not_null: now
                .iter()
                .filter(|attribute| attribute.column.not_null)
                .map(|attribute| attribute.column.name.clone())
                .collect(),
        });
    }
    Ok(Ok(stood))
}

/// Refuses `table` where `now`, its columns as they stand, no longer holds a column the source
/// found as it was found, its type resolved through any domain, and its collation, or its primary
/// key changed.
///
/// What orders a column's type, as a composite's attributes do, is compared only for a column a
/// read orders by, of the key or the cursor: a composite column that gains an attribute is no
/// reason to refuse a read that orders by others.
///
/// A column's collation orders its values as its type does: a key's bound, or a cursor's value,
/// written under one is no bound under another. It is compared by what it is, not by its name, as
/// the tag of an ordering digests it: a collation renamed is the same, one made again with another
/// locale is not.
fn unchanged(table: &Table, now: &[Attribute]) -> Result<()> {
    let named = catalog::named(&table.schema, &table.name);
    for (index, (held, _)) in table.columns.iter().enumerate() {
        let column = in_quotes(&held.name);
        let standing = now
            .iter()
            .find(|attribute| attribute.column.name == held.name);
        let Some(Attribute {
            column: standing, ..
        }) = standing
        else {
            return Err(catalog::changed(
                &named,
                &format!("its column {column} is gone"),
            ));
        };
        if retyped(table, index, standing) {
            return Err(catalog::changed(
                &named,
                &format!("its column {column} changed type"),
            ));
        }
        let alike = match (&standing.collation, &held.collation) {
            (Some(standing), Some(held)) => standing.orders_as(held),
            (None, None) => true,
            _ => false,
        };
        if !alike {
            return Err(catalog::changed(
                &named,
                &format!(
                    "its column {column} changed collation, from {}",
                    recollated(held, standing)
                ),
            ));
        }
        if held.not_null && !standing.not_null {
            return Err(catalog::changed(
                &named,
                &format!("its column {column} may hold nulls"),
            ));
        }
    }
    let held_key = table.key.iter().map(|&index| &table.columns[index].0.name);
    let now_key = catalog::key(now)
        .into_iter()
        .map(|index| &now[index].column.name);
    if !held_key.eq(now_key) {
        return Err(catalog::changed(&named, "its primary key changed"));
    }
    Ok(())
}

/// Whether `standing`, the column of `table` at `index` as it stands, is of another type than the
/// source found, its domains resolved: what orders its type counts only where a read orders by the
/// column, and whether it holds nulls, whether it is of a domain and its collation not at all.
fn retyped(table: &Table, index: usize, standing: &CatalogColumn) -> bool {
    let held = &table.columns[index].0;
    // What orders a column's type matters only to a read that orders by it.
    let tree = if ordered_by(table, index) {
        standing.tree
    } else {
        Tree {
            order: held.tree.order,
            ..standing.tree
        }
    };
    CatalogColumn {
        not_null: held.not_null,
        domain: held.domain,
        collation: held.collation.clone(),
        tree,
        ..standing.clone()
    } != *held
}

/// Whether a read of `table` orders by its column at `index`: a column of its key, or its cursor.
fn ordered_by(table: &Table, index: usize) -> bool {
    table.key.contains(&index)
        || table
            .cursor
            .as_ref()
            .is_some_and(|cursor| cursor.column == index)
}

/// The collations `held` had and `standing` has, as a refusal names them, `… to …`: each by its
/// schema and name, or `none`, and, where both bear one name, as a collation renamed away and
/// another made under its name, each with its provider and locale beside it.
fn recollated(held: &CatalogColumn, standing: &CatalogColumn) -> String {
    match (&held.collation, &standing.collation) {
        (Some(held), Some(standing)) if held.name == standing.name => {
            format!("{} to {}", held.described(), standing.described())
        }
        _ => format!("{} to {}", collated(held), collated(standing)),
    }
}

/// `column`'s collation as a refusal names it: its schema and name, or `none`.
fn collated(column: &CatalogColumn) -> &str {
    column
        .collation
        .as_ref()
        .map_or("none", |collation| collation.name.as_str())
}

/// The refusal of `table`, which a read could no longer read whole, as `left_out` says.
fn refused(table: &Table, left_out: &LeftOut) -> ConnectorError {
    let named = catalog::named(&table.schema, &table.name);
    match left_out {
        LeftOut::Schema => catalog::denied(
            format!("the role may no longer use the schema of {named}"),
            &format!(
                "GRANT USAGE ON SCHEMA {} TO <role>",
                connect::quoted(&table.schema)
            ),
        ),
        LeftOut::Select => catalog::denied(
            format!("the role may no longer select from {named}"),
            &format!(
                "GRANT SELECT ON TABLE {} TO <role>",
                catalog::in_sql(&table.schema, &table.name)
            ),
        ),
        LeftOut::RowSecurity => catalog::denied(
            format!(
                "row-level security binds the role on {named} since the source connected, so a \
                 read would hold only the rows a policy lets the role see"
            ),
            "give the role BYPASSRLS, or turn the table's row-level security off",
        ),
        LeftOut::Reserved
        | LeftOut::Partition
        | LeftOut::Unpopulated
        | LeftOut::View(_)
        | LeftOut::Gone => catalog::changed(&named, left_out.why()),
    }
}
