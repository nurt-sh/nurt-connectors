//! What `check` finds of the tables a source found as it connected: whether each still stands as
//! it was found, and whether a read can still read it whole.
//!
//! A table stands as it was found where it bears its name, each column the source found bears its
//! name and type and holds no nulls where it held none, and its primary key is the same. A column
//! added since changes nothing a read of the columns found reads, and one made `NOT NULL` holds
//! what its field holds. A column's type is the type its domains resolve to: whether a column is of
//! a domain is read as it stands, where a read takes the base of its bounds from it.

use std::collections::BTreeMap;

use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{ConnectorError, Result, text};
use tokio_postgres::Transaction;

use super::relations::{self, LeftOut};
use super::{Attribute, Table, TableKind, queries};
use crate::connect;
use crate::source::catalog;
use crate::types::CatalogColumn;

/// Refuses what of `held`, the tables a source found as it connected, no longer stands as it found
/// it, or a read could no longer read whole, as [`standing`] finds it.
pub(crate) async fn holds(tx: &Transaction<'_>, held: &[&Table]) -> Result<()> {
    match standing(tx, held).await? {
        Some(refusal) => Err(refusal),
        None => Ok(()),
    }
}

/// The refusal of the first of `held`, the tables a source found as it connected, that no longer
/// stands as it found it, or a read could no longer read whole, in words that name it: one the
/// role may no longer read, as `permission_denied`, naming the grant, and one that is gone or
/// changed, or a view the server no longer runs, as `stream_changed`, or the server's refusal to
/// run the view; none where each stands.
///
/// An error is a failure to read the catalog, which names no table: its caller names what it
/// was reading.
pub(crate) async fn standing(
    tx: &Transaction<'_>,
    held: &[&Table],
) -> Result<Option<ConnectorError>> {
    Ok(stands(tx, held).await?.err())
}

/// Each of `held`, the tables a source found as it connected, as it stands: whether a column of
/// each is of a domain now, in `held`'s order, where each still stands as the source found it and
/// a read could still read it whole; or the refusal of the first that does not, as [`standing`]
/// gives it.
///
/// An error is a failure to read the catalog, which names no table.
pub(crate) async fn stands(
    tx: &Transaction<'_>,
    held: &[&Table],
) -> Result<Result<Vec<bool>, ConnectorError>> {
    let oids: Vec<u32> = held.iter().map(|table| table.oid).collect();
    let rows = tx
        .query(queries::STANDING, &[&oids])
        .await
        .map_err(connect::failed("reading the tables"))?;
    for (table, row) in held.iter().zip(&rows) {
        let named = catalog::named(&table.schema, &table.name);
        if !row.get::<_, bool>(9) {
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
    let mut domained = Vec::with_capacity(held.len());
    for table in held {
        let now = by_table.remove(&table.oid).unwrap_or_default();
        if let Err(refusal) = unchanged(table, &now) {
            return Ok(Err(refusal));
        }
        domained.push(now.iter().any(|attribute| attribute.column.domain));
    }
    Ok(Ok(domained))
}

/// Refuses `table` where `now`, its columns as they stand, no longer holds a column the source
/// found as it was found, its type resolved through any domain, or its primary key changed.
fn unchanged(table: &Table, now: &[Attribute]) -> Result<()> {
    let named = catalog::named(&table.schema, &table.name);
    for (held, _) in &table.columns {
        let column = text::quoted(&held.name, QUOTED_BYTES);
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
        let retyped = CatalogColumn {
            not_null: held.not_null,
            domain: held.domain,
            ..standing.clone()
        } != *held;
        if retyped {
            return Err(catalog::changed(
                &named,
                &format!("its column {column} changed type"),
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

/// The refusal of `table`, which a read could no longer read whole, as `left_out` says.
fn refused(table: &Table, left_out: &LeftOut) -> ConnectorError {
    let named = catalog::named(&table.schema, &table.name);
    match left_out {
        LeftOut::Schema => {
            let schema = connect::quoted(&table.schema);
            catalog::denied(format!(
                "the role may no longer use the schema of {named}: GRANT USAGE ON SCHEMA {schema} \
                 to it"
            ))
        }
        LeftOut::Select => catalog::denied(format!(
            "the role may no longer select from {named}: GRANT SELECT ON TABLE {} to it",
            catalog::in_sql(&table.schema, &table.name)
        )),
        LeftOut::RowSecurity => catalog::denied(format!(
            "row-level security binds the role on {named} since the source connected, so a read \
             would hold only the rows a policy lets the role see: give the role BYPASSRLS, or turn \
             the table's row-level security off"
        )),
        LeftOut::Reserved
        | LeftOut::Partition
        | LeftOut::Unpopulated
        | LeftOut::View(_)
        | LeftOut::Gone => catalog::changed(&named, left_out.why()),
    }
}
