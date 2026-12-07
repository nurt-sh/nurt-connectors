//! What `check` finds of the tables a source found as it connected: whether each still stands as
//! it was found, and whether a read can still read it whole.
//!
//! A table stands as it was found where it bears its name, each column the source found bears its
//! name and type and holds no nulls where it held none, and its primary key is the same. A column
//! added since changes nothing a read of the columns found reads, and one made `NOT NULL` holds
//! what its field holds.

use std::collections::BTreeMap;

use nurt_connector::text::shown;
use nurt_connector::{ConnectorError, Result};
use tokio_postgres::Transaction;

use super::relations::{self, LeftOut, viewable};
use super::{
    Attribute, NAME_BYTES, Table, TableKind, changed, columns, denied, key, named, queries,
};
use crate::connect::{failed, quoted};
use crate::types::CatalogColumn;

/// Refuses what of `held`, the tables a source found as it connected, no longer stands as it found
/// it, or a read could no longer read whole: one the role may no longer read, as
/// `permission_denied`, naming the grant, and one that is gone or changed, as `stream_changed`.
pub(crate) async fn holds(tx: &Transaction<'_>, held: &[&Table]) -> Result<()> {
    let oids: Vec<u32> = held.iter().map(|table| table.oid).collect();
    let rows = tx
        .query(queries::STANDING, &[&oids])
        .await
        .map_err(failed("reading the tables"))?;
    for (table, row) in held.iter().zip(&rows) {
        let named = named(&table.schema, &table.name);
        if !row.get::<_, bool>(9) {
            return Err(changed(&named, "it is gone"));
        }
        let mut relation = relations::relation(row)?;
        if relation.schema != table.schema || relation.name != table.name {
            return Err(changed(&named, "it was renamed"));
        }
        if relation.left_out.is_none()
            && relation.kind == TableKind::View
            && !viewable(tx, &relation.schema, &relation.name).await?
        {
            relation.left_out = Some(LeftOut::View);
        }
        if let Some(left_out) = relation.left_out {
            return Err(refused(table, left_out));
        }
    }
    let mut by_table: BTreeMap<u32, Vec<Attribute>> = BTreeMap::new();
    for attribute in columns(tx, &oids).await? {
        by_table.entry(attribute.table).or_default().push(attribute);
    }
    for table in held {
        let now = by_table.remove(&table.oid).unwrap_or_default();
        unchanged(table, &now)?;
    }
    Ok(())
}

/// Refuses `table` where `now`, its columns as they stand, no longer holds a column the source
/// found as it was found, or its primary key changed.
fn unchanged(table: &Table, now: &[Attribute]) -> Result<()> {
    let named = named(&table.schema, &table.name);
    for (held, _) in &table.columns {
        let column = shown(quoted(&held.name), NAME_BYTES);
        let standing = now
            .iter()
            .find(|attribute| attribute.column.name == held.name);
        let Some(Attribute {
            column: standing, ..
        }) = standing
        else {
            return Err(changed(&named, &format!("its column {column} is gone")));
        };
        let retyped = CatalogColumn {
            not_null: held.not_null,
            ..standing.clone()
        } != *held;
        if retyped {
            return Err(changed(
                &named,
                &format!("its column {column} changed type"),
            ));
        }
        if held.not_null && !standing.not_null {
            return Err(changed(
                &named,
                &format!("its column {column} may hold nulls"),
            ));
        }
    }
    let held_key = table.key.iter().map(|&index| &table.columns[index].0.name);
    let now_key = key(now).into_iter().map(|index| &now[index].column.name);
    if !held_key.eq(now_key) {
        return Err(changed(&named, "its primary key changed"));
    }
    Ok(())
}

/// The refusal of `table`, which a read could no longer read whole, as `left_out` says.
fn refused(table: &Table, left_out: LeftOut) -> ConnectorError {
    let named = named(&table.schema, &table.name);
    match left_out {
        LeftOut::Schema => {
            let schema = shown(quoted(&table.schema), NAME_BYTES);
            denied(format!(
                "the role may no longer use the schema of {named}: GRANT USAGE ON SCHEMA {schema} \
                 to it"
            ))
        }
        LeftOut::Select => denied(format!(
            "the role may no longer select from {named}: GRANT SELECT ON TABLE {named} to it"
        )),
        LeftOut::RowSecurity => denied(format!(
            "row-level security binds the role on {named} since the source connected, so a read \
             would hold only the rows a policy lets the role see: give the role BYPASSRLS, or turn \
             the table's row-level security off"
        )),
        LeftOut::View => denied(format!(
            "the role may no longer run the query of the view {named}: grant what it reads to the \
             view's owner, or to the role where the view is security_invoker"
        )),
        LeftOut::Reserved | LeftOut::Partition | LeftOut::Unpopulated => {
            changed(&named, left_out.why())
        }
    }
}
