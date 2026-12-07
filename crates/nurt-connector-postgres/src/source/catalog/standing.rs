//! What `check` finds of the tables a source found as it connected: whether each still stands as
//! it was found, and whether a read can still read it whole.

use std::collections::BTreeMap;

use nurt_connector::text::shown;
use nurt_connector::{ConnectorError, Result};
use tokio_postgres::Transaction;

use super::relations::{self, LeftOut, viewable};
use super::{
    NAME_BYTES, Table, TableConfig, TableKind, changed, denied, described, named, queries,
};
use crate::connect::{failed, quoted};

/// Refuses what of `held`, the tables a source found as it connected, no longer stands as it found
/// it, or a read could no longer read whole: one the role may no longer read, as
/// `permission_denied`, naming the grant, and one that is gone or changed, as `stream_changed`.
pub(crate) async fn holds(
    tx: &Transaction<'_>,
    held: &[&Table],
    settings: &BTreeMap<String, BTreeMap<String, TableConfig>>,
) -> Result<()> {
    let oids: Vec<u32> = held.iter().map(|table| table.oid).collect();
    let rows = tx
        .query(queries::STANDING, &[&oids])
        .await
        .map_err(failed("reading the tables"))?;
    let mut standing = Vec::with_capacity(rows.len());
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
        standing.push(relation);
    }
    let now = described(tx, standing, settings).await?;
    for (table, now) in held.iter().zip(&now) {
        if *table != now {
            let named = named(&table.schema, &table.name);
            return Err(changed(&named, "its columns or its key changed"));
        }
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
