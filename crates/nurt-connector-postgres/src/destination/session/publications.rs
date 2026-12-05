//! What a publication asks of the tables it publishes: Postgres refuses to delete from, or update,
//! a table a publication publishes deletes or updates of where the table has no replica identity,
//! whatever the server's `wal_level`.
//!
//! The destination's staging tables, tombstones and segments catalog have no key, and every
//! commit, discard and change merge deletes from them; a merge deletes the rows it replaces from
//! its table, and history updates the versions it closes. Each refusal is a `Config` error coded
//! `publication_needs_identity`, made before anything is staged.
//!
//! What a publication publishes is read from its catalogs, never from the view
//! `pg_publication_tables`: Postgres 18 and 19, though not 15, lock each table the view lists as
//! it is read, so a read of it would wait for any session that holds one exclusively.
//!
//! Three deletes are not checked, and fail as the server's error, `Internal` and `55000`, where a
//! publication of deletes takes their table without an identity, until the engine gives every
//! table it creates one:
//! - every commit's, under a publication made after the session opened;
//! - a commit's delete of the children a nested merge's root replaced, from a child table that
//!   staged nothing in the session, so that no table writer of it opened;
//! - the delete that empties a replaced table where its load staged nothing.
//!
//! What is not modelled: a publication's row filter or column list, which ask more of an identity
//! than that it is there; a partition, published through its root, which the destination never
//! makes; and an unlogged table, whose deletes Postgres never checks, which a publication of every
//! table or of the schema is still refused over.

#[cfg(test)]
mod tests;

use nurt_connector::sqlgen::{SqlDialect as _, SqlPlanner, SqlValue, Statement, TABLE_PREFIX};
use nurt_connector::{ConnectorError, Result, TableRef};
use tokio_postgres::Transaction;

use super::super::database::{query, text};
use super::super::dialect::{CURRENT_SCHEMA, Postgres};

/// The code of a publication whose deletes or updates Postgres refuses to make in a table without
/// a replica identity.
const PUBLICATION_NEEDS_IDENTITY: &str = "publication_needs_identity";

/// Whether the table `_nurt_c` has a replica identity: all of its columns, its primary key where
/// it takes the default, or the index it names, a key or index Postgres checks at once and that
/// is valid; one that names nothing, or whose index is gone, has none.
const IDENTIFIED: &str = "(_nurt_c.relreplident = 'f' OR EXISTS (\
                          SELECT 1 FROM pg_catalog.pg_index _nurt_i \
                          WHERE _nurt_i.indrelid = _nurt_c.oid \
                          AND _nurt_i.indimmediate AND _nurt_i.indisvalid \
                          AND CASE _nurt_c.relreplident \
                          WHEN 'd' THEN _nurt_i.indisprimary \
                          WHEN 'i' THEN _nurt_i.indisreplident ELSE false END))";

/// Refuses `schema` where a publication publishes deletes from the tables the destination keeps
/// in it: one of every table or of the schema, which takes each staging table as it is made, or
/// one that names a table the destination keeps that has no replica identity, which is told to
/// drop it; `dialect` quotes the names the refusal gives.
pub(super) async fn replicable(
    tx: &Transaction<'_>,
    dialect: &Postgres,
    schema: &str,
) -> Result<()> {
    // Rows of a publication and the table of the destination's it names, or no table where it
    // publishes every table or the schema.
    let asked = Statement {
        sql: format!(
            "SELECT _nurt_p.pubname::pg_catalog.text, NULL::pg_catalog.text \
             FROM pg_catalog.pg_publication _nurt_p \
             WHERE _nurt_p.pubdelete AND (_nurt_p.puballtables \
             OR EXISTS (SELECT 1 FROM pg_catalog.pg_publication_namespace _nurt_s \
                        JOIN pg_catalog.pg_namespace _nurt_n ON _nurt_n.oid = _nurt_s.pnnspid \
                        WHERE _nurt_s.pnpubid = _nurt_p.oid \
                        AND _nurt_n.nspname = $1::pg_catalog.text)) \
             UNION ALL \
             SELECT _nurt_p.pubname::pg_catalog.text, _nurt_c.relname::pg_catalog.text \
             FROM pg_catalog.pg_publication _nurt_p \
             JOIN pg_catalog.pg_publication_rel _nurt_r ON _nurt_r.prpubid = _nurt_p.oid \
             JOIN pg_catalog.pg_class _nurt_c ON _nurt_c.oid = _nurt_r.prrelid \
             JOIN pg_catalog.pg_namespace _nurt_n ON _nurt_n.oid = _nurt_c.relnamespace \
             WHERE _nurt_p.pubdelete AND NOT _nurt_p.puballtables \
             AND _nurt_n.nspname = $1::pg_catalog.text \
             AND pg_catalog.starts_with(_nurt_c.relname::pg_catalog.text, $2::pg_catalog.text) \
             AND NOT {IDENTIFIED} \
             ORDER BY 1, 2"
        ),
        params: vec![
            SqlValue::Text(schema.to_owned()),
            SqlValue::Text(TABLE_PREFIX.to_owned()),
        ],
    };
    let (mut whole, mut named) = (Vec::new(), Vec::new());
    for row in query(tx, &asked).await? {
        match &row[..] {
            [publication, SqlValue::Null] => whole.push(text(publication)?),
            [publication, table] => named.push((text(publication)?, text(table)?)),
            _ => {
                return Err(ConnectorError::internal(
                    "a publication's row is not its name and a table",
                ));
            }
        }
    }
    match unreplicable(*dialect, schema, &whole, &named) {
        Some(refusal) => Err(ConnectorError::config(refusal).with_code(PUBLICATION_NEEDS_IDENTITY)),
        None => Ok(()),
    }
}

/// Why no commit can land in `schema` where the publications `whole` publish deletes from every
/// table of it, and those of `named`, each a publication and a table the destination keeps there,
/// from a table without a replica identity; none where neither lists one.
///
/// A publication of every table or of the schema is told to publish another way, and one that
/// names a table of the destination's to drop it, in the statement `dialect` quotes.
fn unreplicable(
    dialect: Postgres,
    schema: &str,
    whole: &[String],
    named: &[(String, String)],
) -> Option<String> {
    if !whole.is_empty() {
        return Some(format!(
            "{} deletes from every table of the schema {schema:?}, the staging tables the \
             destination makes in it included, which have no replica identity, so Postgres would \
             refuse every commit: publish the tables to replicate by name, or by schemas that \
             leave {schema:?} out, or publish no deletes",
            publishing(whole)
        ));
    }
    if named.is_empty() {
        return None;
    }
    let publications: Vec<String> = named.iter().map(|(name, _)| name.clone()).collect();
    let dropped: Vec<String> = named
        .iter()
        .map(|(name, table)| {
            format!(
                "ALTER PUBLICATION {} DROP TABLE {}.{}",
                dialect.quote(name),
                dialect.quote(schema),
                dialect.quote(table)
            )
        })
        .collect();
    Some(format!(
        "{} deletes from tables the destination keeps in the schema {schema:?}, which have no \
         replica identity, so Postgres would refuse every commit: drop each from its publication, \
         as {} does",
        publishing(&publications),
        dropped.join("; ")
    ))
}

/// Refuses `table` where it merges, and a publication publishes what a commit changes in its
/// target, which `planner` names in `schema`, and the target has no replica identity: the updates
/// of a table that keeps history, which close its versions, and the deletes of any other, which
/// remove the rows a merge replaces.
pub(super) async fn identified(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    schema: &str,
    table: &TableRef,
) -> Result<()> {
    let Some(key) = &table.merge else {
        return Ok(());
    };
    let (published, changes) = if key.history.is_some() {
        ("pubupdate", "updates")
    } else {
        ("pubdelete", "deletes")
    };
    let target = planner.target(table);
    // A publication of every table lists in `pg_publication_rel` the tables it leaves out, as
    // Postgres 19's `EXCEPT` does; any other lists those it names.
    let listed = "EXISTS (SELECT 1 FROM pg_catalog.pg_publication_rel _nurt_r \
                  WHERE _nurt_r.prpubid = _nurt_p.oid AND _nurt_r.prrelid = _nurt_c.oid)";
    let asked = Statement {
        sql: format!(
            "SELECT _nurt_p.pubname::pg_catalog.text FROM pg_catalog.pg_publication _nurt_p \
             CROSS JOIN pg_catalog.pg_class _nurt_c \
             WHERE _nurt_c.relname = $1::pg_catalog.text \
             AND _nurt_c.relnamespace = {CURRENT_SCHEMA} \
             AND _nurt_p.{published} \
             AND CASE WHEN _nurt_p.puballtables THEN NOT {listed} \
             ELSE {listed} OR EXISTS (SELECT 1 FROM pg_catalog.pg_publication_namespace _nurt_s \
                                      WHERE _nurt_s.pnpubid = _nurt_p.oid \
                                      AND _nurt_s.pnnspid = _nurt_c.relnamespace) END \
             AND NOT {IDENTIFIED} \
             ORDER BY 1"
        ),
        params: vec![SqlValue::Text(target.clone())],
    };
    let mut publications = Vec::new();
    for row in query(tx, &asked).await? {
        match &row[..] {
            [name] => publications.push(text(name)?),
            _ => {
                return Err(ConnectorError::internal(
                    "a publication's row is not its name",
                ));
            }
        }
    }
    if publications.is_empty() {
        return Ok(());
    }
    let dialect = planner.dialect();
    Err(ConnectorError::config(format!(
        "table {}: {} the {changes} a commit makes in it, and it has no replica identity, so \
         Postgres would refuse the commit: give it one, as ALTER TABLE {}.{} REPLICA IDENTITY \
         FULL does, or leave it out of the publication",
        table.name,
        publishing(&publications),
        dialect.quote(schema),
        dialect.quote(&target)
    ))
    .with_code(PUBLICATION_NEEDS_IDENTITY))
}

/// The publications `names` as the subject of a sentence about what they publish, each named
/// once.
fn publishing(names: &[String]) -> String {
    let mut quoted: Vec<String> = names.iter().map(|name| format!("{name:?}")).collect();
    quoted.dedup();
    match &quoted[..] {
        [one] => format!("the publication {one} publishes"),
        _ => format!("the publications {} publish", quoted.join(", ")),
    }
}
