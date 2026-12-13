//! What a publication asks of the tables it publishes: Postgres refuses to delete from, or update,
//! a table a publication publishes deletes or updates of where the table has no replica identity,
//! whatever the server's `wal_level`.
//!
//! Every table the destination creates has one, all its columns, and an open gives one to each
//! table of its pipeline a database made before holds without it, but a table another session
//! holds a lock on ([`identities`](super::identities)), as an autovacuum of the table does, which
//! an open's lock never waits for, so never makes yield. A table of the destination's that still
//! has none, where a publication takes what the destination changes in it, is refused as one of
//! two:
//! - the open left it to a later one: `Transient`, coded `identity_pending`, which the engine
//!   answers by opening again, which gives it one, with the statement that gives it one now, which
//!   waits for the lock;
//! - a user took it, giving it `NOTHING`, or an index that is gone or not valid, or a key Postgres
//!   checks only as a transaction ends: `Config`, coded `publication_needs_identity`, with the
//!   statement that gives it one.
//!
//! The tables of the destination's own, which every pipeline's commits and discards delete from,
//! and of which it updates `_nurt_epochs` and `_nurt_tables`, are refused by `check` and every
//! open before anything is discarded, the open's own only where the open left them. A target is
//! refused as its table writer opens, which knows what a commit changes in it, a merge's deletes
//! or history's updates, so that no refusal ends a run whose commits would land.
//!
//! What a check cannot see, Postgres refuses with `55000` as a commit, a discard, an abandon, a
//! schema change or a table writer's readying deletes from or updates the table: the children a
//! nested merge's roots replaced, from a child table no table writer of opened in the session;
//! the rows ending a replaced table's generation deletes from it, where the generation's table
//! does not stand; a table's registration, which a conflict updates; and any change under a
//! publication made, or of a table whose identity was taken, after the check. Postgres names the
//! table only in its message, which may be translated, so the refusal is told by the refused
//! statement instead, the connector's own ([`refused`]): the table and the change it names where
//! it begins. Where a publication of that change takes the table without an identity, the refusal
//! is told as one of the two above, the server's error its source; a table with the default
//! identity is first given one where it can be locked at once, since the engine sends a commit
//! answered transiently again on the same session, which opens nothing. Otherwise, or where the
//! read of it fails, the refusal is the server's error, `Internal`: so too where another session
//! gave the table its identity between the refusal and the read, though the commit sent again
//! would land.
//!
//! What a publication publishes is read from its catalogs, never from the view
//! `pg_publication_tables`: Postgres 18 and 19, though not 15, lock each table the view lists as
//! it is read, so a read of it would wait for any session that holds one exclusively.
//!
//! What is not modelled: a publication's row filter or column list, which ask more of an identity
//! than that it is there; a partition, published through its root, which the destination never
//! makes; and an unlogged table, whose deletes Postgres never checks, which is still refused.

mod refused;
#[cfg(test)]
mod tests;

use nurt_connector::sqlgen::{
    CATALOG_EPOCHS, CATALOG_TABLES, SqlDialect as _, SqlPlanner, SqlValue, Statement,
};
use nurt_connector::{
    ConnectorError, ConnectorErrorKind, PipelineId, RESERVED_PREFIX, Result, TableRef, in_quotes,
};

use super::super::database::{Tx, integer, query, text};
use super::super::dialect::{CURRENT_SCHEMA, DEFAULT_IDENTITY, Postgres};
use super::identities::{Readable, planned};
pub(super) use refused::classified;
#[cfg(test)]
pub(in crate::destination) use refused::{Change, Changed, changed_by};

/// The code of a publication whose deletes or updates Postgres refuses to make in a table whose
/// replica identity a user took.
const PUBLICATION_NEEDS_IDENTITY: &str = "publication_needs_identity";

/// The code of a table left without a replica identity, which a later open gives it.
const IDENTITY_PENDING: &str = "identity_pending";

/// The catalog tables the destination updates rows of: each pipeline's fence row, at every open
/// and every commit, and a table's registration, which readying a replaced table's next
/// generation writes again.
const UPDATED: [&str; 2] = [CATALOG_EPOCHS, CATALOG_TABLES];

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

/// Whether the publication `_nurt_p` takes the table `_nurt_c`: one of every table takes those it
/// does not list, as Postgres 19's `EXCEPT` lists them, and any other those it lists and those of
/// the schemas it names.
const TAKES: &str = "CASE WHEN _nurt_p.puballtables THEN NOT EXISTS (\
                     SELECT 1 FROM pg_catalog.pg_publication_rel _nurt_r \
                     WHERE _nurt_r.prpubid = _nurt_p.oid AND _nurt_r.prrelid = _nurt_c.oid) \
                     ELSE EXISTS (\
                     SELECT 1 FROM pg_catalog.pg_publication_rel _nurt_r \
                     WHERE _nurt_r.prpubid = _nurt_p.oid AND _nurt_r.prrelid = _nurt_c.oid) \
                     OR EXISTS (SELECT 1 FROM pg_catalog.pg_publication_namespace _nurt_s \
                     WHERE _nurt_s.pnpubid = _nurt_p.oid \
                     AND _nurt_s.pnnspid = _nurt_c.relnamespace) END";

/// A table of the current schema without a replica identity that a publication takes what the
/// destination changes in, once for each such publication.
#[derive(Debug)]
pub(in crate::destination) struct Exposed {
    /// The publication's name.
    publication: String,
    /// The table's name.
    table: String,
    /// Whether it has the default identity and no key, which an open gives one.
    pending: bool,
}

/// Each table of the current schema without a replica identity that a publication takes the
/// deletes of, or the updates of where it is a catalog table the destination updates, by table
/// and then publication.
pub(super) async fn exposed(tx: &Tx<'_>) -> Result<Vec<Exposed>> {
    let changed = "(_nurt_p.pubdelete OR (_nurt_p.pubupdate \
                   AND _nurt_c.relname IN ($1::pg_catalog.text, $2::pg_catalog.text)))";
    let updated = UPDATED.map(|table| SqlValue::Text(table.to_owned()));
    exposures(&query(tx, &taken_by(changed, updated.to_vec())).await?)
}

/// The query of each table of the current schema without a replica identity that a publication
/// takes, where `changed`, which binds `params`, holds of the publication `_nurt_p` and the table
/// `_nurt_c`: as rows of the publication's name, the table's and 1 where the table has the default
/// identity and no key, by table and then publication.
fn taken_by(changed: &str, params: Vec<SqlValue>) -> Statement {
    Statement {
        sql: format!(
            "SELECT _nurt_p.pubname::pg_catalog.text, _nurt_c.relname::pg_catalog.text, \
             CASE WHEN {DEFAULT_IDENTITY} THEN 1 ELSE 0 END \
             FROM pg_catalog.pg_publication _nurt_p CROSS JOIN pg_catalog.pg_class _nurt_c \
             WHERE _nurt_c.relnamespace = {CURRENT_SCHEMA} AND _nurt_c.relkind = 'r' \
             AND {changed} AND {TAKES} AND NOT {IDENTIFIED} \
             ORDER BY 2, 1"
        ),
        params,
    }
}

/// The tables `rows`, the rows of a [`taken_by`] query, list.
fn exposures(rows: &[Vec<SqlValue>]) -> Result<Vec<Exposed>> {
    let mut exposed = Vec::with_capacity(rows.len());
    for row in rows {
        let [publication, table, pending] = &row[..] else {
            return Err(ConnectorError::internal(
                "a published table's row is not its publication, its name and whether an open \
                 gives it an identity",
            ));
        };
        exposed.push(Exposed {
            publication: text(publication)?,
            table: text(table)?,
            pending: integer(pending)? == 1,
        });
    }
    Ok(exposed)
}

/// Refuses `schema` where `exposed` holds a table of the destination's own whose identity a user
/// took, which no open gives back; `dialect` quotes the statements the refusal gives.
pub(super) fn replicable(dialect: Postgres, schema: &str, exposed: &[Exposed]) -> Result<()> {
    let taken: Vec<&Exposed> = exposed
        .iter()
        .filter(|table| !table.pending && table.table.starts_with(RESERVED_PREFIX))
        .collect();
    if taken.is_empty() {
        return Ok(());
    }
    Err(taken_from(dialect, schema, &taken))
}

/// Refuses `pipeline`'s open, in `schema`, where `exposed` holds a table of the destination's own
/// of the pipeline's that the open left without an identity, as another session held a lock on
/// it: a `Transient` error coded `identity_pending`, which the next open, retried, gives it, its
/// hint the statements that give them one now.
pub(super) async fn pending(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (schema, pipeline): (&str, &PipelineId),
    exposed: &[Exposed],
) -> Result<()> {
    let own = |table: &&Exposed| table.pending && table.table.starts_with(RESERVED_PREFIX);
    let lacking: Vec<Vec<SqlValue>> = exposed
        .iter()
        .filter(own)
        .map(|table| vec![SqlValue::Text(table.table.clone())])
        .collect();
    if lacking.is_empty() {
        return Ok(());
    }
    let kept: Vec<String> = planned(tx, planner, pipeline, &lacking, Readable::BOTH)
        .await?
        .into_iter()
        .map(|identity| identity.table)
        .collect();
    let left: Vec<&Exposed> = exposed
        .iter()
        .filter(own)
        .filter(|table| kept.contains(&table.table))
        .collect();
    if left.is_empty() {
        return Ok(());
    }
    let tables: Vec<&str> = left.iter().map(|table| table.table.as_str()).collect();
    Err(ConnectorError::new(
        ConnectorErrorKind::Transient,
        format!(
            "{}, which have no replica identity yet: another session held a lock on each as this \
             open gave the pipeline's tables theirs, and a later open gives them one",
            changing(&left),
        ),
    )
    .with_code(IDENTITY_PENDING)
    .with_hint(by_hand(*planner.dialect(), schema, &tables)))
}

/// How to give each of `tables`, of `schema`, its replica identity now, `dialect` quoting the
/// statements, as a refusal's hint: unlike an open, which leaves a table in use alone, each
/// statement waits for its table's lock, which an ordinary autovacuum that holds it gives up, and
/// every later reader and writer of the table queues behind it as it waits, so it is run under a
/// short `lock_timeout`, again until it lands.
fn by_hand(dialect: Postgres, schema: &str, tables: &[&str]) -> String {
    let mut remedies: Vec<String> = tables
        .iter()
        .map(|table| remedy(dialect, schema, table))
        .collect();
    remedies.dedup();
    format!(
        "to give one now, run {} after SET lock_timeout = '1s', again until it lands: each waits \
         for its table's lock, which an autovacuum holding it gives up, but for one that prevents \
         wraparound, and every later reader and writer of the table queues behind it as it waits",
        remedies.join("; ")
    )
}

/// Refuses `table` where it merges, and a publication publishes what a commit changes in its
/// target, which `planner` names in `schema`, and the target has no replica identity: the updates
/// of a table that keeps history, which close its versions, and the deletes of any other, which
/// remove the rows a merge replaces.
///
/// A target an open left without one is refused as retryable: the engine answers a table
/// writer's failure by opening again, which gives it one where nothing holds it then, and the
/// refusal's hint gives the statement that waits for the lock. One a user took the identity of is
/// refused with the statement that gives it one as its hint.
pub(super) async fn identified(
    tx: &Tx<'_>,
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
    let asked = Statement {
        sql: format!(
            "SELECT _nurt_p.pubname::pg_catalog.text, \
             CASE WHEN {DEFAULT_IDENTITY} THEN 1 ELSE 0 END \
             FROM pg_catalog.pg_publication _nurt_p \
             CROSS JOIN pg_catalog.pg_class _nurt_c \
             WHERE _nurt_c.relname = $1::pg_catalog.text \
             AND _nurt_c.relnamespace = {CURRENT_SCHEMA} \
             AND _nurt_p.{published} AND {TAKES} AND NOT {IDENTIFIED} \
             ORDER BY 1"
        ),
        params: vec![SqlValue::Text(target.clone())],
    };
    let (mut publications, mut pending) = (Vec::new(), true);
    for row in query(tx, &asked).await? {
        let [name, left] = &row[..] else {
            return Err(ConnectorError::internal(
                "a publication's row is not its name and whether an open gives the table an \
                 identity",
            ));
        };
        publications.push(text(name)?);
        pending &= integer(left)? == 1;
    }
    if publications.is_empty() {
        return Ok(());
    }
    let (publishing, dialect, name) = (publishing(&publications), *planner.dialect(), &table.name);
    if pending {
        let message = format!(
            "{publishing} the {changes} a commit makes in it, and it has no replica identity yet, \
             so Postgres would refuse the commit: the next open gives it one"
        );
        return Err(ConnectorError::new(ConnectorErrorKind::Transient, message)
            .with_subject(format_args!("table {name}"))
            .with_code(IDENTITY_PENDING)
            .with_hint(by_hand(dialect, schema, &[target.as_str()])));
    }
    let remedy = remedy(dialect, schema, &target);
    Err(ConnectorError::config(format!(
        "{publishing} the {changes} a commit makes in it, and it has no replica identity, so \
         Postgres would refuse the commit"
    ))
    .with_subject(format_args!("table {name}"))
    .with_code(PUBLICATION_NEEDS_IDENTITY)
    .with_hint(format!(
        "give it one, as {remedy} does, or leave it out of the publication"
    )))
}

/// The refusal of `taken`, tables of `schema` whose replica identity a user took, its hint the
/// statement, which `dialect` quotes, that gives each one: `Config`, coded
/// `publication_needs_identity`.
fn taken_from(dialect: Postgres, schema: &str, taken: &[&Exposed]) -> ConnectorError {
    let mut remedies: Vec<String> = taken
        .iter()
        .map(|table| remedy(dialect, schema, &table.table))
        .collect();
    remedies.dedup();
    ConnectorError::config(format!(
        "{}, whose replica identity was taken from them, so Postgres refuses to make those \
         changes",
        changing(taken),
    ))
    .with_code(PUBLICATION_NEEDS_IDENTITY)
    .with_hint(format!("give each one, as {} does", remedies.join("; ")))
}

/// The publications and the tables of `exposed`, by table and then publication, each named once,
/// as the start of a sentence: what the publications publish of the tables.
fn changing(exposed: &[&Exposed]) -> String {
    let publications: Vec<String> = exposed
        .iter()
        .map(|table| table.publication.clone())
        .collect();
    let mut tables: Vec<&str> = exposed.iter().map(|table| table.table.as_str()).collect();
    tables.dedup();
    format!(
        "{} the changes the destination makes in {}",
        publishing(&publications),
        tables.join(", ")
    )
}

/// The statement giving `table`, of `schema`, all its columns as its replica identity, its names
/// quoted as `dialect` quotes them.
fn remedy(dialect: Postgres, schema: &str, table: &str) -> String {
    format!(
        "ALTER TABLE {}.{} REPLICA IDENTITY FULL",
        dialect.quote(schema),
        dialect.quote(table)
    )
}

/// The publications `names` as the subject of a sentence about what they publish, each named
/// once.
fn publishing(names: &[String]) -> String {
    let mut quoted: Vec<String> = names.iter().map(in_quotes).collect();
    quoted.sort();
    quoted.dedup();
    match &quoted[..] {
        [one] => format!("the publication {one} publishes"),
        _ => format!("the publications {} publish", quoted.join(", ")),
    }
}
