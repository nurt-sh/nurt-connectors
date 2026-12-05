//! What a publication asks of the tables it publishes: Postgres refuses to delete from, or update,
//! a table a publication publishes deletes or updates of where the table has no replica identity,
//! whatever the server's `wal_level`.
//!
//! Every table the destination creates has one, all its columns, and an open gives one to each
//! table of its pipeline a database made before holds without it, but a table another session
//! holds a lock on ([`identities`](super::identities)). Where a publication of deletes takes a
//! table of the destination's that still has none, the refusal comes before anything is
//! discarded, as one of two:
//! - the open left it to a later one: its pipeline's open is refused as `Transient`, coded
//!   `identity_pending`, and the engine's next attempt opens again, which gives it one. A target
//!   is refused so too, though the open cannot tell whether a commit deletes from it: the refusal
//!   is retried, and ends once the table has its identity;
//! - a user took it, giving it `NOTHING`, or an index that is gone or not valid, or a key Postgres
//!   checks only as a transaction ends: a `Config` error coded `publication_needs_identity`, with
//!   the statement that gives it one, which ends the run. `check` and every open refuse the
//!   tables of the destination's own, which every pipeline's commits, discards and change merges
//!   delete from. A target is refused as its table writer opens, which knows what a commit
//!   changes in it, a merge's deletes or history's updates, so that a run an append's or a
//!   history's commits would land is not ended.
//!
//! What a publication publishes is read from its catalogs, never from the view
//! `pg_publication_tables`: Postgres 18 and 19, though not 15, lock each table the view lists as
//! it is read, so a read of it would wait for any session that holds one exclusively.
//!
//! Each check reads the publications as they are when it runs, so these deletes are not checked,
//! and fail as the server's error, `Internal` and `55000`:
//! - those from a table an open left without an identity, under a publication made after that
//!   open, until the next open gives the table one;
//! - those from a target a user took the identity of that no table writer checks: the children a
//!   nested merge's roots replaced, in a child table no table writer of opened in the session,
//!   and the delete that empties a replaced table where its load staged nothing.
//!
//! What is not modelled: a publication's row filter or column list, which ask more of an identity
//! than that it is there; a partition, published through its root, which the destination never
//! makes; and an unlogged table, whose deletes Postgres never checks, which is still refused.

#[cfg(test)]
mod tests;

use nurt_connector::sqlgen::{SqlDialect as _, SqlPlanner, SqlValue, Statement, TABLE_PREFIX};
use nurt_connector::{ConnectorError, ConnectorErrorKind, PipelineId, Result, TableRef};

use super::super::database::{Tx, integer, query, text};
use super::super::dialect::{CURRENT_SCHEMA, Postgres};
use super::identities::planned;

/// The code of a publication whose deletes or updates Postgres refuses to make in a table whose
/// replica identity a user took.
const PUBLICATION_NEEDS_IDENTITY: &str = "publication_needs_identity";

/// The code of a table an open left without a replica identity, which a later open gives it.
const IDENTITY_PENDING: &str = "identity_pending";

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

/// 1 where the table `_nurt_c` has the default identity and no primary key, as a table a database
/// made before holds, which an open gives one; 0 where a user gave it another.
const PENDING: &str = "CASE WHEN _nurt_c.relreplident = 'd' AND NOT EXISTS (\
                       SELECT 1 FROM pg_catalog.pg_index _nurt_k \
                       WHERE _nurt_k.indrelid = _nurt_c.oid AND _nurt_k.indisprimary) \
                       THEN 1 ELSE 0 END";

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

/// A table of the current schema without a replica identity that a publication of deletes takes.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::destination) struct Unidentified {
    /// The publication's name.
    publication: String,
    /// The table's name.
    table: String,
    /// Whether it has the default identity and no key, which an open gives one.
    pending: bool,
}

/// Each table of the current schema that a publication publishing deletes takes and that has no
/// replica identity, once for each such publication, by table and then publication.
pub(super) async fn unidentified(tx: &Tx<'_>) -> Result<Vec<Unidentified>> {
    let asked = Statement {
        sql: format!(
            "SELECT _nurt_p.pubname::pg_catalog.text, _nurt_c.relname::pg_catalog.text, \
             {PENDING} FROM pg_catalog.pg_publication _nurt_p \
             CROSS JOIN pg_catalog.pg_class _nurt_c \
             WHERE _nurt_c.relnamespace = {CURRENT_SCHEMA} AND _nurt_c.relkind = 'r' \
             AND _nurt_p.pubdelete AND {TAKES} AND NOT {IDENTIFIED} \
             ORDER BY 2, 1"
        ),
        params: Vec::new(),
    };
    let mut found = Vec::new();
    for row in query(tx, &asked).await? {
        let [publication, table, pending] = &row[..] else {
            return Err(ConnectorError::internal(
                "a published table's row is not its publication, its name and whether an open \
                 gives it an identity",
            ));
        };
        found.push(Unidentified {
            publication: text(publication)?,
            table: text(table)?,
            pending: integer(pending)? == 1,
        });
    }
    Ok(found)
}

/// Refuses `schema` where `unidentified` holds a table of the destination's own whose identity a
/// user took, which no open gives back; `dialect` quotes the names the refusal gives.
pub(super) fn replicable(
    dialect: Postgres,
    schema: &str,
    unidentified: &[Unidentified],
) -> Result<()> {
    let taken: Vec<&Unidentified> = unidentified
        .iter()
        .filter(|table| !table.pending && table.table.starts_with(TABLE_PREFIX))
        .collect();
    match taken_away(dialect, schema, &taken) {
        Some(refusal) => Err(ConnectorError::config(refusal).with_code(PUBLICATION_NEEDS_IDENTITY)),
        None => Ok(()),
    }
}

/// Why no commit can land in `schema` where `taken`, tables of the destination's own whose
/// identity a user took, are taken by publications of their deletes, each told the statement,
/// which `dialect` quotes, that gives it one; none where `taken` is empty.
fn taken_away(dialect: Postgres, schema: &str, taken: &[&Unidentified]) -> Option<String> {
    if taken.is_empty() {
        return None;
    }
    let publications: Vec<String> = taken
        .iter()
        .map(|table| table.publication.clone())
        .collect();
    let mut tables: Vec<&str> = taken.iter().map(|table| table.table.as_str()).collect();
    tables.dedup();
    let given: Vec<String> = tables
        .iter()
        .map(|table| identify(dialect, schema, table))
        .collect();
    Some(format!(
        "{} deletes from tables the destination keeps in the schema {schema:?} whose replica \
         identity was taken from them, so Postgres would refuse every commit: give each one, as \
         {} does",
        publishing(&publications),
        given.join("; ")
    ))
}

/// Refuses `pipeline`'s open where `unidentified` holds a table of the pipeline's that the open
/// left without an identity, which another session held a lock on as the open gave it one: a
/// `Transient` error coded `identity_pending`, which the next open, retried, gives it.
pub(super) async fn pending(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    unidentified: &[Unidentified],
) -> Result<()> {
    let lacking: Vec<Vec<SqlValue>> = unidentified
        .iter()
        .filter(|table| table.pending)
        .map(|table| vec![SqlValue::Text(table.table.clone())])
        .collect();
    if lacking.is_empty() {
        return Ok(());
    }
    let kept: Vec<String> = planned(tx, planner, pipeline, &lacking)
        .await?
        .into_iter()
        .map(|identity| identity.table)
        .collect();
    let left: Vec<&Unidentified> = unidentified
        .iter()
        .filter(|table| table.pending && kept.contains(&table.table))
        .collect();
    if left.is_empty() {
        return Ok(());
    }
    let publications: Vec<String> = left.iter().map(|table| table.publication.clone()).collect();
    let mut tables: Vec<&str> = left.iter().map(|table| table.table.as_str()).collect();
    tables.dedup();
    Err(ConnectorError::new(
        ConnectorErrorKind::Transient,
        format!(
            "{} deletes from {}, which have no replica identity yet, so Postgres would refuse \
             them: another session held a lock on each as this open gave the pipeline's tables \
             theirs, and a later open gives them one",
            publishing(&publications),
            tables.join(", ")
        ),
    )
    .with_code(IDENTITY_PENDING))
}

/// Refuses `table` where it merges, and a publication publishes what a commit changes in its
/// target, which `planner` names in `schema`, and the target has no replica identity: the updates
/// of a table that keeps history, which close its versions, and the deletes of any other, which
/// remove the rows a merge replaces.
///
/// A target an open left without one is refused as retryable, since the next open gives it one;
/// one a user took the identity of, with the statement that gives it one.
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
            "SELECT _nurt_p.pubname::pg_catalog.text, {PENDING} \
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
    let publishing = publishing(&publications);
    if pending {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Transient,
            format!(
                "table {}: {publishing} the {changes} a commit makes in it, and it has no replica \
                 identity yet, so Postgres would refuse the commit: the next open gives it one",
                table.name
            ),
        )
        .with_code(IDENTITY_PENDING));
    }
    Err(ConnectorError::config(format!(
        "table {}: {publishing} the {changes} a commit makes in it, and it has no replica \
         identity, so Postgres would refuse the commit: give it one, as {} does, or leave it out \
         of the publication",
        table.name,
        identify(*planner.dialect(), schema, &target)
    ))
    .with_code(PUBLICATION_NEEDS_IDENTITY))
}

/// The statement giving `table`, of `schema`, all its columns as its replica identity, its names
/// quoted as `dialect` quotes them.
fn identify(dialect: Postgres, schema: &str, table: &str) -> String {
    format!(
        "ALTER TABLE {}.{} REPLICA IDENTITY FULL",
        dialect.quote(schema),
        dialect.quote(table)
    )
}

/// The publications `names` as the subject of a sentence about what they publish, each named
/// once.
fn publishing(names: &[String]) -> String {
    let mut quoted: Vec<String> = names.iter().map(|name| format!("{name:?}")).collect();
    quoted.sort();
    quoted.dedup();
    match &quoted[..] {
        [one] => format!("the publication {one} publishes"),
        _ => format!("the publications {} publish", quoted.join(", ")),
    }
}
