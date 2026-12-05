//! What a publication asks of the tables it publishes: Postgres refuses to delete from, or update,
//! a table a publication publishes deletes or updates of where the table has no replica identity,
//! whatever the server's `wal_level`.
//!
//! Every table the destination creates has one, all its columns, and an open gives one to each
//! table of its pipeline a database made before holds without it, but a table another session
//! holds a lock on ([`identities`](super::identities)). A table of the destination's that still
//! has none, where a publication takes what the destination changes in it, is refused as one of
//! two:
//! - the open left it to a later one: `Transient`, coded `identity_pending`, which the engine
//!   answers by opening again, which gives it one;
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
//! What a check cannot see, Postgres refuses with `55000` as a commit, a discard or an abandon
//! changes the table: the children a nested merge's roots replaced, from a child table no table
//! writer of opened in the session; the rows emptying a replaced table deletes, where its load
//! staged nothing; and any change under a publication made, or of a table whose identity was
//! taken, after the check. Postgres names the table only in its message, so a transaction it
//! refused so is followed by the same read, of the pipeline's tables and the catalog's: the
//! refusal is told as one of the two above, and a table with the default identity is first given
//! one where it can be locked at once, since the engine sends a commit answered transiently again
//! on the same session, which opens nothing. Where nothing matches, or that read fails, the
//! refusal is the server's error, `Internal`.
//!
//! What a publication publishes is read from its catalogs, never from the view
//! `pg_publication_tables`: Postgres 18 and 19, though not 15, lock each table the view lists as
//! it is read, so a read of it would wait for any session that holds one exclusively.
//!
//! What is not modelled: a publication's row filter or column list, which ask more of an identity
//! than that it is there; a partition, published through its root, which the destination never
//! makes; and an unlogged table, whose deletes Postgres never checks, which is still refused.

#[cfg(test)]
mod tests;

use nurt_connector::sqlgen::{SqlDialect as _, SqlPlanner, SqlValue, Statement, TABLE_PREFIX};
use nurt_connector::{ConnectorError, ConnectorErrorKind, PipelineId, Result, TableRef};
use tokio_postgres::Client;

use super::super::database::{Flight, Tx, integer, query, text};
use super::super::dialect::{CURRENT_SCHEMA, DEFAULT_IDENTITY, Postgres};
use super::identities::{give, planned};
use super::{begin, pipeline_lock, schema_lock};
use crate::connect::{Statements, failed};

/// The code of a publication whose deletes or updates Postgres refuses to make in a table whose
/// replica identity a user took.
const PUBLICATION_NEEDS_IDENTITY: &str = "publication_needs_identity";

/// The code of a table left without a replica identity, which a later open gives it.
const IDENTITY_PENDING: &str = "identity_pending";

/// The catalog tables the destination updates rows of: each pipeline's fence row, at every open
/// and every commit, and a table's registration, which readying a replaced table's next
/// generation writes again.
const UPDATED: [&str; 2] = ["_nurt_epochs", "_nurt_tables"];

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
        .filter(|table| !table.pending && table.table.starts_with(TABLE_PREFIX))
        .collect();
    if taken.is_empty() {
        return Ok(());
    }
    Err(taken_from(dialect, schema, &taken))
}

/// Refuses `pipeline`'s open where `exposed` holds a table of the destination's own of the
/// pipeline's that the open left without an identity, as another session held a lock on it: a
/// `Transient` error coded `identity_pending`, which the next open, retried, gives it.
pub(super) async fn pending(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    exposed: &[Exposed],
) -> Result<()> {
    let own = |table: &&Exposed| table.pending && table.table.starts_with(TABLE_PREFIX);
    let lacking: Vec<Vec<SqlValue>> = exposed
        .iter()
        .filter(own)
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
    let left: Vec<&Exposed> = exposed
        .iter()
        .filter(own)
        .filter(|table| kept.contains(&table.table))
        .collect();
    if left.is_empty() {
        return Ok(());
    }
    Err(ConnectorError::new(
        ConnectorErrorKind::Transient,
        format!(
            "{}, which have no replica identity yet: another session held a lock on each as this \
             open gave the pipeline's tables theirs, and a later open gives them one",
            changing(&left)
        ),
    )
    .with_code(IDENTITY_PENDING))
}

/// What `failed`, the error a transaction of `pipeline`'s session in `schema` ended with as the
/// server refused one of its statements with `55000`, comes to, read on `client` beside `kept`
/// once that transaction ended: the refusal of a table of the pipeline's, or of the catalog's,
/// that a publication takes the deletes or updates of without a replica identity, as the module
/// tells it, or `failed` where there is none, or the read fails.
pub(super) async fn classified(
    client: &mut Client,
    kept: &Statements,
    planner: &SqlPlanner<Postgres>,
    (schema, pipeline): (&str, &PipelineId),
    failed: ConnectorError,
) -> ConnectorError {
    match refusal(client, kept, planner, (schema, pipeline)).await {
        Ok(Some(refusal)) => refusal,
        Ok(None) | Err(_) => failed,
    }
}

/// The refusal [`classified`] tells, read in a transaction of its own under the pipeline's lock
/// and the schema's, in which a table of the pipeline's with the default identity is given one
/// where it can be locked at once, so a commit sent again on the session lands; none where no
/// table matches.
async fn refusal(
    client: &mut Client,
    kept: &Statements,
    planner: &SqlPlanner<Postgres>,
    (schema, pipeline): (&str, &PipelineId),
) -> Result<Option<ConnectorError>> {
    let tx = begin(client, kept).await?;
    let mut reading = Flight::default();
    reading.run_kept(pipeline_lock(schema, pipeline));
    reading.run_kept(schema_lock(schema));
    let changed = "(_nurt_p.pubdelete OR _nurt_p.pubupdate)";
    let place = reading.query(taken_by(changed, Vec::new()));
    let exposed = exposures(&reading.send(&tx).await?.rows(place))?;
    if exposed.is_empty() {
        return Ok(None);
    }
    let lacking: Vec<Vec<SqlValue>> = exposed
        .iter()
        .map(|table| vec![SqlValue::Text(table.table.clone())])
        .collect();
    let identities = planned(&tx, planner, pipeline, &lacking).await?;
    let catalog = planner.catalog();
    let theirs = exposed.iter().filter(|table| {
        catalog.contains(&table.table.as_str())
            || identities
                .iter()
                .any(|identity| identity.table == table.table)
    });
    let (left, taken): (Vec<&Exposed>, Vec<&Exposed>) = theirs.partition(|table| table.pending);
    if !left.is_empty() {
        let given = identities.into_iter().filter(|identity| {
            let named = |table: &&Exposed| table.table == identity.table;
            left.iter().any(named)
        });
        let held = give(&tx, planner, given.collect()).await?;
        tx.commit()
            .await
            .map_err(failed("giving tables an identity"))?;
        let message = format!(
            "{}, which had no replica identity, so Postgres refused the change: this session \
             gave one to each table no other session held a lock on, so the change sent again \
             lands{}",
            changing(&left),
            if held.is_empty() {
                String::new()
            } else {
                format!(", and a later open gives one to {}", held.join(", "))
            }
        );
        let pending = ConnectorError::new(ConnectorErrorKind::Transient, message);
        return Ok(Some(pending.with_code(IDENTITY_PENDING)));
    }
    if taken.is_empty() {
        return Ok(None);
    }
    Ok(Some(taken_from(*planner.dialect(), schema, &taken)))
}

/// Refuses `table` where it merges, and a publication publishes what a commit changes in its
/// target, which `planner` names in `schema`, and the target has no replica identity: the updates
/// of a table that keeps history, which close its versions, and the deletes of any other, which
/// remove the rows a merge replaces.
///
/// A target an open left without one is refused as retryable: the engine answers a table
/// writer's failure by opening again, which gives it one. One a user took the identity of is
/// refused with the statement that gives it one.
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
        remedy(*planner.dialect(), schema, &target)
    ))
    .with_code(PUBLICATION_NEEDS_IDENTITY))
}

/// The refusal of `taken`, tables of `schema` whose replica identity a user took, each told the
/// statement, which `dialect` quotes, that gives it one: `Config`, coded
/// `publication_needs_identity`.
fn taken_from(dialect: Postgres, schema: &str, taken: &[&Exposed]) -> ConnectorError {
    let mut remedies: Vec<String> = taken
        .iter()
        .map(|table| remedy(dialect, schema, &table.table))
        .collect();
    remedies.dedup();
    ConnectorError::config(format!(
        "{}, whose replica identity was taken from them, so Postgres refuses to make those \
         changes: give each one, as {} does",
        changing(taken),
        remedies.join("; ")
    ))
    .with_code(PUBLICATION_NEEDS_IDENTITY)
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
    let mut quoted: Vec<String> = names.iter().map(|name| format!("{name:?}")).collect();
    quoted.sort();
    quoted.dedup();
    match &quoted[..] {
        [one] => format!("the publication {one} publishes"),
        _ => format!("the publications {} publish", quoted.join(", ")),
    }
}
