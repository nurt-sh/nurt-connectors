//! A transaction's statement refused with `55000`, told as the identity a table lacks where it is
//! that: keyed on what the transaction deletes from or updates, as its statements were planned,
//! never on the server's message, which may be translated.
//!
//! A commit, a discard, an abandon, a schema change and a table writer's readying note each table
//! they delete from or update as they plan its statements, with how ([`Changed`]). Postgres checks
//! a table's identity only for a statement that deletes from or updates it, and each such
//! statement of the planner's names the table and the change where it begins: `DELETE FROM` or
//! `UPDATE` and the table, or `INSERT INTO` the table with `ON CONFLICT … DO UPDATE`
//! ([`changed_by`]). So the refused statement's text says the table and the change, which are
//! told where the transaction noted them. A refusal of a statement that changes none, as a user's
//! trigger raises on an insert, stays the server's.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::fmt::Write as _;

use nurt_connector::sqlgen::{Identity, SqlDialect as _, SqlPlanner, SqlValue, Statement};
use nurt_connector::{ConnectorError, ConnectorErrorKind, PipelineId, Result};
use tokio_postgres::Client;

use super::super::super::database::Flight;
use super::super::super::dialect::Postgres;
use super::super::identities::give;
use super::super::{begin, pipeline_lock, schema_lock};
use super::{Exposed, IDENTITY_PENDING, changing, exposures, taken_by, taken_from};
use crate::connect::{Statements, failed};

/// How a transaction changes a table's rows: Postgres checks a table's identity for these alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::destination) enum Change {
    /// It deletes rows, which a publication of deletes takes.
    Delete,
    /// It updates rows, which a publication of updates takes.
    Update,
}

impl Change {
    /// The flag of the publication `_nurt_p` that takes this change.
    const fn published(self) -> &'static str {
        match self {
            Self::Delete => "_nurt_p.pubdelete",
            Self::Update => "_nurt_p.pubupdate",
        }
    }
}

/// What a transaction deletes from or updates, as its statements are planned: each table, named
/// as the planner names it, and how.
#[derive(Debug, Default)]
pub(in crate::destination::session) struct Changed(BTreeSet<(String, Change)>);

impl Changed {
    /// Notes that the transaction makes `change` in `table`.
    pub(in crate::destination::session) fn note(&mut self, table: &str, change: Change) {
        self.0.insert((table.to_owned(), change));
    }

    /// Whether the transaction was noted to make `made`'s change in its table.
    fn holds(&self, made: &(String, Change)) -> bool {
        self.0.contains(made)
    }
}

/// The table the statement `sql`, one of the planner's, deletes from or updates, and how, read
/// from how it begins: `DELETE FROM` or `UPDATE` and the table, or `INSERT INTO` the table where
/// a conflict updates the row it meets, the table named as `dialect` quotes a name, or bare, as
/// the catalog's are; none where it begins otherwise.
pub(in crate::destination) fn changed_by(dialect: Postgres, sql: &str) -> Option<(String, Change)> {
    let shapes = [
        ("DELETE FROM ", Change::Delete),
        ("UPDATE ", Change::Update),
        ("INSERT INTO ", Change::Update),
    ];
    let (verb, change) = shapes
        .into_iter()
        .find(|(verb, _)| sql.starts_with(*verb))?;
    let (table, rest) = named(dialect, &sql[verb.len()..])?;
    if verb == "INSERT INTO " {
        // An insert changes a row only where a conflict updates the row it meets, which the
        // statement's words outside the names it quotes say.
        let words = unquoted(rest);
        if !(words.contains(" ON CONFLICT (") && words.contains(") DO UPDATE SET ")) {
            return None;
        }
    }
    (rest.is_empty() || rest.starts_with(' ')).then_some((table, change))
}

/// The name `text` begins with, quoted as `dialect` quotes one or bare, and what follows it.
fn named(dialect: Postgres, text: &str) -> Option<(String, &str)> {
    if text.starts_with('"') {
        // The name ends at the first quote that is not doubled.
        let mut end = 1;
        loop {
            let at = end + text[end..].find('"')?;
            if text[at + 1..].starts_with('"') {
                end = at + 2;
                continue;
            }
            let name = text[1..at].replace("\"\"", "\"");
            return (dialect.quote(&name) == text[..=at]).then(|| (name, &text[at + 1..]));
        }
    }
    let end = text
        .find(|c: char| !(c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'))
        .unwrap_or(text.len());
    (end > 0).then(|| (text[..end].to_owned(), &text[end..]))
}

/// `sql` with what each quoted name holds left out, so that a word found in it is the
/// statement's, never a column's.
fn unquoted(sql: &str) -> String {
    let mut words = String::with_capacity(sql.len());
    let mut quoted = false;
    for character in sql.chars() {
        if character == '"' {
            quoted = !quoted;
            words.push(character);
        } else if !quoted {
            words.push(character);
        }
    }
    words
}

/// What `failed`, the error a transaction of `pipeline`'s session in `schema` ended with as the
/// server refused its statement `sql` with `55000`, comes to, `changed` being what the transaction
/// deletes from or updates, read on `client` beside `kept` once the transaction ended.
///
/// Where the statement makes a change the transaction noted in a table that a publication of that
/// change takes without an identity, the refusal is that table's, `failed` its source:
/// `identity_pending` where the table has the default identity, which is given it here where it
/// can be locked at once, and `publication_needs_identity` where a user took it. Otherwise, or
/// where the read of it fails, it is `failed`.
pub(in crate::destination::session) async fn classified(
    client: &mut Client,
    kept: &Statements,
    planner: &SqlPlanner<Postgres>,
    (schema, pipeline): (&str, &PipelineId),
    (changed, sql): (&Changed, &str),
    failed: ConnectorError,
) -> ConnectorError {
    let made = changed_by(*planner.dialect(), sql).filter(|made| changed.holds(made));
    let Some(made) = made else {
        return failed;
    };
    match refusal(client, kept, planner, (schema, pipeline), &made).await {
        Ok(Some(refusal)) => refusal.with_source(failed),
        Ok(None) => failed,
        Err(error) => {
            tracing::debug!(
                kind = ?error.kind(),
                code = error.code().unwrap_or("none"),
                "the table a refused change names could not be read, so the refusal is the \
                 server's own"
            );
            failed
        }
    }
}

/// The refusal [`classified`] tells of `made`, the table the refused statement changes and how,
/// read in a transaction of its own under the pipeline's lock and the schema's, in which the table
/// is given an identity where it has the default one and can be locked at once; none where no
/// publication of the change takes it without one.
async fn refusal(
    client: &mut Client,
    kept: &Statements,
    planner: &SqlPlanner<Postgres>,
    (schema, pipeline): (&str, &PipelineId),
    (table, change): &(String, Change),
) -> Result<Option<ConnectorError>> {
    let tx = begin(client, kept).await?;
    let mut reading = Flight::default();
    reading.run_kept(pipeline_lock(schema, pipeline));
    reading.run_kept(schema_lock(schema));
    let changed = format!(
        "({} AND _nurt_c.relname = $1::pg_catalog.text)",
        change.published()
    );
    let place = reading.query(taken_by(&changed, vec![SqlValue::Text(table.clone())]));
    let exposed = exposures(&reading.send(&tx).await?.rows(place))?;
    let (left, taken): (Vec<&Exposed>, Vec<&Exposed>) =
        exposed.iter().partition(|exposed| exposed.pending);
    if !left.is_empty() {
        let dialect = planner.dialect();
        let identities: Vec<Identity> = dialect
            .identify(&dialect.quote(table))
            .map(|sql| Identity {
                table: table.clone(),
                statement: Statement {
                    sql,
                    params: Vec::new(),
                },
            })
            .into_iter()
            .collect();
        let identifiable = !identities.is_empty();
        let held = give(&tx, planner, identities).await?;
        tx.commit()
            .await
            .map_err(failed("giving a table an identity"))?;
        let mut message = format!(
            "{}, which had no replica identity, so Postgres refused the change, which the engine \
             tries again",
            changing(&left)
        );
        if held.is_empty() {
            if identifiable {
                write!(message, "; this session gave {table} one")
                    .expect("a string takes what is written");
            }
        } else {
            write!(
                message,
                "; another session held a lock on {table}, left without one"
            )
            .expect("a string takes what is written");
        }
        let pending = ConnectorError::new(ConnectorErrorKind::Transient, message);
        return Ok(Some(pending.with_code(IDENTITY_PENDING)));
    }
    if taken.is_empty() {
        return Ok(None);
    }
    Ok(Some(taken_from(*planner.dialect(), schema, &taken)))
}
