//! Giving the tables a database made before an identity: a table the destination created before
//! its dialect gave each one all its columns as its replica identity keeps the default, which is
//! none for a table with no key, until a pipeline that keeps it opens.
//!
//! An open gives one to each table of its pipeline that lacks it, in a transaction of its own that
//! runs before the open's and does nothing else: each table the pipeline owns, whatever its write
//! mode, with its staging, its tombstones and its generation tables, as the engine's planner
//! derives them, then `_nurt_segments`. A table a user made under the name of one the pipeline
//! owns is owned, and is given one too. A table a user gave a key, or an identity other than the
//! default, keeps it. Giving one takes the table's owner, as the role is of every table it
//! created.
//!
//! The open first reads the tables of the schema without an identity, alone, outside any
//! transaction and with no lock: where there are none, as at every open of a database whose tables
//! all have one, that read is all it does.
//!
//! Changing a table's identity takes a lock that waits for every reader of the table, as a
//! report's query is, and for every flush, which `_nurt_segments` takes from every pipeline of the
//! schema: an open that waited for it would hold up every session queued behind its own lock. So
//! each table is locked without waiting, in a savepoint, and one another session holds is left to
//! a later open. A lock a savepoint took is held until its transaction ends, so this is never the
//! open's transaction, whose discard deletes from `_nurt_segments`, and the catalog's tables,
//! which every flush writes, come last.

#[cfg(test)]
mod tests;

use nurt_connector::PipelineId;
use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{CATALOG_GENERATIONS, CATALOG_OWNERS, Identity, SqlPlanner, SqlValue};
use tokio_postgres::Client;

use super::super::database::{Flight, Tx, answered_simply, query, simple, text};
use super::super::dialect::Postgres;
use super::retired::retire;
use super::{begin, pipeline_lock, schema_lock};
use crate::connect::{LOCK_TIMEOUT, Statements, failed};

/// The savepoint each table's identity is given in.
const SAVEPOINT: &str = "_nurt_identity";

/// Which of the catalog tables [`planned`] reads stand.
#[derive(Clone, Copy, Debug)]
pub(super) struct Readable {
    /// Whether the owners' table stands, which names the tables a pipeline keeps.
    owners: bool,
    /// Whether the generations' table stands, which names a replaced table's generations.
    generations: bool,
}

impl Readable {
    /// Both, as after the open's bootstrap.
    pub(super) const BOTH: Self = Self {
        owners: true,
        generations: true,
    };
}

/// Gives each table `pipeline` keeps in `schema` that a database made before holds without the
/// identity the destination gives every table it creates that identity, on `client`, beside
/// `kept`, in a transaction of its own; a table another session holds a lock on is left to a later
/// open.
///
/// The dialect's query of the tables without an identity is read first, beside its query of the
/// indexes the planner retires ([`retired`](super::retired)), alone, in one round trip; where both
/// return none, nothing else is sent. Otherwise the transaction takes the pipeline's lock, then
/// the schema's, in the order of the session's own transactions, and reads both again, beside
/// whether the catalog tables the plan reads stand: where the owners' does not, as before a
/// pipeline's first open, only `_nurt_segments` is the pipeline's, and where the generations'
/// does not, the pipeline has no generation table. The same transaction drops the indexes the
/// planner retires of the stagings of the pipeline's tables.
pub(super) async fn identify(
    client: &mut Client,
    kept: &Statements,
    planner: &SqlPlanner<Postgres>,
    schema: &str,
    pipeline: &PipelineId,
) -> Result<()> {
    let (Some(unidentified), Some(unretired)) = (planner.unidentified(), planner.unretired())
    else {
        return Ok(());
    };
    let what = "reading the tables without an identity and the indexes to retire";
    if !answered_simply(client, &[&unidentified, &unretired], what).await? {
        return Ok(());
    }
    let tx = begin(client, kept).await?;
    let mut reading = Flight::default();
    reading.run_kept(pipeline_lock(schema, pipeline));
    reading.run_kept(schema_lock(schema));
    let lacking = reading.query(unidentified);
    let listed = reading.query(unretired);
    let read =
        [CATALOG_OWNERS, CATALOG_GENERATIONS].map(|table| reading.query(planner.resolves(table)));
    let mut answers = reading.send(&tx).await?;
    let (lacking, listed) = (answers.rows(lacking), answers.rows(listed));
    let mut stands = [false; 2];
    for ((table, place), stand) in [CATALOG_OWNERS, CATALOG_GENERATIONS]
        .into_iter()
        .zip(read)
        .zip(&mut stands)
    {
        let resolved = answers.rows(place);
        planner.exact(table, &resolved)?;
        *stand = !resolved.is_empty();
    }
    let [owners, generations] = stands;
    // A pipeline owns no table before the owners' table stands. The indexes go first: giving
    // identities locks the catalog's tables last, so their locks are held the shortest.
    if owners && !listed.is_empty() {
        retire(&tx, planner, pipeline, &listed).await?;
    }
    if !lacking.is_empty() {
        let readable = Readable {
            owners,
            generations,
        };
        let identities = planned(&tx, planner, pipeline, &lacking, readable).await?;
        give(&tx, planner, identities).await?;
    }
    tx.commit()
        .await
        .map_err(failed("giving tables an identity"))
}

/// The identities the planner gives the tables `pipeline` keeps that `lacking`, rows of a table's
/// name each, names, read in `tx`, of the catalog tables `readable` says stand.
///
/// The names `pipeline` owns are read, then at once each one's owner record and what the database
/// takes it for, which witness it, and the generation tables.
pub(super) async fn planned(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    lacking: &[Vec<SqlValue>],
    readable: Readable,
) -> Result<Vec<Identity>> {
    if !readable.owners {
        return planner.identities(&[], &[], lacking);
    }
    let mut reading = Flight::default();
    let mut checks = Vec::new();
    for row in query(tx, &planner.owned_by(pipeline)).await? {
        let [name] = &row[..] else {
            return Err(ConnectorError::internal(
                "an owned table's row is not its name",
            ));
        };
        let check = planner.check(&text(name)?)?;
        let read = [check.owner(), check.resolved()].map(|read| reading.query(read.clone()));
        checks.push((check, read));
    }
    let generations = readable
        .generations
        .then(|| reading.query(planner.generation_tables()));
    let mut answers = reading.send(tx).await?;
    let mut tables = Vec::with_capacity(checks.len());
    for (check, [owner, resolved]) in checks {
        let [owner, resolved] = [answers.rows(owner), answers.rows(resolved)];
        tables.push(check.answered(tx, &owner, &resolved)?.owned(pipeline)?);
    }
    let generations = generations.map(|place| answers.rows(place));
    planner.identities(&tables, &generations.unwrap_or_default(), lacking)
}

/// Gives each of `identities` its table's identity in `tx`, each in a savepoint after its lock,
/// which takes the table without waiting, sent at once, the catalog's tables last; returns the
/// tables another session held a lock on, left as they were.
pub(super) async fn give(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    identities: Vec<Identity>,
) -> Result<Vec<String>> {
    let mut left = Vec::new();
    for identity in ordered(planner, identities) {
        let Some(lock) = &identity.lock else {
            return Err(ConnectorError::internal(format!(
                "table {}: the dialect plans no lock to give it its identity under",
                identity.table
            )));
        };
        let statements = [lock, &identity.statement];
        if statements
            .iter()
            .any(|statement| !statement.params.is_empty())
        {
            return Err(ConnectorError::internal(
                "the statements giving a table its identity bind values",
            ));
        }
        let given = format!(
            "SAVEPOINT {SAVEPOINT}; {}; {}; RELEASE SAVEPOINT {SAVEPOINT}",
            lock.sql, identity.statement.sql
        );
        match simple(tx, &given, "giving a table an identity").await {
            Ok(()) => {}
            // The statement after the lock holds it, so it never waits: 55P03 is the lock's.
            Err(error) if error.code() == Some(LOCK_TIMEOUT) => {
                let back =
                    format!("ROLLBACK TO SAVEPOINT {SAVEPOINT}; RELEASE SAVEPOINT {SAVEPOINT}");
                simple(tx, &back, "leaving a table in use as it is").await?;
                tracing::debug!(
                    table = identity.table.as_str(),
                    "a table of the destination's is in use, so it is left without its replica \
                     identity"
                );
                left.push(identity.table);
            }
            Err(error) => return Err(error),
        }
    }
    Ok(left)
}

/// `identities` in the order they are given: the catalog's tables, which every pipeline's flushes
/// and commits write, after the others, so their locks are held the shortest.
fn ordered(planner: &SqlPlanner<Postgres>, identities: Vec<Identity>) -> Vec<Identity> {
    let catalog = planner.catalog();
    let (last, mut first): (Vec<Identity>, Vec<Identity>) = identities
        .into_iter()
        .partition(|identity| catalog.contains(&identity.table.as_str()));
    first.extend(last);
    first
}
