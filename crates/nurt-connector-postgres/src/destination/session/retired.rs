//! Dropping the index a database made before by which a staging table's rows were found, by
//! pipeline, epoch and segment, `_nurt_staged__…`: the planner indexes a staging by epoch and
//! segment instead, under a name of its own, and an index kept beside it costs every row staged
//! and serves no statement.
//!
//! An open drops it in the transaction it gives tables their identity in, which runs before the
//! open's and does nothing else ([`identities`](super::identities)). The open reads the indexes of
//! the schema led by a staging's pipeline column, each with its table, beside the tables without
//! an identity, in one round trip; where there are none, as once every pipeline of the schema has
//! opened since, that read is all it does. Only the tables of the pipeline on whose staging the
//! read names that index are checked against their owner records, so an open beside another
//! pipeline's index, or a user's led by a column of that name, checks none of its own; and an
//! index of that name on another table, as on a user's copy of a staging, is left as it is.
//!
//! Dropping an index takes a lock that waits for every flush of the table, so each staging is
//! locked without waiting, in a savepoint, and one another session holds keeps its index until a
//! later open, which slows its staging and changes no row a commit reads.

#[cfg(test)]
mod tests;

use nurt_connector::PipelineId;
use nurt_connector::codes::LOCK_TIMEOUT;
use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{SqlPlanner, SqlValue};

use super::super::database::{Flight, Tx, query, recovered, simple, text};
use super::super::dialect::Postgres;
use super::savepointed;

/// The savepoint each staging's index is dropped in.
const SAVEPOINT: &str = "_nurt_retired";

/// Drops from the staging of each table `pipeline` owns the index the planner retires, where
/// `listed`, the indexes the dialect finds led by a staging's pipeline column, each with its
/// table, names it on that staging, in `tx`; returns the stagings another session held a lock
/// on, which keep it until a later open.
pub(super) async fn retire(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    listed: &[Vec<SqlValue>],
) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for row in query(tx, &planner.owned_by(pipeline)).await? {
        let [name] = &row[..] else {
            return Err(ConnectorError::internal(
                "an owned table's row is not its name",
            ));
        };
        names.push(text(name)?);
    }
    let retiring = planner.retiring(names.iter().map(String::as_str), listed)?;
    if retiring.is_empty() {
        return Ok(Vec::new());
    }
    let mut reading = Flight::default();
    let mut checks = Vec::with_capacity(retiring.len());
    for name in retiring {
        let check = planner.check(name)?;
        let read = [check.owner(), check.resolved()].map(|read| reading.query(read.clone()));
        checks.push((check, read));
    }
    let mut answers = reading.send(tx).await?;
    let mut tables = Vec::with_capacity(checks.len());
    for (check, [owner, resolved]) in checks {
        let [owner, resolved] = [answers.rows(owner), answers.rows(resolved)];
        tables.push(check.answered(tx, &owner, &resolved)?.owned(pipeline)?);
    }
    let mut left = Vec::new();
    for retirement in planner.retirements(&tables, listed)? {
        let table = (
            retirement.table.as_str(),
            "dropping its staging's retired index",
        );
        let lock = retirement.lock.as_ref();
        let dropped = savepointed(SAVEPOINT, table, lock, &retirement.statement)?;
        match simple(tx, &dropped, "dropping a staging's retired index").await {
            Ok(()) => {}
            // The statement after the lock holds it, so it never waits: 55P03 is the lock's.
            Err(error) if error.code() == Some(LOCK_TIMEOUT) => {
                let back =
                    format!("ROLLBACK TO SAVEPOINT {SAVEPOINT}; RELEASE SAVEPOINT {SAVEPOINT}");
                recovered(tx, &back).await?;
                tracing::debug!(
                    table = retirement.table.as_str(),
                    "a staging table is in use, so it keeps its retired index"
                );
                left.push(retirement.table);
            }
            Err(error) => return Err(error),
        }
    }
    Ok(left)
}
