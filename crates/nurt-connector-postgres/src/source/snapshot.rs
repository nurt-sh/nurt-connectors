//! The transaction a read of a table, and a plan of one, reads it in: of one snapshot, read only,
//! that locks the table and refuses it where it no longer stands as the source found it.
//!
//! The transaction is `REPEATABLE READ` and read only. Its lock comes first, before anything
//! takes its snapshot, so no change to the table's columns comes between the snapshot the
//! catalog is read in and what the transaction reads after it: binary `COPY` carries no types,
//! and a column retyped since the source connected would otherwise be decoded as its old type.
//! So the base a read populates its bounds over is taken from the table's columns as they stand
//! there, which the lock holds until the read ends.

#[cfg(test)]
mod tests;

use nurt_connector::Result;
use tokio_postgres::{Client, IsolationLevel, Transaction};

use super::catalog::{self, Table};
use super::query::{self, Base};
use crate::connect::failed_on;

/// The transaction [`taken`] opens, and what it found of its table there.
pub(super) struct Taken<'a> {
    /// The transaction, of one snapshot, which holds the table's lock.
    pub tx: Transaction<'a>,
    /// What a read of the table populates its bounds over, as its columns stand.
    pub base: Base,
}

/// A transaction of `client` that reads one snapshot and writes nothing, in which `table` is
/// locked, as [`query::lock`] says, and refused where `check` would refuse it, in `check`'s
/// words, with the base a read of it populates its bounds over; a failure is named by `subject`.
pub(super) async fn taken<'a>(
    client: &'a mut Client,
    table: &Table,
    subject: &str,
) -> Result<Taken<'a>> {
    let tx = begin(client, subject).await?;
    locked(&tx, table, subject).await?;
    let base = checked(&tx, table, subject).await?;
    Ok(Taken { tx, base })
}

/// A transaction of `client` that reads one snapshot and writes nothing, its refusal named by
/// `subject`.
async fn begin<'a>(client: &'a mut Client, subject: &str) -> Result<Transaction<'a>> {
    client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .map_err(failed_on(subject, "starting the read"))
}

/// Locks `table` in `tx`, as [`query::lock`] says, before anything takes the transaction's
/// snapshot.
///
/// The lock goes by the table's name, and a lock the server refuses is told as `check` tells why:
/// the table is gone or renamed, or the role may no longer read it. Where the catalog says
/// nothing of the sort, the server's refusal is the error, as a lock not had in time, named by
/// `subject`; so is a refusal that ended the session, as a transaction's timeout does, which
/// leaves no catalog to read.
async fn locked(tx: &Transaction<'_>, table: &Table, subject: &str) -> Result<()> {
    let Some(lock) = query::lock(table) else {
        return Ok(());
    };
    let locking = format!("SAVEPOINT nurt_lock; {lock}; RELEASE SAVEPOINT nurt_lock");
    let Err(error) = tx.batch_execute(&locking).await else {
        return Ok(());
    };
    let answered = error.code().is_some();
    let refused = failed_on(subject, "locking the table")(error);
    if !answered {
        return Err(refused);
    }
    let rolled_back = tx
        .batch_execute("ROLLBACK TO SAVEPOINT nurt_lock; RELEASE SAVEPOINT nurt_lock")
        .await;
    if rolled_back.is_err() {
        return Err(refused);
    }
    checked(tx, table, subject).await?;
    Err(refused)
}

/// Refuses `table` in `tx` where `check` would, in `check`'s words, which name it; otherwise the
/// base a read of it populates its bounds over, as its columns stand.
///
/// A failure to read the catalog is named by `subject`.
async fn checked(tx: &Transaction<'_>, table: &Table, subject: &str) -> Result<Base> {
    let domained = catalog::stands(tx, &[table])
        .await
        .map_err(|error| error.context(subject))??;
    Ok(Base::of(domained.contains(&true)))
}
