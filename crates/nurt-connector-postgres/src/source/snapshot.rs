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

use nurt_connector::{ConnectorError, ContextExt as _, Result};
use tokio_postgres::{Client, Transaction};

use super::catalog::{self, Stood, Table};
use super::query::{self, Base};
use crate::connect::source_failed;

/// The transaction [`taken`] opens, and what it found of its table there.
pub(super) struct Taken<'a> {
    /// The transaction, of one snapshot, which holds the table's lock.
    pub tx: Transaction<'a>,
    /// What a read of the table populates its bounds over, as its columns stand.
    pub base: Base,
    /// Whether the table's cursor column may hold nulls as it stands, an unvalidated constraint
    /// not counted, which a read by it then asks; false for a table with none.
    pub nullable: bool,
}

/// A transaction of `client` that reads one snapshot and writes nothing, in which `table` is
/// locked, as [`query::lock`] says, and refused where `check` would refuse it, in `check`'s
/// words, with the base a read of it populates its bounds over; a failure is about `subject`.
pub(super) async fn taken<'a>(
    client: &'a mut Client,
    table: &Table,
    subject: &str,
) -> Result<Taken<'a>> {
    let tx = catalog::begin(client)
        .await
        .map_err(source_failed("starting the transaction"))
        .about(subject)?;
    locked(&tx, table, subject).await?;
    let stood = checked(&tx, table, subject).await?;
    let nullable = table.cursor.as_ref().is_some_and(|cursor| {
        !stood
            .not_null
            .contains(&table.columns[cursor.column].0.name)
    });
    Ok(Taken {
        tx,
        base: Base::of(stood.domained),
        nullable,
    })
}

/// Locks `table` in `tx`, as [`query::lock`] says, before anything takes the transaction's
/// snapshot.
///
/// The lock goes by the table's name, and a lock the server refuses is told as `check` tells why:
/// the table is gone or renamed, or the role may no longer read it. Where the catalog says
/// nothing of the sort, the server's refusal is the error, as a lock not had in time, about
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
    let refused = source_failed("locking the table")(error).with_subject(subject);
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

/// Refuses `table` in `tx` where `check` would, in `check`'s words, which name it; otherwise what
/// a read finds of it as it stands.
///
/// A failure to read the catalog is about `subject`.
async fn checked(tx: &Transaction<'_>, table: &Table, subject: &str) -> Result<Stood> {
    let mut stood = catalog::stands(tx, &[table]).await.about(subject)??;
    stood.pop().ok_or_else(|| {
        ConnectorError::internal("the catalog gave nothing of the table it was asked of")
            .with_subject(subject)
    })
}
