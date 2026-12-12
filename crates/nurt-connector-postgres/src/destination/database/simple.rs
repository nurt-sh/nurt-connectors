//! Statements of no values sent as simple queries, prepared nowhere: transaction control, a batch
//! of several, and a read outside any transaction.

use nurt_connector::sqlgen::Statement;
use nurt_connector::{ConnectorError, Result};
use tokio_postgres::{Client, SimpleQueryMessage};

use super::Tx;
use crate::connect::destination_failed;

/// Runs `sql`, statements of no values, as a simple query in `tx`, prepared nowhere; `what` is
/// being done where it fails.
pub(in crate::destination) async fn simple(
    tx: &Tx<'_>,
    sql: &str,
    what: &'static str,
) -> Result<()> {
    tx.transaction.batch_execute(sql).await.map_err(|error| {
        tx.note(&error, sql);
        destination_failed(what)(error)
    })
}

/// Runs `sql`, a rollback to a savepoint, as a simple query in `tx`, which recovers the
/// transaction from a refusal after the savepoint: the refusal no longer ended the transaction,
/// and a later one is what ends it.
pub(in crate::destination) async fn recovered(tx: &Tx<'_>, sql: &str) -> Result<()> {
    simple(tx, sql, "rolling back to a savepoint").await?;
    tx.recovered();
    Ok(())
}

/// Whether any of `statements`, queries of no values, returns a row, all sent on `client` at once
/// as one simple query, in one round trip, outside any transaction and prepared nowhere; `what`
/// is being done where it fails.
pub(in crate::destination) async fn answered_simply(
    client: &Client,
    statements: &[&Statement],
    what: &'static str,
) -> Result<bool> {
    if statements
        .iter()
        .any(|statement| !statement.params.is_empty())
    {
        return Err(ConnectorError::internal(
            "a query sent as a simple query binds values",
        ));
    }
    let sql: Vec<&str> = statements
        .iter()
        .map(|statement| statement.sql.as_str())
        .collect();
    let answered = client
        .simple_query(&sql.join("; "))
        .await
        .map_err(destination_failed(what))?;
    let row = |message: &SimpleQueryMessage| matches!(message, SimpleQueryMessage::Row(_));
    Ok(answered.iter().any(row))
}
