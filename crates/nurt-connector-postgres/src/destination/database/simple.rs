//! Statements of no values sent as simple queries, prepared nowhere: transaction control, a batch
//! of several, and a read outside any transaction.

use nurt_connector::sqlgen::{SqlValue, Statement};
use nurt_connector::{ConnectorError, Result};
use tokio_postgres::{Client, SimpleQueryMessage};

use super::Tx;
use crate::connect::failed;

/// Runs `sql`, statements of no values, as a simple query in `tx`, prepared nowhere; `what` is
/// being done where it fails.
pub(in crate::destination) async fn simple(
    tx: &Tx<'_>,
    sql: &str,
    what: &'static str,
) -> Result<()> {
    tx.transaction.batch_execute(sql).await.map_err(|error| {
        tx.note(&error, sql);
        failed(what)(error)
    })
}

/// Every row `statement`, a query of no values, returns, sent on `client` as a simple query,
/// outside any transaction and prepared nowhere, each value as its text; `what` is being done
/// where it fails.
pub(in crate::destination) async fn read_simply(
    client: &Client,
    statement: &Statement,
    what: &'static str,
) -> Result<Vec<Vec<SqlValue>>> {
    if !statement.params.is_empty() {
        return Err(ConnectorError::internal(
            "a query sent as a simple query binds values",
        ));
    }
    let answered = client
        .simple_query(&statement.sql)
        .await
        .map_err(failed(what))?;
    let rows = answered.iter().filter_map(|message| match message {
        SimpleQueryMessage::Row(row) => Some(
            (0..row.len())
                .map(|index| {
                    row.get(index)
                        .map_or(SqlValue::Null, |text| SqlValue::Text(text.to_owned()))
                })
                .collect(),
        ),
        _ => None,
    });
    Ok(rows.collect())
}
