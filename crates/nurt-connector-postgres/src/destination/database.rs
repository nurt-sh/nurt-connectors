//! Running the planner's statements on a transaction: each value bound as the type Postgres
//! inferred for its placeholder, and each row read back as the planner's own values.
//!
//! A statement whose text is the same from one use to the next and whose plan reads no
//! statistics, as every read of the destination's and every write of its catalog is, is kept
//! prepared on its connection and run by name after its first use. Every other, as a commit's
//! publish, which is planned with the statistics of what the commit staged, and every change of a
//! schema, is prepared for its one use.
//!
//! A statement's text never holds a value, and nothing here puts one in a message: a bind that
//! cannot be made names the two types, and an error from the server goes through
//! [`failed`](crate::connect::failed), which keeps its text for the classes of `SQLSTATE` that hold
//! none.

#[cfg(test)]
mod tests;
mod values;

use std::array;
use std::error::Error;

use bytes::Bytes;
use nurt_connector::sqlgen::{Column, SqlDialect as _, SqlValue, Statement};
use nurt_connector::{ConnectorError, Result};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::FromSql as _;
use tokio_postgres::{CopyInSink, Transaction};

use super::dialect::Postgres;
use crate::connect::{Statements, failed, failed_stale, stale};
use values::{Bound, Read, bind, refs};

/// A transaction, beside the statements its connection keeps prepared.
pub(crate) struct Tx<'c> {
    transaction: Transaction<'c>,
    kept: &'c Statements,
}

impl<'c> Tx<'c> {
    /// `transaction`, on a connection that keeps `kept` prepared.
    pub(crate) const fn new(transaction: Transaction<'c>, kept: &'c Statements) -> Self {
        Self { transaction, kept }
    }

    /// The transaction, to be committed or rolled back.
    pub(crate) fn into_transaction(self) -> Transaction<'c> {
        self.transaction
    }

    /// Commits the transaction.
    pub(crate) async fn commit(self) -> Result<(), tokio_postgres::Error> {
        self.transaction.commit().await
    }

    /// Rolls the transaction back.
    pub(crate) async fn rollback(self) -> Result<(), tokio_postgres::Error> {
        self.transaction.rollback().await
    }

    /// Sends `sql`, statements of no values, as a simple query, which prepares nothing.
    pub(crate) async fn batch_execute(&self, sql: &str) -> Result<(), tokio_postgres::Error> {
        self.transaction.batch_execute(sql).await
    }

    /// Starts the `COPY ... TO STDOUT` of the text `sql`, prepared for its one use: the stream of
    /// its data, which certification reads a table back by.
    #[cfg(feature = "certify")]
    pub(crate) async fn copy_out(
        &self,
        sql: &str,
    ) -> Result<tokio_postgres::CopyOutStream, tokio_postgres::Error> {
        self.transaction.copy_out(sql).await
    }

    /// The transaction itself, which a test reaches past the statements its connection keeps.
    #[cfg(test)]
    pub(crate) const fn transaction(&self) -> &Transaction<'c> {
        &self.transaction
    }
}

/// How a statement is prepared: kept prepared on its connection, or for its one use.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Preparing {
    Kept,
    ForOneUse,
}

/// Where a prepared statement came from: the statements its connection kept, or a preparation
/// now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Found {
    Kept,
    Prepared,
}

/// Runs `statement`, prepared for this use; returns the number of rows it changed.
pub(super) async fn run(tx: &Tx<'_>, statement: &Statement) -> Result<u64> {
    ran(tx, statement, Preparing::ForOneUse).await
}

/// Runs `statement` as [`run`] does, but kept prepared on its connection: one whose text is the
/// same from one use to the next and whose plan reads no statistics.
pub(super) async fn run_kept(tx: &Tx<'_>, statement: &Statement) -> Result<u64> {
    ran(tx, statement, Preparing::Kept).await
}

/// Runs `statement`, prepared as `preparing` says.
async fn ran(tx: &Tx<'_>, statement: &Statement, preparing: Preparing) -> Result<u64> {
    let fits = ANY_ROWS;
    let (prepared, bound, found) = bound(tx, statement, preparing, fits).await?;
    let ran = tx.transaction.execute(&prepared, &refs(&bound)).await;
    let what = "running a statement";
    ran.map_err(|error| refused(tx, &statement.sql, preparing, found, what, error))
}

/// Runs `statement` as [`run`] does, where the server's refusal of it with `sqlstate` is what
/// `answer` makes of the error [`run`] returns.
pub(super) async fn answered(
    tx: &Tx<'_>,
    statement: &Statement,
    sqlstate: &SqlState,
    answer: impl FnOnce(ConnectorError) -> ConnectorError,
) -> Result<u64> {
    answering(tx, statement, Preparing::ForOneUse, sqlstate, answer).await
}

/// Runs `statement` as [`answered`] does, but kept prepared on its connection, as
/// [`run_kept`] keeps one.
pub(super) async fn answered_kept(
    tx: &Tx<'_>,
    statement: &Statement,
    sqlstate: &SqlState,
    answer: impl FnOnce(ConnectorError) -> ConnectorError,
) -> Result<u64> {
    answering(tx, statement, Preparing::Kept, sqlstate, answer).await
}

/// Runs `statement`, prepared as `preparing` says, where the server's refusal of it with
/// `sqlstate` is what `answer` makes of the error.
async fn answering(
    tx: &Tx<'_>,
    statement: &Statement,
    preparing: Preparing,
    sqlstate: &SqlState,
    answer: impl FnOnce(ConnectorError) -> ConnectorError,
) -> Result<u64> {
    let fits = ANY_ROWS;
    let (prepared, bound, found) = bound(tx, statement, preparing, fits).await?;
    let ran = tx.transaction.execute(&prepared, &refs(&bound)).await;
    ran.map_err(|error| {
        let answered = error.code() == Some(sqlstate);
        let failed = refused(
            tx,
            &statement.sql,
            preparing,
            found,
            "running a statement",
            error,
        );
        if answered { answer(failed) } else { failed }
    })
}

/// Runs every statement of `statements`, in order, each prepared for its one use.
pub(super) async fn run_all(tx: &Tx<'_>, statements: &[Statement]) -> Result<()> {
    for statement in statements {
        run(tx, statement).await?;
    }
    Ok(())
}

/// Every row `statement` returns, each value as the planner's own value type.
///
/// The statement is kept prepared on its connection: every read of the destination's reads the
/// catalog or a key.
pub(super) async fn query(tx: &Tx<'_>, statement: &Statement) -> Result<Vec<Vec<SqlValue>>> {
    let fits = READABLE;
    let (prepared, bound, found) = bound(tx, statement, Preparing::Kept, fits).await?;
    let rows = tx
        .transaction
        .query(&prepared, &refs(&bound))
        .await
        .map_err(|error| {
            refused(
                tx,
                &statement.sql,
                Preparing::Kept,
                found,
                "running a query",
                error,
            )
        })?;
    rows.iter()
        .map(|row| {
            (0..row.len())
                .map(|index| {
                    row.try_get::<_, Read>(index)
                        .map(|read| read.0)
                        .map_err(|error| {
                            let cause = error.source().map(ToString::to_string);
                            ConnectorError::internal(format!(
                                "reading a row's column {index}: {}",
                                cause.unwrap_or_else(|| error.to_string())
                            ))
                        })
                })
                .collect()
        })
        .collect()
}

/// Starts the `COPY` of the text `sql` into a table, kept prepared on its connection: the sink its
/// data goes into.
///
/// A refusal is what it would be of a `COPY` prepared for its one use, and the `COPY` is no
/// longer kept: what the server refuses of a `COPY`'s data is the data's.
pub(super) async fn copy_in(tx: &Tx<'_>, sql: &str) -> Result<CopyInSink<Bytes>> {
    let copying = "staging rows by COPY";
    let (prepared, _) = statement_for(tx, sql, Preparing::Kept, copying).await?;
    tx.transaction.copy_in(&prepared).await.map_err(|error| {
        tx.kept.forget(sql);
        failed(copying)(error)
    })
}

/// What a prepared statement must be to be run, and what is being done where it is not.
#[derive(Clone, Copy)]
struct Fits {
    /// What preparing the statement is, as an error names it.
    what: &'static str,
    /// Refuses a prepared statement that cannot be run as asked.
    check: fn(&tokio_postgres::Statement) -> Result<()>,
}

/// A statement that returns whatever rows it does, which is prepared as a statement.
const ANY_ROWS: Fits = Fits {
    what: "preparing a statement",
    check: any_rows,
};

/// A statement whose rows are read, which is prepared as a query.
const READABLE: Fits = Fits {
    what: "preparing a query",
    check: readable,
};

/// Takes a statement whatever rows it returns.
#[expect(
    clippy::unnecessary_wraps,
    reason = "one of the checks a statement is put to, each of which may refuse it"
)]
const fn any_rows(_: &tokio_postgres::Statement) -> Result<()> {
    Ok(())
}

/// Refuses a statement that returns a column of a type that is not read.
fn readable(prepared: &tokio_postgres::Statement) -> Result<()> {
    for column in prepared.columns() {
        if !Read::accepts(column.type_()) {
            return Err(ConnectorError::internal(format!(
                "a query returns a column of type {}, which is not read",
                column.type_().name()
            )));
        }
    }
    Ok(())
}

/// The text `sql` prepared as `preparing` says, `what` was being done where it fails: the
/// statement its connection kept where it is kept, or one prepared now, which is kept from then
/// on where it is to be.
async fn statement_for(
    tx: &Tx<'_>,
    sql: &str,
    preparing: Preparing,
    what: &'static str,
) -> Result<(tokio_postgres::Statement, Found)> {
    if preparing == Preparing::Kept
        && let Some(kept) = tx.kept.get(sql)
    {
        return Ok((kept, Found::Kept));
    }
    let statement = tx.transaction.prepare(sql).await.map_err(failed(what))?;
    if preparing == Preparing::Kept {
        tx.kept.keep(sql, statement.clone());
    }
    Ok((statement, Found::Prepared))
}

/// `statement` prepared as `preparing` says, checked as `fits` checks it, and its values bound.
///
/// A statement its connection kept that is refused is prepared again first, since the types it
/// holds may be those of a table that has changed since it was prepared: it is refused only as
/// one prepared now would be.
async fn bound<'s>(
    tx: &Tx<'_>,
    statement: &'s Statement,
    preparing: Preparing,
    fits: Fits,
) -> Result<(tokio_postgres::Statement, Vec<Bound<'s>>, Found)> {
    let checked = |prepared: &tokio_postgres::Statement| {
        let bound = (fits.check)(prepared).and_then(|()| bind(prepared, &statement.params));
        #[cfg(test)]
        if bound.is_ok() && preparing == Preparing::Kept {
            tx.kept.note(&statement.sql, &statement.params);
        }
        bound
    };
    let what = fits.what;
    let (prepared, found) = statement_for(tx, &statement.sql, preparing, what).await?;
    let refusal = match checked(&prepared) {
        Ok(bound) => return Ok((prepared, bound, found)),
        Err(refusal) => refusal,
    };
    if preparing == Preparing::Kept {
        tx.kept.forget(&statement.sql);
    }
    if found == Found::Prepared {
        return Err(refusal);
    }
    let (prepared, found) = statement_for(tx, &statement.sql, preparing, what).await?;
    match checked(&prepared) {
        Ok(bound) => Ok((prepared, bound, found)),
        Err(refusal) => {
            tx.kept.forget(&statement.sql);
            Err(refusal)
        }
    }
}

/// The connector's error for `what` was being done of the server's refusal, `error`, to run the
/// text `sql`, prepared as `preparing` says and `found` where it was.
///
/// A statement kept prepared is no longer kept. One its connection had kept that was refused for
/// what it was prepared against, as [`stale`] tells, is `statement_stale`, and every statement
/// the connection keeps is let go with it, since a change that made one stale may have made
/// others.
fn refused(
    tx: &Tx<'_>,
    sql: &str,
    preparing: Preparing,
    found: Found,
    what: &'static str,
    error: tokio_postgres::Error,
) -> ConnectorError {
    if preparing == Preparing::Kept {
        if found == Found::Kept && error.code().is_some_and(|code| stale(code.code())) {
            tx.kept.stale();
            return failed_stale(what)(error);
        }
        tx.kept.forget(sql);
    }
    failed(what)(error)
}

/// The columns `table` has in the current schema, none when it is missing.
pub(super) async fn columns(tx: &Tx<'_>, dialect: &Postgres, table: &str) -> Result<Vec<Column>> {
    query(tx, &dialect.columns(table))
        .await?
        .iter()
        .map(|row| match &row[..] {
            [name, declared] => Ok(Column {
                name: text(name)?,
                declared: text(declared)?,
            }),
            _ => Err(ConnectorError::internal(format!(
                "table {table} lists a column the catalog query cannot read"
            ))),
        })
        .collect()
}

/// The columns each of `tables` has in the current schema, none for one that is missing: what
/// [`columns`] reads of each, read in one query.
pub(super) async fn columns_of<const N: usize>(
    tx: &Tx<'_>,
    dialect: &Postgres,
    tables: [&str; N],
) -> Result<[Vec<Column>; N]> {
    let mut listed: [Vec<Column>; N] = array::from_fn(|_| Vec::new());
    for row in query(tx, &dialect.columns_of(tables)).await? {
        let [table, name, declared] = &row[..] else {
            return Err(ConnectorError::internal(
                "a table lists a column the catalog query cannot read",
            ));
        };
        let table = text(table)?;
        let column = Column {
            name: text(name)?,
            declared: text(declared)?,
        };
        for (of, columns) in tables.iter().zip(&mut listed) {
            if *of == table {
                columns.push(column.clone());
            }
        }
    }
    Ok(listed)
}

/// The text of `value`, or an internal error naming what the catalog holds instead.
pub(super) fn text(value: &SqlValue) -> Result<String> {
    match value {
        SqlValue::Text(text) => Ok(text.clone()),
        other => Err(ConnectorError::internal(format!(
            "the catalog holds {} where it keeps text",
            described(other)
        ))),
    }
}

/// The integer of `value`, or an internal error naming what the catalog holds instead.
pub(super) fn integer(value: &SqlValue) -> Result<i64> {
    match value {
        SqlValue::Integer(integer) => Ok(*integer),
        other => Err(ConnectorError::internal(format!(
            "the catalog holds {} where it keeps an integer",
            described(other)
        ))),
    }
}

/// What kind of value `value` is, which is all a message says of it.
const fn described(value: &SqlValue) -> &'static str {
    match value {
        SqlValue::Null => "null",
        SqlValue::Integer(_) => "an integer",
        SqlValue::Text(_) => "text",
        SqlValue::Blob(_) => "a blob",
    }
}
