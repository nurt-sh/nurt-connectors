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
//! [`destination_failed`](crate::connect::destination_failed), which keeps its text for the
//! classes of `SQLSTATE` that hold none.

mod flight;
mod simple;
#[cfg(test)]
mod tests;
mod values;

use std::array;
use std::error::Error;

use bytes::Bytes;
use nurt_connector::sqlgen::{Column, SqlDialect as _, SqlValue, Statement};
use nurt_connector::{ConnectorError, Result};
use parking_lot::Mutex;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::FromSql as _;
use tokio_postgres::{CopyInSink, Row, Transaction};

use super::dialect::Postgres;
use crate::connect::{Statements, destination_failed, destination_failed_stale, stale};
pub(super) use flight::{Answers, Attempt, Flight, Refused};
pub(super) use simple::{answered_simply, recovered, simple};
use values::{Bound, Read, bind, refs};

/// A transaction, beside the statements its connection keeps prepared.
pub(crate) struct Tx<'c> {
    transaction: Transaction<'c>,
    kept: &'c Statements,
    /// The `SQLSTATE` the server refused the first statement with that it refused since the
    /// transaction began, or since a rollback to a savepoint recovered it from a refusal, which
    /// ended the transaction; and that statement's text, which holds no value.
    refused: Mutex<Option<(SqlState, String)>>,
}

impl<'c> Tx<'c> {
    /// `transaction`, on a connection that keeps `kept` prepared.
    pub(crate) const fn new(transaction: Transaction<'c>, kept: &'c Statements) -> Self {
        Self {
            transaction,
            kept,
            refused: Mutex::new(None),
        }
    }

    /// The text of the statement of the transaction whose refusal ended it, where the server
    /// refused it with `sqlstate`: never one a rollback to a savepoint recovered from.
    pub(crate) fn refused_with(&self, sqlstate: &SqlState) -> Option<String> {
        let noted = self.refused.lock();
        let (refused, sql) = noted.as_ref()?;
        (refused == sqlstate).then(|| sql.clone())
    }

    /// Notes the `SQLSTATE` of `error`, the server's refusal of the statement `sql` of the
    /// transaction, where it is the first since the transaction began or last recovered.
    fn note(&self, error: &tokio_postgres::Error, sql: &str) {
        if let Some(sqlstate) = error.code() {
            let mut noted = self.refused.lock();
            if noted.is_none() {
                *noted = Some((sqlstate.clone(), sql.to_owned()));
            }
        }
    }

    /// Forgets the refusal noted, which a rollback to a savepoint taken before it recovered the
    /// transaction from: the transaction goes on, and a later refusal is what ends it.
    fn recovered(&self) {
        *self.refused.lock() = None;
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

    /// Starts the `COPY ... TO STDOUT` of the text `sql`, prepared for its one use: the stream of
    /// its data, which certification reads a table back by.
    #[cfg(feature = "certify")]
    pub(crate) async fn copy_out(
        &self,
        sql: &str,
    ) -> Result<tokio_postgres::CopyOutStream, tokio_postgres::Error> {
        self.transaction.copy_out(sql).await
    }

    /// Prepares `sql` on the transaction's connection, noting while it is unanswered that a call
    /// dropped meanwhile may leave the statement on the server.
    async fn prepare(&self, sql: &str) -> Result<tokio_postgres::Statement, tokio_postgres::Error> {
        self.kept.preparation_sent();
        let prepared = self.transaction.prepare(sql).await;
        self.kept.preparation_answered();
        prepared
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

/// A statement on the server, prepared as a [`Preparing`] says, and where it came from.
struct Prepared {
    statement: tokio_postgres::Statement,
    found: Found,
}

/// A statement prepared and checked as a [`Fits`] says, with the values it runs with bound.
struct Fitted<'s> {
    statement: tokio_postgres::Statement,
    values: Vec<Bound<'s>>,
    found: Found,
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
    let Fitted {
        statement: prepared,
        values,
        found,
    } = bound(tx, statement, preparing, fits).await?;
    let ran = tx.transaction.execute(&prepared, &refs(&values)).await;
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
    let Fitted {
        statement: prepared,
        values,
        found,
    } = bound(tx, statement, preparing, fits).await?;
    let ran = tx.transaction.execute(&prepared, &refs(&values)).await;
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
    let Fitted {
        statement: prepared,
        values,
        found,
    } = bound(tx, statement, Preparing::Kept, fits).await?;
    let rows = tx
        .transaction
        .query(&prepared, &refs(&values))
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
    rows_of(&rows)
}

/// Each of `rows`, each value as the planner's own value type.
fn rows_of(rows: &[Row]) -> Result<Vec<Vec<SqlValue>>> {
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
    let Prepared { statement, .. } = statement_for(tx, sql, Preparing::Kept, copying).await?;
    tx.transaction.copy_in(&statement).await.map_err(|error| {
        tx.kept.forget(sql);
        destination_failed(copying)(error)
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
) -> Result<Prepared> {
    if preparing == Preparing::Kept
        && let Some(kept) = tx.kept.get(sql)
    {
        return Ok(Prepared {
            statement: kept,
            found: Found::Kept,
        });
    }
    let statement = tx.prepare(sql).await.map_err(destination_failed(what))?;
    if preparing == Preparing::Kept {
        tx.kept.keep(sql, statement.clone());
    }
    Ok(Prepared {
        statement,
        found: Found::Prepared,
    })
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
) -> Result<Fitted<'s>> {
    let checked = |prepared: &tokio_postgres::Statement| {
        let bound = (fits.check)(prepared).and_then(|()| bind(prepared, &statement.params));
        #[cfg(test)]
        noted(tx, statement, preparing, &bound);
        bound
    };
    let what = fits.what;
    let Prepared {
        statement: prepared,
        found,
    } = statement_for(tx, &statement.sql, preparing, what).await?;
    let refusal = match checked(&prepared) {
        Ok(values) => {
            return Ok(Fitted {
                statement: prepared,
                values,
                found,
            });
        }
        Err(refusal) => refusal,
    };
    if preparing == Preparing::Kept {
        tx.kept.forget(&statement.sql);
    }
    if found == Found::Prepared {
        return Err(refusal);
    }
    let Prepared {
        statement: prepared,
        found,
    } = statement_for(tx, &statement.sql, preparing, what).await?;
    match checked(&prepared) {
        Ok(values) => Ok(Fitted {
            statement: prepared,
            values,
            found,
        }),
        Err(refusal) => {
            tx.kept.forget(&statement.sql);
            Err(refusal)
        }
    }
}

/// Notes the values `statement`, prepared as `preparing` says, was bound with, where it is kept
/// prepared and `bound` took them, for a test to read back.
#[cfg(test)]
fn noted<T>(tx: &Tx<'_>, statement: &Statement, preparing: Preparing, bound: &Result<T>) {
    if bound.is_ok() && preparing == Preparing::Kept {
        tx.kept.note(&statement.sql, &statement.params);
    }
}

/// The connector's error for `what` was being done of the server's refusal, `error`, to run the
/// text `sql`, prepared as `preparing` says and `found` where it was, which `tx` notes.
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
    tx.note(&error, sql);
    if preparing == Preparing::Kept {
        if found == Found::Kept && error.code().is_some_and(|code| stale(code.code())) {
            tx.kept.stale();
            return destination_failed_stale(what)(error);
        }
        tx.kept.forget(sql);
    }
    destination_failed(what)(error)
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

/// The columns each of `tables` has, as `rows`, what the dialect's query of their columns
/// returned, list them.
pub(super) fn listed<const N: usize>(
    tables: [&str; N],
    rows: &[Vec<SqlValue>],
) -> Result<[Vec<Column>; N]> {
    let mut listed: [Vec<Column>; N] = array::from_fn(|_| Vec::new());
    for row in rows {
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
