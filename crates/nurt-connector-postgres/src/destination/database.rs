//! Running the planner's statements on a transaction: each value bound as the type Postgres
//! inferred for its placeholder, and each row read back as the planner's own values.
//!
//! A statement's text never holds a value, and nothing here puts one in a message: a bind that
//! cannot be made names the two types, and an error from the server goes through
//! [`failed`](crate::connect::failed), which keeps its text for the classes of SQLSTATE that hold
//! none.

#[cfg(test)]
mod server_tests;
#[cfg(test)]
mod tests;

use std::error::Error;

use bytes::{BufMut as _, BytesMut};
use nurt_connector::sqlgen::{Column, SqlDialect as _, SqlValue, Statement};
use nurt_connector::{ConnectorError, Result};
use tokio_postgres::Transaction;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};

use super::dialect::Postgres;
use crate::connect::failed;

/// The sign a numeric carries when it is negative; positive is zero.
const NUMERIC_NEGATIVE: u16 = 0x4000;
/// What one base-10000 digit of a numeric counts.
const NUMERIC_BASE: i128 = 10_000;

/// Runs `statement`; returns the number of rows it changed.
pub(super) async fn run(tx: &Transaction<'_>, statement: &Statement) -> Result<u64> {
    let prepared = tx
        .prepare(&statement.sql)
        .await
        .map_err(failed("preparing a statement"))?;
    let bound = bind(&prepared, &statement.params)?;
    tx.execute(&prepared, &refs(&bound))
        .await
        .map_err(failed("running a statement"))
}

/// Runs every statement of `statements`, in order.
pub(super) async fn run_all(tx: &Transaction<'_>, statements: &[Statement]) -> Result<()> {
    for statement in statements {
        run(tx, statement).await?;
    }
    Ok(())
}

/// Every row `statement` returns, each value as the planner's own value type.
pub(super) async fn query(
    tx: &Transaction<'_>,
    statement: &Statement,
) -> Result<Vec<Vec<SqlValue>>> {
    let prepared = tx
        .prepare(&statement.sql)
        .await
        .map_err(failed("preparing a query"))?;
    for column in prepared.columns() {
        if !Read::accepts(column.type_()) {
            return Err(ConnectorError::internal(format!(
                "a query returns a column of type {}, which is not read",
                column.type_().name()
            )));
        }
    }
    let bound = bind(&prepared, &statement.params)?;
    let rows = tx
        .query(&prepared, &refs(&bound))
        .await
        .map_err(failed("running a query"))?;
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

/// The columns `table` has in the current schema, none when it is missing.
pub(super) async fn columns(
    tx: &Transaction<'_>,
    dialect: &Postgres,
    table: &str,
) -> Result<Vec<Column>> {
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

/// What kind of value `value` is, as a name beside a type's.
const fn kind(value: &SqlValue) -> &'static str {
    match value {
        SqlValue::Null => "null",
        SqlValue::Integer(_) => "integer",
        SqlValue::Text(_) => "text",
        SqlValue::Blob(_) => "blob",
    }
}

/// The values of `params`, each checked to bind as the type `prepared` inferred for its
/// placeholder, so a value that does not bind is refused before anything runs.
fn bind<'a>(
    prepared: &tokio_postgres::Statement,
    params: &'a [SqlValue],
) -> Result<Vec<Bound<'a>>> {
    let types = prepared.params();
    if types.len() != params.len() {
        return Err(ConnectorError::internal(format!(
            "a statement has {} placeholders and was given {} values",
            types.len(),
            params.len()
        )));
    }
    let mut scratch = BytesMut::new();
    for (value, ty) in params.iter().zip(types) {
        scratch.clear();
        encode(value, ty, &mut scratch)?;
    }
    Ok(params.iter().map(Bound).collect())
}

fn refs<'a>(bound: &'a [Bound<'a>]) -> Vec<&'a (dyn ToSql + Sync)> {
    bound.iter().map(|value| value as _).collect()
}

/// A [`SqlValue`] as the driver binds it.
#[derive(Debug)]
struct Bound<'a>(&'a SqlValue);

impl ToSql for Bound<'_> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        encode(self.0, ty, out).map_err(|error| error.to_string().into())
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    to_sql_checked!();
}

/// Writes `value` into `out` as a value of `ty`, in the binary format; an error where the pair is
/// not one the planner binds, or where an integer does not fit the type, which is never cut.
fn encode(value: &SqlValue, ty: &Type, out: &mut BytesMut) -> Result<IsNull> {
    let refused = || {
        ConnectorError::internal(format!(
            "a value of type {} cannot be bound as {}",
            kind(value),
            ty.name()
        ))
    };
    let range = || {
        ConnectorError::internal(format!(
            "an integer does not fit the column's type {}",
            ty.name()
        ))
    };
    match value {
        SqlValue::Null => return Ok(IsNull::Yes),
        SqlValue::Integer(integer) => {
            if *ty == Type::INT2 {
                out.put_i16(i16::try_from(*integer).map_err(|_| range())?);
            } else if *ty == Type::INT4 {
                out.put_i32(i32::try_from(*integer).map_err(|_| range())?);
            } else if *ty == Type::INT8 {
                out.put_i64(*integer);
            } else if *ty == Type::NUMERIC {
                put_numeric(*integer, out);
            } else {
                return Err(refused());
            }
        }
        SqlValue::Text(text) => {
            if *ty == Type::TEXT || *ty == Type::VARCHAR || *ty == Type::NAME {
                out.put_slice(text.as_bytes());
            } else {
                return Err(refused());
            }
        }
        SqlValue::Blob(blob) => {
            if *ty == Type::BYTEA {
                out.put_slice(blob);
            } else {
                return Err(refused());
            }
        }
    }
    Ok(IsNull::No)
}

/// Writes `value` as a numeric of scale 0: its digit count, weight, sign and scale, then its
/// base-10000 digits, the most significant first and without trailing zero digits.
fn put_numeric(value: i64, out: &mut BytesMut) {
    let mut rest = value.unsigned_abs();
    let mut digits: Vec<u16> = Vec::new();
    while rest > 0 {
        digits.push(u16::try_from(rest % 10_000).expect("a remainder of 10000 fits 16 bits"));
        rest /= 10_000;
    }
    digits.reverse();
    let weight = i16::try_from(digits.len().saturating_sub(1)).expect("a 64-bit integer is short");
    let kept = digits
        .iter()
        .rposition(|&digit| digit != 0)
        .map_or(0, |last| last + 1);
    digits.truncate(kept);
    out.put_i16(i16::try_from(digits.len()).expect("a 64-bit integer is short"));
    out.put_i16(weight);
    out.put_u16(if value < 0 { NUMERIC_NEGATIVE } else { 0 });
    out.put_u16(0);
    for digit in digits {
        out.put_u16(digit);
    }
}

/// A value read from a column of a type the planner's values hold.
#[derive(Debug)]
struct Read(SqlValue);

impl<'a> FromSql<'a> for Read {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        let value = if *ty == Type::INT2 {
            SqlValue::Integer(i64::from(i16::from_be_bytes(fixed(raw)?)))
        } else if *ty == Type::INT4 {
            SqlValue::Integer(i64::from(i32::from_be_bytes(fixed(raw)?)))
        } else if *ty == Type::INT8 {
            SqlValue::Integer(i64::from_be_bytes(fixed(raw)?))
        } else if *ty == Type::NUMERIC {
            SqlValue::Integer(numeric(raw)?)
        } else if *ty == Type::BYTEA {
            SqlValue::Blob(bytes::Bytes::copy_from_slice(raw))
        } else if Self::accepts(ty) {
            SqlValue::Text(std::str::from_utf8(raw)?.to_owned())
        } else {
            return Err(format!("a column of type {} is not read", ty.name()).into());
        };
        Ok(Self(value))
    }

    fn from_sql_null(_: &Type) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(Self(SqlValue::Null))
    }

    fn accepts(ty: &Type) -> bool {
        [
            Type::INT2,
            Type::INT4,
            Type::INT8,
            Type::NUMERIC,
            Type::TEXT,
            Type::VARCHAR,
            Type::NAME,
            Type::BYTEA,
        ]
        .contains(ty)
    }
}

/// The `N` bytes of `raw`, or an error where it has another number.
fn fixed<const N: usize>(raw: &[u8]) -> Result<[u8; N], Box<dyn Error + Sync + Send>> {
    raw.try_into()
        .map_err(|_| format!("a value of {} bytes where {N} were expected", raw.len()).into())
}

/// The integer a numeric of `raw` holds, an error where it holds anything else: a fraction, NaN,
/// an infinity or a value past 64 bits.
fn numeric(raw: &[u8]) -> Result<i64, Box<dyn Error + Sync + Send>> {
    let field = |at: usize| -> Result<[u8; 2], Box<dyn Error + Sync + Send>> {
        raw.get(at..at + 2)
            .and_then(|field| field.try_into().ok())
            .ok_or_else(|| "a numeric is cut short".into())
    };
    let count = usize::from(u16::from_be_bytes(field(0)?));
    let weight = i16::from_be_bytes(field(2)?);
    let sign = u16::from_be_bytes(field(4)?);
    if raw.len() != 8 + 2 * count {
        return Err("a numeric's length does not fit its digits".into());
    }
    if sign != 0 && sign != NUMERIC_NEGATIVE {
        return Err("a numeric is not a finite number".into());
    }
    let mut total: i128 = 0;
    for position in 0..count {
        let digit = i128::from(u16::from_be_bytes(field(8 + 2 * position)?));
        if digit >= NUMERIC_BASE {
            return Err("a numeric has a digit past its base".into());
        }
        if digit == 0 {
            continue;
        }
        let exponent = i64::from(weight) - i64::try_from(position)?;
        let exponent = u32::try_from(exponent).map_err(|_| "a numeric has a fraction")?;
        total = NUMERIC_BASE
            .checked_pow(exponent)
            .and_then(|place| place.checked_mul(digit))
            .and_then(|part| total.checked_add(part))
            .ok_or("a numeric does not fit 64 bits")?;
    }
    if sign == NUMERIC_NEGATIVE {
        total = -total;
    }
    Ok(i64::try_from(total).map_err(|_| "a numeric does not fit 64 bits")?)
}
