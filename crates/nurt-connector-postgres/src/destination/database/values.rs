//! The planner's values as the driver binds them and reads them: each bound as the type Postgres
//! inferred for its placeholder, and read back from the types the planner's values hold.

use std::error::Error;

use bytes::{BufMut as _, Bytes, BytesMut};
use nurt_connector::arrow_buffer::i256;
use nurt_connector::sqlgen::SqlValue;
use nurt_connector::{ConnectorError, Result};
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type, to_sql_checked};

use crate::types;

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
pub(super) fn bind<'a>(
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

pub(super) fn refs<'a>(bound: &'a [Bound<'a>]) -> Vec<&'a (dyn ToSql + Sync)> {
    bound.iter().map(|value| value as _).collect()
}

/// A [`SqlValue`] as the driver binds it.
#[derive(Debug)]
pub(super) struct Bound<'a>(&'a SqlValue);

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
pub(super) fn encode(value: &SqlValue, ty: &Type, out: &mut BytesMut) -> Result<IsNull> {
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

/// Writes `value` as a numeric of scale 0.
fn put_numeric(value: i64, out: &mut BytesMut) {
    types::numeric_to_sql(i256::from(value), 0, 0, out);
}

/// A value read from a column of a type the planner's values hold.
#[derive(Debug)]
pub(super) struct Read(pub(super) SqlValue);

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
            SqlValue::Blob(Bytes::copy_from_slice(raw))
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
    types::numeric_from_sql(raw, 0)?
        .to_i128()
        .and_then(|value| i64::try_from(value).ok())
        .ok_or_else(|| "a numeric does not fit 64 bits".into())
}
