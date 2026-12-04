//! The values a test stages into a column, and the operations of a change stream.

use std::error::Error;

use bytes::{BufMut as _, Bytes, BytesMut};
use nurt_connector::sqlgen::SqlValue;
use tokio_postgres::types::{IsNull, ToSql, Type, to_sql_checked};

/// A value staged into a column: what a table writer binds, which the planner's own values do
/// not all hold.
#[derive(Clone, Debug)]
pub(super) enum Cell {
    Null,
    Int(i64),
    Text(String),
    Bytes(Vec<u8>),
    Bool(bool),
    /// A JSON value, as text.
    Json(String),
    Uuid([u8; 16]),
    /// Seconds past 2000-01-01 00:00:00, in a `timestamp`.
    At(i64),
}

impl Cell {
    pub(super) fn text(value: &str) -> Self {
        Self::Text(value.to_owned())
    }

    pub(super) fn name(value: Option<&str>) -> Self {
        value.map_or(Self::Null, Self::text)
    }

    pub(super) fn number(value: Option<i64>) -> Self {
        value.map_or(Self::Null, Self::Int)
    }

    /// A 16-byte sequence whose last byte is `last`.
    pub(super) fn seq(last: u8) -> Self {
        let mut bytes = vec![0; 16];
        bytes[15] = last;
        Self::Bytes(bytes)
    }

    /// The planner's value, where it has one for this cell.
    pub(super) fn value(&self) -> Option<SqlValue> {
        match self {
            Self::Null => Some(SqlValue::Null),
            Self::Int(integer) => Some(SqlValue::Integer(*integer)),
            Self::Text(text) => Some(SqlValue::Text(text.clone())),
            Self::Bytes(bytes) => Some(SqlValue::Blob(Bytes::copy_from_slice(bytes))),
            Self::Bool(_) | Self::At(_) | Self::Json(_) | Self::Uuid(_) => None,
        }
    }

    pub(super) fn of(value: &SqlValue) -> Self {
        match value {
            SqlValue::Null => Self::Null,
            SqlValue::Integer(integer) => Self::Int(*integer),
            SqlValue::Text(text) => Self::Text(text.clone()),
            SqlValue::Blob(blob) => Self::Bytes(blob.to_vec()),
        }
    }
}

impl ToSql for Cell {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match self {
            Self::Null => return Ok(IsNull::Yes),
            Self::Int(integer) if *ty == Type::INT2 => out.put_i16(i16::try_from(*integer)?),
            Self::Int(integer) if *ty == Type::INT4 => out.put_i32(i32::try_from(*integer)?),
            Self::Int(integer) if *ty == Type::INT8 => out.put_i64(*integer),
            Self::Text(text) if *ty == Type::TEXT || *ty == Type::VARCHAR => {
                out.put_slice(text.as_bytes());
            }
            Self::Bytes(bytes) if *ty == Type::BYTEA => out.put_slice(bytes),
            Self::Bool(flag) if *ty == Type::BOOL => out.put_u8(u8::from(*flag)),
            Self::Json(text) if *ty == Type::JSONB => {
                out.put_u8(1);
                out.put_slice(text.as_bytes());
            }
            Self::Json(text) if *ty == Type::JSON => out.put_slice(text.as_bytes()),
            Self::Uuid(bytes) if *ty == Type::UUID => out.put_slice(bytes),
            Self::At(seconds) if *ty == Type::TIMESTAMP || *ty == Type::TIMESTAMPTZ => {
                out.put_i64(seconds * 1_000_000);
            }
            other => return Err(format!("{other:?} does not bind as {}", ty.name()).into()),
        }
        Ok(IsNull::No)
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    to_sql_checked!();
}

/// What a row of a change stream does.
#[derive(Clone, Copy, Debug)]
pub(super) enum Op {
    Insert = 0,
    Update = 1,
    Delete = 2,
    Truncate = 3,
}

impl Op {
    /// The value a row holds in its op column.
    pub(super) fn cell(self) -> Cell {
        Cell::Int(self as i64)
    }
}

pub(super) fn pair(id: i64, name: &str) -> Vec<Cell> {
    vec![Cell::Int(id), Cell::text(name)]
}
