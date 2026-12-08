//! The statements a read of a table runs: the lock it takes first, and the `COPY` of what it
//! selects, each name in them a quoted identifier and no value in their text.
//!
//! A read selects the text of the table's key first, then of its cursor column where it has one,
//! each its type's own output, which its input function reads back; a read names a refused row by
//! the key's, and drops both before it pushes. Then it selects each column its stream does not
//! exclude, as the type table reads it.

#[cfg(test)]
mod tests;

use std::error::Error;

use bytes::BytesMut;
use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{ConnectorError, Exclusion, Partition, PartitionId, Result, text};
use tokio_postgres::types::{Format, IsNull, ToSql, Type, to_sql_checked};

use super::catalog::{Table, TableKind, in_sql, named};
use crate::connect::quoted;
use crate::types::{Column, reading, selected};

/// The code of a partition no plan of its stream names.
pub(crate) const PARTITION_INVALID: &str = "partition_invalid";

/// What of a table a partition reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Part {
    /// All of it, in one partition, `whole`, read in one transaction.
    Whole,
}

impl Part {
    /// The part of `table` that `partition`, which a plan of its stream named, reads: refused as
    /// `Data`, coded `partition_invalid`, where no plan names it.
    pub(crate) fn of(table: &Table, partition: &Partition) -> Result<Self> {
        let whole = PartitionId::whole();
        if *partition.id() == whole {
            return Ok(Self::Whole);
        }
        Err(ConnectorError::data(format!(
            "the table {} has no partition {}: it is read whole, as the partition {}",
            named(&table.schema, &table.name),
            text::quoted(partition.id(), QUOTED_BYTES),
            text::quoted(&whole, QUOTED_BYTES),
        ))
        .with_code(PARTITION_INVALID))
    }

    /// The partition a plan names to read this part: one that ends.
    pub(crate) fn partition(&self) -> Partition {
        match self {
            Self::Whole => Partition::new(PartitionId::whole()),
        }
    }
}

/// The `COPY` a read runs, and how its rows are read.
#[derive(Debug)]
pub(crate) struct Query {
    /// The statement: binary `COPY` of a `SELECT`.
    pub sql: String,
    /// The values the statement compares with, each its text, in the order of its parameters:
    /// none for a whole table.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "a read of a range or past a cursor binds values")
    )]
    pub params: Vec<String>,
    /// Each column the statement selects, in its order, as the decoder reads it.
    pub columns: Vec<Column>,
    /// How many of the first columns are the key's and the cursor's text, which a read drops
    /// before it pushes.
    pub hidden: usize,
    /// The columns that hold the key's text, which name a refused row.
    pub key: Vec<usize>,
}

/// The `COPY` that reads `part` of `table`, without the columns `excluded` names.
pub(crate) fn query(table: &Table, part: &Part, excluded: &Exclusion) -> Query {
    let mut list = Vec::with_capacity(table.columns.len());
    let mut columns = Vec::with_capacity(table.columns.len());
    for index in table.key.iter().copied().chain(table.cursor) {
        let (column, _) = &table.columns[index];
        let as_text = reading(column, true);
        list.push(selected(&quoted(&column.name), &as_text));
        columns.push(as_text.column());
    }
    let hidden = columns.len();
    for (column, read) in &table.columns {
        if excluded.contains(&column.name) {
            continue;
        }
        list.push(selected(&quoted(&column.name), read));
        columns.push(read.column());
    }
    // Rows of no column still count, as a keyless table with every column excluded has.
    let list = if list.is_empty() {
        String::new()
    } else {
        format!(" {}", list.join(", "))
    };
    let only = if table.only() { "ONLY " } else { "" };
    let rows = match part {
        Part::Whole => "",
    };
    Query {
        sql: format!(
            "COPY (SELECT{list} FROM {only}{}{rows}) TO STDOUT (FORMAT binary)",
            in_sql(&table.schema, &table.name)
        ),
        params: Vec::new(),
        columns,
        hidden,
        key: (0..table.key.len()).collect(),
    }
}

/// The lock a read takes of `table` before it reads the catalog, which keeps any change to the
/// table's columns from coming between that read and its `COPY`; none for a materialized view,
/// which Postgres does not lock.
pub(crate) fn lock(table: &Table) -> Option<String> {
    let only = if table.only() { "ONLY " } else { "" };
    match table.kind {
        TableKind::Table | TableKind::Partitioned | TableKind::View => Some(format!(
            "LOCK TABLE {only}{} IN ACCESS SHARE MODE",
            in_sql(&table.schema, &table.name)
        )),
        TableKind::Materialized => None,
    }
}

/// A value bound as its text, of no type a statement states: the server gives it the type its
/// place in the statement asks for, as a column's it is compared with, and reads it by that
/// type's input function, so the text a column's output gave binds back to its value exactly.
#[derive(Debug)]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "a read of a range or past a cursor binds values")
)]
pub(crate) struct Untyped<'a>(pub &'a str);

impl ToSql for Untyped<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.extend_from_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    to_sql_checked!();

    fn encode_format(&self, _: &Type) -> Format {
        Format::Text
    }
}
