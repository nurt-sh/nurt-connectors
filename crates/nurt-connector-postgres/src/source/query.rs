//! The statements a read of a table runs: the lock it takes first, and the `COPY` of what it
//! selects, each name in them a quoted identifier and no value in their text.
//!
//! A read selects the text of the table's key first, then of its cursor column where it has one,
//! each its type's own output, which its input function reads back; a read names a refused row by
//! the key's, and drops both before it pushes. A materialized view, which Postgres does not
//! lock, is read with the relation each row comes from, hidden too. Then it selects each column
//! its stream does not exclude, as the type table reads it.

#[cfg(test)]
mod tests;

use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{ConnectorError, Exclusion, Partition, PartitionId, Result, text};

use super::catalog::{Table, TableKind, in_sql, named};
use crate::connect::quoted;
use crate::types::{CatalogColumn, Column, Tree, reading, selected};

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
    /// Each column the statement selects, in its order, as the decoder reads it.
    pub columns: Vec<Column>,
    /// How many of the first columns are hidden, the key's and the cursor's text and the
    /// relation's oid, which a read drops before it pushes.
    pub hidden: usize,
    /// The column that holds the oid of the relation each row comes from, as a `bigint`: a
    /// materialized view's, which a read holds to the view the source found, since Postgres
    /// locks none.
    pub relation: Option<usize>,
    /// The columns that hold the key's text, which name a refused row.
    pub key: Vec<usize>,
}

/// The `COPY` that reads the whole of `table`, without the columns `excluded` names; refused as
/// `Internal`, naming the column, where `excluded` names a column of the key, which the engine
/// never excludes: an exclusion comes from a host, which may be another's over the wire.
pub(crate) fn query(table: &Table, excluded: &Exclusion) -> Result<Query> {
    for &index in &table.key {
        let column = &table.columns[index].0.name;
        if excluded.contains(column) {
            return Err(ConnectorError::internal(format!(
                "the engine excludes the column {} of the key of {}, which a stream's key keeps",
                text::quoted(column, QUOTED_BYTES),
                named(&table.schema, &table.name),
            )));
        }
    }
    let mut list = Vec::with_capacity(table.columns.len());
    let mut columns = Vec::with_capacity(table.columns.len());
    for index in table.key.iter().copied().chain(table.cursor) {
        let (column, _) = &table.columns[index];
        let as_text = reading(column, true);
        list.push(selected(&quoted(&column.name), &as_text));
        columns.push(as_text.column());
    }
    let relation = (table.kind == TableKind::Materialized).then(|| {
        let oid = reading(&relation(), false);
        list.push(selected(&quoted(RELATION), &oid));
        columns.push(oid.column());
        columns.len() - 1
    });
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
    Ok(Query {
        sql: format!(
            "COPY (SELECT{list} FROM {only}{}) TO STDOUT (FORMAT binary)",
            in_sql(&table.schema, &table.name)
        ),
        columns,
        hidden,
        relation,
        key: (0..table.key.len()).collect(),
    })
}

/// The system column that holds the oid of the relation a row comes from.
const RELATION: &str = "tableoid";

/// The system column [`RELATION`], as the catalog would state it: an `oid` that holds no nulls,
/// which the type table reads as a `bigint`.
fn relation() -> CatalogColumn {
    CatalogColumn {
        name: RELATION.to_owned(),
        declared: "oid".to_owned(),
        typtype: b'b',
        array: false,
        tree: Tree::default(),
        not_null: true,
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
