//! Where a partition's read stands: the stream's cursor, and the cursors a read of each part of a
//! table takes.

#[cfg(test)]
mod tests;

use nurt_connector::{ConnectorError, Result};
use serde::{Deserialize, Serialize};

use super::catalog::{Table, named};
use super::query::Part;

/// The code of a cursor no read of its partition sends: one of another shape than its partition's,
/// as a cursor past a key for a table read whole.
pub(crate) const CURSOR_INVALID: &str = "cursor_invalid";

/// Where a partition's read stands: nothing read yet, or past this key, or past this cursor
/// value.
///
/// Each value is the column's exact text, its type's output, compared in Postgres by its own
/// type.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Position {
    /// Nothing read yet.
    #[default]
    Start,
    /// Past the row of this key: the text of each of its columns, in the key's order.
    Key(Vec<String>),
    /// Past every row of this cursor value: its text.
    Value(String),
}

impl Position {
    /// Refuses `self` as where a read of `part` of `table` starts, where no read of that part
    /// sends it, as `Data` coded `cursor_invalid`, naming the table and no value: a whole table is
    /// read from its start alone.
    pub(crate) fn starts(&self, table: &Table, part: &Part) -> Result<()> {
        let kind = match (part, self) {
            (Part::Whole, Self::Start) => return Ok(()),
            (Part::Whole, Self::Key(_)) => "a key",
            (Part::Whole, Self::Value(_)) => "a cursor value",
        };
        Err(ConnectorError::data(format!(
            "the table {} is read whole, from its start, and a read of it sends no cursor past \
             {kind}",
            named(&table.schema, &table.name)
        ))
        .with_code(CURSOR_INVALID))
    }
}
