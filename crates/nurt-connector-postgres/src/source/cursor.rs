//! Where a partition's read stands: the stream's cursor, and the cursors a read of each part of a
//! table takes.

#[cfg(test)]
mod tests;

use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{ConnectorError, Result, text};
use serde::{Deserialize, Serialize};

use super::catalog::{self, Table};
use super::part::Part;

/// The code of a cursor no read of its partition sends: one of another shape than its partition's,
/// as a cursor past a key for a table read whole.
pub(crate) const CURSOR_INVALID: &str = "cursor_invalid";

/// The code of a table read by its cursor column whose column holds a null, which no read past a
/// cursor value reads.
pub(crate) const CURSOR_NULL: &str = "cursor_null";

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
    /// sends it, as `Data` coded `cursor_invalid`, naming the table and no value.
    ///
    /// A table read by its cursor column is read from its start, or past a value of the column,
    /// which the read then holds to the column's type, as [`unread`] refuses. Any other table not
    /// read by its key is read whole, from its start alone; one read by its key is read from its
    /// start, or past a key of its key's columns, which the read then holds to its part, as
    /// [`outside`] and [`unread`] refuse.
    pub(crate) fn starts(&self, table: &Table, part: &Part) -> Result<()> {
        let kind = match (part, self) {
            (_, Self::Start) | (Part::Cursor, Self::Value(_)) => return Ok(()),
            (Part::Whole | Part::Range(_), Self::Key(key))
                if table.ranged() && key.len() == table.key.len() =>
            {
                return Ok(());
            }
            (Part::Whole | Part::Range(_), Self::Key(key)) if table.ranged() => {
                return Err(invalid(
                    table,
                    &format!(
                        "is read by its key of {} columns, and a read of it sends no cursor past \
                         a key of {}",
                        table.key.len(),
                        key.len()
                    ),
                ));
            }
            (_, Self::Key(_)) => "a key",
            (_, Self::Value(_)) => "a cursor value",
        };
        let read = if table.cursor.is_some() {
            "by its cursor column,"
        } else if table.ranged() {
            "by its key,"
        } else {
            "whole, from its start,"
        };
        Err(invalid(
            table,
            &format!("is read {read} and a read of it sends no cursor past {kind}"),
        ))
    }
}

/// The refusal of a key a read of a range of `table` resumes past that lies outside the range.
pub(crate) fn outside(table: &Table) -> ConnectorError {
    invalid(
        table,
        "is read by ranges of its key, and a read of a range sends no cursor past a key outside it",
    )
}

/// The refusal of a key a read of `table` resumes past whose texts its columns' types do not read,
/// or of a value of its cursor column whose text the column's type does not read.
pub(crate) fn unread(table: &Table) -> ConnectorError {
    let says = if table.cursor.is_some() {
        "is read by its cursor column, and a read of it sends no cursor past a value the column's \
         type does not read"
    } else {
        "is read by its key, and a read of it sends no cursor past a key its columns' types do \
         not read"
    };
    invalid(table, says)
}

/// The refusal of `table`, read by its cursor column, where that column holds a null, as `Data`
/// coded `cursor_null`, naming the table and the column and the ways out: a read past a cursor
/// value never reads a null, so its row would be passed over for good.
pub(crate) fn null(table: &Table) -> ConnectorError {
    let column = table
        .cursor
        .as_ref()
        .map(|cursor| text::quoted(&table.columns[cursor.column].0.name, QUOTED_BYTES))
        .unwrap_or_default();
    ConnectorError::data(format!(
        "the cursor column {column} of {} holds a null, which a read past a cursor value never \
         reads: make the column NOT NULL, fill its nulls, or name another cursor column",
        catalog::named(&table.schema, &table.name)
    ))
    .with_code(CURSOR_NULL)
}

/// The `Data` error, coded `cursor_invalid`, that says of `table` what `says`.
fn invalid(table: &Table, says: &str) -> ConnectorError {
    ConnectorError::data(format!(
        "the table {} {says}",
        catalog::named(&table.schema, &table.name)
    ))
    .with_code(CURSOR_INVALID)
}
