//! The `sqlite3` of a CLI example, which reads what its SQLite database holds.

use std::path::Path;

use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags};

use crate::Failure;

/// What `sqlite3 <path> <sql>` prints in its default mode: each row's columns joined by `|`, a
/// null empty.
///
/// A real or a blob column is refused: `sqlite3` prints each in a form of its own, which this does
/// not copy.
pub(crate) fn query(path: &Path, sql: &str) -> Result<Vec<String>, Failure> {
    let failed = |error: rusqlite::Error| Failure::new(format!("sqlite3: {error}"));
    let database =
        Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(failed)?;
    let mut statement = database.prepare(sql).map_err(failed)?;
    let columns = statement.column_count();
    let mut rows = statement.query([]).map_err(failed)?;
    let mut printed = Vec::new();
    while let Some(row) = rows.next().map_err(failed)? {
        let mut values = Vec::with_capacity(columns);
        for index in 0..columns {
            let value = match row.get_ref(index).map_err(failed)? {
                ValueRef::Null => String::new(),
                ValueRef::Integer(integer) => integer.to_string(),
                ValueRef::Text(text) => String::from_utf8_lossy(text).into_owned(),
                ValueRef::Real(_) | ValueRef::Blob(_) => {
                    return Err(Failure::new(
                        "sqlite3 prints a real or a blob in a form of its own",
                    ));
                }
            };
            values.push(value);
        }
        printed.push(values.join("|"));
    }
    Ok(printed)
}
