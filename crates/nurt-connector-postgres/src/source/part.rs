//! What of a table a partition reads, by its id alone: all of it, a range of its key's leading
//! column, whose bounds the range's id carries, or, by its cursor column, what lies past the value
//! a read resumes past.

#[cfg(test)]
mod tests;

use std::fmt::Write as _;

use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{ConnectorError, Partition, PartitionId, Result, text};

use super::catalog::{self, Table};

/// The code of a partition no plan of its stream names.
pub(crate) const PARTITION_INVALID: &str = "partition_invalid";

/// The most bytes a partition id holds: the engine's limit, which `PartitionId::parse` holds an
/// id to, a test holds this copy to, and no constant names until the SDK names it: the engine's
/// gap D43.
const ID_BYTES: usize = 256;

/// The most bytes one bound takes in an id, escaped: any two such bounds make an id.
pub(super) const BOUND_BYTES: usize = (ID_BYTES - "r::".len()) / 2;

/// What the id of the partition a table read by its cursor column is read in starts with, before
/// the column's name: `cursor:at` for a table read by its column `at`.
pub(crate) const CURSOR: &str = "cursor:";

/// What of a table a partition reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Part {
    /// All of it, in one partition, `whole`, read in one transaction: a table read by its key in
    /// its key's order.
    Whole,
    /// A range of the leading column of its key, of a table read by its key.
    Range(Range),
    /// All of it, or what lies past a value of its cursor column, in one partition, [`cursor`]:
    /// a table the configuration gives a cursor column, read in that column's order.
    Cursor,
}

impl Part {
    /// The part of `table` that `partition`, which a plan of its stream named, reads, by its id
    /// alone: refused as `Data`, coded `partition_invalid`, where no plan names it.
    pub(crate) fn of(table: &Table, partition: &Partition) -> Result<Self> {
        let id = partition.id();
        let whole = PartitionId::whole();
        let read = if let Some(cursor) = cursor(table) {
            if *id == cursor {
                return Ok(Self::Cursor);
            }
            format!(
                "by its cursor column, as the partition {}",
                text::quoted(&cursor, QUOTED_BYTES)
            )
        } else {
            if *id == whole {
                return Ok(Self::Whole);
            }
            if table.ranged()
                && let Some(range) = Range::parse(id)
            {
                return Ok(Self::Range(range));
            }
            let ranges = if table.ranged() {
                ", or by ranges of its key"
            } else {
                ""
            };
            format!(
                "whole, as the partition {}{ranges}",
                text::quoted(&whole, QUOTED_BYTES)
            )
        };
        Err(ConnectorError::data(format!(
            "the table {} has no partition {}: it is read {read}",
            catalog::named(&table.schema, &table.name),
            text::quoted(id, QUOTED_BYTES),
        ))
        .with_code(PARTITION_INVALID))
    }
}

/// The partition a table read by its cursor column is read in, which names the column, [`CURSOR`]
/// and the column's name, escaped as a range's bound is: so state left by a read by another
/// column names a partition no plan of the table names, and is refused; none for a table with no
/// cursor column.
pub(crate) fn cursor(table: &Table) -> Option<PartitionId> {
    let cursor = table.cursor.as_ref()?;
    let id = format!("{CURSOR}{}", escaped(&table.columns[cursor.column].0.name));
    Some(PartitionId::parse(id).expect("a column's name of 63 bytes, escaped, makes an id"))
}

/// A range of the leading column of a table's key: from `low` (inclusive) to `high` (exclusive),
/// each the column's exact text, its type's output, and absent for an open end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Range {
    /// Where the range starts: its least key, or none for the start of the key.
    pub low: Option<String>,
    /// Where the range ends, past its keys: or none for the end of the key.
    pub high: Option<String>,
}

impl Range {
    /// The partition id that names this range, `r:<low>:<high>`, each bound escaped to printable
    /// ASCII and an open end left empty; none where it would pass 256 bytes, or where a bound is
    /// empty, which its id could not tell from an open end.
    pub(crate) fn id(&self) -> Option<PartitionId> {
        let [low, high] = [&self.low, &self.high].map(|bound| match bound.as_deref() {
            Some("") => None,
            Some(bound) => Some(escaped(bound)),
            None => Some(String::new()),
        });
        let id = format!("r:{}:{}", low?, high?);
        if id.len() > ID_BYTES {
            return None;
        }
        PartitionId::parse(id).ok()
    }

    /// The range `id` names, as [`id`](Self::id) writes it; none for an id of another shape, or
    /// one no range writes.
    pub(crate) fn parse(id: &PartitionId) -> Option<Self> {
        let (low, high) = id.as_str().strip_prefix("r:")?.split_once(':')?;
        // An empty bound is an open end.
        let open = |bound: String| (!bound.is_empty()).then_some(bound);
        let range = Self {
            low: open(unescaped(low)?),
            high: open(unescaped(high)?),
        };
        (range.id().as_ref() == Some(id)).then_some(range)
    }

    /// Whether an id holds `bound` beside any other bound: it is not empty, and takes at most
    /// [`BOUND_BYTES`] escaped.
    pub(crate) fn fits(bound: &str) -> bool {
        !bound.is_empty() && escaped(bound).len() <= BOUND_BYTES
    }
}

/// `bound` as an id holds it: each byte of printable ASCII as itself, but `%` and `:`, and every
/// other as `%` and its two upper-case hex digits.
fn escaped(bound: &str) -> String {
    let mut escaped = String::with_capacity(bound.len());
    for byte in bound.bytes() {
        if matches!(byte, b'!'..=b'~') && byte != b'%' && byte != b':' {
            escaped.push(char::from(byte));
        } else {
            write!(escaped, "%{byte:02X}").expect("writing to a string");
        }
    }
    escaped
}

/// The text `part` of an id holds, as [`escaped`] writes it: none where it holds an escape that
/// is not one, or bytes that are not UTF-8.
fn unescaped(part: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(part.len());
    let mut rest = part.as_bytes();
    while let Some((&byte, after)) = rest.split_first() {
        if byte == b'%' {
            let hex = std::str::from_utf8(after.get(..2)?).ok()?;
            bytes.push(u8::from_str_radix(hex, 16).ok()?);
            rest = &after[2..];
        } else {
            bytes.push(byte);
            rest = after;
        }
    }
    String::from_utf8(bytes).ok()
}
