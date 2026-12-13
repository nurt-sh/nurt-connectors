//! What of a table a partition reads, by its id alone: all of it, a range of its key's leading
//! column, whose bounds the range's id carries, or, by its cursor column, what lies past the value
//! a read resumes past.
//!
//! An id of a part bounded or positioned under an ordering, a range, the whole of a table read by
//! its key, or the partition of its cursor column, carries the [`tag`] of that ordering after its
//! kind: `r:<tag>:<low>:<high>`, `whole:<tag>` and `cursor:<tag>:<column>`. So an id written under
//! another ordering of the columns, retyped or collated otherwise since, is one no plan of the
//! table names, and is refused before anything is read. A table read whole by no ordering is
//! `whole` alone.

mod tag;
#[cfg(test)]
mod tests;

use std::fmt::Write as _;

use nurt_connector::limits::MAX_PARTITION_ID_BYTES;
use nurt_connector::{ConnectorError, Partition, PartitionId, Result, in_quotes};

use super::catalog::{self, Table};
use crate::types::{CatalogColumn, Collation};
pub(crate) use tag::TAG_BYTES;

/// The code of a partition no plan of its stream names.
pub(crate) const PARTITION_INVALID: &str = "partition_invalid";

/// The most bytes one bound takes in an id, escaped: any two such bounds make an id beside its
/// kind, its tag and the `:` between them, `r:<tag>:<low>:<high>`, within the SDK's
/// [`MAX_PARTITION_ID_BYTES`].
pub(super) const BOUND_BYTES: usize =
    (MAX_PARTITION_ID_BYTES - "r:".len() - TAG_BYTES - "::".len()) / 2;

/// The kind of the id of the partition a table read by its cursor column is read in.
pub(crate) const CURSOR: &str = "cursor";

/// The kind of the id of a range of a table's key.
const RANGE: &str = "r";

/// The kind of the id of the partition a table read whole is read in.
const WHOLE: &str = "whole";

/// What of a table a partition reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Part {
    /// All of it, in one partition, [`whole`], read in one transaction: a table read by its key in
    /// its key's order, or a table read by no ordering.
    Whole,
    /// A range of the leading column of its key, of a table read by its key.
    Range(Range),
    /// All of it, or what lies past a value of its cursor column, in one partition, [`cursor`]:
    /// a table the configuration gives a cursor column, read in that column's order.
    Cursor,
}

impl Part {
    /// The part of `table` that `partition`, which a plan of its stream named, reads, by its id
    /// alone: refused as `Data`, coded `partition_invalid`, where no plan names it, and as
    /// `Config` where the table's own partition takes no id, as [`cursor`] says.
    pub(crate) fn of(table: &Table, partition: &Partition) -> Result<Self> {
        let id = partition.id();
        let read = if let Some(cursor) = cursor(table)? {
            if *id == cursor {
                return Ok(Self::Cursor);
            }
            format!(
                "by its cursor column, as the partition {}",
                in_quotes(&cursor)
            )
        } else {
            let whole = whole(table)?;
            if *id == whole {
                return Ok(Self::Whole);
            }
            if let Some(tag) = tag(table)
                && let Some(range) = Range::parse(id, &tag)
            {
                return Ok(Self::Range(range));
            }
            let ranges = if table.ranged() {
                ", or by ranges of its key"
            } else {
                ""
            };
            format!("whole, as the partition {}{ranges}", in_quotes(&whole))
        };
        let table_named = catalog::named(&table.schema, &table.name);
        let refused = |why: &str| {
            let message = format!(
                "the table {table_named} has no partition {}: {why}",
                named(id)
            );
            ConnectorError::data(message).with_code(PARTITION_INVALID)
        };
        Err(match reordered(table, id) {
            Some(why) => refused(&why).with_hint(RESET),
            None => refused(&format!("it is read {read}")),
        })
    }
}

/// How a stream is mended whose state names a partition no plan of its table names, as a
/// refusal's hint says: its state reset, so the read starts over from none.
pub(crate) const RESET: &str = "reset the stream, so a new full read plans it again";

/// `id` as a refusal names it: `whole`, which holds its kind alone, quoted, and any other by its
/// kind, as `of a range of its key`, never by its text.
///
/// A stream's state holds the id, which a refusal never quotes: a range's carries key values, the
/// whole of a key's and a cursor column's the tag of an ordering, and one of no kind the source
/// writes may hold anything.
pub(crate) fn named(id: &PartitionId) -> String {
    let kind = id.as_str().split_once(':').map(|(kind, _)| kind);
    let named = match kind {
        None if id.as_str() == WHOLE => return in_quotes(id),
        Some(RANGE) => "of a range of its key",
        Some(WHOLE) => "of the whole of its key",
        Some(CURSOR) => "of a cursor column",
        Some(_) | None => "of an id the source does not write",
    };
    named.to_owned()
}

/// The columns each partition of `table` is bounded or positioned by, in order: its cursor
/// column, or its key's columns where it is read by its key; none for a table read whole by no
/// ordering.
fn ordered(table: &Table) -> Option<Vec<&CatalogColumn>> {
    let columns: Vec<usize> = match &table.cursor {
        Some(cursor) => vec![cursor.column],
        None if table.ranged() => table.key.clone(),
        None => return None,
    };
    Some(
        columns
            .into_iter()
            .map(|index| &table.columns[index].0)
            .collect(),
    )
}

/// The tag of the ordering each partition of `table` is bounded or positioned by, as its columns
/// stand in it, which their ids carry; none for a table read whole by no ordering.
pub(crate) fn tag(table: &Table) -> Option<String> {
    ordered(table).map(tag::tag)
}

/// `text` as an id, or the SDK's refusal of a partition no id takes, `Config` coded
/// `partition_id_invalid`, about `table` and naming `what`, the part it would name, the id's
/// refusal its cause and its limit: past the SDK's [`MAX_PARTITION_ID_BYTES`], since an id is
/// printable ASCII, which a column's name takes it past only on a server that allows names longer
/// than 63 bytes.
fn id(table: &Table, what: &str, text: String) -> Result<PartitionId> {
    PartitionId::parse(text).map_err(|refused| {
        let named = catalog::named(&table.schema, &table.name);
        ConnectorError::partition_id_invalid(format_args!("the table {named}"), refused)
            .context(what)
    })
}

/// The partition a table read whole, or by its key in one partition, is read in: `whole` for a
/// table read by no ordering, and `whole:<tag>` for one read by its key, which carries its key's
/// [`tag`].
pub(crate) fn whole(table: &Table) -> Result<PartitionId> {
    match tag(table).filter(|_| table.ranged()) {
        Some(tag) => id(table, "the whole of its key", format!("{WHOLE}:{tag}")),
        None => Ok(PartitionId::whole()),
    }
}

/// The partition a table read by its cursor column is read in, `cursor:<tag>:<column>`.
///
/// It carries the column's [`tag`] and its name, escaped as a range's bound is: so state left by a
/// read by another column, or by the column as it stood before it was retyped or collated
/// otherwise, names a partition no plan of the table names, and is refused. None for a table with
/// no cursor column; a `Config` refusal, `partition_id_invalid`, where the column's name,
/// escaped, takes the id past 256 bytes, which a name of 63 bytes never does.
pub(crate) fn cursor(table: &Table) -> Result<Option<PartitionId>> {
    let (Some(cursor), Some(tag)) = (&table.cursor, tag(table)) else {
        return Ok(None);
    };
    let name = &table.columns[cursor.column].0.name;
    let text = format!("{CURSOR}:{tag}:{}", escaped(name));
    let what = format!("the cursor column {}", in_quotes(name));
    id(table, &what, text)
        .map(Some)
        .map_err(|refused| refused.with_hint("name a cursor column of a shorter name"))
}

/// The kind of `id` and the tag it carries after it, where it carries one: `r`, `whole` or
/// `cursor`, and 16 lower-case hex digits, alone or before a `:`.
fn tagged(id: &str) -> Option<(&str, &str)> {
    let (kind, rest) = id.split_once(':')?;
    let tag = rest.get(..TAG_BYTES)?;
    let hex = tag
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    let ends = rest.len() == TAG_BYTES || rest.as_bytes()[TAG_BYTES] == b':';
    (hex && ends).then_some((kind, tag))
}

/// Why `id`, of a kind `table`'s partitions take, is none of them, where it carries the tag of
/// another ordering than its columns stand in now.
///
/// Such an id was written while a column of the ordering was of another type or collation than
/// now, as before it was retyped or given another collation, or in a database whose default
/// collation is another, or, of a key, before a column was renamed or the key was of other
/// columns, or of its columns in another order. The partition of another cursor column is none of
/// these: its refusal names the partition the table is read in, as any other's. The clause names
/// the columns, and their types and collations as they stand, the database's default by its
/// provider and locale, never a value; the tag is a digest, so what they were is not known. A
/// refusal for it is mended as [`RESET`] says, which its hint gives.
pub(crate) fn reordered(table: &Table, id: &PartitionId) -> Option<String> {
    let (kind, carried) = tagged(id.as_str())?;
    let ours = tag(table)?;
    let kinds: &[&str] = if table.cursor.is_some() {
        &[CURSOR]
    } else {
        &[WHOLE, RANGE]
    };
    if !kinds.contains(&kind) || carried == ours {
        return None;
    }
    if let Some(cursor) = &table.cursor {
        let column = escaped(&table.columns[cursor.column].0.name);
        let written = id.as_str().get(CURSOR.len() + 1 + TAG_BYTES + 1..);
        if written != Some(column.as_str()) {
            return None;
        }
    }
    let stand: Vec<String> = ordered(table)?
        .into_iter()
        .map(|column| {
            let collation = column
                .collation
                .as_ref()
                .map(|collation| format!(" COLLATE {}", collated(collation)))
                .unwrap_or_default();
            format!("{} {}{collation}", in_quotes(&column.name), column.declared)
        })
        .collect();
    let (whose, changed, stands) = if table.cursor.is_some() {
        (
            "its cursor column",
            "the column's type or collation is not what it was, as where it was retyped or given \
             another collation since",
            "it stands",
        )
    } else {
        (
            "the columns of its key",
            "a column of it was renamed, or its type or collation is not what it was, as where it \
             was retyped or given another collation since, or the key is of other columns, or of \
             its columns in another order",
            "they stand",
        )
    };
    Some(format!(
        "it was written under another ordering of {whose} than {stands} in now: {changed}; \
         {stands} now as {}",
        stand.join(", ")
    ))
}

/// `collation` as a refusal names it: its name, and beside the database's `default`, whose name
/// tells nothing of what orders it, its provider and its locale, as
/// [`Collation::described`] gives them.
fn collated(collation: &Collation) -> String {
    if collation.name == Collation::DEFAULT {
        collation.described()
    } else {
        collation.name.clone()
    }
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
    /// The partition id that names this range under the ordering of the key that `tag` is the
    /// tag of, `r:<tag>:<low>:<high>`, each bound escaped to printable ASCII and an open end left
    /// empty; none where it would pass 256 bytes, or where a bound is empty, which its id could
    /// not tell from an open end.
    pub(crate) fn id(&self, tag: &str) -> Option<PartitionId> {
        let [low, high] = [&self.low, &self.high].map(|bound| match bound.as_deref() {
            Some("") => None,
            Some(bound) => Some(escaped(bound)),
            None => Some(String::new()),
        });
        // `parse` refuses an id past 256 bytes.
        PartitionId::parse(format!("{RANGE}:{tag}:{}:{}", low?, high?)).ok()
    }

    /// The range `id` names under the ordering `tag` is the tag of, as [`id`](Self::id) writes
    /// it; none for an id of another shape or of another ordering, or one no range writes.
    pub(crate) fn parse(id: &PartitionId, tag: &str) -> Option<Self> {
        let rest = id.as_str().strip_prefix(RANGE)?.strip_prefix(':')?;
        let (low, high) = rest.strip_prefix(tag)?.strip_prefix(':')?.split_once(':')?;
        // An empty bound is an open end.
        let open = |bound: String| (!bound.is_empty()).then_some(bound);
        let range = Self {
            low: open(unescaped(low)?),
            high: open(unescaped(high)?),
        };
        (range.id(tag).as_ref() == Some(id)).then_some(range)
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
