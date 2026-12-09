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

use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{ConnectorError, LimitExceeded, Partition, PartitionId, Result, text};

use super::catalog::{self, Table};
use crate::types::{CatalogColumn, Collation};
pub(crate) use tag::TAG_BYTES;

/// The code of a partition no plan of its stream names.
pub(crate) const PARTITION_INVALID: &str = "partition_invalid";

/// The most bytes a partition id holds: the engine's limit, which `PartitionId::parse` holds an
/// id to, a test holds this copy to, and no constant names until the SDK names it: the engine's
/// gap D43.
const ID_BYTES: usize = 256;

/// The most bytes one bound takes in an id, escaped: any two such bounds make an id beside its
/// kind, its tag and the `:` between them, `r:<tag>:<low>:<high>`.
pub(super) const BOUND_BYTES: usize = (ID_BYTES - "r:".len() - TAG_BYTES - "::".len()) / 2;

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
                text::quoted(&cursor, QUOTED_BYTES)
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
            format!(
                "whole, as the partition {}{ranges}",
                text::quoted(&whole, QUOTED_BYTES)
            )
        };
        let table_named = catalog::named(&table.schema, &table.name);
        let message = match reordered(table, id) {
            Some(why) => format!(
                "the table {table_named} has no partition {}: {why}",
                named(id)
            ),
            None => format!(
                "the table {table_named} has no partition {}: it is read {read}",
                named(id)
            ),
        };
        Err(ConnectorError::data(message).with_code(PARTITION_INVALID))
    }
}

/// `id` as a refusal names it: quoted, but a range's, whose bounds are key values, which a refusal
/// never quotes, as `of a range of its key`.
pub(crate) fn named(id: &PartitionId) -> String {
    if id.as_str().starts_with("r:") {
        "of a range of its key".to_owned()
    } else {
        text::quoted(id, QUOTED_BYTES)
    }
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

/// `text` as an id, or a refusal of `table`, whose `what` names the part it would name: `Config`,
/// coded `limit_exceeded`, with the engine's limit of [`ID_BYTES`], since a column's name takes
/// an id past it only on a server that allows names longer than 63 bytes.
fn id(table: &Table, what: &str, text: String) -> Result<PartitionId> {
    let bytes = text.len();
    PartitionId::parse(text).map_err(|_| {
        ConnectorError::config_exceeds(LimitExceeded {
            name: "partition id bytes",
            limit: ID_BYTES as u64,
            actual: bytes as u64,
        })
        .context(what)
        .context(format_args!(
            "the table {}",
            catalog::named(&table.schema, &table.name)
        ))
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
/// no cursor column; a `Config` refusal where the column's name, escaped, takes the id past 256
/// bytes, which a name of 63 bytes never does.
pub(crate) fn cursor(table: &Table) -> Result<Option<PartitionId>> {
    let (Some(cursor), Some(tag)) = (&table.cursor, tag(table)) else {
        return Ok(None);
    };
    let name = &table.columns[cursor.column].0.name;
    let text = format!("{CURSOR}:{tag}:{}", escaped(name));
    let what = format!("the cursor column {}", text::quoted(name, QUOTED_BYTES));
    id(table, &what, text).map(Some)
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
/// provider and locale, never a value; the tag is a digest, so what they were is not known.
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
            format!(
                "{} {}{collation}",
                text::quoted(&column.name, QUOTED_BYTES),
                column.declared
            )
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
         {stands} now as {}; reset the stream, so a new full read plans it again",
        stand.join(", ")
    ))
}

/// The name of the database's default collation, as the catalog's columns render it.
const DEFAULT: &str = "pg_catalog.\"default\"";

/// `collation` as a refusal names it: its name, and beside the database's `default`, whose name
/// tells nothing of what orders it, its provider and its locale, as `pg_catalog."default" (libc
/// "en_US.utf8")`, and of libc's its `LC_CTYPE` too where that is not its `LC_COLLATE`.
fn collated(collation: &Collation) -> String {
    if collation.name != DEFAULT {
        return collation.name.clone();
    }
    let (provider, locale) = match collation.provider.as_str() {
        "c" => ("libc", &collation.collate),
        "i" => ("icu", &collation.locale),
        "b" => ("builtin", &collation.locale),
        other => (other, &collation.locale),
    };
    let mut named = format!(
        "{DEFAULT} ({provider} {}",
        text::quoted(locale, QUOTED_BYTES)
    );
    if provider == "libc" && collation.ctype != collation.collate {
        let ctype = text::quoted(&collation.ctype, QUOTED_BYTES);
        write!(named, ", LC_CTYPE {ctype}").expect("writing to a string");
    }
    named.push(')');
    named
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
        let id = format!("{RANGE}:{tag}:{}:{}", low?, high?);
        if id.len() > ID_BYTES {
            return None;
        }
        PartitionId::parse(id).ok()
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
