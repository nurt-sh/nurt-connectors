//! The tag of an ordering: what a partition's id carries of the columns its part is bounded or
//! positioned by, as they stood when the id was written, so that an id written under another
//! ordering is one no plan of the table names.
//!
//! An id persists in a stream's state between runs, and between releases of the source, so the
//! tag is fixed here, and ADR 0010 spells it out: FNV-1a 64 of the columns' fields, in their
//! order, as the catalog holds them, never as a session renders them, each followed by a zero
//! byte, which none of them holds; written as 16 lower-case hex digits. A column's fields are its
//! name; its type's schema, name and typmod, its domains resolved; and its collation's provider,
//! whether it is deterministic, `LC_COLLATE`, `LC_CTYPE`, locale and rules, by what it is, or six
//! empty fields for a type that takes none.

#[cfg(test)]
mod tests;

use crate::types::CatalogColumn;

/// How many bytes a tag takes in an id.
pub(crate) const TAG_BYTES: usize = 16;

/// FNV-1a 64's offset basis.
const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;

/// FNV-1a 64's prime.
const PRIME: u64 = 0x0000_0100_0000_01b3;

/// FNV-1a 64 of `bytes`.
fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(OFFSET, |hash, &byte| {
        (hash ^ u64::from(byte)).wrapping_mul(PRIME)
    })
}

/// The ten fields of `column` a tag digests, in their order: its name; its type's schema, name
/// and typmod; and its collation's provider, deterministic flag (`true` or `false`), `LC_COLLATE`,
/// `LC_CTYPE`, locale and rules, each empty for a type that takes no collation.
fn fields(column: &CatalogColumn) -> [String; 10] {
    let typed = &column.typed;
    let [provider, deterministic, collate, ctype, locale, rules] = match &column.collation {
        Some(collation) => [
            collation.provider.clone(),
            collation.deterministic.to_string(),
            collation.collate.clone(),
            collation.ctype.clone(),
            collation.locale.clone(),
            collation.rules.clone(),
        ],
        None => Default::default(),
    };
    [
        column.name.clone(),
        typed.schema.clone(),
        typed.name.clone(),
        typed.typmod.to_string(),
        provider,
        deterministic,
        collate,
        ctype,
        locale,
        rules,
    ]
}

/// The bytes the tag of `columns` digests: each column's [`fields`], each followed by a zero byte,
/// in the columns' order.
fn bytes<'a>(columns: impl IntoIterator<Item = &'a CatalogColumn>) -> Vec<u8> {
    let mut bytes = Vec::new();
    for column in columns {
        for field in fields(column) {
            bytes.extend_from_slice(field.as_bytes());
            bytes.push(0);
        }
    }
    bytes
}

/// The tag of the ordering of `columns`, in their order: FNV-1a 64 of their [`bytes`], as
/// [`TAG_BYTES`] lower-case hex digits.
pub(crate) fn tag<'a>(columns: impl IntoIterator<Item = &'a CatalogColumn>) -> String {
    format!("{:016x}", fnv1a(&bytes(columns)))
}
