//! The tag of an ordering: what a partition's id carries of the columns its part is bounded or
//! positioned by, as they stood when the id was written, so that an id written under another
//! ordering is one no plan of the table names.
//!
//! An id persists in a stream's state between runs, and between releases of the source, so the
//! tag is fixed here, and ADR 0010 spells it out: FNV-1a 64 of the columns' bytes, in their
//! order, each column's name, its type as `format_type` prints it, its domains resolved and its
//! typmod given, and its collation, schema-qualified, or nothing for a type of none, each followed
//! by a zero byte, which none of them holds; written as 16 lower-case hex digits.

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

/// The bytes the tag of `columns` digests: each column's name, its type and its collation, or
/// nothing for none, each followed by a zero byte, in the columns' order.
fn bytes<'a>(columns: impl IntoIterator<Item = &'a CatalogColumn>) -> Vec<u8> {
    let mut bytes = Vec::new();
    for column in columns {
        for field in [
            column.name.as_str(),
            column.declared.as_str(),
            column.collation.as_deref().unwrap_or_default(),
        ] {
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
