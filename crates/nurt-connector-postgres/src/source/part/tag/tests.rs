//! The tag of an ordering, held to its known vectors: ids that carry it persist between runs and
//! releases, so the bytes it digests, and the digest, never change.

mod server;

use super::{TAG_BYTES, bytes, fnv1a, tag};
use crate::types::{CatalogColumn, Tree};

/// A column `name` of `declared`, collated as `collation` says.
fn column(name: &str, declared: &str, collation: Option<&str>) -> CatalogColumn {
    CatalogColumn {
        name: name.to_owned(),
        declared: declared.to_owned(),
        typtype: b'b',
        array: false,
        tree: Tree::default(),
        not_null: true,
        domain: false,
        collation: collation.map(str::to_owned),
    }
}

/// FNV-1a 64 is the published one: its vectors of the empty string, `a` and `foobar`.
#[test]
fn the_digest_is_fnv_1a_64() {
    assert_eq!(fnv1a(b""), 0xcbf2_9ce4_8422_2325);
    assert_eq!(fnv1a(b"a"), 0xaf63_dc4c_8601_ec8c);
    assert_eq!(fnv1a(b"foobar"), 0x8594_4171_f739_67e8);
}

/// A tag digests each column's name, type and collation, each ended by a zero byte, in the
/// columns' order, and is written as 16 lower-case hex digits.
#[test]
fn a_tag_is_its_columns_bytes_digested() {
    let key = column("k", "integer", None);
    assert_eq!(bytes([&key]), b"k\0integer\0\0");
    assert_eq!(tag([&key]), "803699c6be8592b8");
    let collated = column("c", "text", Some("pg_catalog.\"C\""));
    assert_eq!(tag([&collated]), "d1c8ad06ef6286e5");
    let pair = [
        column("a", "integer", None),
        column("b", "text", Some("pg_catalog.\"default\"")),
    ];
    assert_eq!(
        bytes(&pair),
        b"a\0integer\0\0b\0text\0pg_catalog.\"default\"\0"
    );
    assert_eq!(tag(&pair), "b4e2613a885d6d63");
    assert_eq!(tag(&pair).len(), TAG_BYTES);
}

/// Each part of a column, and the columns' order, moves the tag: a name, a type, a typmod, a
/// collation, and a key whose columns change places.
#[test]
fn each_part_of_an_ordering_moves_its_tag() {
    let first = column("a", "character varying(10)", Some("pg_catalog.\"default\""));
    let second = column("b", "bigint", None);
    let tagged = tag([&first, &second]);
    let moved = [
        tag([
            &column("z", "character varying(10)", Some("pg_catalog.\"default\"")),
            &second,
        ]),
        tag([
            &column("a", "text", Some("pg_catalog.\"default\"")),
            &second,
        ]),
        tag([
            &column("a", "character varying(20)", Some("pg_catalog.\"default\"")),
            &second,
        ]),
        tag([
            &column("a", "character varying(10)", Some("pg_catalog.\"C\"")),
            &second,
        ]),
        tag([&column("a", "character varying(10)", None), &second]),
        tag([&second, &first]),
        tag([&first]),
    ];
    for (place, other) in moved.iter().enumerate() {
        assert_ne!(*other, tagged, "{place}");
    }
    assert_eq!(
        tag([&first, &second]),
        tagged,
        "a tag is the same for the same columns"
    );
}
