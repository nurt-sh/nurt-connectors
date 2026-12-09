//! The tag of an ordering, held to its known vectors: ids that carry it persist between runs and
//! releases, so the fields it digests, their bytes, and the digest never change.

mod server;

use super::{TAG_BYTES, bytes, fnv1a, tag};
use crate::types::{CatalogColumn, Collation, Tree, Typed};

/// A column `name` of the type `name` of `schema`, of the typmod `typmod`, collated as
/// `collation` says.
fn column(
    name: &str,
    (schema, typname, typmod): (&str, &str, i32),
    collation: Option<Collation>,
) -> CatalogColumn {
    CatalogColumn {
        name: name.to_owned(),
        declared: typname.to_owned(),
        typtype: b'b',
        array: false,
        tree: Tree::default(),
        not_null: true,
        domain: false,
        collation,
        typed: Typed {
            schema: schema.to_owned(),
            name: typname.to_owned(),
            typmod,
        },
    }
}

/// The collation `C` of libc, by the name `name`, as every major from 15 to 19 holds it.
fn libc_c(name: &str) -> Collation {
    Collation {
        name: name.to_owned(),
        provider: "c".to_owned(),
        deterministic: true,
        collate: "C".to_owned(),
        ctype: "C".to_owned(),
        locale: String::new(),
        rules: String::new(),
    }
}

/// An ICU collation of the locale `locale`, deterministic as `deterministic` says.
fn icu(locale: &str, deterministic: bool) -> Collation {
    Collation {
        name: "pg_catalog.\"default\"".to_owned(),
        provider: "i".to_owned(),
        deterministic,
        collate: String::new(),
        ctype: String::new(),
        locale: locale.to_owned(),
        rules: String::new(),
    }
}

/// FNV-1a 64 is the published one: its vectors of the empty string, `a` and `foobar`.
#[test]
fn the_digest_is_fnv_1a_64() {
    assert_eq!(fnv1a(b""), 0xcbf2_9ce4_8422_2325);
    assert_eq!(fnv1a(b"a"), 0xaf63_dc4c_8601_ec8c);
    assert_eq!(fnv1a(b"foobar"), 0x8594_4171_f739_67e8);
}

/// A tag digests ten fields of each column, each ended by a zero byte, in the columns' order: its
/// name, its type's schema, name and typmod, and its collation's provider, deterministic flag,
/// `LC_COLLATE`, `LC_CTYPE`, locale and rules, empty where it takes none; written as 16 lower-case
/// hex digits.
#[test]
fn a_tag_is_its_columns_fields_digested() {
    let key = column("k", ("pg_catalog", "int4", -1), None);
    assert_eq!(bytes([&key]), b"k\0pg_catalog\0int4\0-1\0\0\0\0\0\0\0");
    assert_eq!(tag([&key]), "0b951a851022f304");
    let collated = column(
        "c",
        ("pg_catalog", "text", -1),
        Some(libc_c("pg_catalog.\"C\"")),
    );
    assert_eq!(
        bytes([&collated]),
        b"c\0pg_catalog\0text\0-1\0c\0true\0C\0C\0\0\0"
    );
    assert_eq!(tag([&collated]), "a7c8a4007f40b1b1");
    let pair = [
        column("a", ("pg_catalog", "int4", -1), None),
        column("b", ("pg_catalog", "text", -1), Some(icu("en", true))),
    ];
    assert_eq!(tag(&pair), "bebd969d12d760b2");
    assert_eq!(tag(&pair).len(), TAG_BYTES);
    // An ICU collation's and a builtin one's, the database's `default` among them, hold no libc
    // locale.
    let icu_en = column("k", ("pg_catalog", "text", -1), Some(icu("en", true)));
    assert_eq!(
        bytes([&icu_en]),
        b"k\0pg_catalog\0text\0-1\0i\0true\0\0\0en\0\0"
    );
    assert_eq!(tag([&icu_en]), "8b3683b6d1ff4b58");
    let builtin = Collation {
        provider: "b".to_owned(),
        ..icu("C.UTF-8", true)
    };
    let builtin = column("k", ("pg_catalog", "text", -1), Some(builtin));
    assert_eq!(tag([&builtin]), "a09f976a1fe94781");
}

/// Each field of a column, and the columns' order, moves the tag; a collation's name does not,
/// nor a type's rendering, which no field holds.
#[test]
fn each_field_of_an_ordering_moves_its_tag() {
    let varchar = ("pg_catalog", "varchar", 14);
    let first = column("a", varchar, Some(libc_c("pg_catalog.\"C\"")));
    let second = column("b", ("pg_catalog", "int8", -1), None);
    let tagged = tag([&first, &second]);
    let collated = |change: fn(&mut Collation)| {
        let mut collation = libc_c("pg_catalog.\"C\"");
        change(&mut collation);
        tag([&column("a", varchar, Some(collation)), &second])
    };
    let moved = [
        tag([
            &column("z", varchar, Some(libc_c("pg_catalog.\"C\""))),
            &second,
        ]),
        tag([
            &column("a", ("public", "varchar", 14), Some(libc_c("x"))),
            &second,
        ]),
        tag([
            &column("a", ("pg_catalog", "text", 14), Some(libc_c("x"))),
            &second,
        ]),
        tag([
            &column("a", ("pg_catalog", "varchar", 24), Some(libc_c("x"))),
            &second,
        ]),
        tag([&column("a", varchar, None), &second]),
        collated(|collation| collation.provider = "i".to_owned()),
        collated(|collation| collation.deterministic = false),
        collated(|collation| collation.collate = "en_US.utf8".to_owned()),
        collated(|collation| collation.ctype = "en_US.utf8".to_owned()),
        collated(|collation| collation.locale = "en".to_owned()),
        collated(|collation| collation.rules = "&a < b".to_owned()),
        tag([&second, &first]),
        tag([&first]),
    ];
    for (place, other) in moved.iter().enumerate() {
        assert_ne!(*other, tagged, "{place}");
    }
    let renamed = column("a", varchar, Some(libc_c("public.\"c_again\"")));
    let mut rendered = first.clone();
    rendered.declared = "\"character varying\"(10)".to_owned();
    assert_eq!(tag([&renamed, &second]), tagged, "a collation renamed");
    assert_eq!(
        tag([&rendered, &second]),
        tagged,
        "a type rendered otherwise"
    );
}
