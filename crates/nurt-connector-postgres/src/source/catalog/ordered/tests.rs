//! Which types the source orders, apart from a server: each rule of the list, by the trees of the
//! columns it reaches.

mod server;

use super::{
    COLLATED, DEFAULT_COLLATED, INTERNAL, MONETARY, MULTIRANGES, Node, ORDERED, RANGES, order,
};
use crate::types::Order;

/// A type `name` of `schema`, of the `typtype` `kind`, collatable as `collatable` says, below a
/// range, a multirange or a composite where `inside` is true, of no extension.
fn node(schema: &str, name: &str, kind: u8, collatable: bool, inside: bool) -> Node {
    Node {
        schema: schema.to_owned(),
        name: name.to_owned(),
        kind,
        collatable,
        inside,
        extension: String::new(),
    }
}

/// A base type of `pg_catalog`, `name`, at the top of a tree.
fn catalog(name: &str) -> Node {
    node("pg_catalog", name, b'b', false, false)
}

/// `citext` of its extension, in `schema`, at the top of a tree.
fn citext(schema: &str) -> Node {
    Node {
        extension: "citext".to_owned(),
        ..node(schema, "citext", b'b', true, false)
    }
}

/// A column is ordered where every type of its tree is one the source knows the order of: each
/// type `ORDERED` names, a collatable type of `pg_catalog` `COLLATED` names at the top, `citext`
/// of its extension at the top of a column of the database's default collation, and a range of
/// `pg_catalog` `RANGES` names or a multirange `MULTIRANGES` names, over an ordered type.
#[test]
fn a_column_is_ordered_where_its_tree_holds_known_types_alone() {
    for name in ORDERED {
        assert_eq!(order(&[catalog(name)], false), Order::Held, "{name}");
    }
    for name in COLLATED {
        let collated = node("pg_catalog", name, b'b', true, false);
        assert_eq!(order(&[collated], false), Order::Held, "{name}");
    }
    for (names, kind) in [(RANGES, b'r'), (MULTIRANGES, b'm')] {
        for name in names {
            let ranged = node("pg_catalog", name, kind, false, false);
            assert_eq!(order(&[ranged], false), Order::Held, "{name}");
        }
    }
    let held = [
        vec![citext("public")],
        vec![citext("extensions")],
        vec![
            node("pg_catalog", "int4range", b'r', false, false),
            node("pg_catalog", "int4", b'b', false, true),
        ],
        vec![
            node("pg_catalog", "int8multirange", b'm', false, false),
            node("pg_catalog", "int8range", b'r', false, true),
            node("pg_catalog", "int8", b'b', false, true),
        ],
    ];
    for nodes in held {
        assert_eq!(order(&nodes, true), Order::Held, "{nodes:?}");
    }
}

/// A column is not ordered where any type of its tree is unknown, internal, defined by its own
/// definition, collatable below the top, `citext` of a column of another collation than the
/// default, or ordered by the database's default collation; the cause given last in `Order` wins,
/// and a tree of no type, which no column has, is unknown.
///
/// A range of a listed name outside `pg_catalog` is defined by its own definition, and a listed
/// range is no more ordered than its subtype.
#[test]
fn a_column_is_not_ordered_where_any_type_of_its_tree_is_not() {
    let jsonb = catalog(DEFAULT_COLLATED[0]);
    let duo = node("public", "duo", b'c', false, false);
    let int4 = node("pg_catalog", "int4", b'b', false, true);
    let text = node("pg_catalog", "text", b'b', true, true);
    let top = |schema: &str, name: &str, kind: u8| node(schema, name, kind, false, false);
    let cases = [
        (vec![catalog("regclass")], Order::Unknown),
        (vec![top("pg_catalog", "record", b'p')], Order::Unknown),
        (Vec::new(), Order::Unknown),
        (
            vec![
                top("pg_catalog", "int4range", b'r'),
                node("pg_catalog", "regclass", b'b', false, true),
            ],
            Order::Unknown,
        ),
        (
            vec![top("pg_catalog", "tsrange", b'r'), text.clone()],
            Order::CollationInside,
        ),
        (
            vec![top("public", "int4range", b'r'), int4.clone()],
            Order::Defined,
        ),
        (
            vec![top("public", "int4multirange", b'm'), int4.clone()],
            Order::Defined,
        ),
        (vec![duo.clone(), int4.clone()], Order::Defined),
        (vec![top("pg_catalog", "pg_class", b'c')], Order::Defined),
        (vec![top("public", "mood", b'e')], Order::Defined),
        (vec![top("pg_catalog", "kind", b'e')], Order::Defined),
        (
            vec![top("public", "step", b'r'), int4.clone()],
            Order::Defined,
        ),
        (vec![top("public", "steps", b'm'), int4], Order::Defined),
        (vec![top("public", "hstore", b'b')], Order::Defined),
        (vec![top("public", "jsonb", b'b')], Order::Defined),
        (vec![catalog(MONETARY[0])], Order::Monetary),
        (vec![top("public", "money", b'b')], Order::Defined),
        (vec![duo.clone(), text.clone()], Order::CollationInside),
        (
            vec![top("public", "textrange", b'r'), text],
            Order::CollationInside,
        ),
        (vec![jsonb.clone()], Order::DefaultCollation),
        (vec![duo, jsonb.clone()], Order::DefaultCollation),
        (vec![catalog("int4"), jsonb], Order::DefaultCollation),
    ];
    for (nodes, expected) in cases {
        assert_eq!(order(&nodes, true), expected, "{nodes:?}");
    }
}

/// A range or a multirange of `pg_catalog` is ordered by its name and its kind alone, as the
/// lists name it: one they do not name, as a later major adds, is unknown, whatever its subtype,
/// until it is named, and so is a listed range's name taken by a multirange, or a listed
/// multirange's by a range.
#[test]
fn a_range_of_pg_catalog_the_lists_do_not_name_is_unknown() {
    let int4 = node("pg_catalog", "int4", b'b', false, true);
    let cases = [
        vec![
            node("pg_catalog", "laterrange", b'r', false, false),
            int4.clone(),
        ],
        vec![
            node("pg_catalog", "latermultirange", b'm', false, false),
            node("pg_catalog", "laterrange", b'r', false, true),
            int4.clone(),
        ],
        vec![
            node("pg_catalog", "int4range", b'm', false, false),
            int4.clone(),
        ],
        vec![
            node("pg_catalog", "int4multirange", b'r', false, false),
            int4,
        ],
    ];
    for nodes in cases {
        assert_eq!(order(&nodes, true), Order::Unknown, "{nodes:?}");
    }
}

/// A collatable type is ordered by name: of `pg_catalog`, where `COLLATED` names it, and not where
/// `INTERNAL` does or neither does; `citext` of its extension where the column is of the
/// database's default collation alone, which lower-cases it, and not below the top, where the
/// column's collation does not reach; and no other collatable type outside `pg_catalog`.
#[test]
fn a_collatable_type_is_ordered_by_its_name_and_citext_by_the_default_alone() {
    for name in INTERNAL {
        let internal = node("pg_catalog", name, b'b', true, false);
        assert_eq!(order(&[internal], true), Order::Internal, "{name}");
    }
    let later = node("pg_catalog", "later", b'b', true, false);
    assert_eq!(order(&[later], true), Order::Unknown);
    let odd = node("public", "odd", b'b', true, false);
    assert_eq!(order(&[odd], true), Order::Defined);
    let other = Node {
        extension: "other".to_owned(),
        ..node("public", "citext", b'b', true, false)
    };
    assert_eq!(order(&[other], true), Order::Defined);
    assert_eq!(order(&[citext("public")], true), Order::Held);
    assert_eq!(order(&[citext("public")], false), Order::DefaultFolding);
    let mut below = citext("public");
    below.inside = true;
    assert_eq!(order(&[below], true), Order::CollationInside);
}

/// `citext` of its extension installed in `pg_catalog` is ordered as in any other schema, by its
/// membership before its schema: where the column is of the database's default collation alone,
/// and not below the top.
///
/// `CREATE EXTENSION citext SCHEMA pg_catalog` puts it there. A collatable `citext` of
/// `pg_catalog` of no extension is a type the lists do not name.
#[test]
fn citext_of_its_extension_in_pg_catalog_is_ordered_as_in_any_schema() {
    assert_eq!(order(&[citext("pg_catalog")], true), Order::Held);
    assert_eq!(order(&[citext("pg_catalog")], false), Order::DefaultFolding);
    let mut below = citext("pg_catalog");
    below.inside = true;
    assert_eq!(order(&[below], true), Order::CollationInside);
    let bare = node("pg_catalog", "citext", b'b', true, false);
    assert_eq!(order(&[bare], true), Order::Unknown);
}
