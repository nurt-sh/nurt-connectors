//! Which types the source orders, apart from a server: each rule of the list, by the trees of the
//! columns it reaches.

mod server;

use super::{DEFAULT_COLLATED, Node, ORDERED, order};
use crate::types::Order;

/// A type `name` of `schema`, of the `typtype` `kind`, collatable as `collatable` says, below a
/// range, a multirange or a composite where `inside` is true.
fn node(schema: &str, name: &str, kind: u8, collatable: bool, inside: bool) -> Node {
    Node {
        schema: schema.to_owned(),
        name: name.to_owned(),
        kind,
        collatable,
        inside,
    }
}

/// A base type of `pg_catalog`, `name`, at the top of a tree.
fn catalog(name: &str) -> Node {
    node("pg_catalog", name, b'b', false, false)
}

/// A column is ordered where every type of its tree is one the source knows the order of: each
/// type `ORDERED` names, a collatable type at the top, of any schema, and a range or multirange of
/// `pg_catalog` over an ordered type.
#[test]
fn a_column_is_ordered_where_its_tree_holds_known_types_alone() {
    for name in ORDERED {
        assert_eq!(order(&[catalog(name)]), Order::Held, "{name}");
    }
    let held = [
        vec![node("pg_catalog", "text", b'b', true, false)],
        vec![node("public", "citext", b'b', true, false)],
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
        assert_eq!(order(&nodes), Order::Held, "{nodes:?}");
    }
}

/// A column is not ordered where any type of its tree is unknown, defined by its own definition,
/// collatable below the top, or ordered by the database's default collation; the cause given last
/// in `Order` wins, and a tree of no type, which no column has, is unknown.
#[test]
fn a_column_is_not_ordered_where_any_type_of_its_tree_is_not() {
    let jsonb = catalog(DEFAULT_COLLATED[0]);
    let duo = node("public", "duo", b'c', false, false);
    let int4 = node("pg_catalog", "int4", b'b', false, true);
    let text = node("pg_catalog", "text", b'b', true, true);
    let cases = [
        (vec![catalog("regclass")], Order::Unknown),
        (
            vec![node("pg_catalog", "record", b'p', false, false)],
            Order::Unknown,
        ),
        (Vec::new(), Order::Unknown),
        (vec![duo.clone(), int4.clone()], Order::Defined),
        (
            vec![node("pg_catalog", "pg_class", b'c', false, false)],
            Order::Defined,
        ),
        (
            vec![node("public", "mood", b'e', false, false)],
            Order::Defined,
        ),
        (
            vec![node("pg_catalog", "kind", b'e', false, false)],
            Order::Defined,
        ),
        (
            vec![node("public", "step", b'r', false, false), int4.clone()],
            Order::Defined,
        ),
        (
            vec![node("public", "steps", b'm', false, false), int4],
            Order::Defined,
        ),
        (
            vec![node("public", "hstore", b'b', false, false)],
            Order::Defined,
        ),
        (
            vec![node("public", "jsonb", b'b', false, false)],
            Order::Defined,
        ),
        (vec![duo.clone(), text.clone()], Order::CollationInside),
        (
            vec![node("public", "textrange", b'r', false, false), text],
            Order::CollationInside,
        ),
        (vec![jsonb.clone()], Order::DefaultCollation),
        (vec![duo, jsonb.clone()], Order::DefaultCollation),
        (vec![catalog("int4"), jsonb], Order::DefaultCollation),
    ];
    for (nodes, expected) in cases {
        assert_eq!(order(&nodes), expected, "{nodes:?}");
    }
}
