//! Which types the source orders, against a server, the testkit's, which these skip where none
//! can run: every type of a default btree ordering that the server holds is one the list names,
//! and every range of `pg_catalog`, and its multirange, one the lists of ranges name.

use connectors_testkit::Postgres;
use tokio_postgres::Row;

use super::super::{MULTIRANGES, Node, ORDERED, RANGES, order};
use crate::types::Order;

/// Every type the server orders by a default btree ordering of its own, and every collatable type
/// of `pg_catalog`, is one the source's list classifies, on every major the testkit runs: a type a
/// later major adds fails this until it is named, and is read whole meanwhile.
///
/// The polymorphic types an ordering takes for an enum, an array, a range, a multirange or a
/// record are not listed, nor are arrays, as `oidvector` is: the walk of a column's tree goes
/// through an array to what it holds, leaves an enum or a composite unordered, as its own
/// definition orders it, and decides a range or a multirange of `pg_catalog` by its name, which
/// [`RANGES`] or [`MULTIRANGES`] lists, and by the subtype its tree holds. Each type is classified
/// at the top of a column of the database's default collation.
#[tokio::test]
async fn every_type_of_a_default_btree_ordering_is_classified() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = database.admin().await;
    let rows = client
        .query(
            "SELECT n.nspname::pg_catalog.text, t.typname::pg_catalog.text, \
                 t.typtype::pg_catalog.text, t.typcollation <> 0, \
                 COALESCE((SELECT x.extname::pg_catalog.text FROM pg_catalog.pg_depend e \
                     JOIN pg_catalog.pg_extension x ON x.oid = e.refobjid \
                     WHERE e.classid = 'pg_catalog.pg_type'::pg_catalog.regclass \
                         AND e.objid = t.oid AND e.deptype = 'e' \
                         AND e.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass), '') \
             FROM pg_catalog.pg_type t \
             JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
             WHERE t.typtype NOT IN ('p', 'd') \
                 AND NOT (t.typelem <> 0 AND t.typsubscript \
                     = 'pg_catalog.array_subscript_handler'::pg_catalog.regproc) \
                 AND (EXISTS (SELECT 1 FROM pg_catalog.pg_opclass c \
                         JOIN pg_catalog.pg_am m ON m.oid = c.opcmethod AND m.amname = 'btree' \
                         WHERE c.opcdefault AND c.opcintype = t.oid) \
                     OR (t.typcollation <> 0 AND n.nspname = 'pg_catalog')) \
             ORDER BY 1, 2",
            &[],
        )
        .await
        .expect("the types of the default btree orderings");
    assert!(rows.len() > 30, "{} types", rows.len());
    let mut unknown = Vec::new();
    for row in rows {
        let kind: String = row.get(2);
        let node = Node {
            schema: row.get(0),
            name: row.get(1),
            kind: kind.bytes().next().unwrap_or_default(),
            collatable: row.get(3),
            inside: false,
            extension: row.get(4),
        };
        if order(std::slice::from_ref(&node), true) == Order::Unknown {
            unknown.push(format!("{}.{}", node.schema, node.name));
        }
    }
    assert!(
        unknown.is_empty(),
        "types the source does not know the order of, on Postgres {}: {unknown:?}; name each in \
         ORDERED, COLLATED, INTERNAL or DEFAULT_COLLATED",
        postgres.major()
    );
}

/// Each range of `pg_catalog` the server holds: its name; its multirange's schema and name; its
/// subtype's schema, name, `typtype` and whether it takes a collation; whether the range compares
/// its subtype under a collation; and whether by its subtype's default btree ordering.
const CATALOG_RANGES: &str = "\
    SELECT r.typname::pg_catalog.text, mn.nspname::pg_catalog.text, m.typname::pg_catalog.text, \
        sn.nspname::pg_catalog.text, s.typname::pg_catalog.text, s.typtype::pg_catalog.text, \
        s.typcollation <> 0, g.rngcollation <> 0, \
        EXISTS (SELECT 1 FROM pg_catalog.pg_opclass c \
            JOIN pg_catalog.pg_am a ON a.oid = c.opcmethod AND a.amname = 'btree' \
            WHERE c.oid = g.rngsubopc AND c.opcdefault AND c.opcintype = g.rngsubtype) \
    FROM pg_catalog.pg_range g \
    JOIN pg_catalog.pg_type r ON r.oid = g.rngtypid \
    JOIN pg_catalog.pg_namespace rn ON rn.oid = r.typnamespace \
    JOIN pg_catalog.pg_type m ON m.oid = g.rngmultitypid \
    JOIN pg_catalog.pg_namespace mn ON mn.oid = m.typnamespace \
    JOIN pg_catalog.pg_type s ON s.oid = g.rngsubtype \
    JOIN pg_catalog.pg_namespace sn ON sn.oid = s.typnamespace \
    WHERE rn.nspname = 'pg_catalog' \
    ORDER BY 1";

/// What `row`, a range of [`CATALOG_RANGES`], breaks of what the lists of ranges say of it, each
/// a sentence: that [`RANGES`] names it and [`MULTIRANGES`] its multirange, of `pg_catalog`; that
/// it compares its subtype, a type [`ORDERED`] names, by the subtype's default btree ordering and
/// under no collation; and that the source orders a column of its multirange, whose tree holds
/// the multirange, the range and the subtype.
fn unsound(row: &Row) -> Vec<String> {
    let node = |schema: String, name: String, kind: &str, collatable: bool, inside: bool| Node {
        schema,
        name,
        kind: kind.bytes().next().unwrap_or_default(),
        collatable,
        inside,
        extension: String::new(),
    };
    let range: String = row.get(0);
    let (schema, multirange): (String, String) = (row.get(1), row.get(2));
    let subtype = node(row.get(3), row.get(4), row.get(5), row.get(6), true);
    let (collated, by_default): (bool, bool) = (row.get(7), row.get(8));
    let mut failures = Vec::new();
    if !RANGES.contains(&range.as_str()) {
        failures.push(format!("{range} is in no list: name it in RANGES"));
    }
    if schema != "pg_catalog" || !MULTIRANGES.contains(&multirange.as_str()) {
        failures.push(format!(
            "{range}'s multirange {schema}.{multirange} is in no list: name it in MULTIRANGES"
        ));
    }
    if collated || !by_default {
        failures.push(format!(
            "{range} compares its subtype by other than its default btree ordering, or under a \
             collation"
        ));
    }
    if subtype.schema != "pg_catalog" || !ORDERED.contains(&subtype.name.as_str()) {
        failures.push(format!(
            "{range}'s subtype {}.{} is not in ORDERED",
            subtype.schema, subtype.name
        ));
    }
    let tree = [
        node(schema, multirange, "m", false, false),
        node("pg_catalog".to_owned(), range, "r", false, true),
        subtype,
    ];
    if order(&tree, true) != Order::Held {
        failures.push(format!(
            "a column of {} is not ordered: {tree:?}",
            tree[0].name
        ));
    }
    failures
}

/// Every range of `pg_catalog` the server holds is one [`RANGES`] names, and its multirange one
/// [`MULTIRANGES`] names, and every one they name is the server's, on every major the testkit
/// runs, none of which lacks one.
///
/// Each compares its subtype, a type of `pg_catalog` [`ORDERED`] names, by that subtype's default
/// btree ordering and under no collation, so it orders by its values alone, and the source orders
/// a column of its multirange, whose tree holds it and its subtype ([`unsound`]).
///
/// A range's ordering is `anyrange`'s, so [`every_type_of_a_default_btree_ordering_is_classified`]
/// finds none: a range a later major adds fails this until it is named, and is read whole
/// meanwhile.
#[tokio::test]
async fn every_range_of_pg_catalog_is_named_and_orders_its_subtype_by_default() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = database.admin().await;
    let rows = client
        .query(CATALOG_RANGES, &[])
        .await
        .expect("the ranges of pg_catalog");
    let mut found = Vec::new();
    let mut failures = Vec::new();
    for row in &rows {
        failures.extend(unsound(row));
        let (range, schema, multirange): (String, String, String) =
            (row.get(0), row.get(1), row.get(2));
        if schema == "pg_catalog" {
            found.push(multirange);
        }
        found.push(range);
    }
    for name in RANGES.iter().chain(&MULTIRANGES) {
        if !found.iter().any(|range| range == name) {
            failures.push(format!(
                "{name} is named but is no range of pg_catalog here"
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "the ranges of pg_catalog on Postgres {}: {failures:#?}",
        postgres.major()
    );
}
