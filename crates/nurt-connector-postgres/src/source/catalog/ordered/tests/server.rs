//! Which types the source orders, against a server, the testkit's, which this skips where none
//! can run: every type of a default btree ordering that the server holds is one the list names.

use connectors_testkit::Postgres;

use super::super::{Node, order};
use crate::types::Order;

/// Every type the server orders by a default btree ordering of its own is one the source's list
/// classifies, on every major the testkit runs: a type a later major adds fails this until it is
/// named, and is read whole meanwhile.
///
/// The polymorphic types an ordering takes for an enum, an array, a range, a multirange or a
/// record are not listed: the walk of a column's tree decides those by what they hold, and so are
/// arrays, as `oidvector` is.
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
                 t.typtype::pg_catalog.text, t.typcollation <> 0 \
             FROM pg_catalog.pg_opclass c \
             JOIN pg_catalog.pg_am m ON m.oid = c.opcmethod AND m.amname = 'btree' \
             JOIN pg_catalog.pg_type t ON t.oid = c.opcintype \
             JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace \
             WHERE c.opcdefault AND t.typtype <> 'p' \
                 AND NOT (t.typelem <> 0 AND t.typsubscript \
                     = 'pg_catalog.array_subscript_handler'::pg_catalog.regproc) \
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
        };
        if order(std::slice::from_ref(&node)) == Order::Unknown {
            unknown.push(format!("{}.{}", node.schema, node.name));
        }
    }
    assert!(
        unknown.is_empty(),
        "types the source does not know the order of, on Postgres {}: {unknown:?}; name each in \
         ORDERED or DEFAULT_COLLATED",
        postgres.major()
    );
}
