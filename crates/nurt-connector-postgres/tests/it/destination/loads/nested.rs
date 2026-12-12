//! Nested values through the facade: objects and arrays a source sends land as one JSON value a
//! column, or normalize into columns of their own and child tables whose rows name their parents.

use connectors_testkit::{Database, Postgres};
use nurt::{Connector, Nested, Pipeline, Side, Stream};
use nurt_testkit::canon::{self, Canon};
use serde_json::{Value, json};

use super::{columns, destination, host};
use crate::{run, succeeded};

/// The memory source, holding two rows of the stream `events`: one with an object and an array of
/// objects that hold an array, the other with an empty array.
fn source() -> Side {
    let rows = json!([
        { "id": 1, "meta": { "a": 2, "b": "x" }, "items": [{ "sku": "x", "tags": ["p", "q"] }, { "sku": "y" }] },
        { "id": 2, "items": [] },
    ]);
    Side::new(Connector::new("sh.nurt.memory")).config(json!({ "streams": { "events": rows } }))
}

/// What the JSON text `text` means, an object's null members left out; null where there is none.
fn meant(text: Option<String>) -> Canon {
    text.map_or(Canon::Null, |text| {
        canon::json(&serde_json::from_str::<Value>(&text).expect("a column's JSON parses"))
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_values_land_as_json() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let builder = Pipeline::builder("as-json", source(), destination(&database))
        .stream(Stream::new("events").nested(Nested::Json));
    succeeded(run(&host(), builder).await);
    // Each nested column is `jsonb`, in whichever order the engine gave the columns.
    let mut held = columns(&database, "events").await;
    held.sort();
    let declared: Vec<(String, String)> = [("id", "bigint"), ("items", "jsonb"), ("meta", "jsonb")]
        .iter()
        .map(|(name, declared)| ((*name).to_owned(), (*declared).to_owned()))
        .collect();
    assert_eq!(held, declared);
    let rows = database
        .admin()
        .await
        .query(
            "SELECT id, meta::text, items::text FROM events ORDER BY id",
            &[],
        )
        .await
        .expect("the table reads");
    let held: Vec<(i64, Canon, Canon)> = rows
        .iter()
        .map(|row| (row.get(0), meant(row.get(1)), meant(row.get(2))))
        .collect();
    let items = json!([{ "sku": "x", "tags": ["p", "q"] }, { "sku": "y" }]);
    let sent = vec![
        (
            1,
            canon::json(&json!({ "a": 2, "b": "x" })),
            canon::json(&items),
        ),
        (2, Canon::Null, canon::json(&json!([]))),
    ];
    assert_eq!(held, sent);
}

/// A root row of the normalized table: its id, the object's two members, and its own row id.
type Root = (i64, Option<i64>, Option<String>, Vec<u8>);

/// A child table's row: its value, its place in its array, and its own row id, its parent's and
/// its root's.
type Child = (String, i32, Vec<u8>, Vec<u8>, Vec<u8>);

/// Each root row of the normalized table `events` of `database`, by id.
async fn roots(database: &Database) -> Vec<Root> {
    database
        .admin()
        .await
        .query(
            "SELECT id, meta__a, meta__b, _nurt_id FROM events ORDER BY id",
            &[],
        )
        .await
        .expect("the table reads")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

/// Each row of the child table `table` of `database`, whose value is its column `column`, by
/// parent and place.
async fn children(database: &Database, table: &str, column: &str) -> Vec<Child> {
    let sql = format!(
        "SELECT {column}, _nurt_idx, _nurt_id, _nurt_parent_id, _nurt_root_id \
         FROM {table} ORDER BY _nurt_parent_id, _nurt_idx"
    );
    database
        .admin()
        .await
        .query(&sql, &[])
        .await
        .expect("the child table reads")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4)))
        .collect()
}

/// Each of `children`'s values and places, and whether every one names `parent` and `root`.
fn placed<'a>(children: &'a [Child], parent: &[u8], root: &[u8]) -> (Vec<(&'a str, i32)>, bool) {
    let shown = children
        .iter()
        .map(|(value, idx, ..)| (value.as_str(), *idx))
        .collect();
    let named = children
        .iter()
        .all(|(.., named_parent, named_root)| named_parent == parent && named_root == root);
    (shown, named)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_values_normalize_into_child_tables() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let normalized = Stream::new("events").nested(Nested::Normalize { max_depth: 3 });
    let builder =
        Pipeline::builder("normalized", source(), destination(&database)).stream(normalized);
    succeeded(run(&host(), builder).await);
    // The object's members are columns of their own; the arrays are tables, whose rows each name
    // their parent, their root and their place in their array.
    let roots = roots(&database).await;
    let shown: Vec<_> = roots
        .iter()
        .map(|(id, a, b, _)| (*id, *a, b.clone()))
        .collect();
    assert_eq!(shown, [(1, Some(2), Some("x".to_owned())), (2, None, None)]);
    let first = &roots[0].3;
    let items = children(&database, "events__items", "sku").await;
    assert_eq!(
        placed(&items, first, first),
        (vec![("x", 0), ("y", 1)], true)
    );
    let tags = children(&database, "events__items__tags", "value").await;
    let item = &items[0].2;
    assert_eq!(placed(&tags, item, first), (vec![("p", 0), ("q", 1)], true));
}
