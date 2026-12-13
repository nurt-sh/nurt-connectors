//! Plans that publish rows whole or by key: append, merge and a child table that follows its root.

use nurt_connector::{ChildTable, CommitMeta, Epoch, LogicalType, MergeKey, RootKey};

use super::cell::{Cell, pair};
use super::fixtures::{Fields, KEYED, ORDERS, database, key, table};
use super::session::Session;

const QUANTITIES: Fields<'static> = &[
    ("id", LogicalType::Int64, false),
    ("name", LogicalType::Utf8, true),
    ("qty", LogicalType::Int32, true),
];

const QUANTITY_NAMES: [&str; 3] = ["id", "name", "qty"];

fn quantity(id: i64, name: &str, qty: i64) -> Vec<Cell> {
    vec![Cell::Int(id), Cell::text(name), Cell::Int(qty)]
}

#[tokio::test]
async fn an_append_table_is_created_staged_and_published() {
    let Some(database) = database().await else {
        return;
    };
    let mut session = Session::open(&database, "mine").await;
    let orders = table("orders", None);
    session.create(&orders, QUANTITIES).await;
    session.ready(&orders).await;
    let declared: Vec<String> = session
        .columns_of("orders")
        .await
        .into_iter()
        .map(|column| format!("{} {}", column.name, column.declared))
        .collect();
    assert_eq!(declared, ["id bigint", "name text", "qty integer"]);
    // What no commit of this session may publish: its own segment beside the commit's, and
    // another pipeline's rows.
    let mut theirs = Session::open(&database, "theirs").await;
    let others = table("others", None);
    theirs.create(&others, ORDERS).await;
    theirs.ready(&others).await;
    theirs
        .stage(&others, 1, &["id", "name"], vec![pair(9, "theirs")])
        .await;
    let first = vec![quantity(1, "a", 10), quantity(2, "b", 20)];
    session.stage(&orders, 1, &QUANTITY_NAMES, first).await;
    session
        .stage(&orders, 2, &QUANTITY_NAMES, vec![quantity(3, "c", 30)])
        .await;
    session
        .stage(&orders, 3, &QUANTITY_NAMES, vec![quantity(4, "later", 40)])
        .await;

    let receipt = session.publish(&[1, 2]).await;
    assert_eq!((receipt.rows, receipt.key.seq), (3, 1));
    let published = session
        .select("SELECT id, name, qty FROM orders ORDER BY id")
        .await;
    assert_eq!(published, ["1, 'a', 10", "2, 'b', 20", "3, 'c', 30"]);
    let staging = session.staging("orders");
    let waiting = session
        .select(&format!("SELECT id, name FROM {staging}"))
        .await;
    assert_eq!(
        waiting,
        ["4, 'later'"],
        "a commit removes only the rows it published"
    );
    let segments = session
        .select("SELECT pipeline, segment FROM _nurt_segments ORDER BY 1, 2")
        .await;
    assert_eq!(segments, ["'mine', 3", "'theirs', 1"]);
    let staging = theirs.staging("others");
    let theirs_rows = theirs.select(&format!("SELECT name FROM {staging}")).await;
    assert_eq!(theirs_rows, ["'theirs'"]);
    sent_again(&mut session, &receipt).await;
    let reopened = Session::open(&database, "mine").await;
    assert_eq!(reopened.epoch, Epoch(session.epoch.0 + 1));
    assert_eq!(
        reopened.landed,
        Some(receipt.key),
        "the fence row keeps the receipt"
    );
}

/// The commit sent again answers with its receipt and publishes nothing.
async fn sent_again(session: &mut Session, receipt: &nurt_connector::Receipt) {
    let meta = CommitMeta {
        key: receipt.key,
        after: None,
        ..session.meta(&[1, 2])
    };
    assert_eq!(&session.commit(&meta).await, receipt);
    assert_eq!(session.select("SELECT count(*) FROM orders").await, ["3"]);
}

#[tokio::test]
async fn a_merge_replaces_the_rows_of_its_keys() {
    let Some(database) = database().await else {
        return;
    };
    let mut session = Session::open(&database, "mine").await;
    let orders = table("orders", Some(key(&["id"])));
    session.create(&orders, KEYED).await;
    session.ready(&orders).await;
    let names = ["id", "name", "seq"];
    let row = |id: i64, name: &str, seq: u8| vec![Cell::Int(id), Cell::text(name), Cell::seq(seq)];
    session
        .stage(&orders, 1, &names, vec![row(1, "a", 1), row(2, "b", 2)])
        .await;
    session.publish(&[1]).await;
    // Key 2 is staged twice, the later sequence in the earlier segment; key 3 is new; key 1 is
    // not staged, so its row stays.
    session
        .stage(&orders, 2, &names, vec![row(2, "late", 9), row(3, "c", 3)])
        .await;
    session
        .stage(&orders, 3, &names, vec![row(2, "early", 4)])
        .await;
    let receipt = session.publish(&[2, 3]).await;
    assert_eq!(receipt.rows, 3);
    let rows = session
        .select("SELECT id, name FROM orders ORDER BY id, name")
        .await;
    assert_eq!(rows, ["1, 'a'", "2, 'late'", "3, 'c'"]);
    let staging = session.staging("orders");
    let waiting = session
        .select(&format!("SELECT count(*) FROM {staging}"))
        .await;
    assert_eq!(waiting, ["0"]);
    let key_indexes = session
        .select("SELECT indexname FROM pg_indexes WHERE tablename = 'orders'")
        .await;
    assert_eq!(
        key_indexes.len(),
        1,
        "the key is indexed where rows are staged: {key_indexes:?}"
    );
}

/// The table `roots`, merging by `id`, and its child table `items`, whose rows name their root in
/// `root`.
fn roots_and_items() -> (nurt_connector::TableRef, nurt_connector::TableRef) {
    let child = MergeKey {
        root: Some(RootKey {
            table: "roots".into(),
            id: "id".into(),
            seq: "seq".into(),
        }),
        ..key(&["root"])
    };
    (
        table("roots", Some(key(&["id"]))),
        table("items", Some(child)),
    )
}

fn root(id: i64, seq: u8) -> Vec<Cell> {
    vec![Cell::Int(id), Cell::seq(seq)]
}

fn item(root: i64, name: &str, seq: u8) -> Vec<Cell> {
    vec![Cell::Int(root), Cell::text(name), Cell::seq(seq)]
}

const ITEMS: &str = "SELECT root, name FROM items ORDER BY root, name";

#[tokio::test]
async fn a_child_table_follows_its_root() {
    let Some(database) = database().await else {
        return;
    };
    let mut session = Session::open(&database, "mine").await;
    let (roots, items) = roots_and_items();
    let root_fields: Fields<'_> = &[
        ("id", LogicalType::Int64, false),
        ("seq", LogicalType::Binary, false),
    ];
    let item_fields: Fields<'_> = &[
        ("root", LogicalType::Int64, false),
        ("name", LogicalType::Utf8, false),
        ("seq", LogicalType::Binary, false),
    ];
    session.create(&roots, root_fields).await;
    session.create(&items, item_fields).await;
    session.ready(&roots).await;
    session.ready(&items).await;
    let item_names = ["root", "name", "seq"];
    session
        .stage(&roots, 1, &["id", "seq"], vec![root(1, 1), root(2, 1)])
        .await;
    let old = vec![item(1, "old", 1), item(2, "kept", 1)];
    session.stage(&items, 1, &item_names, old).await;
    session.publish(&[1]).await;
    assert_eq!(session.select(ITEMS).await, ["1, 'old'", "2, 'kept'"]);

    // Root 1 is staged twice, so its children are the winning row's alone; a child of root 3,
    // which stages no root, is not published.
    session
        .stage(&roots, 2, &["id", "seq"], vec![root(1, 3), root(1, 5)])
        .await;
    let children = vec![item(1, "stale", 3), item(1, "new", 5), item(3, "orphan", 7)];
    session.stage(&items, 2, &item_names, children).await;
    session.publish(&[2]).await;
    assert_eq!(session.select(ITEMS).await, ["1, 'new'", "2, 'kept'"]);
    let ids = session.select("SELECT id FROM roots ORDER BY id").await;
    assert_eq!(ids, ["1", "2"], "a root is merged by its key");
    let staging = session.staging("items");
    let left = session
        .select(&format!("SELECT count(*) FROM {staging}"))
        .await;
    assert_eq!(left, ["0"], "a commit takes every row its segments staged");

    // A root staged where its child table stages nothing replaces its children with none, as the
    // commit lists the child table.
    session
        .stage(&roots, 3, &["id", "seq"], vec![root(2, 6)])
        .await;
    let mut meta = session.meta(&[3]);
    meta.child_tables = vec![ChildTable {
        table: "items".into(),
        merge: items.merge.clone().expect("a child's key"),
    }];
    session.commit(&meta).await;
    assert_eq!(session.select(ITEMS).await, ["1, 'new'"]);
    let roots = session
        .select("SELECT id, get_byte(seq, 15) FROM roots ORDER BY id")
        .await;
    assert_eq!(
        roots,
        ["1, 5", "2, 6"],
        "each root is its key's winning row"
    );
}
