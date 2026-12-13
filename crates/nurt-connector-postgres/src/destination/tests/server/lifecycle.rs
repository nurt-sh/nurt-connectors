//! A table's life beside its commits: a generation filled and swapped in, staging discarded,
//! segments abandoned, and tables dropped.

use connectors_testkit::Database;
use nurt_connector::{ChangeColumns, Deletion, Epoch, GenerationId, SegmentId, SegmentSet};

use super::cell::{Cell, Op, pair};
use super::fixtures::{KEYED, ORDERS, database, generation, key, table};
use super::session::Session;
use crate::connect::Statements;
use crate::destination::database::Tx;

const KEYED_NAMES: [&str; 3] = ["id", "name", "seq"];

fn keyed(id: i64, name: &str, seq: u8) -> Vec<Cell> {
    vec![Cell::Int(id), Cell::text(name), Cell::seq(seq)]
}

#[tokio::test]
async fn a_generation_is_created_filled_and_swapped_in() {
    let Some(database) = database().await else {
        return;
    };
    let mut session = Session::open(&database, "mine").await;
    let base = table("orders", Some(key(&["id"])));
    session.create(&base, KEYED).await;
    session.ready(&base).await;
    let old = vec![keyed(1, "old", 1), keyed(2, "older", 1)];
    session.stage(&base, 1, &KEYED_NAMES, old).await;
    session.publish(&[1]).await;

    // Two generations fill beside the table, which readers keep seeing as it was.
    let (third, fourth) = (generation(&base, 3), generation(&base, 4));
    for next in [&third, &fourth] {
        session.ready(next).await;
        assert!(session.exists(&session.planner.target(next)).await);
    }
    let new = vec![keyed(1, "new", 2), keyed(5, "five", 2)];
    session.stage(&third, 2, &KEYED_NAMES, new).await;
    session
        .stage(&fourth, 3, &KEYED_NAMES, vec![keyed(7, "never", 3)])
        .await;
    session.publish(&[2, 3]).await;
    let orders = session
        .select("SELECT id, name FROM orders ORDER BY id")
        .await;
    assert_eq!(orders, ["1, 'old'", "2, 'older'"]);
    let filled = session.planner.generation_table("orders", GenerationId(3));
    let sql = format!("SELECT id, name FROM \"{filled}\" ORDER BY id");
    assert_eq!(session.select(&sql).await, ["1, 'new'", "5, 'five'"]);
    let registered = session
        .select("SELECT generation FROM _nurt_generations ORDER BY 1")
        .await;
    assert_eq!(registered, ["3", "4"]);
    swapped_in(&mut session, &base, &third).await;
}

/// The commit that finishes the third generation swaps it in and drops every other.
async fn swapped_in(
    session: &mut Session,
    base: &nurt_connector::TableRef,
    third: &nurt_connector::TableRef,
) {
    let mut meta = session.meta(&[]);
    meta.finish_generations = vec![(third.path.clone(), GenerationId(3))];
    session.commit(&meta).await;
    let orders = session
        .select("SELECT id, name FROM orders ORDER BY id")
        .await;
    assert_eq!(orders, ["1, 'new'", "5, 'five'"]);
    for number in [3, 4] {
        let name = session
            .planner
            .generation_table("orders", GenerationId(number));
        assert!(!session.exists(&name).await, "{name}");
    }
    assert!(
        session
            .select("SELECT name FROM _nurt_generations")
            .await
            .is_empty()
    );
    let indexes = session
        .select("SELECT indexname FROM pg_indexes WHERE tablename = 'orders'")
        .await;
    assert!(
        indexes.is_empty(),
        "no index named after the generation stays: {indexes:?}"
    );
    // The table keeps merging: the next writer indexes it under its own name.
    session.ready(base).await;
    session
        .stage(base, 4, &KEYED_NAMES, vec![keyed(1, "newer", 5)])
        .await;
    session.publish(&[4]).await;
    let orders = session
        .select("SELECT id, name FROM orders ORDER BY id")
        .await;
    assert_eq!(orders, ["1, 'newer'", "5, 'five'"]);
}

/// Two pipelines each stage a table, and the first stages again in a newer session.
async fn staged_by_two(database: &Database) -> (Session, Session, Session) {
    let mut theirs = Session::open(database, "theirs").await;
    let mut first = Session::open(database, "mine").await;
    let orders = table("orders", None);
    first.create(&orders, ORDERS).await;
    first.ready(&orders).await;
    first
        .stage(&orders, 1, &["id", "name"], vec![pair(1, "gone")])
        .await;
    let others = table("others", None);
    theirs.create(&others, ORDERS).await;
    theirs.ready(&others).await;
    theirs
        .stage(&others, 1, &["id", "name"], vec![pair(9, "theirs")])
        .await;
    let second = Session::open(database, "mine").await;
    assert_eq!(second.epoch, Epoch(first.epoch.0 + 1));
    (first, second, theirs)
}

#[tokio::test]
async fn staging_is_discarded_and_a_table_is_dropped() {
    let Some(database) = database().await else {
        return;
    };
    let (_, mut second, mut theirs) = staged_by_two(&database).await;
    let orders = table("orders", None);
    // The newer session stages, and discards what the older one left.
    second
        .stage(&orders, 1, &["id", "name"], vec![pair(2, "kept")])
        .await;
    second.discard().await;
    let staging = second.staging("orders");
    let staged = second
        .select(&format!("SELECT id, name FROM {staging}"))
        .await;
    assert_eq!(staged, ["2, 'kept'"]);
    let sql = "SELECT pipeline, epoch, name FROM _nurt_segments ORDER BY 1";
    let segments = second.select(sql).await;
    assert_eq!(segments, ["'mine', 2, 'orders'", "'theirs', 1, 'others'"]);
    let others = theirs.staging("others");
    let theirs_rows = theirs.select(&format!("SELECT name FROM {others}")).await;
    assert_eq!(
        theirs_rows,
        ["'theirs'"],
        "another pipeline's staging stays"
    );
    abandoned(&mut second, &orders).await;
    released(&database).await;
    dropped(&database, &mut theirs).await;
}

/// Segments the load abandoned are removed, and the rest of the commit publishes.
async fn abandoned(session: &mut Session, orders: &nurt_connector::TableRef) {
    let names = ["id", "name"];
    session
        .stage(orders, 5, &names, vec![pair(5, "abandoned")])
        .await;
    session
        .stage(orders, 6, &names, vec![pair(6, "published")])
        .await;
    let mut meta = session.meta(&[6]);
    meta.abandoned = SegmentSet::from_iter([SegmentId(5)]);
    session.commit(&meta).await;
    let rows = session
        .select("SELECT id, name FROM orders ORDER BY id")
        .await;
    assert_eq!(rows, ["6, 'published'"]);
    let staging = session.staging("orders");
    let staged = session.select(&format!("SELECT id FROM {staging}")).await;
    assert_eq!(staged, ["2"], "the session's own unpublished segment stays");
}

/// A record of a table whose staging table is gone is released, the table itself left.
async fn released(database: &Database) {
    let mut session = Session::open(database, "mine").await;
    let staging = session.staging("orders");
    let kept = Statements::default();
    let tx = Tx::new(
        session.client.transaction().await.expect("a transaction"),
        &kept,
    );
    tx.transaction()
        .batch_execute(&format!("DROP TABLE {staging}"))
        .await
        .expect("a drop");
    tx.commit().await.expect("the drop commits");
    session.discard().await;
    assert_eq!(session.recorded("_nurt_owners", "name", "orders").await, 0);
    assert!(session.exists("orders").await);
    assert_eq!(session.recorded("_nurt_owners", "name", "others").await, 1);
}

/// A change stream's table and a table with a generation, each with what it holds beside itself.
async fn tables_beside_their_tables(owner: &mut Session) -> (String, String) {
    let mut merge = key(&["id"]);
    merge.changes = Some(ChangeColumns {
        op: "op".into(),
        unchanged: None,
        deletion: Deletion::Hard,
    });
    let ledger = table("ledger", Some(merge));
    owner.create(&ledger, KEYED).await;
    owner.ready(&ledger).await;
    let cells =
        |id: i64, seq: u8, op: Op| vec![Cell::Int(id), Cell::text("x"), Cell::seq(seq), op.cell()];
    let names = ["id", "name", "seq", "op"];
    let rows = vec![
        cells(1, 1, Op::Insert),
        cells(2, 2, Op::Insert),
        cells(2, 3, Op::Delete),
    ];
    owner.stage(&ledger, 1, &names, rows).await;
    owner.publish(&[1]).await;
    assert_eq!(owner.select("SELECT id FROM ledger").await, ["1"]);
    let sets = table("sets", Some(key(&["id"])));
    owner.create(&sets, KEYED).await;
    owner.ready(&sets).await;
    let pending = generation(&sets, 2);
    owner.ready(&pending).await;
    owner
        .stage(&pending, 2, &KEYED_NAMES, vec![keyed(1, "p", 1)])
        .await;
    (
        owner.planner.tombstone_table("ledger"),
        owner.planner.target(&pending),
    )
}

/// A table is dropped with its generations, tombstones and registrations, and again: nothing is
/// left to drop.
///
/// Another pipeline may then create a table of its name.
async fn dropped(database: &Database, theirs: &mut Session) {
    let mut owner = Session::open(database, "owner").await;
    let (tombstones, generation_table) = tables_beside_their_tables(&mut owner).await;
    assert!(owner.exists(&tombstones).await);
    assert!(owner.exists(&generation_table).await);
    // A generation no row reached was never made: finishing it empties the table it replaces,
    // and its tombstones, each by a delete with no condition.
    let mut emptied = owner.meta(&[]);
    emptied.finish_generations = vec![(table("ledger", None).path, GenerationId(9))];
    owner.commit(&emptied).await;
    assert!(owner.select("SELECT id FROM ledger").await.is_empty());
    let buried = format!("SELECT 1 FROM \"{tombstones}\"");
    assert!(owner.select(&buried).await.is_empty());
    let mut meta = owner.meta(&[]);
    meta.drop_tables = vec!["ledger".into(), "sets".into()];
    owner.commit(&meta).await;
    let dropped_names = [
        "ledger".to_owned(),
        tombstones,
        owner.planner.staging_table("ledger"),
        "sets".to_owned(),
        owner.planner.staging_table("sets"),
        generation_table,
    ];
    for name in dropped_names {
        assert!(!owner.exists(&name).await, "{name} was dropped");
    }
    for catalog in ["_nurt_owners", "_nurt_tables", "_nurt_generations"] {
        let sql = format!("SELECT * FROM {catalog} WHERE name IN ('ledger', 'sets')");
        let rows = owner.select(&sql).await;
        assert!(rows.is_empty(), "{catalog}: {rows:?}");
    }
    let sql = "SELECT name FROM _nurt_segments WHERE name IN ('ledger', 'sets')";
    assert!(owner.select(sql).await.is_empty());
    let mut again = owner.meta(&[]);
    again.drop_tables = vec!["ledger".into()];
    owner.commit(&again).await;
    theirs.create(&table("ledger", None), ORDERS).await;
    assert!(theirs.exists("ledger").await);
}
