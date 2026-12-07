//! Table writers and the locks of a staging table: a table writer that opens waits for no flush in
//! flight, and a flush waits for a schema change in flight before it reads the table's columns.
//!
//! Reading what a publication publishes waits for none of its tables.

use std::sync::Arc;

use connectors_testkit::Postgres;
use nurt_connector::arrow_array::{BinaryArray, Int8Array, Int32Array, Int64Array, StringArray};
use nurt_connector::{
    ChangeOp, Field, LogicalType, MergeKey, OpenContext, PipelineId, SchemaVersion, SegmentId,
    TableChange, TableRef,
};
use tokio_postgres::Client;

use super::{
    Loading, as_staged, batch, flushed, flushing, named, orders, short_locks, table,
    waiting_for_locks,
};

/// `table` at schema version `version`.
fn at(table: &TableRef, version: u32) -> TableRef {
    TableRef {
        version: SchemaVersion(version),
        ..table.clone()
    }
}

/// Holds, through `admin`, the lock a flush of `table` in flight holds on its staging table until
/// [`end`].
async fn flushing_elsewhere(admin: &Client, table: &str) {
    admin
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE \"_nurt_staging__{table}\" IN ROW EXCLUSIVE MODE"
        ))
        .await
        .expect("the lock is held");
}

/// Ends the transaction `admin` holds its locks in.
async fn end(admin: &Client) {
    admin.batch_execute("COMMIT").await.expect("the commit");
}

#[tokio::test]
async fn a_second_writer_of_a_table_waits_for_no_flush() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, short_locks).await;
    let t = table("t");
    loading
        .create(
            &t,
            &[("id", LogicalType::Int64), ("name", LogicalType::Utf8)],
        )
        .await;
    let mut first = loading.writer(&t).await;
    first.write(SegmentId(1), named(&[1])).await.unwrap();
    let admin = loading.database.admin().await;
    flushing_elsewhere(&admin, "t").await;
    let mut second = loading
        .opened
        .session
        .writer(&t)
        .await
        .expect("a second table writer, which waits for no flush");
    end(&admin).await;
    second.write(SegmentId(2), named(&[2])).await.unwrap();
    first.flush().await.expect("the flush stages");
    second.flush().await.expect("the flush stages");
    assert_eq!(loading.staged_count("t").await, 2);
}

#[tokio::test]
async fn a_writer_after_a_schema_change_waits_for_no_flush() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, short_locks).await;
    let t = table("t");
    loading.create(&t, &[("id", LogicalType::Int64)]).await;
    let mut first = loading.writer(&t).await;
    let ids = batch(vec![("id", Arc::new(Int64Array::from(vec![1])))]);
    first.write(SegmentId(1), ids).await.unwrap();
    let add = TableChange::AddColumn {
        table: at(&t, 2),
        field: Field::new("name", LogicalType::Utf8, true),
    };
    loading.opened.session.apply_schema(&add).await.unwrap();
    // The older version's table writer flushes while the new version's opens.
    let admin = loading.database.admin().await;
    flushing_elsewhere(&admin, "t").await;
    let mut second = loading
        .opened
        .session
        .writer(&at(&t, 2))
        .await
        .expect("a table writer of the new version, which waits for no flush");
    end(&admin).await;
    second.write(SegmentId(2), named(&[2])).await.unwrap();
    first.flush().await.expect("the flush stages");
    second.flush().await.expect("the flush stages");
    let epoch = loading.epoch();
    assert_eq!(
        loading.staged("t", "id, name", "id").await,
        [
            format!("(loading,{epoch},1,,1,)"),
            format!("(loading,{epoch},2,,2,n2)"),
        ]
    );
}

#[tokio::test]
async fn a_change_streams_writer_readies_its_flags_after_a_schema_change() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let orders = orders();
    let columns = [
        ("id", LogicalType::Int64),
        ("name", LogicalType::Utf8),
        ("qty", LogicalType::Int64),
        ("seq", LogicalType::Binary),
    ];
    loading.create(&orders, &columns).await;
    loading.writer(&orders).await;
    let add = TableChange::AddColumn {
        table: at(&orders, 2),
        field: Field::new("note", LogicalType::Utf8, true),
    };
    loading.opened.session.apply_schema(&add).await.unwrap();
    // Something readying adds, gone: a table writer that readies the flags adds it back.
    loading
        .database
        .admin()
        .await
        .batch_execute("ALTER TABLE \"_nurt_staging__orders\" DROP COLUMN unchanged")
        .await
        .expect("the column is dropped");
    let mut writer = loading.writer(&at(&orders, 2)).await;
    let mut seq = [0; 16];
    seq[15] = 1;
    // The update leaves `note` (field 4) unchanged.
    let flags: [Option<&[u8]>; 1] = [Some(&[0b1_0000])];
    let update = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![1]))),
        ("name", Arc::new(StringArray::from(vec!["a"]))),
        ("qty", Arc::new(Int64Array::from(vec![5]))),
        ("seq", Arc::new(BinaryArray::from_iter_values([seq]))),
        ("note", Arc::new(StringArray::from(vec![None::<&str>]))),
        (
            "op",
            Arc::new(Int8Array::from(vec![ChangeOp::Update.code()])),
        ),
        ("unchanged", Arc::new(BinaryArray::from(flags.to_vec()))),
    ]);
    writer.write(SegmentId(1), update.clone()).await.unwrap();
    writer.flush().await.expect("the flush stages");
    let staged = loading
        .rows("SELECT row(op, unchanged)::text FROM \"_nurt_staging__orders\"")
        .await;
    let names = ["id", "name", "qty", "seq", "note"];
    assert_eq!(staged, as_staged(&update, &at(&orders, 2), &names));
    assert_eq!(staged, ["(1,\"\\\\x0000000001\")"]);
}

/// A table `keyed` that merges by `id`.
fn keyed() -> TableRef {
    let mut keyed = table("keyed");
    keyed.merge = Some(MergeKey {
        columns: vec!["id".into()],
        seq: "seq".into(),
        root: None,
        changes: None,
        history: None,
    });
    keyed
}

/// Adds a column `name` to `table`, at version 2, then widens its `id` to 64 bits, at version 3.
async fn add_and_widen(loading: &mut Loading, table: &TableRef) {
    let add = TableChange::AddColumn {
        table: at(table, 2),
        field: Field::new("name", LogicalType::Utf8, true),
    };
    loading
        .opened
        .session
        .apply_schema(&add)
        .await
        .expect("the column is added");
    let widen = TableChange::Widen {
        table: at(table, 3),
        column: "id".into(),
        from: LogicalType::Int32,
        to: LogicalType::Int64,
    };
    loading
        .opened
        .session
        .apply_schema(&widen)
        .await
        .expect("the column is widened");
}

#[tokio::test]
async fn indexes_outlast_an_added_column_and_a_widen() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let (appended, keyed) = (table("appended"), keyed());
    let columns = [("id", LogicalType::Int32), ("seq", LogicalType::Binary)];
    for each in [&appended, &keyed] {
        loading.create(each, &columns).await;
        loading.writer(each).await;
    }
    let relations = [
        "appended",
        "_nurt_staging__appended",
        "keyed",
        "_nurt_staging__keyed",
    ];
    let mut readied = Vec::new();
    for relation in relations {
        readied.push(loading.indexes(relation).await);
    }
    assert!(
        !readied[1].is_empty() && !readied[3].is_empty(),
        "{readied:?}"
    );
    for each in [&appended, &keyed] {
        add_and_widen(&mut loading, each).await;
    }
    let mut writer = loading.writer(&at(&keyed, 3)).await;
    loading.writer(&at(&appended, 3)).await;
    for (relation, before) in relations.into_iter().zip(&readied) {
        assert_eq!(&loading.indexes(relation).await, before, "{relation}");
    }
    let mut seq = [0; 16];
    seq[15] = 1;
    let row = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![i64::MAX]))),
        ("seq", Arc::new(BinaryArray::from_iter_values([seq]))),
    ]);
    writer.write(SegmentId(1), row).await.unwrap();
    writer.flush().await.expect("the flush stages");
    let epoch = loading.epoch();
    assert_eq!(
        loading.staged("keyed", "id", "id").await,
        [format!("(loading,{epoch},1,,{})", i64::MAX)]
    );
}

#[tokio::test]
async fn a_flush_reads_its_columns_after_a_widen_in_flight() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let t = table("t");
    loading.create(&t, &[("id", LogicalType::Int32)]).await;
    let mut writer = loading.writer(&t).await;
    let ids = batch(vec![("id", Arc::new(Int32Array::from(vec![1, 2])))]);
    writer.write(SegmentId(1), ids).await.unwrap();
    // A widen of `id` in flight, as another session's would be.
    let admin = loading.database.admin().await;
    admin
        .batch_execute(
            "BEGIN; ALTER TABLE t ALTER COLUMN id TYPE bigint; \
             ALTER TABLE \"_nurt_staging__t\" ALTER COLUMN id TYPE bigint",
        )
        .await
        .expect("the widen runs");
    let task = flushing(writer);
    waiting_for_locks(&loading.database, 1).await;
    end(&admin).await;
    let (_, flushed) = flushed(task).await;
    flushed.expect("a flush that waited for the widen stages as it left the columns");
    let epoch = loading.epoch();
    assert_eq!(
        loading.staged("t", "id", "id").await,
        [
            format!("(loading,{epoch},1,,1)"),
            format!("(loading,{epoch},1,,2)"),
        ]
    );
}

#[tokio::test]
async fn two_writers_of_a_table_flush_at_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let t = table("t");
    loading
        .create(
            &t,
            &[("id", LogicalType::Int64), ("name", LogicalType::Utf8)],
        )
        .await;
    let (mut one, mut other) = (loading.writer(&t).await, loading.writer(&t).await);
    let ids: Vec<i64> = (0..5_000).collect();
    one.write(SegmentId(1), named(&ids)).await.unwrap();
    let ids: Vec<i64> = (5_000..10_000).collect();
    other.write(SegmentId(2), named(&ids)).await.unwrap();
    // Both flushes wait behind this lock, then go on at once.
    let admin = loading.database.admin().await;
    admin
        .batch_execute("BEGIN; LOCK TABLE \"_nurt_staging__t\" IN SHARE MODE")
        .await
        .expect("the lock is held");
    let (one, other) = (flushing(one), flushing(other));
    waiting_for_locks(&loading.database, 2).await;
    end(&admin).await;
    for task in [one, other] {
        let (_, flushed) = flushed(task).await;
        assert_eq!(flushed.expect("the flush stages").rows, 5_000);
    }
    assert_eq!(loading.staged_count("t").await, 10_000);
    let distinct = loading
        .rows("SELECT count(DISTINCT id)::text FROM \"_nurt_staging__t\"")
        .await;
    assert_eq!(distinct, ["10000"]);
    assert_eq!(loading.recorded_rows().await, ["(1,5000)", "(2,5000)"]);
}

#[tokio::test]
async fn reading_publications_waits_for_no_table_they_publish() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, short_locks).await;
    let keyed = keyed();
    let columns = [("id", LogicalType::Int32), ("seq", LogicalType::Binary)];
    loading.create(&keyed, &columns).await;
    // Check, open and a keyed table writer read a publication of every table, and one that names
    // a table, while another session holds that table exclusively.
    let admin = loading.database.admin().await;
    admin
        .batch_execute(
            "CREATE TABLE bystander (id int); \
             CREATE PUBLICATION every FOR ALL TABLES WITH (publish = 'insert'); \
             CREATE PUBLICATION named FOR TABLE bystander",
        )
        .await
        .expect("the publications are made");
    admin
        .batch_execute("BEGIN; LOCK TABLE bystander IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("the lock is held");
    loading
        .destination
        .check()
        .await
        .expect("check waits for no published table");
    let pipeline = PipelineId::parse("loading").expect("a pipeline id");
    loading.opened = loading
        .destination
        .open(&OpenContext { pipeline })
        .await
        .expect("open waits for no published table");
    loading
        .opened
        .session
        .writer(&keyed)
        .await
        .expect("a keyed table writer waits for no published table");
    end(&admin).await;
}
