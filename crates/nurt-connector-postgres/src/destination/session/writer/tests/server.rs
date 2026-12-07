//! A flush on a server: the order it takes its staging table's lock and reads its owner record in.

mod warm;

use std::sync::Arc;
use std::time::Duration;

use connectors_testkit::{Database, Postgres as Server};
use nurt_connector::arrow_array::{ArrayRef, Int64Array, RecordBatch};
use nurt_connector::prelude::*;
use nurt_connector::{SchemaVersion, SegmentId, TablePath};
use tokio::time;

use super::super::super::tests::{context, count, creates, destination};

/// The table the tests write, which [`creates`] makes.
fn table() -> TableRef {
    TableRef {
        path: TablePath::new(["t"]).expect("a table path"),
        name: "t".into(),
        version: SchemaVersion(1),
        generation: None,
        merge: None,
    }
}

/// A batch of `ids`.
fn ids(ids: &[i64]) -> RecordBatch {
    let column: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
    RecordBatch::try_from_iter([("id", column)]).expect("a batch")
}

/// How many rows the staging table of `t` holds.
async fn staged(database: &Database) -> i64 {
    count(database, "SELECT count(*) FROM \"_nurt_staging__t\"").await
}

/// Waits until a statement of `database` waits for a lock of a relation.
async fn waiting_for_a_table(database: &Database) {
    let watcher = database.admin().await;
    let waiting = async {
        loop {
            let waiters: i64 = watcher
                .query_one(
                    "SELECT count(*) FROM pg_catalog.pg_locks \
                     WHERE locktype = 'relation' AND NOT granted \
                     AND database = (SELECT oid FROM pg_catalog.pg_database \
                                     WHERE datname = current_database())",
                    &[],
                )
                .await
                .expect("the locks are counted")
                .get(0);
            if waiters > 0 {
                return;
            }
            time::sleep(Duration::from_millis(25)).await;
        }
    };
    time::timeout(Duration::from_secs(60), waiting)
        .await
        .expect("the flush waits for the staging table's lock");
}

#[tokio::test]
async fn a_flush_reads_its_owner_record_once_it_holds_its_staging_table() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut opened = destination
        .open(&context("flushing"))
        .await
        .expect("an open");
    opened
        .session
        .apply_schema(&creates("t"))
        .await
        .expect("the table is created");
    let mut writer = opened
        .session
        .writer(&table())
        .await
        .expect("a table writer");
    writer
        .write(SegmentId(1), ids(&[1, 2]))
        .await
        .expect("the batch is taken");
    // A lock a copy into the staging table waits for, held while the table changes hands.
    let holder = database.admin().await;
    holder
        .batch_execute("BEGIN; LOCK TABLE \"_nurt_staging__t\" IN SHARE MODE")
        .await
        .expect("the staging table is locked");
    let flushing = tokio::spawn(async move {
        let flushed = writer.flush().await;
        (writer, flushed)
    });
    waiting_for_a_table(&database).await;
    database
        .admin()
        .await
        .batch_execute("UPDATE _nurt_owners SET pipeline = 'other' WHERE name = 't'")
        .await
        .expect("the table changes hands");
    holder
        .batch_execute("COMMIT")
        .await
        .expect("the lock is released");
    let (_writer, flushed) = time::timeout(Duration::from_secs(60), flushing)
        .await
        .expect("the flush ends once the lock is released")
        .expect("the flush does not panic");
    let Err(error) = flushed else {
        panic!("the flush staged rows into another pipeline's table");
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("table_owned"), "{error}");
    assert_eq!(staged(&database).await, 0);
}

#[tokio::test]
async fn a_flush_into_a_table_dropped_since_its_writer_opened_is_refused_as_unowned() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut opened = destination
        .open(&context("flushing"))
        .await
        .expect("an open");
    opened
        .session
        .apply_schema(&creates("t"))
        .await
        .expect("the table is created");
    let mut writer = opened
        .session
        .writer(&table())
        .await
        .expect("a table writer");
    writer
        .write(SegmentId(1), ids(&[1]))
        .await
        .expect("the batch is taken");
    // What a commit that drops the table leaves: neither it, its staging nor its owner record.
    database
        .admin()
        .await
        .batch_execute(
            "DROP TABLE t, \"_nurt_staging__t\"; DELETE FROM _nurt_owners WHERE name = 't'",
        )
        .await
        .expect("the table is dropped");
    let error = writer.flush().await.expect_err("the table is gone");
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("table_unowned"), "{error}");
}
