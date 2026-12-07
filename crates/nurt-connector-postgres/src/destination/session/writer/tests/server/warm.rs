//! A flush on a pooled connection an earlier flush left keeping its statements prepared: what the
//! table it stages into has become since is what it finds, and a change of the destination's own
//! catalog that stales a statement is told apart from a value the data holds.

use std::sync::Arc;
use std::time::Duration;

use connectors_testkit::{Database, Postgres as Server};
use nurt_connector::arrow_array::{ArrayRef, Int32Array, RecordBatch};
use nurt_connector::prelude::*;
use nurt_connector::{Field, LogicalType, SegmentId, TableSchema};
use tokio::time;

use super::super::super::super::tests::{context, count, destination};
use super::super::super::PostgresWriter;
use super::{ids, staged, table};

/// The longest a flush is waited for.
const PATIENCE: Duration = Duration::from_secs(60);

/// A table writer of `t`, of one nullable `id` of 32 bits, for the pipeline `flushing`, whose first
/// flush, of the ids `1` and `2`, has left its pooled connection keeping the flush's statements.
async fn warm(database: &Database) -> PostgresWriter {
    let destination = destination(database).await;
    let mut opened = destination
        .open(&context("flushing"))
        .await
        .expect("an open");
    let create = TableChange::Create {
        table: table(),
        schema: TableSchema::new(vec![Field::new("id", LogicalType::Int32, true)])
            .expect("a schema"),
    };
    opened
        .session
        .apply_schema(&create)
        .await
        .expect("the table is created");
    let mut writer = opened
        .session
        .writer(&table())
        .await
        .expect("a table writer");
    writer
        .write(SegmentId(1), narrow(&[1, 2]))
        .await
        .expect("the batch is taken");
    writer.flush().await.expect("the first flush stages");
    writer
}

/// A batch of `ids` of 32 bits.
fn narrow(ids: &[i32]) -> RecordBatch {
    let column: ArrayRef = Arc::new(Int32Array::from(ids.to_vec()));
    RecordBatch::try_from_iter([("id", column)]).expect("a batch")
}

/// Runs `sql` as the database's superuser.
async fn admin(database: &Database, sql: &str) {
    database
        .admin()
        .await
        .batch_execute(sql)
        .await
        .expect("the statement runs");
}

#[tokio::test]
async fn a_warm_flush_into_a_table_dropped_since_is_refused_as_unowned() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let mut writer = warm(&database).await;
    writer.write(SegmentId(2), narrow(&[3])).await.unwrap();
    admin(
        &database,
        "DROP TABLE t, \"_nurt_staging__t\"; DELETE FROM _nurt_owners WHERE name = 't'",
    )
    .await;
    let error = writer.flush().await.expect_err("the table is gone");
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("table_unowned"), "{error}");
}

/// A table dropped and created again by another pipeline is that pipeline's: the flush's kept
/// `LOCK` takes the new staging table's lock, and its owner record refuses it.
#[tokio::test]
async fn a_warm_flush_into_a_table_another_pipeline_made_again_is_refused_as_theirs() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let mut writer = warm(&database).await;
    writer.write(SegmentId(2), narrow(&[3])).await.unwrap();
    let user = &database.user;
    admin(
        &database,
        &format!(
            "DROP TABLE t, \"_nurt_staging__t\"; \
             UPDATE _nurt_owners SET pipeline = 'other' WHERE name = 't'; \
             CREATE TABLE t (id int4); \
             CREATE TABLE \"_nurt_staging__t\" (_nurt_pipeline text, _nurt_epoch int8, \
             _nurt_segment int8, _nurt_generation int8, id int4); \
             ALTER TABLE t OWNER TO \"{user}\"; ALTER TABLE \"_nurt_staging__t\" OWNER TO \"{user}\""
        ),
    )
    .await;
    let error = writer.flush().await.expect_err("the table is another's");
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("table_owned"), "{error}");
    assert_eq!(staged(&database).await, 0);
}

/// A column widened since the last flush is copied as it is now: the kept `COPY` names the columns,
/// whose types the server reads as it runs.
#[tokio::test]
async fn a_warm_flush_after_a_widen_copies_the_widened_type() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let mut writer = warm(&database).await;
    admin(
        &database,
        "ALTER TABLE t ALTER COLUMN id TYPE int8; \
         ALTER TABLE \"_nurt_staging__t\" ALTER COLUMN id TYPE int8",
    )
    .await;
    writer.write(SegmentId(2), narrow(&[3])).await.unwrap();
    writer.write(SegmentId(2), ids(&[i64::MAX])).await.unwrap();
    writer.flush().await.expect("the flush stages");
    let wide = count(
        &database,
        "SELECT count(*) FROM \"_nurt_staging__t\" WHERE id = 9223372036854775807",
    )
    .await;
    assert_eq!((staged(&database).await, wide), (4, 1));
}

/// A record whose kept statement's type refuses the segment's bytes is prepared again, which waits
/// for the `COPY` to end: the `COPY` is ended first, and the record then refused before it is
/// sent, as one prepared now would be.
#[tokio::test]
async fn a_warm_flush_whose_record_its_kept_types_refuse_ends_its_copy_first() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut opened = destination
        .open(&context("flushing"))
        .await
        .expect("an open");
    let create = TableChange::Create {
        table: table(),
        schema: TableSchema::new(vec![Field::new("id", LogicalType::Int32, true)])
            .expect("a schema"),
    };
    opened
        .session
        .apply_schema(&create)
        .await
        .expect("the table is created");
    let mut writer = opened
        .session
        .writer(&table())
        .await
        .expect("a table writer");
    // The record's statement is kept with the narrow type, which a small flush's bytes fit.
    admin(
        &database,
        "ALTER TABLE _nurt_segments ALTER COLUMN bytes TYPE int2",
    )
    .await;
    writer.write(SegmentId(1), narrow(&[1])).await.unwrap();
    writer.flush().await.expect("a small flush stages");
    let many: Vec<i32> = (0..10_000).collect();
    writer.write(SegmentId(2), narrow(&many)).await.unwrap();
    let flushed = time::timeout(PATIENCE, writer.flush())
        .await
        .expect("the flush ends, its COPY first");
    let error = flushed.expect_err("the record does not fit");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert!(error.to_string().contains("int2"), "{error}");
    assert_eq!(staged(&database).await, 1, "only the small flush's row");
}

/// A segment's record binds the connector's own values, which fit the column they go into as it
/// was when the record's statement was kept: where an operator narrowed that column of the
/// catalog since, the server's refusal of the record says so, and is `statement_stale`, which the
/// next flush, on a new connection, refuses before sending as the narrowed column's type, never a
/// value of the data's.
#[tokio::test]
async fn a_warm_flush_whose_catalog_column_was_narrowed_is_stale_then_refused() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let mut writer = warm(&database).await;
    // The catalog's record of a segment's bytes, narrowed past what the next flush stages.
    admin(
        &database,
        "DELETE FROM _nurt_segments; \
         ALTER TABLE _nurt_segments ALTER COLUMN bytes TYPE int2",
    )
    .await;
    let many: Vec<i32> = (0..10_000).collect();
    writer.write(SegmentId(2), narrow(&many)).await.unwrap();
    let error = writer.flush().await.expect_err("the record is stale");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("statement_stale"), "{error}");
    assert!(error.to_string().contains("22003"), "{error}");
    let error = writer.flush().await.expect_err("the column is narrow");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert!(error.to_string().contains("int2"), "{error}");
    assert_eq!(staged(&database).await, 2, "only the first flush's rows");
}
