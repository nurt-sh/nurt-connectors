//! A flush that fails under the table writer: a connection lost mid-`COPY` or mid-commit, a
//! commit the server refused, and a table another pipeline took meanwhile.

use std::sync::Arc;
use std::time::Duration;

use connectors_testkit::Postgres;
use nurt_connector::arrow_array::{Int64Array, StringArray};
use nurt_connector::{ConnectorErrorKind, LogicalType, SegmentId};
use tokio::time;
use tokio_postgres::Client;

use super::{Loading, PATIENCE, batch, flushed, flushing, named, refused, table};

/// The key of the advisory lock a test holds to stop a flush where it wants it stopped.
const HOLD: i64 = 7_101_997;

/// Makes `trigger`, on the staging table of `t`, wait for the advisory lock [`HOLD`], which
/// `admin` takes first.
async fn hold(admin: &Client, trigger: &str) {
    admin
        .batch_execute(&format!(
            "SELECT pg_advisory_lock({HOLD}); \
             CREATE FUNCTION hold() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN PERFORM pg_advisory_xact_lock({HOLD}); RETURN NEW; END $$; \
             CREATE {trigger} EXECUTE FUNCTION hold()"
        ))
        .await
        .expect("the trigger is made");
}

/// Undoes [`hold`].
async fn release(admin: &Client) {
    admin
        .batch_execute(&format!(
            "DROP FUNCTION hold() CASCADE; SELECT pg_advisory_unlock({HOLD})"
        ))
        .await
        .expect("the trigger is dropped");
}

/// Ends the connection that runs a statement starting with `statement` and waits for the lock of
/// [`hold`].
async fn end_waiting(admin: &Client, statement: &str) {
    let ended = async {
        loop {
            let ended = admin
                .query(
                    "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity \
                     WHERE datname = current_database() AND wait_event_type = 'Lock' \
                     AND query LIKE $1",
                    &[&format!("{statement}%")],
                )
                .await
                .expect("the activity is read");
            if !ended.is_empty() {
                return;
            }
            time::sleep(Duration::from_millis(20)).await;
        }
    };
    time::timeout(PATIENCE, ended)
        .await
        .expect("a connection waits for the lock");
}

#[tokio::test]
async fn a_connection_lost_mid_copy_stages_nothing() {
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
    let mut writer = loading.writer(&t).await;
    let admin = loading.database.admin().await;
    hold(
        &admin,
        "TRIGGER hold BEFORE INSERT ON \"_nurt_staging__t\" FOR EACH ROW",
    )
    .await;
    // Three batches of about 2.5 MiB, which the flush sends in many chunks.
    let long = "x".repeat(100);
    for segment in 0..3 {
        let ids: Vec<i64> = (segment * 25_000..(segment + 1) * 25_000).collect();
        let names: Vec<String> = ids.iter().map(|id| format!("{long}{id}")).collect();
        let rows = batch(vec![
            ("id", Arc::new(Int64Array::from(ids))),
            ("name", Arc::new(StringArray::from(names))),
        ]);
        let segment = SegmentId(u64::try_from(segment).unwrap() + 1);
        writer.write(segment, rows).await.unwrap();
    }
    let task = flushing(writer);
    end_waiting(&admin, "COPY").await;
    let (mut writer, flushed_first) = flushed(task).await;
    let error = flushed_first.expect_err("the flush fails");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    release(&admin).await;
    assert_eq!(loading.staged_count("t").await, 0);
    assert!(loading.recorded().await.is_empty());
    writer.write(SegmentId(4), named(&[-1, -2])).await.unwrap();
    let stats = writer.flush().await.expect("the next flush stages");
    // What the lost flush held is staged once, with what came after it.
    assert_eq!(stats.rows, 75_002);
    assert_eq!(loading.staged_count("t").await, 75_002);
    let distinct = loading
        .rows("SELECT count(DISTINCT id)::text FROM \"_nurt_staging__t\"")
        .await;
    assert_eq!(distinct, ["75002"]);
    assert_eq!(loading.recorded().await.len(), 4);
}

#[tokio::test]
async fn a_commit_without_an_answer_fails_every_later_flush() {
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
    let mut writer = loading.writer(&t).await;
    let admin = loading.database.admin().await;
    hold(
        &admin,
        "CONSTRAINT TRIGGER hold AFTER INSERT ON \"_nurt_staging__t\" \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW",
    )
    .await;
    writer.write(SegmentId(1), named(&[1, 2])).await.unwrap();
    let task = flushing(writer);
    end_waiting(&admin, "COMMIT").await;
    let (mut writer, flushed_first) = flushed(task).await;
    let error = flushed_first.expect_err("the flush fails");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    release(&admin).await;
    let error = writer.flush().await.expect_err("a later flush fails");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient);
    writer.write(SegmentId(2), named(&[3])).await.unwrap();
    let error = writer.flush().await.expect_err("a later flush fails");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient);
    assert_eq!(loading.staged_count("t").await, 0);
    assert!(loading.recorded().await.is_empty());
}

#[tokio::test]
async fn a_commit_the_server_refused_leaves_the_table_writer_usable() {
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
    let mut writer = loading.writer(&t).await;
    let admin = loading.database.admin().await;
    admin
        .batch_execute(
            "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'refused at commit'; END $$; \
             CREATE CONSTRAINT TRIGGER refuse AFTER INSERT ON \"_nurt_staging__t\" \
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse()",
        )
        .await
        .expect("the trigger is made");
    writer.write(SegmentId(1), named(&[1, 2])).await.unwrap();
    let error = refused(writer.flush().await);
    assert_ne!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(loading.staged_count("t").await, 0);
    admin
        .batch_execute("DROP FUNCTION refuse() CASCADE")
        .await
        .expect("the trigger is dropped");
    writer.write(SegmentId(2), named(&[3])).await.unwrap();
    let stats = writer
        .flush()
        .await
        .expect("a commit the server answered leaves the table writer usable");
    assert_eq!(
        stats.rows, 3,
        "the refused flush's rows are staged again, with the new"
    );
    assert_eq!(loading.recorded_rows().await, ["(1,2)", "(2,1)"]);
}

#[tokio::test]
async fn a_flush_refuses_a_table_another_pipeline_took_since_it_opened() {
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
    let mut writer = loading.writer(&t).await;
    writer.write(SegmentId(1), named(&[1])).await.unwrap();
    loading
        .database
        .admin()
        .await
        .batch_execute("UPDATE _nurt_owners SET pipeline = 'other' WHERE name = 't'")
        .await
        .expect("the owner changes");
    let error = refused(writer.flush().await);
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("table_owned"));
    assert_eq!(loading.staged_count("t").await, 0);
    assert!(loading.recorded().await.is_empty());
}
