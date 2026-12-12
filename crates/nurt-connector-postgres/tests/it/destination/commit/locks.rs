//! A commit and the locks it takes: its pipeline's first, so it and another session of the
//! pipeline run one after the other; then the schema's where it drops or swaps tables, so it and
//! a schema change do too; then its fence row.
//!
//! A commit that drops and swaps nothing waits for no other pipeline's. A table it dropped or
//! swapped is indexed again by its next table writer.

use std::time::Duration;

use connectors_testkit::{Database, Postgres};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::{
    CommitMeta, ConnectorError, GenerationId, LogicalType, OpenContext, PipelineId, Receipt,
    TableRef,
};
use serde_json::json;
use tokio::task::JoinHandle;
use tokio::time;
use tokio_postgres::Client;

use super::{
    Committing, NAMED, PIPELINE, SEQUENCED, config, connected, create, keyed, named, open, put,
    rows, sequenced, table,
};

/// The rows a load stages where its commit empties its staging: as many as a staging alone in a
/// commit must hold to be emptied.
const ALONE: i64 = 10_000;

/// A batch of [`ALONE`] ids and their names, from `first`.
fn alone(first: i64) -> RecordBatch {
    let ids: Vec<i64> = (first..first + ALONE).collect();
    named(&ids)
}

/// The file the staging of `t` holds its rows in, which emptying it replaces.
async fn filenode(database: &Database) -> String {
    let sql = "SELECT pg_relation_filenode('\"_nurt_staging__t\"')::text";
    rows(database, sql).await.remove(0)
}

/// What the table `t` and its staging hold: their rows.
async fn held(database: &Database) -> (usize, usize) {
    let all = "SELECT 1::text FROM t";
    let staged = "SELECT 1::text FROM \"_nurt_staging__t\"";
    (
        rows(database, all).await.len(),
        rows(database, staged).await.len(),
    )
}

/// Checks that a commit alone in the staging of `t` deletes from it, rather than wait, while
/// another session holds it in `mode`.
async fn deletes_beside(postgres: &Postgres, mode: &str) {
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, alone(0)).await;
    let database = committing.database.clone();
    let staging = filenode(&database).await;
    let holder = database.admin().await;
    holder
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE \"_nurt_staging__t\" IN {mode} MODE"
        ))
        .await
        .expect("the staging is held");
    let meta = committing.meta(&[1]);
    let committed = time::timeout(Duration::from_secs(20), committing.commit(&meta)).await;
    let committed = committed.unwrap_or_else(|_| panic!("the commit waited for {mode}"));
    committed.expect("the commit lands");
    end(&holder).await;
    let rows = usize::try_from(ALONE).expect("a count");
    assert_eq!(held(&database).await, (rows, 0), "{mode}");
    assert_eq!(filenode(&database).await, staging, "{mode}: deleted from");
}

#[tokio::test]
async fn a_commit_does_not_wait_for_a_flush_in_flight_to_empty_staging() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    // The lock a flush holds while it stages.
    deletes_beside(postgres, "ROW EXCLUSIVE").await;
}

#[tokio::test]
async fn a_commit_does_not_wait_for_a_vacuum_of_its_staging_to_empty_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    // The lock a vacuum or an analyze holds, an autovacuum's too.
    deletes_beside(postgres, "SHARE UPDATE EXCLUSIVE").await;
}

/// A session that committed a first segment of `t` with a state record, whose second commit,
/// alone in its staging of [`ALONE`] rows, empties it and then waits on the lock of that record,
/// which the client it returns holds; and the table writer it opened before, which holds a third
/// segment's batch to flush; and the staging's file before the emptying.
async fn emptying(postgres: &Postgres) -> (Stalled, Box<dyn nurt_connector::DestinationWriter>) {
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[-1])).await;
    let mut first = committing.meta(&[1]);
    first.state_delta = vec![put("cursor", "1")];
    committing
        .commit(&first)
        .await
        .expect("the first commit lands");
    committing.stage(&t, 2, alone(0)).await;
    let mut writer = committing
        .opened
        .session
        .writer(&t)
        .await
        .expect("a table writer");
    writer
        .write(nurt_connector::SegmentId(3), named(&[-2, -3]))
        .await
        .expect("the batch is taken");
    let database = committing.database.clone();
    let staging = filenode(&database).await;
    // The commit stops at its state, after its emptying, behind this lock of the record.
    let holder = database.admin().await;
    holder
        .batch_execute(&format!(
            "BEGIN; SELECT 1 FROM _nurt_state WHERE pipeline = '{PIPELINE}' FOR UPDATE"
        ))
        .await
        .expect("the record is locked");
    let mut second = committing.meta(&[2]);
    second.state_delta = vec![put("cursor", "2")];
    let task = committing_in_turn(committing, second);
    waiting(&database, 1).await;
    let stalled = Stalled {
        database,
        holder,
        task,
        staging,
    };
    (stalled, writer)
}

/// A commit stopped once it emptied its staging: what [`emptying`] returns.
struct Stalled {
    database: Database,
    holder: Client,
    task: JoinHandle<(Committing, Result<Receipt, ConnectorError>)>,
    /// The staging's file before the commit emptied it.
    staging: String,
}

/// Flushes `writer` in a task of its own, which gives it back with what its flush came to.
fn flushing(
    mut writer: Box<dyn nurt_connector::DestinationWriter>,
) -> JoinHandle<(
    Box<dyn nurt_connector::DestinationWriter>,
    Result<nurt_connector::WriteStats, ConnectorError>,
)> {
    tokio::spawn(async move {
        let flushed = writer.flush().await;
        (writer, flushed)
    })
}

#[tokio::test]
async fn a_flush_after_the_empty_stages_into_the_emptied_staging() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (stalled, writer) = emptying(postgres).await;
    // The flush waits for the commit's lock of the staging, as every flush of it now does.
    let flush = flushing(writer);
    waiting(&stalled.database, 2).await;
    end(&stalled.holder).await;
    let (mut committing, committed) = ended(stalled.task).await;
    committed.expect("the commit lands");
    let (_writer, flushed) = ended(flush).await;
    flushed.expect("the flush stages");
    let database = &stalled.database;
    assert_ne!(filenode(database).await, stalled.staging, "emptied");
    assert_eq!(committing.recorded().await, ["(3,t)"]);
    let rows = usize::try_from(ALONE).expect("a count");
    assert_eq!(held(database).await, (rows + 1, 2));
    committing.publish(&[3]).await;
    assert_eq!(held(database).await, (rows + 3, 0));
}

#[tokio::test]
async fn an_open_of_another_pipeline_while_a_commit_empties_and_a_flush_stages_waits_for_neither() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (stalled, writer) = emptying(postgres).await;
    let flush = flushing(writer);
    waiting(&stalled.database, 2).await;
    // Another pipeline's open takes no lock of the catalog of staged segments, which the commit,
    // having forgotten its segment, holds: where the catalog stands it creates nothing of it.
    let other = connected(config(&stalled.database)).await;
    let pipeline = PipelineId::parse("other").expect("a pipeline id");
    let opened = time::timeout(PATIENCE, other.open(&OpenContext { pipeline })).await;
    drop(
        opened
            .expect("the open waits for neither")
            .expect("the other pipeline opens"),
    );
    end(&stalled.holder).await;
    let (_committing, committed) = ended(stalled.task).await;
    committed.expect("the commit lands");
    let (_writer, flushed) = ended(flush).await;
    flushed.expect("the flush stages");
}

/// The longest a test waits for the server to reach a state it sets up.
const PATIENCE: Duration = Duration::from_secs(60);

/// The text the lock of schema `public` is taken on.
const SCHEMA_LOCK: &str = "sh.nurt.postgres/public";

/// The text the lock of `pipeline`'s sessions in schema `public` is taken on.
fn pipeline_lock(pipeline: &str) -> String {
    format!("sh.nurt.postgres:pipeline/{pipeline}/public")
}

/// Takes the advisory lock of `text` on a connection of its own, which holds it until [`end`].
async fn hold(database: &Database, text: &str) -> Client {
    let holder = database.admin().await;
    holder.batch_execute("BEGIN").await.expect("a transaction");
    holder
        .execute(
            "SELECT pg_catalog.pg_advisory_xact_lock(\
             pg_catalog.hashtextextended($1::pg_catalog.text, 0))",
            &[&text],
        )
        .await
        .expect("the lock is held");
    holder
}

/// Whether the advisory lock of `text` can be taken now, by a statement that does not wait.
async fn lock_is_free(database: &Database, text: &str) -> bool {
    database
        .admin()
        .await
        .query_one(
            "SELECT pg_catalog.pg_try_advisory_xact_lock(\
             pg_catalog.hashtextextended($1::pg_catalog.text, 0))",
            &[&text],
        )
        .await
        .expect("the lock is tried")
        .get(0)
}

/// Ends the transaction `holder` holds its locks in.
async fn end(holder: &Client) {
    holder.batch_execute("COMMIT").await.expect("the commit");
}

/// Waits until `count` connections of `database` wait for a lock.
async fn waiting(database: &Database, count: i64) {
    let watcher = database.admin().await;
    let waiting = async {
        loop {
            let waiting: i64 = watcher
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                     AND wait_event_type = 'Lock'",
                    &[],
                )
                .await
                .expect("the activity is read")
                .get(0);
            if waiting >= count {
                return;
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    };
    time::timeout(PATIENCE, waiting)
        .await
        .expect("the connections wait for a lock");
}

/// Commits `meta` in a task of its own, which gives `committing` back with what it came to.
fn committing_in_turn(
    mut committing: Committing,
    meta: CommitMeta,
) -> JoinHandle<(Committing, Result<Receipt, ConnectorError>)> {
    tokio::spawn(async move {
        let committed = committing.commit(&meta).await;
        (committing, committed)
    })
}

async fn ended<T>(task: JoinHandle<T>) -> T {
    time::timeout(PATIENCE, task)
        .await
        .expect("the task ends")
        .expect("the task does not panic")
}

/// Whether the pipeline's fence row can be locked now, by a transaction that does not wait.
async fn fence_is_free(database: &Database) -> bool {
    let probe = database.admin().await;
    let locked = probe
        .batch_execute(&format!(
            "BEGIN; SELECT epoch FROM _nurt_epochs WHERE pipeline = '{PIPELINE}' \
             FOR UPDATE NOWAIT; ROLLBACK"
        ))
        .await;
    locked.is_ok()
}

/// Checks that `meta` waits for the schema's lock with its pipeline's fence row free, then lands.
async fn waits_for_the_schema_first(committing: Committing, meta: CommitMeta) -> Committing {
    let database = committing.database.clone();
    let holder = hold(&database, SCHEMA_LOCK).await;
    let task = committing_in_turn(committing, meta);
    waiting(&database, 1).await;
    assert!(
        fence_is_free(&database).await,
        "the commit locked its fence row before the schema's lock"
    );
    end(&holder).await;
    let (committing, committed) = ended(task).await;
    committed.expect("the commit lands");
    committing
}

#[tokio::test]
async fn a_commit_that_drops_a_table_takes_the_schemas_lock_before_its_fence() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    let mut meta = committing.meta(&[]);
    meta.drop_tables = vec!["t".into()];
    let committing = waits_for_the_schema_first(committing, meta).await;
    assert!(!committing.exists("t").await);
}

#[tokio::test]
async fn a_commit_that_swaps_a_generation_takes_the_schemas_lock_before_its_fence() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    let generation = TableRef {
        generation: Some(GenerationId(2)),
        ..t.clone()
    };
    committing.stage(&generation, 1, named(&[1])).await;
    let mut meta = committing.meta(&[1]);
    meta.finish_generations = vec![(t.path.clone(), GenerationId(2))];
    let committing = waits_for_the_schema_first(committing, meta).await;
    assert_eq!(committing.table("t", "id", "id").await, ["(1)"]);
}

#[tokio::test]
async fn a_commit_takes_its_pipelines_lock_before_the_schemas_and_its_fence() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    committing.create(&table("t"), &NAMED).await;
    let mut meta = committing.meta(&[]);
    meta.drop_tables = vec!["t".into()];
    let database = committing.database.clone();
    let holder = hold(&database, &pipeline_lock(PIPELINE)).await;
    let task = committing_in_turn(committing, meta);
    waiting(&database, 1).await;
    assert!(
        lock_is_free(&database, SCHEMA_LOCK).await,
        "the commit took the schema's lock before its pipeline's"
    );
    assert!(
        fence_is_free(&database).await,
        "the commit locked its fence row before its pipeline's lock"
    );
    end(&holder).await;
    let (committing, committed) = ended(task).await;
    committed.expect("the commit lands");
    assert!(!committing.exists("t").await);
}

#[tokio::test]
async fn a_plain_commit_and_a_newer_open_of_its_pipeline_run_one_after_the_other() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    let database = committing.database.clone();
    let destination = connected(config(&database)).await;
    // The commit stops inside its publish, at the delete of the rows it published, before it
    // forgets their segments, behind this lock of the rows.
    let holder = database.admin().await;
    holder
        .batch_execute("BEGIN; SELECT 1 FROM \"_nurt_staging__t\" FOR UPDATE")
        .await
        .expect("the rows are locked");
    let meta = committing.meta(&[1]);
    let task = committing_in_turn(committing, meta);
    waiting(&database, 1).await;
    let opening = tokio::spawn(async move {
        let pipeline = PipelineId::parse(PIPELINE).expect("a pipeline id");
        let opened = destination.open(&OpenContext { pipeline }).await;
        (destination, opened)
    });
    waiting(&database, 2).await;
    end(&holder).await;
    let (committing, committed) = ended(task).await;
    let receipt = committed.expect("the commit lands");
    let (_destination, opened) = ended(opening).await;
    let opened = opened.expect("the newer session opens");
    assert_eq!(opened.landed, Some(receipt));
    assert!(opened.epoch > committing.opened.epoch);
    assert_eq!(committing.table("t", "id", "id").await, ["(1)", "(2)"]);
}

#[tokio::test]
async fn commits_of_two_pipelines_in_one_schema_run_at_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut held = Committing::with(database.clone(), config(&database)).await;
    let t = table("t");
    held.create(&t, &NAMED).await;
    held.stage(&t, 1, named(&[1])).await;
    // The other pipeline's statements wait at most a second for a lock.
    let mut configured = config(&database);
    configured["timeouts"] = json!({ "lock": "1s" });
    let mut other = Committing::of("other", database.clone(), configured).await;
    let u = table("u");
    other.create(&u, &NAMED).await;
    other.stage(&u, 1, named(&[2])).await;
    let holder = database.admin().await;
    holder
        .batch_execute("BEGIN; SELECT 1 FROM \"_nurt_staging__t\" FOR UPDATE")
        .await
        .expect("the rows are locked");
    let meta = held.meta(&[1]);
    let task = committing_in_turn(held, meta);
    waiting(&database, 1).await;
    let mut meta = other.meta(&[1]);
    meta.state_delta = vec![put("cursor", "1")];
    other
        .commit(&meta)
        .await
        .expect("a commit waits for no commit of another pipeline");
    end(&holder).await;
    let (held, committed) = ended(task).await;
    committed.expect("the held commit lands");
    assert_eq!(held.table("t", "id", "id").await, ["(1)"]);
    assert_eq!(other.table("u", "id", "id").await, ["(2)"]);
}

#[tokio::test]
async fn a_commit_that_drops_and_swaps_nothing_waits_for_no_schema_change() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut configured = config(&database);
    configured["timeouts"] = json!({ "lock": "1s" });
    let mut committing = Committing::with(database, configured).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    let holder = hold(&committing.database, SCHEMA_LOCK).await;
    let mut meta = committing.meta(&[1]);
    meta.state_delta = vec![put("cursor", "1")];
    committing
        .commit(&meta)
        .await
        .expect("a commit that changes no table's schema waits for no lock of the schema");
    end(&holder).await;
    assert_eq!(committing.table("t", "id", "id").await, ["(1)"]);
}

#[tokio::test]
async fn a_dropping_commit_and_a_schema_change_run_one_after_the_other() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    let mut first = committing.meta(&[]);
    first.state_delta = vec![put("cursor", "1")];
    committing.commit(&first).await.expect("the commit lands");
    let database = committing.database.clone();
    let mut other = open(&*committing.destination, "other").await;
    // The commit stops at its state, after its drop, behind this lock of the record it changes.
    let holder = database.admin().await;
    holder
        .batch_execute(&format!(
            "BEGIN; SELECT 1 FROM _nurt_state WHERE pipeline = '{PIPELINE}' FOR UPDATE"
        ))
        .await
        .expect("the record is locked");
    let mut dropping = committing.meta(&[]);
    dropping.drop_tables = vec!["t".into()];
    dropping.state_delta = vec![put("cursor", "2")];
    let task = committing_in_turn(committing, dropping);
    waiting(&database, 1).await;
    let created = tokio::spawn(async move {
        create(&mut other, &table("t"), &[("other", LogicalType::Utf8)]).await;
        other
    });
    waiting(&database, 2).await;
    end(&holder).await;
    let (committing, committed) = ended(task).await;
    committed.expect("the commit lands");
    ended(created).await;
    let owners = rows(
        &database,
        "SELECT pipeline FROM _nurt_owners WHERE name = 't'",
    )
    .await;
    assert_eq!(owners, ["other"], "the table is created after the drop");
    let columns = committing
        .rows(
            "SELECT attname::text FROM pg_attribute \
             WHERE attrelid = 't'::regclass AND attnum > 0 AND NOT attisdropped",
        )
        .await;
    assert_eq!(columns, ["other"]);
}

/// The names of the indexes of `relation`, in order.
async fn indexes(database: &Database, relation: &str) -> Vec<String> {
    database
        .admin()
        .await
        .query(
            "SELECT i.relname::text FROM pg_index x \
             JOIN pg_class i ON i.oid = x.indexrelid JOIN pg_class r ON r.oid = x.indrelid \
             WHERE r.relname = $1 ORDER BY 1",
            &[&relation],
        )
        .await
        .expect("the catalog answers")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[tokio::test]
async fn a_table_writer_after_a_drop_indexes_the_table_again() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    let staging = "_nurt_staging__t";
    let readied = indexes(&committing.database, staging).await;
    assert!(!readied.is_empty());
    let mut meta = committing.meta(&[1]);
    meta.drop_tables = vec!["t".into()];
    committing.commit(&meta).await.expect("the commit lands");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 2, named(&[2])).await;
    assert_eq!(indexes(&committing.database, staging).await, readied);
}

#[tokio::test]
async fn a_table_writer_after_a_swap_indexes_the_table_again() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let keyed = keyed("keyed");
    committing.create(&keyed, &SEQUENCED).await;
    committing.stage(&keyed, 1, sequenced(&[1])).await;
    let readied = indexes(&committing.database, "keyed").await;
    assert!(!readied.is_empty());
    let generation = TableRef {
        generation: Some(GenerationId(3)),
        ..keyed.clone()
    };
    committing.stage(&generation, 2, sequenced(&[2])).await;
    let mut meta = committing.meta(&[1, 2]);
    meta.finish_generations = vec![(keyed.path.clone(), GenerationId(3))];
    committing.commit(&meta).await.expect("the commit lands");
    committing.stage(&keyed, 3, sequenced(&[3])).await;
    assert_eq!(indexes(&committing.database, "keyed").await, readied);
}
