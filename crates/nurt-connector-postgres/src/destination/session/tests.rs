mod cancel;
pub(super) mod plans;

use std::collections::BTreeSet;
use std::fs;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use connectors_testkit::{Database, Postgres as Server, Proxy};
use nurt_connector::arrow_array::{ArrayRef, Int64Array, RecordBatch};
use nurt_connector::arrow_schema::{DataType, Field as ArrowField, Schema};
use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{self, SqlPlanner};
use nurt_connector::{
    CommitKey, CommitMeta, Epoch, Field, PipelineId, SchemaVersion, SegmentId, SegmentSet,
    StateChange, StateRecord, TablePath,
};
use serde_json::{Value, json};
use tokio::time;

use super::{PostgresSession, Written, savepointed};
use crate::connect::Statements;
use crate::connect::tests::server as connect_server;
use crate::destination::database::{Tx, run_all};
use crate::destination::dialect::Postgres;
use crate::destination::{PostgresDestination, PostgresDestinationConfig};

fn table(name: &str, generation: Option<u64>) -> TableRef {
    TableRef {
        path: TablePath::new([name]).expect("a table path"),
        name: name.into(),
        version: SchemaVersion(1),
        generation: generation.map(nurt_connector::GenerationId),
        merge: None,
    }
}

fn segments(ids: &[u64]) -> SegmentSet {
    let mut set = SegmentSet::new();
    for id in ids {
        set.insert(SegmentId(*id));
    }
    set
}

fn names(columns: &[&str]) -> BTreeSet<String> {
    columns.iter().map(|&name| name.to_owned()).collect()
}

#[test]
fn what_was_staged_is_noted_by_segment_table_and_generation() {
    let written = Written::default();
    let (plain, generated) = (table("t", None), table("t", Some(3)));
    written.note(&plain, SegmentId(1), ["a".to_owned(), "b".to_owned()]);
    written.note(&plain, SegmentId(1), ["c".to_owned()]);
    written.note(&plain, SegmentId(2), ["z".to_owned()]);
    written.note(&generated, SegmentId(1), ["g".to_owned()]);
    let first = written.of(&segments(&[1]));
    assert_eq!(first.len(), 2);
    assert_eq!(first[&("t".to_owned(), None)], names(&["a", "b", "c"]));
    assert_eq!(
        first[&("t".to_owned(), generated.generation)],
        names(&["g"])
    );
    let both = written.of(&segments(&[1, 2]));
    assert_eq!(both[&("t".to_owned(), None)], names(&["a", "b", "c", "z"]));
    assert_eq!(
        written.of(&segments(&[2]))[&("t".to_owned(), None)],
        names(&["z"])
    );
    assert!(written.of(&segments(&[3])).is_empty());
    assert!(written.of(&SegmentSet::new()).is_empty());
}

#[test]
fn a_forgotten_segment_is_no_longer_noted() {
    let written = Written::default();
    let plain = table("t", None);
    for segment in [1, 2, 3] {
        written.note(&plain, SegmentId(segment), [format!("c{segment}")]);
    }
    written.forget(&segments(&[1, 3]));
    let left = written.of(&segments(&[1, 2, 3]));
    assert_eq!(left[&("t".to_owned(), None)], names(&["c2"]));
    written.forget(&segments(&[2]));
    assert!(written.of(&segments(&[1, 2, 3])).is_empty());
}

#[test]
fn a_noted_set_is_shared_by_its_clones() {
    let written = Written::default();
    let shared = written.clone();
    shared.note(&table("t", None), SegmentId(1), ["a".to_owned()]);
    assert_eq!(written.of(&segments(&[1])).len(), 1);
}

#[test]
fn a_change_under_a_lock_is_one_text_in_a_savepoint_that_binds_nothing() {
    let statement = |sql: &str, params| sqlgen::Statement {
        sql: sql.to_owned(),
        params,
    };
    let lock = statement("LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT", Vec::new());
    let change = statement("ALTER TABLE t REPLICA IDENTITY FULL", Vec::new());
    let table = ("t", "giving it its identity");
    let text = savepointed("_nurt_s", table, Some(&lock), &change).expect("a text");
    assert_eq!(
        text,
        "SAVEPOINT _nurt_s; LOCK TABLE t IN ACCESS EXCLUSIVE MODE NOWAIT; \
         ALTER TABLE t REPLICA IDENTITY FULL; RELEASE SAVEPOINT _nurt_s"
    );
    // A dialect that plans no lock, or a statement that binds a value, which a simple query
    // cannot carry, is the destination's own fault.
    let unlocked = savepointed("_nurt_s", table, None, &change).expect_err("refused");
    let bound = statement("SELECT $1", vec![sqlgen::SqlValue::Text("x".to_owned())]);
    let bound_lock = savepointed("_nurt_s", table, Some(&bound), &change).expect_err("refused");
    let bound_change = savepointed("_nurt_s", table, Some(&lock), &bound).expect_err("refused");
    for refused in [unlocked, bound_lock, bound_change] {
        assert_eq!(refused.kind(), ConnectorErrorKind::Internal, "{refused}");
        assert!(refused.to_string().contains("table t"), "{refused}");
    }
}

fn configuration(database: &Database) -> Value {
    json!({
        "host": "localhost",
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "ca": fs::read_to_string(&database.ca).expect("the CA file") },
    })
}

/// The configuration of a destination that reaches `database` in the clear, as a proxy reads it.
fn plain(database: &Database) -> Value {
    json!({
        "host": database.host,
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "mode": "disable" },
        "allow_plaintext": true,
    })
}

/// A destination configured as `configured` says.
async fn connected(configured: Value) -> PostgresDestination {
    let config: PostgresDestinationConfig =
        serde_json::from_value(configured).expect("a configuration");
    PostgresDestination::connect(config, &ConnectContext::new())
        .await
        .expect("a destination")
}

pub(super) async fn destination(database: &Database) -> PostgresDestination {
    connected(configuration(database)).await
}

pub(super) fn context(pipeline: &str) -> OpenContext {
    OpenContext {
        pipeline: PipelineId::parse(pipeline).expect("a pipeline id"),
    }
}

/// Runs `statements` on a connection of its own, as another writer of the database would.
async fn plant(database: &Database, statements: &[sqlgen::Statement]) {
    let mut client = connect_server::connected(database).await;
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    run_all(&tx, statements).await.expect("the statements run");
    tx.commit().await.expect("the plant commits");
}

#[tokio::test]
async fn an_open_answers_the_commit_that_landed_and_the_state() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let first = destination.open(&context("landed")).await.expect("an open");
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    let pipeline = PipelineId::parse("landed").expect("a pipeline id");
    let receipt = sqlgen::receipt(
        i64::try_from(first.epoch.0).expect("a small epoch"),
        3,
        1_700_000_000_123_456,
        11,
        13,
    );
    let put = |key: &str, value: &str| {
        StateChange::Put(StateRecord {
            key: key.to_owned(),
            value: Bytes::copy_from_slice(value.as_bytes()),
        })
    };
    let mut plan = vec![planner.land(&pipeline, &receipt)];
    plan.extend(planner.state_changes(&pipeline, &[put("cursor", "{\"at\":1}"), put("map", "[]")]));
    plant(&database, &plan).await;

    let second = destination
        .open(&context("landed"))
        .await
        .expect("a second open");
    assert_eq!(second.epoch, Epoch(first.epoch.0 + 1));
    assert_eq!(second.landed.as_ref(), Some(&receipt));
    let landed = second.landed.expect("a receipt");
    assert_eq!(
        landed.key,
        CommitKey {
            epoch: first.epoch,
            seq: 3
        }
    );
    assert_eq!(
        landed.committed_at,
        UNIX_EPOCH + Duration::from_micros(1_700_000_000_123_456)
    );
    assert_eq!((landed.rows, landed.bytes), (11, 13));
    let state: Vec<(String, Bytes)> = second
        .state
        .into_iter()
        .map(|record| (record.key, record.value))
        .collect();
    assert_eq!(
        state,
        [
            ("cursor".to_owned(), Bytes::from_static(b"{\"at\":1}")),
            ("map".to_owned(), Bytes::from_static(b"[]")),
        ]
    );
    let other = destination.open(&context("other")).await.expect("an open");
    assert!(other.landed.is_none() && other.state.is_empty());
}

#[tokio::test]
async fn a_discard_releases_a_table_whose_staging_is_gone() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    destination
        .open(&context("releasing"))
        .await
        .expect("an open");
    // An owner record that no create left a staging table for.
    connect_server::connected(&database)
        .await
        .batch_execute("INSERT INTO _nurt_owners (name, pipeline) VALUES ('ghost', 'releasing')")
        .await
        .expect("the record is planted");
    let mut recorded = destination
        .open(&context("releasing"))
        .await
        .expect("an open");
    assert_eq!(recorded.owned, [Arc::<str>::from("ghost")]);
    recorded
        .session
        .discard_staged()
        .await
        .expect("the discard");
    let released = destination
        .open(&context("releasing"))
        .await
        .expect("an open");
    assert!(released.owned.is_empty(), "{:?}", released.owned);
}

/// The number the query `sql` counts in `database`.
pub(super) async fn count(database: &Database, sql: &str) -> i64 {
    database
        .admin()
        .await
        .query_one(sql, &[])
        .await
        .expect("the count")
        .get(0)
}

/// Stages a row of each of `ids` in `segment` of the table `t`, through a table writer of
/// `session`'s.
async fn stage(session: &mut PostgresSession, segment: u64, ids: &[i64]) {
    let schema = Schema::new(vec![ArrowField::new("id", DataType::Int64, true)]);
    let column: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
    let batch = RecordBatch::try_new(Arc::new(schema), vec![column]).expect("a batch");
    let mut writer = session
        .writer(&table("t", None))
        .await
        .expect("a table writer");
    writer
        .write(SegmentId(segment), batch)
        .await
        .expect("the batch is taken");
    writer.flush().await.expect("the rows are staged");
}

#[tokio::test]
async fn a_discard_removes_what_older_sessions_staged_and_keeps_their_table() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut older = destination
        .open(&context("discarding"))
        .await
        .expect("an open");
    older
        .session
        .apply_schema(&creates("t"))
        .await
        .expect("the change applies");
    stage(&mut older.session, 1, &[1, 2]).await;
    let mut newer = destination
        .open(&context("discarding"))
        .await
        .expect("an open");
    // Staged before the discard, which keeps what a session as new as its own staged.
    stage(&mut newer.session, 2, &[3]).await;
    newer.session.discard_staged().await.expect("the discard");
    let staged = "SELECT count(*) FROM \"_nurt_staging__t\" WHERE id < 3";
    assert_eq!(count(&database, staged).await, 0);
    let kept = "SELECT count(*) FROM \"_nurt_staging__t\" WHERE id = 3";
    assert_eq!(count(&database, kept).await, 1);
    let recorded = "SELECT count(*) FROM _nurt_segments";
    assert_eq!(count(&database, recorded).await, 1);
    let after = destination
        .open(&context("discarding"))
        .await
        .expect("an open");
    assert_eq!(after.owned, [Arc::<str>::from("t")]);
}

#[tokio::test]
async fn a_discard_from_a_table_left_without_an_identity_is_refused_until_it_has_one() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut older = destination
        .open(&context("discarding"))
        .await
        .expect("an open");
    older
        .session
        .apply_schema(&creates("t"))
        .await
        .expect("the change applies");
    stage(&mut older.session, 1, &[1, 2]).await;
    let mut newer = destination
        .open(&context("discarding"))
        .await
        .expect("an open");
    // After the open's checks, before its discard: a staging table with the identity of one a
    // database made before holds, under a publication of every table.
    database
        .admin()
        .await
        .batch_execute(
            "ALTER TABLE \"_nurt_staging__t\" REPLICA IDENTITY DEFAULT; \
             CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await
        .expect("the publication is made");
    let pending = newer
        .session
        .discard_staged()
        .await
        .expect_err("the discard is refused");
    assert_eq!(
        (pending.kind(), pending.code()),
        (ConnectorErrorKind::Transient, Some("identity_pending")),
        "{pending}"
    );
    let identity = "SELECT count(*) FROM pg_catalog.pg_class \
                    WHERE relname = '_nurt_staging__t' AND relreplident = 'f'";
    assert_eq!(count(&database, identity).await, 1);
    newer.session.discard_staged().await.expect("the discard");
    let staged = "SELECT count(*) FROM \"_nurt_staging__t\"";
    assert_eq!(count(&database, staged).await, 0);
}

#[tokio::test]
async fn a_table_under_pg_in_capitals_is_created() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut opened = destination
        .open(&context("capitals"))
        .await
        .expect("an open");
    opened
        .session
        .apply_schema(&creates("PG_Accounts"))
        .await
        .expect("the table is created");
    let created = "SELECT count(*) FROM pg_catalog.pg_class WHERE relname = 'PG_Accounts'";
    assert_eq!(count(&database, created).await, 1);
}

#[tokio::test]
async fn a_destination_and_a_session_name_nothing_of_the_connection() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let opened = destination.open(&context("quiet")).await.expect("an open");
    for shown in [format!("{destination:?}"), format!("{:?}", opened.session)] {
        for secret in [
            "localhost",
            &database.name,
            &database.user,
            &database.password,
        ] {
            assert!(!shown.contains(secret), "{shown}");
        }
    }
}

/// The text the lock of schema `public` is taken on.
const SCHEMA_LOCK: &str = "sh.nurt.postgres/public";

/// The text the lock of `pipeline`'s sessions in schema `public` is taken on.
fn pipeline_lock(pipeline: &str) -> String {
    format!("sh.nurt.postgres:pipeline/{pipeline}/public")
}

/// Runs `operation` while another connection holds the lock of schema `public`: it must be seen
/// waiting for the lock, and finishes once the lock is released.
async fn waits_for_the_schema<T>(database: &Database, operation: impl Future<Output = T>) -> T {
    waits_behind(database, SCHEMA_LOCK, None, operation).await
}

/// Runs `operation` while another connection holds the lock of `pipeline`'s sessions in schema
/// `public`: it must be seen waiting for the lock with the schema's lock free, and finishes once
/// the lock is released.
async fn waits_for_the_pipeline<T>(
    database: &Database,
    pipeline: &str,
    operation: impl Future<Output = T>,
) -> T {
    let held = pipeline_lock(pipeline);
    waits_behind(database, &held, Some(SCHEMA_LOCK), operation).await
}

/// Runs `operation` while another connection holds the advisory lock of `held`: it must be seen
/// waiting for a lock, where the advisory lock of `free` can be taken meanwhile, and finishes once
/// `held` is released.
async fn waits_behind<T>(
    database: &Database,
    held: &str,
    free: Option<&str>,
    operation: impl Future<Output = T>,
) -> T {
    let holder = database.admin().await;
    holder.batch_execute("BEGIN").await.expect("a transaction");
    holder
        .execute(
            "SELECT pg_catalog.pg_advisory_xact_lock(\
             pg_catalog.hashtextextended($1::pg_catalog.text, 0))",
            &[&held],
        )
        .await
        .expect("the lock is held");
    let watcher = database.admin().await;
    let waiting = async {
        loop {
            let waiters: i64 = watcher
                .query_one(
                    "SELECT count(*) FROM pg_catalog.pg_locks \
                     WHERE locktype = 'advisory' AND NOT granted AND objsubid = 1 \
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
    tokio::pin!(operation, waiting);
    tokio::select! {
        biased;
        _ = &mut operation => panic!("the operation ran past the lock of {held:?}"),
        seen = time::timeout(Duration::from_secs(60), &mut waiting) => {
            seen.expect("the operation waits for the lock");
        }
    }
    if let Some(free) = free {
        let taken = is_free(&watcher, free).await;
        assert!(
            taken,
            "the operation took the lock of {free:?} before {held:?}"
        );
    }
    holder
        .batch_execute("COMMIT")
        .await
        .expect("the lock is released");
    time::timeout(Duration::from_secs(60), operation)
        .await
        .expect("the operation finishes once the lock is released")
}

/// Whether the advisory lock of `text` can be taken now, by a statement that does not wait.
async fn is_free(client: &tokio_postgres::Client, text: &str) -> bool {
    client
        .query_one(
            "SELECT pg_catalog.pg_try_advisory_xact_lock(\
             pg_catalog.hashtextextended($1::pg_catalog.text, 0))",
            &[&text],
        )
        .await
        .expect("the lock is tried")
        .get(0)
}

/// The creation of the table `name`, of one nullable `id`.
pub(super) fn creates(name: &str) -> TableChange {
    TableChange::Create {
        table: table(name, None),
        schema: TableSchema::new(vec![Field::new("id", LogicalType::Int64, true)])
            .expect("a schema"),
    }
}

#[tokio::test]
async fn a_check_waits_for_the_schemas_lock() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    waits_for_the_schema(&database, Box::pin(destination.check()))
        .await
        .expect("the check passes");
}

#[tokio::test]
async fn an_open_waits_for_the_schemas_lock() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    waits_for_the_schema(&database, destination.open(&context("waiting")))
        .await
        .expect("the open succeeds");
}

#[tokio::test]
async fn a_check_and_an_open_wait_for_no_flush_where_the_catalog_stands() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    drop(destination.open(&context("first")).await.expect("an open"));
    // A flush in flight, which holds the segments' table as its record's insert does until it
    // commits: creating the catalog's index, or giving the table its identity, would wait for it.
    let flushing = database.admin().await;
    flushing
        .batch_execute("BEGIN; LOCK TABLE _nurt_segments IN ROW EXCLUSIVE MODE")
        .await
        .expect("the table is held");
    let patience = Duration::from_secs(20);
    time::timeout(patience, destination.check())
        .await
        .expect("the check waits for no flush")
        .expect("the check passes");
    let opened = time::timeout(patience, destination.open(&context("second"))).await;
    drop(
        opened
            .expect("the open waits for no flush")
            .expect("an open"),
    );
    flushing
        .batch_execute("ROLLBACK")
        .await
        .expect("the flush ends");
}

#[tokio::test]
async fn a_schema_change_waits_for_the_schemas_lock() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut opened = destination
        .open(&context("changing"))
        .await
        .expect("an open");
    waits_for_the_schema(&database, opened.session.apply_schema(&creates("t")))
        .await
        .expect("the change applies");
}

#[tokio::test]
async fn a_discard_waits_for_the_schemas_lock() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut opened = destination
        .open(&context("discarding"))
        .await
        .expect("an open");
    waits_for_the_schema(&database, opened.session.discard_staged())
        .await
        .expect("the discard runs");
}

#[tokio::test]
async fn an_open_waits_for_its_pipelines_lock_first() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    destination.open(&context("first")).await.expect("an open");
    waits_for_the_pipeline(&database, "first", destination.open(&context("first")))
        .await
        .expect("the open succeeds");
}

#[tokio::test]
async fn a_schema_change_waits_for_its_pipelines_lock_first() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut opened = destination
        .open(&context("changing"))
        .await
        .expect("an open");
    let created = creates("t");
    let change = opened.session.apply_schema(&created);
    waits_for_the_pipeline(&database, "changing", change)
        .await
        .expect("the change applies");
}

#[tokio::test]
async fn a_table_writer_waits_for_its_pipelines_lock_first() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut opened = destination
        .open(&context("writing"))
        .await
        .expect("an open");
    opened
        .session
        .apply_schema(&creates("t"))
        .await
        .expect("the change applies");
    let table = table("t", None);
    waits_for_the_pipeline(&database, "writing", opened.session.writer(&table))
        .await
        .expect("a table writer");
}

#[tokio::test]
async fn a_discard_waits_for_its_pipelines_lock_first() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut opened = destination
        .open(&context("discarding"))
        .await
        .expect("an open");
    waits_for_the_pipeline(&database, "discarding", opened.session.discard_staged())
        .await
        .expect("the discard runs");
}

#[tokio::test]
async fn a_widen_of_a_column_a_view_reads_is_a_schema_conflict() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut opened = destination
        .open(&context("widening"))
        .await
        .expect("an open");
    let t = table("t", None);
    let narrow = TableChange::Create {
        table: t.clone(),
        schema: TableSchema::new(vec![Field::new("id", LogicalType::Int32, true)])
            .expect("a schema"),
    };
    opened
        .session
        .apply_schema(&narrow)
        .await
        .expect("the table is created");
    let admin = database.admin().await;
    admin
        .batch_execute("CREATE VIEW v AS SELECT id FROM t")
        .await
        .expect("the view is created");
    let widen = TableChange::Widen {
        table: t.clone(),
        column: "id".into(),
        from: LogicalType::Int32,
        to: LogicalType::Int64,
    };
    let error = opened
        .session
        .apply_schema(&widen)
        .await
        .expect_err("a view reads the column");
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some("schema_conflict"), "{error}");
    let message = error.to_string();
    assert!(message.contains("table t: column id"), "{message}");
    let declared: String = admin
        .query_one(
            "SELECT pg_catalog.format_type(atttypid, atttypmod) FROM pg_catalog.pg_attribute \
             WHERE attrelid = 't'::regclass AND attname = 'id'",
            &[],
        )
        .await
        .expect("the column's type")
        .get(0);
    assert_eq!(declared, "integer", "the column is left as it was");
    // The session goes on, as the engine goes on with the column as it is.
    let added = TableChange::AddColumn {
        table: t,
        field: Field::new("wider", LogicalType::Int64, true),
    };
    opened
        .session
        .apply_schema(&added)
        .await
        .expect("the session changes the table again");
}

/// How long past its check interval a server may take to end a backend whose client is gone, and
/// to hand its lock on: a margin for a busy machine.
const CHECK_MARGIN: Duration = Duration::from_secs(10);

/// How many seconds a statement of a session whose client is gone sleeps: far past the check
/// interval and the margin, so it ends before then only where its server ends it, and short
/// enough that it ends by itself where nothing does, leaving no backend behind a run.
const ORPHAN_SLEEP: u32 = 60;

/// The interval, in milliseconds, at which `client`'s server checks that `client` is still there
/// while one of its statements runs.
async fn check_interval(client: &tokio_postgres::Client) -> u64 {
    let setting: String = client
        .query_one(
            "SELECT setting FROM pg_catalog.pg_settings \
             WHERE name = 'client_connection_check_interval'",
            &[],
        )
        .await
        .expect("the setting is read")
        .get(0);
    setting.parse().expect("a number of milliseconds")
}

/// Waits until a backend of `database` sleeps in `pg_sleep`.
async fn sleeping(database: &Database) {
    let watcher = database.admin().await;
    let sleeping = async {
        loop {
            let sleeping: i64 = watcher
                .query_one(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity \
                     WHERE datname = current_database() AND wait_event = 'PgSleep'",
                    &[],
                )
                .await
                .expect("the backends are counted")
                .get(0);
            if sleeping > 0 {
                return;
            }
            time::sleep(Duration::from_millis(25)).await;
        }
    };
    time::timeout(Duration::from_secs(60), sleeping)
        .await
        .expect("a backend sleeps");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_takes_the_lock_of_a_session_whose_client_is_gone_within_the_check_interval() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let proxy = Proxy::before(&database).await;
    let proxied = connected(plain(&proxy.database())).await;
    let mut opened = proxied.open(&context("orphaned")).await.expect("an open");
    let interval = check_interval(&opened.session.client).await;
    assert!(
        interval > 0,
        "a session's server does not check that its client is there while a statement runs: \
         client_connection_check_interval is 0"
    );
    opened
        .session
        .apply_schema(&creates("t"))
        .await
        .expect("the table is created");
    stage(&mut opened.session, 1, &[1]).await;
    // The commit's publish sleeps, holding the pipeline's lock, as a long statement does.
    database
        .admin()
        .await
        .batch_execute(&format!(
            "CREATE FUNCTION stall() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             PERFORM pg_catalog.pg_sleep({ORPHAN_SLEEP}); RETURN NEW; END $$; \
             CREATE TRIGGER stall BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION stall()"
        ))
        .await
        .expect("the trigger is created");
    let meta = CommitMeta {
        key: CommitKey {
            epoch: opened.epoch,
            seq: 1,
        },
        after: None,
        segments: segments(&[1]),
        abandoned: SegmentSet::new(),
        state_delta: Vec::new(),
        finish_generations: Vec::new(),
        child_tables: Vec::new(),
        drop_tables: Vec::new(),
    };
    let committing = tokio::spawn(async move { opened.session.commit(&meta).await });
    sleeping(&database).await;
    // The connection ends as a killed connector's does: the server sees its client close.
    proxy.cut_now();
    let lost = time::timeout(Duration::from_secs(60), committing)
        .await
        .expect("the commit ends with its connection")
        .expect("the commit does not panic")
        .expect_err("the commit's connection is cut");
    assert_eq!(lost.kind(), ConnectorErrorKind::Transient, "{lost}");
    let waited = Duration::from_millis(interval) + CHECK_MARGIN;
    let mut configured = configuration(&database);
    configured["timeouts"] = json!({ "lock": format!("{}ms", waited.as_millis()) });
    let next = connected(configured).await;
    next.open(&context("orphaned"))
        .await
        .expect("the next open takes the pipeline's lock within the check interval and a margin");
}
