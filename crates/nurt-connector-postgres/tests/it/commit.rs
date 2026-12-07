//! A commit: what it publishes with its state, what it refuses, and the tables it drops.

mod cleared;
mod counted;
mod faults;
mod locks;
mod merges;
mod publications;
mod refusals;
mod stale;
mod widths;

use std::sync::Arc;
use std::time::SystemTime;

use bytes::Bytes;
use connectors_testkit::{Database, Postgres};
use nurt_connector::arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch, StringArray};
use nurt_connector::arrow_schema::{Field as ArrowField, Schema};
use nurt_connector::{
    CommitKey, CommitMeta, ConnectContext, ConnectorError, ConnectorErrorKind, Destination, Field,
    GenerationId, LogicalType, MergeKey, OpenContext, OpenedSession, PipelineId, Receipt,
    SchemaVersion, SegmentId, SegmentSet, StateChange, StateRecord, TableChange, TablePath,
    TableRef, TableSchema, WriteStats, destination_factory,
};
use nurt_connector_postgres::PostgresDestination;
use serde_json::Value;

use super::config;

/// The pipeline the tests commit for, unless they name another.
const PIPELINE: &str = "committing";

/// A destination of `database`, with a session of a pipeline, [`PIPELINE`] unless a test names
/// another, that commits what its table writers staged, one commit after another.
struct Committing {
    database: Database,
    destination: Box<dyn Destination>,
    pipeline: &'static str,
    opened: OpenedSession,
    /// The key of the commit that landed last, which the next one expects.
    landed: Option<CommitKey>,
}

impl Committing {
    async fn new(postgres: &Postgres) -> Self {
        let database = postgres.database().await;
        let configured = config(&database);
        Self::with(database, configured).await
    }

    /// A destination of `database` reached as `configured` says.
    async fn with(database: Database, configured: Value) -> Self {
        Self::of(PIPELINE, database, configured).await
    }

    /// A destination of `database` reached as `configured` says, with a session of `pipeline`.
    async fn of(pipeline: &'static str, database: Database, configured: Value) -> Self {
        let destination = connected(configured).await;
        let opened = open(&*destination, pipeline).await;
        let landed = opened.landed.as_ref().map(|receipt| receipt.key);
        Self {
            database,
            destination,
            pipeline,
            opened,
            landed,
        }
    }

    /// A new session of the pipeline, which fences this one; its open discards what older
    /// sessions staged.
    async fn reopen(&self) -> OpenedSession {
        open(&*self.destination, self.pipeline).await
    }

    /// Creates `table` with `columns`, every one nullable.
    async fn create(&mut self, table: &TableRef, columns: &[(&str, LogicalType)]) {
        create(&mut self.opened, table, columns).await;
    }

    /// Stages `batch` in `segment` for `table`, through a table writer of its own.
    async fn stage(&mut self, table: &TableRef, segment: u64, batch: RecordBatch) -> WriteStats {
        stage(&mut self.opened, table, segment, batch).await
    }

    /// The commit of `segments` that follows the last one landed, to be changed where it does
    /// more.
    fn meta(&self, segments: &[u64]) -> CommitMeta {
        CommitMeta {
            key: CommitKey {
                epoch: self.opened.epoch,
                seq: self.landed.map_or(1, |key| key.seq + 1),
            },
            after: self.landed,
            segments: set(segments),
            abandoned: SegmentSet::new(),
            state_delta: Vec::new(),
            finish_generations: Vec::new(),
            child_tables: Vec::new(),
            drop_tables: Vec::new(),
        }
    }

    async fn commit(&mut self, meta: &CommitMeta) -> Result<Receipt, ConnectorError> {
        let receipt = self.opened.session.commit(meta).await?;
        self.landed = Some(receipt.key);
        Ok(receipt)
    }

    /// Commits `segments` and nothing more.
    async fn publish(&mut self, segments: &[u64]) -> Receipt {
        let meta = self.meta(segments);
        self.commit(&meta).await.expect("the commit lands")
    }

    /// Each row the query `sql` returns, as the text of its one column.
    async fn rows(&self, sql: &str) -> Vec<String> {
        rows(&self.database, sql).await
    }

    /// The rows of `table`, as `row(columns)::text`, by `order`.
    async fn table(&self, table: &str, columns: &str, order: &str) -> Vec<String> {
        self.rows(&format!(
            "SELECT row({columns})::text FROM \"{table}\" ORDER BY {order}"
        ))
        .await
    }

    /// How many rows the staging table of `table` holds.
    async fn staged(&self, table: &str) -> usize {
        self.rows(&format!("SELECT 1::text FROM \"_nurt_staging__{table}\""))
            .await
            .len()
    }

    /// The segments the catalog records as staged, as `(segment, table)`.
    async fn recorded(&self) -> Vec<String> {
        self.rows("SELECT row(segment, name)::text FROM _nurt_segments ORDER BY segment, name")
            .await
    }

    /// Whether the database holds a relation named `name`.
    async fn exists(&self, name: &str) -> bool {
        let found = self
            .rows(&format!(
                "SELECT relname::text FROM pg_class WHERE relname = '{name}'"
            ))
            .await;
        !found.is_empty()
    }
}

/// A destination reached as `configured` says.
async fn connected(configured: Value) -> Box<dyn Destination> {
    destination_factory::<PostgresDestination>()
        .connect(configured, ConnectContext::new())
        .await
        .expect("a destination")
}

async fn open(destination: &dyn Destination, pipeline: &str) -> OpenedSession {
    let pipeline = PipelineId::parse(pipeline).expect("a pipeline id");
    destination
        .open(&OpenContext { pipeline })
        .await
        .expect("an open session")
}

/// The change creating `table` with `columns`, every one nullable.
fn creating(table: &TableRef, columns: &[(&str, LogicalType)]) -> TableChange {
    let fields = columns
        .iter()
        .map(|(name, logical)| Field::new(*name, logical.clone(), true))
        .collect();
    TableChange::Create {
        table: table.clone(),
        schema: TableSchema::new(fields).expect("a schema"),
    }
}

/// Creates `table` with `columns`, every one nullable, in `opened`'s session.
async fn create(opened: &mut OpenedSession, table: &TableRef, columns: &[(&str, LogicalType)]) {
    opened
        .session
        .apply_schema(&creating(table, columns))
        .await
        .expect("the table is created");
}

/// Stages `batch` in `segment` for `table` in `opened`'s session, through a table writer of its
/// own.
async fn stage(
    opened: &mut OpenedSession,
    table: &TableRef,
    segment: u64,
    batch: RecordBatch,
) -> WriteStats {
    let mut writer = opened.session.writer(table).await.expect("a table writer");
    writer
        .write(SegmentId(segment), batch)
        .await
        .expect("the batch is taken");
    writer.flush().await.expect("the flush stages")
}

async fn rows(database: &Database, sql: &str) -> Vec<String> {
    database
        .admin()
        .await
        .query(sql, &[])
        .await
        .expect("the query runs")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

async fn execute(database: &Database, sql: &str) {
    database
        .admin()
        .await
        .batch_execute(sql)
        .await
        .expect("the statement runs");
}

fn set(segments: &[u64]) -> SegmentSet {
    segments.iter().copied().map(SegmentId).collect()
}

fn table(name: &str) -> TableRef {
    TableRef {
        path: TablePath::new([name]).expect("a table path"),
        name: name.into(),
        version: SchemaVersion(1),
        generation: None,
        merge: None,
    }
}

/// The columns of the tables [`named`] fills.
const NAMED: [(&str, LogicalType); 2] = [("id", LogicalType::Int64), ("name", LogicalType::Utf8)];

/// A table `name` that merges by `id`, ordered by `seq`.
fn keyed(name: &str) -> TableRef {
    TableRef {
        merge: Some(MergeKey {
            columns: vec!["id".into()],
            seq: "seq".into(),
            root: None,
            changes: None,
            history: None,
        }),
        ..table(name)
    }
}

/// The columns of the tables [`sequenced`] fills.
const SEQUENCED: [(&str, LogicalType); 2] =
    [("id", LogicalType::Int64), ("seq", LogicalType::Binary)];

/// A 16-byte sequence whose last byte is `last`.
fn seq(last: u8) -> [u8; 16] {
    let mut seq = [0; 16];
    seq[15] = last;
    seq
}

/// A batch of `ids`, each sequenced by its own last byte.
fn sequenced(ids: &[u8]) -> RecordBatch {
    batch(vec![
        (
            "id",
            Arc::new(Int64Array::from_iter_values(
                ids.iter().map(|&id| i64::from(id)),
            )),
        ),
        (
            "seq",
            Arc::new(BinaryArray::from_iter_values(ids.iter().map(|&id| seq(id)))),
        ),
    ])
}

/// A batch of `columns`, each nullable.
fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let fields: Vec<ArrowField> = columns
        .iter()
        .map(|(name, array)| ArrowField::new(*name, array.data_type().clone(), true))
        .collect();
    let arrays = columns.into_iter().map(|(_, array)| array).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("a valid batch")
}

/// A batch of `ids` and their names, `n` and the id.
fn named(ids: &[i64]) -> RecordBatch {
    let names: Vec<String> = ids.iter().map(|id| format!("n{id}")).collect();
    batch(vec![
        ("id", Arc::new(Int64Array::from(ids.to_vec()))),
        ("name", Arc::new(StringArray::from(names))),
    ])
}

fn put(key: &str, value: &str) -> StateChange {
    StateChange::Put(StateRecord {
        key: key.to_owned(),
        value: Bytes::copy_from_slice(value.as_bytes()),
    })
}

/// The state records of `opened`, as `(key, value)`.
fn state(opened: &OpenedSession) -> Vec<(String, Bytes)> {
    let records = opened.state.iter();
    records
        .map(|record| (record.key.clone(), record.value.clone()))
        .collect()
}

fn refused(result: Result<Receipt, ConnectorError>) -> ConnectorError {
    result.expect_err("the commit is refused")
}

#[tokio::test]
async fn a_commit_publishes_its_segments_and_state() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let (t, u) = (table("t"), table("u"));
    committing.create(&t, &NAMED).await;
    committing.create(&u, &NAMED).await;
    let staged = [
        committing.stage(&t, 1, named(&[1, 2])).await,
        committing.stage(&t, 2, named(&[3])).await,
        committing.stage(&u, 2, named(&[4, 5])).await,
    ];
    // A segment the commit does not name stays staged.
    committing.stage(&t, 3, named(&[6])).await;
    let mut meta = committing.meta(&[1, 2]);
    meta.state_delta = vec![put("cursor", "{\"at\":2}"), put("map", "[]")];
    let before = SystemTime::now();
    let receipt = committing.commit(&meta).await.expect("the commit lands");
    let after = SystemTime::now();
    assert_eq!(receipt.key, meta.key);
    assert_eq!(receipt.rows, 5, "the rows staged in the commit's segments");
    let bytes: u64 = staged.iter().map(|stats| stats.bytes).sum();
    assert_eq!(receipt.bytes, bytes);
    assert!(before <= receipt.committed_at && receipt.committed_at <= after);
    assert_eq!(
        committing.table("t", "id, name", "id").await,
        ["(1,n1)", "(2,n2)", "(3,n3)"]
    );
    assert_eq!(
        committing.table("u", "id, name", "id").await,
        ["(4,n4)", "(5,n5)"]
    );
    assert_eq!(
        (committing.staged("t").await, committing.staged("u").await),
        (1, 0)
    );
    assert_eq!(committing.recorded().await, ["(3,t)"]);
    let next = committing.reopen().await;
    assert_eq!(next.landed.as_ref(), Some(&receipt));
    assert_eq!(
        state(&next),
        [
            ("cursor".to_owned(), Bytes::from_static(b"{\"at\":2}")),
            ("map".to_owned(), Bytes::from_static(b"[]")),
        ]
    );
}

#[tokio::test]
async fn a_commit_sent_again_publishes_nothing_and_answers_its_receipt() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    let meta = committing.meta(&[1]);
    let receipt = committing.commit(&meta).await.expect("the commit lands");
    // Rows staged since in a segment of the same number are not the commit's.
    committing.stage(&t, 1, named(&[3])).await;
    let again = committing
        .commit(&meta)
        .await
        .expect("the commit is answered");
    assert_eq!(again, receipt);
    assert_eq!(
        committing.table("t", "id, name", "id").await,
        ["(1,n1)", "(2,n2)"]
    );
    assert_eq!(committing.staged("t").await, 1);
}

#[tokio::test]
async fn a_commit_after_another_key_is_stale() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    let first = committing.publish(&[1]).await;
    committing.stage(&t, 2, named(&[2])).await;
    let mut stale = committing.meta(&[2]);
    stale.after = None;
    stale.state_delta = vec![put("cursor", "stale")];
    let error = refused(committing.commit(&stale).await);
    assert_eq!(error.kind(), ConnectorErrorKind::Fenced);
    assert_eq!(error.code(), Some("commit_stale"));
    assert_eq!(committing.table("t", "id", "id").await, ["(1)"]);
    assert_eq!(committing.staged("t").await, 1);
    let next = committing.reopen().await;
    assert_eq!(next.landed, Some(first));
    assert!(next.state.is_empty());
}

#[tokio::test]
async fn an_older_sessions_commit_is_fenced() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    let newer = committing.reopen().await;
    // Staged after the newer session's open discarded what older sessions staged.
    committing.stage(&t, 1, named(&[1])).await;
    let older = committing.meta(&[1]);
    // The older session's own epoch, and the newer session's.
    let mut newers = older.clone();
    newers.key.epoch = newer.epoch;
    for meta in [older, newers] {
        let error = refused(committing.commit(&meta).await);
        assert_eq!(error.kind(), ConnectorErrorKind::Fenced, "{error}");
    }
    assert!(committing.table("t", "id", "id").await.is_empty());
    assert_eq!(committing.staged("t").await, 1);
    assert_eq!(committing.reopen().await.landed, None);
}

#[tokio::test]
async fn a_commit_removes_what_its_abandoned_segments_staged() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    committing.stage(&t, 2, named(&[2, 3])).await;
    committing.stage(&t, 3, named(&[4])).await;
    let mut meta = committing.meta(&[1]);
    meta.abandoned = set(&[2]);
    let receipt = committing.commit(&meta).await.expect("the commit lands");
    assert_eq!(receipt.rows, 1);
    assert_eq!(committing.table("t", "id", "id").await, ["(1)"]);
    assert_eq!(committing.staged("t").await, 1);
    assert_eq!(committing.recorded().await, ["(3,t)"]);
}

#[tokio::test]
async fn a_dropped_column_fails_the_commit() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    execute(&committing.database, "ALTER TABLE t DROP COLUMN name").await;
    let mut meta = committing.meta(&[1]);
    meta.state_delta = vec![put("cursor", "lost")];
    let error = refused(committing.commit(&meta).await);
    assert_eq!(error.kind(), ConnectorErrorKind::Data);
    assert_eq!(error.code(), Some("column_missing"));
    assert!(error.to_string().contains("name"), "{error}");
    assert!(committing.table("t", "id", "id").await.is_empty());
    assert_eq!(committing.staged("t").await, 2);
    let next = committing.reopen().await;
    assert_eq!(next.landed, None);
    assert!(next.state.is_empty());
}

#[tokio::test]
async fn a_commit_whose_table_was_removed_outside_the_pipeline_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    // The table and its owner record, gone by hand; its staged rows and their segment are left.
    execute(
        &committing.database,
        "DROP TABLE t; DELETE FROM _nurt_owners WHERE name = 't'",
    )
    .await;
    let error = refused(committing.commit(&committing.meta(&[1])).await);
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("table_unowned"));
    assert!(!committing.exists("t").await);
    assert_eq!(committing.staged("t").await, 2);
    assert_eq!(committing.recorded().await, ["(1,t)"]);
    assert_eq!(committing.reopen().await.landed, None);
}

#[tokio::test]
async fn a_commit_without_its_pipelines_fence_row_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    let fence = format!("DELETE FROM _nurt_epochs WHERE pipeline = '{PIPELINE}'");
    execute(&committing.database, &fence).await;
    let mut meta = committing.meta(&[1]);
    meta.state_delta = vec![put("cursor", "unfenced")];
    let error = refused(committing.commit(&meta).await);
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    assert_eq!(
        error.to_string(),
        format!("pipeline {PIPELINE} has no fence row")
    );
    assert!(committing.table("t", "id", "id").await.is_empty());
    assert_eq!(committing.staged("t").await, 1);
    assert!(
        committing
            .rows("SELECT key FROM _nurt_state")
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn a_replace_generation_swaps_in_with_the_commit() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    committing.publish(&[1]).await;
    let generation = TableRef {
        generation: Some(GenerationId(7)),
        ..t.clone()
    };
    committing.stage(&generation, 2, named(&[10])).await;
    committing.publish(&[2]).await;
    let old = ["(1,n1)", "(2,n2)"];
    assert_eq!(committing.table("t", "id, name", "id").await, old);
    committing.stage(&generation, 3, named(&[11])).await;
    let mut meta = committing.meta(&[3]);
    meta.finish_generations = vec![(t.path.clone(), GenerationId(7))];
    let receipt = committing.commit(&meta).await.expect("the commit lands");
    assert_eq!(receipt.rows, 1);
    assert_eq!(
        committing.table("t", "id, name", "id").await,
        ["(10,n10)", "(11,n11)"]
    );
    assert!(!committing.exists("_nurt_generation_7__t").await);
    // A path the pipeline registered no table for has no generation to swap in.
    let mut nowhere = committing.meta(&[]);
    let path = TablePath::new(["nowhere"]).expect("a table path");
    nowhere.finish_generations = vec![(path, GenerationId(1))];
    committing.commit(&nowhere).await.expect("the commit lands");
    assert_eq!(committing.table("t", "id", "id").await.len(), 2);
}

#[tokio::test]
async fn a_commit_drops_the_tables_it_names() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let (t, u) = (table("t"), table("u"));
    committing.create(&t, &NAMED).await;
    committing.create(&u, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    committing.stage(&u, 1, named(&[2])).await;
    committing.publish(&[1]).await;
    let mut meta = committing.meta(&[]);
    // A table no pipeline owns and the database lacks was dropped by an earlier try.
    meta.drop_tables = vec![Arc::from("t"), Arc::from("never")];
    committing.commit(&meta).await.expect("the commit lands");
    for gone in ["t", "_nurt_staging__t"] {
        assert!(!committing.exists(gone).await, "{gone}");
    }
    assert_eq!(committing.table("u", "id", "id").await, ["(2)"]);
    let next = committing.reopen().await;
    assert_eq!(next.owned, [Arc::<str>::from("u")]);
}

#[tokio::test]
async fn a_commit_drops_no_table_another_pipeline_owns() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let mut other = open(&*committing.destination, "other").await;
    let theirs = table("theirs");
    create(&mut other, &theirs, &NAMED).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    let mut meta = committing.meta(&[1]);
    meta.drop_tables = vec![Arc::from("theirs")];
    let error = refused(committing.commit(&meta).await);
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("table_owned"));
    assert!(committing.exists("theirs").await);
    assert!(committing.table("t", "id", "id").await.is_empty());
    assert_eq!(committing.reopen().await.landed, None);
}

#[tokio::test]
async fn a_commit_is_durable_whatever_the_servers_default() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    // Each default, and what a commit runs under: `on` where the default waits for less, and a
    // default that waits for more, until a standby applies the commit, kept.
    let defaults = [
        ("off", "on"),
        ("local", "on"),
        ("remote_write", "on"),
        ("on", "on"),
        ("remote_apply", "remote_apply"),
    ];
    for (default, committed) in defaults {
        let database = postgres.database().await;
        execute(
            &database,
            &format!(
                "ALTER DATABASE \"{}\" SET synchronous_commit TO {default}",
                database.name
            ),
        )
        .await;
        let mut committing = Committing::with(database.clone(), config(&database)).await;
        assert_eq!(committing.rows("SHOW synchronous_commit").await, [default]);
        let t = table("t");
        committing.create(&t, &NAMED).await;
        committing.stage(&t, 1, named(&[1])).await;
        // What the commit's transaction runs under, as each row it publishes sees it.
        execute(
            &database,
            "CREATE TABLE seen (setting text); GRANT INSERT ON seen TO PUBLIC; \
             CREATE FUNCTION seen() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO seen VALUES (current_setting('synchronous_commit')); RETURN NEW; END $$; \
             CREATE TRIGGER seen BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION seen()",
        )
        .await;
        committing.publish(&[1]).await;
        let seen = committing.rows("SELECT setting FROM seen").await;
        assert_eq!(seen, [committed], "under a default of {default}");
    }
}

#[tokio::test]
async fn staging_and_a_commit_run_without_jit_whatever_the_servers_default() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    execute(
        &database,
        &format!("ALTER DATABASE \"{}\" SET jit TO on", database.name),
    )
    .await;
    let mut committing = Committing::with(database.clone(), config(&database)).await;
    assert_eq!(committing.rows("SHOW jit").await, ["on"]);
    let t = table("t");
    committing.create(&t, &NAMED).await;
    // What a table writer's `COPY` and the commit's transaction run under, as each row they
    // write sees it.
    execute(
        &database,
        "CREATE TABLE seen (written text, setting text); GRANT INSERT ON seen TO PUBLIC; \
         CREATE FUNCTION seen() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         INSERT INTO seen VALUES (TG_TABLE_NAME, current_setting('jit')); RETURN NEW; END $$; \
         CREATE TRIGGER seen BEFORE INSERT ON _nurt_staging__t \
         FOR EACH ROW EXECUTE FUNCTION seen(); \
         CREATE TRIGGER seen BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION seen()",
    )
    .await;
    committing.stage(&t, 1, named(&[1])).await;
    committing.publish(&[1]).await;
    let seen = committing
        .rows("SELECT row(written, setting)::text FROM seen ORDER BY written")
        .await;
    assert_eq!(seen, ["(_nurt_staging__t,off)", "(t,off)"]);
}
