//! What a run does on a database of its own: a load through a session of the destination, or the
//! bare baseline beside it, each timed from its start to its last commit's answer; and the tables
//! a run starts from, and reads back once it is done.

use std::pin::pin;
use std::time::{Duration, Instant};

use bytes::Bytes;
use connectors_testkit::Database;
use futures_util::SinkExt as _;
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::{
    CommitKey, CommitMeta, ConnectContext, Destination, DestinationWriter, Epoch, LogicalType,
    OpenContext, OpenedSession, PipelineId, SegmentId, SegmentSet, TableChange, TableRef,
    TableSchema, destination_factory,
};
use nurt_connector_postgres::PostgresDestination;
use serde_json::json;
use tokio_postgres::{Client, NoTls, Transaction};

use crate::parallel::Phases;
use crate::rows::TABLE;

/// The pipeline every session belongs to, but those of several pipelines loading at once.
pub(crate) const PIPELINE: &str = "bench";

/// The staging table a bare baseline copies into before it upserts.
pub(crate) const STAGING: &str = "staging";

/// The most bytes one message of `COPY` data carries, as the destination sends them.
const CHUNK: usize = 1 << 20;

/// How a load commits: once, after its last batch, or after every so many batches.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Commits {
    Once,
    Every(usize),
}

/// The destination, loading into `database` in the clear, as the bare baselines' client reaches
/// it, with its default writers, eight: a pool of eight connections beside its sessions'.
pub(crate) async fn destination(database: &Database) -> Box<dyn Destination> {
    let config = json!({
        "host": database.host,
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "mode": "disable" },
        "allow_plaintext": true,
    });
    destination_factory::<PostgresDestination>()
        .connect(config, ConnectContext::new())
        .await
        .expect("the destination connects")
}

/// A session of a pipeline, and the key of the commit that landed last.
pub(crate) struct Session {
    opened: OpenedSession,
    landed: Option<CommitKey>,
}

impl Session {
    pub(crate) async fn open(destination: &dyn Destination, pipeline: &str) -> Self {
        let pipeline = PipelineId::parse(pipeline).expect("a pipeline id");
        let opened = destination
            .open(&OpenContext { pipeline })
            .await
            .expect("a session opens");
        let landed = opened.landed.as_ref().map(|receipt| receipt.key);
        Self { opened, landed }
    }

    /// Creates `table` with `schema`.
    pub(crate) async fn create(&mut self, table: &TableRef, schema: &TableSchema) {
        let create = TableChange::Create {
            table: table.clone(),
            schema: schema.clone(),
        };
        self.opened
            .session
            .apply_schema(&create)
            .await
            .expect("the table is created");
    }

    /// The epoch the session's open set.
    pub(crate) const fn epoch(&self) -> Epoch {
        self.opened.epoch
    }

    /// A table writer of `table`.
    pub(crate) async fn writer(&mut self, table: &TableRef) -> Box<dyn DestinationWriter> {
        self.opened
            .session
            .writer(table)
            .await
            .expect("a table writer opens")
    }

    /// Commits `segments`, which the session's table writers staged and flushed.
    pub(crate) async fn commit(&mut self, segments: SegmentSet) {
        let meta = CommitMeta {
            key: CommitKey {
                epoch: self.opened.epoch,
                seq: self.landed.map_or(1, |key| key.seq + 1),
            },
            after: self.landed,
            segments,
            abandoned: SegmentSet::new(),
            state_delta: Vec::new(),
            finish_generations: Vec::new(),
            child_tables: Vec::new(),
            drop_tables: Vec::new(),
        };
        let receipt = self
            .opened
            .session
            .commit(&meta)
            .await
            .expect("the commit lands");
        self.landed = Some(receipt.key);
    }
}

/// Loads `batches`, the rows of segments numbered from `first`, into `table` of `database` through
/// a session of the destination, creating the table first where `schema` gives it, and committing
/// as `commits` says; how long it took from the session's open to its last commit's answer, and
/// its parts: the setup, from the open to the table writer's, its writes and flushes, and its
/// commits, each from its call to its answer.
pub(crate) async fn load(
    database: &Database,
    (table, schema): (&TableRef, Option<&TableSchema>),
    batches: &[RecordBatch],
    first: u64,
    commits: Commits,
) -> (Duration, Phases) {
    let destination = destination(database).await;
    let every = match commits {
        Commits::Once => batches.len(),
        Commits::Every(batches) => batches,
    };
    let started = Instant::now();
    let mut session = Session::open(destination.as_ref(), PIPELINE).await;
    if let Some(schema) = schema {
        session.create(table, schema).await;
    }
    let mut writer = session.writer(table).await;
    let mut phases = Phases {
        setup: started.elapsed(),
        ..Phases::default()
    };
    let firsts = (first..).step_by(every.max(1));
    for (first, chunk) in firsts.zip(batches.chunks(every.max(1))) {
        let staging = Instant::now();
        let mut segments = Vec::with_capacity(chunk.len());
        for (segment, batch) in (first..).zip(chunk) {
            let segment = SegmentId(segment);
            writer
                .write(segment, batch.clone())
                .await
                .expect("the table writer takes the batch");
            segments.push(segment);
        }
        writer.flush().await.expect("the batches are staged");
        phases.staging += staging.elapsed();
        let committing = Instant::now();
        session.commit(segments.into_iter().collect()).await;
        phases.commit += committing.elapsed();
    }
    (started.elapsed(), phases)
}

/// How many commits of `pipeline` landed in `database`, and the rows the last of them published,
/// as the destination's fence row holds them, read as its superuser.
///
/// The bench numbers its commits from 1, each one past the last that landed, and the destination
/// lands a commit only where the key it expects landed is the key that did, so the place of the
/// last is how many landed.
pub(crate) async fn landed(database: &Database, pipeline: &str) -> (usize, usize) {
    let admin = database.admin().await;
    let fence = "SELECT landed_seq, landed_rows FROM _nurt_epochs WHERE pipeline = $1";
    let row = admin
        .query_one(fence, &[&pipeline])
        .await
        .expect("the pipeline has a fence row");
    let number = |column: usize| {
        let number: i64 = row.get(column);
        usize::try_from(number).expect("a commit's place and rows are not negative")
    };
    (number(0), number(1))
}

/// A client of `database` as its role, in the clear as the destination reaches it here.
pub(crate) async fn client(database: &Database) -> Client {
    let (client, connection) = tokio_postgres::Config::new()
        .host(&database.host)
        .port(database.port)
        .dbname(&database.name)
        .user(&database.user)
        .password(&database.password)
        .connect(NoTls)
        .await
        .unwrap_or_else(|error| panic!("the role connects: {}", database.said(&error)));
    tokio::spawn(connection);
    client
}

/// Sends `data`, one binary `COPY` of `columns`, into `table`, in messages as the destination
/// sends them.
pub(crate) async fn copy_in(
    tx: &Transaction<'_>,
    table: &str,
    columns: &[(String, LogicalType)],
    data: &Bytes,
) {
    let listed: Vec<String> = columns
        .iter()
        .map(|(name, _)| format!("\"{name}\""))
        .collect();
    let statement = format!(
        "COPY \"{table}\" ({}) FROM STDIN (FORMAT binary)",
        listed.join(", ")
    );
    let sink = tx.copy_in(&statement).await.expect("the copy starts");
    let mut sink = pin!(sink);
    for start in (0..data.len()).step_by(CHUNK) {
        let end = data.len().min(start + CHUNK);
        sink.send(data.slice(start..end))
            .await
            .expect("the copy takes the data");
    }
    sink.finish().await.expect("the copy ends");
}

/// The appends' baseline: `data`, rows of `columns`, copied into the plain table of `database` in
/// one transaction; how long it took from the transaction's start to its commit's answer.
pub(crate) async fn bare_copy(
    database: &Database,
    data: &Bytes,
    columns: &[(String, LogicalType)],
) -> Duration {
    let mut client = client(database).await;
    let started = Instant::now();
    let tx = client.transaction().await.expect("a transaction starts");
    copy_in(&tx, TABLE, columns, data).await;
    tx.commit().await.expect("the copy commits");
    started.elapsed()
}

/// Copies `data`, rows of `columns`, into the table of `database` as its role, in one
/// transaction, and nothing else: the rows a start holds, where how they came is not measured.
pub(crate) async fn fill(database: &Database, columns: &[(String, LogicalType)], data: &Bytes) {
    let mut client = client(database).await;
    let tx = client.transaction().await.expect("a transaction starts");
    copy_in(&tx, TABLE, columns, data).await;
    tx.commit().await.expect("the rows commit");
}

/// The merge's baseline: `data` copied into the staging table of `database`, upserted from it by
/// key into the plain table, whose columns are `columns`, and the staging table emptied, in one
/// transaction; how long it took from the transaction's start to its commit's answer.
pub(crate) async fn bare_upsert(
    database: &Database,
    data: &Bytes,
    columns: &[(String, LogicalType)],
) -> Duration {
    let set: Vec<String> = columns
        .iter()
        .filter(|(name, _)| name != "id")
        .map(|(name, _)| format!("\"{name}\" = EXCLUDED.\"{name}\""))
        .collect();
    let upsert = format!(
        "INSERT INTO \"{TABLE}\" SELECT * FROM \"{STAGING}\" ON CONFLICT (id) DO UPDATE SET {}",
        set.join(", ")
    );
    let mut client = client(database).await;
    let started = Instant::now();
    let tx = client.transaction().await.expect("a transaction starts");
    copy_in(&tx, STAGING, columns, data).await;
    tx.batch_execute(&upsert).await.expect("the rows upsert");
    tx.batch_execute(&format!("TRUNCATE \"{STAGING}\""))
        .await
        .expect("the staging table empties");
    tx.commit().await.expect("the upsert commits");
    started.elapsed()
}

/// The type the destination declares a column of `logical` as, as `format_type` prints it, for
/// the types the bench's rows hold.
pub(crate) fn declared(logical: &LogicalType) -> &'static str {
    match logical {
        LogicalType::Bool => "boolean",
        LogicalType::Int32 => "integer",
        LogicalType::Int64 => "bigint",
        LogicalType::Float64 => "double precision",
        LogicalType::Utf8 => "text",
        LogicalType::Binary => "bytea",
        LogicalType::Timestamp(_, Some(_)) => "timestamp with time zone",
        other => panic!("the bench's rows hold no {other}"),
    }
}

/// Creates a bare baseline's plain table `table` in `database`, of `columns`, keyed by `id` with
/// an empty staging table beside it where `keyed`, and copies `data` into it where there is some.
pub(crate) async fn bare_table(
    database: &Database,
    table: &str,
    columns: &[(String, LogicalType)],
    keyed: bool,
    data: Option<&Bytes>,
) {
    let listed: Vec<String> = columns
        .iter()
        .map(|(name, logical)| format!("\"{name}\" {}", declared(logical)))
        .collect();
    let listed = listed.join(", ");
    let mut client = client(database).await;
    let tx = client.transaction().await.expect("a transaction starts");
    let key = if keyed { ", PRIMARY KEY (id)" } else { "" };
    let create = format!("CREATE TABLE \"{table}\" ({listed}{key})");
    tx.batch_execute(&create)
        .await
        .expect("the table is created");
    if keyed {
        let staging = format!("CREATE TABLE \"{STAGING}\" ({listed})");
        tx.batch_execute(&staging)
            .await
            .expect("the staging table is created");
    }
    if let Some(data) = data {
        copy_in(&tx, table, columns, data).await;
    }
    tx.commit().await.expect("the tables commit");
}

/// Vacuums and analyzes every table of `database` as its superuser, so each copy of it starts from
/// tables whose dead rows are gone and whose statistics the planner holds, whenever it is taken.
pub(crate) async fn settle(database: &Database) {
    let admin = database.admin().await;
    admin
        .batch_execute("VACUUM ANALYZE")
        .await
        .expect("the database is vacuumed and analyzed");
}

/// The rows `table` of `database` holds where `filter` holds, counted as its superuser.
pub(crate) async fn count(admin: &Client, table: &str, filter: &str) -> i64 {
    let sql = format!("SELECT count(*) FROM \"{table}\" WHERE {filter}");
    let row = admin.query_one(&sql, &[]).await.expect("the table counts");
    row.get(0)
}
