//! A table writer: what a flush stages and records, what it refuses before staging anything, and
//! how it meets a connection lost under it.

mod faults;
mod locks;

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use connectors_testkit::{Database, Postgres};
use nurt_connector::arrow_array::Array as _;
use nurt_connector::arrow_array::types::Int32Type;
use nurt_connector::arrow_array::{
    ArrayRef, BinaryArray, DictionaryArray, Int8Array, Int32Array, Int64Array, RecordBatch,
    StringArray,
};
use nurt_connector::arrow_schema::{Field as ArrowField, Schema};
use nurt_connector::sqlgen::{self, Column};
use nurt_connector::{
    ChangeColumns, ChangeOp, ConnectContext, ConnectorError, ConnectorErrorKind, Deletion,
    Destination, DestinationWriter, Field, GenerationId, LogicalType, MergeKey, OpenContext,
    OpenedSession, PipelineId, SchemaVersion, SegmentId, TableChange, TablePath, TableRef,
    TableSchema, WriteStats, destination_factory,
};
use nurt_connector_postgres::PostgresDestination;
use serde_json::{Value, json};
use tokio::task::JoinHandle;
use tokio::time;
use tokio_postgres::Client;

use super::config;

/// The longest a test waits for the server to reach a state it sets up.
const PATIENCE: Duration = Duration::from_secs(60);

/// A destination of `database`, configured by `config`, with a session of the pipeline `loading`.
struct Loading {
    database: Database,
    destination: Box<dyn Destination>,
    opened: OpenedSession,
}

impl Loading {
    async fn new(postgres: &Postgres, configured: impl FnOnce(&mut Value)) -> Self {
        let database = postgres.database().await;
        let mut config = config(&database);
        configured(&mut config);
        let destination = destination_factory::<PostgresDestination>()
            .connect(config, ConnectContext::new())
            .await
            .expect("a destination");
        let pipeline = PipelineId::parse("loading").expect("a pipeline id");
        let opened = destination
            .open(&OpenContext { pipeline })
            .await
            .expect("an open session");
        Self {
            database,
            destination,
            opened,
        }
    }

    /// Creates `table` with `columns`, every one nullable.
    async fn create(&mut self, table: &TableRef, columns: &[(&str, LogicalType)]) {
        let fields = columns
            .iter()
            .map(|(name, logical)| Field::new(*name, logical.clone(), true))
            .collect();
        let change = TableChange::Create {
            table: table.clone(),
            schema: TableSchema::new(fields).expect("a schema"),
        };
        self.opened
            .session
            .apply_schema(&change)
            .await
            .expect("the table is created");
    }

    async fn writer(&mut self, table: &TableRef) -> Box<dyn DestinationWriter> {
        self.opened
            .session
            .writer(table)
            .await
            .expect("a table writer")
    }

    /// Each row the query `sql` returns, as the text of its one column.
    async fn rows(&self, sql: &str) -> Vec<String> {
        self.database
            .admin()
            .await
            .query(sql, &[])
            .await
            .expect("the query runs")
            .iter()
            .map(|row| row.get(0))
            .collect()
    }

    /// Each row of the staging table of `table`, as `(who staged it, then columns)`, by `order`.
    async fn staged(&self, table: &str, columns: &str, order: &str) -> Vec<String> {
        self.rows(&format!(
            "SELECT row(_nurt_pipeline, _nurt_epoch, _nurt_segment, _nurt_generation, \
             {columns})::text FROM \"_nurt_staging__{table}\" ORDER BY {order}"
        ))
        .await
    }

    /// How many rows the staging table of `table` holds.
    async fn staged_count(&self, table: &str) -> i64 {
        self.count(&format!("\"_nurt_staging__{table}\"")).await
    }

    /// How many rows `relation` holds.
    async fn count(&self, relation: &str) -> i64 {
        self.database
            .admin()
            .await
            .query_one(&format!("SELECT count(*) FROM {relation}"), &[])
            .await
            .expect("the count runs")
            .get(0)
    }

    /// Each segment the catalog records, as `(pipeline, epoch, segment, table, generation, rows)`.
    async fn recorded(&self) -> Vec<String> {
        self.rows(
            "SELECT row(pipeline, epoch, segment, name, generation, rows)::text \
             FROM _nurt_segments ORDER BY segment, name, rows",
        )
        .await
    }

    /// The bytes the catalog records of every segment.
    async fn recorded_bytes(&self) -> i64 {
        self.database
            .admin()
            .await
            .query_one(
                "SELECT coalesce(sum(bytes), 0)::bigint FROM _nurt_segments",
                &[],
            )
            .await
            .expect("the sum runs")
            .get(0)
    }

    fn epoch(&self) -> u64 {
        self.opened.epoch.0
    }

    /// The rows the catalog records of each segment, summed over its records, as `(segment, rows)`.
    async fn recorded_rows(&self) -> Vec<String> {
        self.rows(
            "SELECT row(segment, sum(rows))::text FROM _nurt_segments \
             GROUP BY segment ORDER BY segment",
        )
        .await
    }

    /// The names of the indexes of `relation`, in order.
    async fn indexes(&self, relation: &str) -> Vec<String> {
        self.database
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

    /// How many of the destination's connections to the database are open: the session's, and
    /// the staging connections of the pool.
    async fn connections(&self, admin: &Client) -> i64 {
        admin
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                 AND application_name = 'nurt-postgres-destination'",
                &[],
            )
            .await
            .expect("the activity is read")
            .get(0)
    }
}

/// Waits until `count` of the destination's connections to `database` wait for a lock.
///
/// It watches on a connection of its own: within a transaction, as one holding a lock is,
/// `pg_stat_activity` shows what it showed when the transaction first read it.
async fn waiting_for_locks(database: &Database, count: i64) {
    let watcher = database.admin().await;
    let waiting = async {
        loop {
            let waiting: i64 = watcher
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                     AND application_name = 'nurt-postgres-destination' \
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

/// A configuration whose statements wait at most a second for a lock, so a test that a table
/// writer waits for no flush fails fast where it would.
fn short_locks(config: &mut Value) {
    config["timeouts"] = json!({ "lock": "1s" });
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

fn refused(result: Result<WriteStats, ConnectorError>) -> ConnectorError {
    result.expect_err("the flush is refused")
}

/// Flushes `writer` in a task of its own, which gives it back with what the flush came to.
fn flushing(
    mut writer: Box<dyn DestinationWriter>,
) -> JoinHandle<(
    Box<dyn DestinationWriter>,
    Result<WriteStats, ConnectorError>,
)> {
    tokio::spawn(async move {
        let flushed = writer.flush().await;
        (writer, flushed)
    })
}

async fn flushed(
    task: JoinHandle<(
        Box<dyn DestinationWriter>,
        Result<WriteStats, ConnectorError>,
    )>,
) -> (
    Box<dyn DestinationWriter>,
    Result<WriteStats, ConnectorError>,
) {
    time::timeout(PATIENCE, task)
        .await
        .expect("the flush ends")
        .expect("the flush's task ends")
}

#[tokio::test]
async fn a_flush_stages_rows_under_who_staged_them() {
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
    writer.write(SegmentId(1), named(&[1, 2])).await.unwrap();
    writer.write(SegmentId(2), named(&[3])).await.unwrap();
    let stats = writer.flush().await.expect("the flush stages");
    assert_eq!(stats.rows, 3);
    let epoch = loading.epoch();
    assert_eq!(
        loading.staged("t", "id, name", "id").await,
        [
            format!("(loading,{epoch},1,,1,n1)"),
            format!("(loading,{epoch},1,,2,n2)"),
            format!("(loading,{epoch},2,,3,n3)"),
        ]
    );
    assert_eq!(loading.count("t").await, 0, "nothing is published");
    assert_eq!(
        loading.recorded().await,
        [
            format!("(loading,{epoch},1,t,,2)"),
            format!("(loading,{epoch},2,t,,1)"),
        ]
    );
    let bytes = loading.recorded_bytes().await;
    assert!(bytes > 0);
    assert_eq!(stats.bytes, u64::try_from(bytes).unwrap());
}

#[tokio::test]
async fn a_flush_stages_all_of_its_batches_or_none() {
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
    writer.write(SegmentId(1), named(&[1, 2])).await.unwrap();
    writer.write(SegmentId(2), named(&[3])).await.unwrap();
    let nul = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![4]))),
        ("name", Arc::new(StringArray::from(vec!["a\0b"]))),
    ]);
    writer.write(SegmentId(2), nul).await.unwrap();
    let error = refused(writer.flush().await);
    assert_eq!(error.kind(), ConnectorErrorKind::Data);
    assert_eq!(error.code(), Some("text_unstorable"));
    assert!(
        error
            .to_string()
            .starts_with("table \"t\": column \"name\", row 0: "),
        "{error}"
    );
    assert_eq!(loading.staged_count("t").await, 0);
    assert!(loading.recorded().await.is_empty());
}

#[tokio::test]
async fn batches_of_different_columns_stage_together() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let t = table("t");
    let columns = [
        ("id", LogicalType::Int64),
        ("name", LogicalType::Utf8),
        ("qty", LogicalType::Int64),
    ];
    loading.create(&t, &columns).await;
    let mut writer = loading.writer(&t).await;
    let whole = |id: i64| {
        batch(vec![
            ("id", Arc::new(Int64Array::from(vec![id]))),
            ("name", Arc::new(StringArray::from(vec![format!("n{id}")]))),
            ("qty", Arc::new(Int64Array::from(vec![id * 10]))),
        ])
    };
    let reordered = batch(vec![
        ("qty", Arc::new(Int64Array::from(vec![50]))),
        ("id", Arc::new(Int64Array::from(vec![5]))),
    ]);
    writer.write(SegmentId(1), whole(1)).await.unwrap();
    writer.write(SegmentId(1), named(&[2, 3])).await.unwrap();
    writer.write(SegmentId(2), whole(4)).await.unwrap();
    writer.write(SegmentId(2), reordered).await.unwrap();
    let stats = writer.flush().await.expect("the flush stages");
    assert_eq!(stats.rows, 5);
    let epoch = loading.epoch();
    assert_eq!(
        loading.staged("t", "id, name, qty", "id").await,
        [
            format!("(loading,{epoch},1,,1,n1,10)"),
            format!("(loading,{epoch},1,,2,n2,)"),
            format!("(loading,{epoch},1,,3,n3,)"),
            format!("(loading,{epoch},2,,4,n4,40)"),
            format!("(loading,{epoch},2,,5,,50)"),
        ]
    );
    assert_eq!(loading.recorded_rows().await, ["(1,3)", "(2,2)"]);
}

#[tokio::test]
async fn a_narrower_an_encoded_and_a_null_column_stage_as_their_values() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let t = table("t");
    let columns = [
        ("id", LogicalType::Int32),
        ("name", LogicalType::Utf8),
        ("note", LogicalType::Utf8),
    ];
    loading.create(&t, &columns).await;
    let widen = TableChange::Widen {
        table: t.clone(),
        column: "id".into(),
        from: LogicalType::Int32,
        to: LogicalType::Int64,
    };
    loading.opened.session.apply_schema(&widen).await.unwrap();
    let mut writer = loading.writer(&t).await;
    let names: DictionaryArray<Int32Type> = vec!["x", "y", "x"].into_iter().collect();
    let encoded = batch(vec![
        ("id", Arc::new(Int32Array::from(vec![1, 2, i32::MAX]))),
        ("name", Arc::new(names)),
        ("note", Arc::new(StringArray::from(vec![None::<&str>; 3]))),
    ]);
    writer.write(SegmentId(1), encoded).await.unwrap();
    writer.flush().await.expect("the flush stages");
    let epoch = loading.epoch();
    assert_eq!(
        loading.staged("t", "id, name, note", "id").await,
        [
            format!("(loading,{epoch},1,,1,x,)"),
            format!("(loading,{epoch},1,,2,y,)"),
            format!("(loading,{epoch},1,,2147483647,x,)"),
        ]
    );
}

#[tokio::test]
async fn an_empty_flush_stages_nothing() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let t = table("t");
    loading.create(&t, &[("id", LogicalType::Int64)]).await;
    let mut writer = loading.writer(&t).await;
    let stats = writer.flush().await.expect("the flush succeeds");
    assert_eq!(stats, WriteStats::default());
    assert_eq!(loading.staged_count("t").await, 0);
    assert!(loading.recorded().await.is_empty());
}

#[tokio::test]
async fn an_empty_batch_stages_nothing() {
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
    writer.write(SegmentId(1), named(&[])).await.unwrap();
    let stats = writer.flush().await.expect("the flush succeeds");
    assert_eq!(stats, WriteStats::default());
    assert_eq!(loading.staged_count("t").await, 0);
    // The segment is recorded with no rows, as the reference destination records it.
    let epoch = loading.epoch();
    assert_eq!(
        loading.recorded().await,
        [format!("(loading,{epoch},1,t,,0)")]
    );
}

/// A table `orders` that merges a change stream whose rows flag the columns they leave unchanged.
fn orders() -> TableRef {
    let mut orders = table("orders");
    orders.merge = Some(MergeKey {
        columns: vec!["id".into()],
        seq: "seq".into(),
        root: None,
        changes: Some(ChangeColumns {
            op: "op".into(),
            unchanged: Some("unchanged".into()),
            deletion: Deletion::Hard,
        }),
        history: None,
    });
    orders
}

/// Three changes of one order: an insert, an update that leaves `name` (field 1) unchanged, and
/// one that leaves `name` and `qty` (field 2) unchanged.
fn changes() -> RecordBatch {
    let seq = |last: u8| {
        let mut seq = [0; 16];
        seq[15] = last;
        seq
    };
    let flags: [Option<&[u8]>; 3] = [None, Some(&[0b010]), Some(&[0b110])];
    let ops = [ChangeOp::Insert, ChangeOp::Update, ChangeOp::Update].map(ChangeOp::code);
    batch(vec![
        ("id", Arc::new(Int64Array::from(vec![1, 1, 1]))),
        (
            "name",
            Arc::new(StringArray::from(vec![Some("a"), None, None])),
        ),
        (
            "qty",
            Arc::new(Int64Array::from(vec![Some(5), Some(6), None])),
        ),
        (
            "seq",
            Arc::new(BinaryArray::from_iter_values([seq(1), seq(2), seq(3)])),
        ),
        ("op", Arc::new(Int8Array::from(ops.to_vec()))),
        ("unchanged", Arc::new(BinaryArray::from(flags.to_vec()))),
    ])
}

/// Each row of `changes`, its op and its flags, as `row(op, unchanged)::text` shows what
/// `sqlgen::staged_batch` makes of it for `table`, whose columns are `columns`.
fn as_staged(changes: &RecordBatch, table: &TableRef, columns: &[&str]) -> Vec<String> {
    let target: Vec<Column> = columns
        .iter()
        .map(|name| Column {
            name: (*name).to_owned(),
            declared: String::new(),
        })
        .collect();
    let restaged = sqlgen::staged_batch(changes, table, &target).expect("a staged batch");
    let column = |name: &str| Arc::clone(restaged.column_by_name(name).expect("a column"));
    let (ops, unchanged) = (column("op"), column("unchanged"));
    let ops = ops.as_any().downcast_ref::<Int8Array>().expect("ops");
    let unchanged = unchanged
        .as_any()
        .downcast_ref::<BinaryArray>()
        .expect("flags as bytes");
    let mut shown = Vec::new();
    for row in 0..restaged.num_rows() {
        let mut flags = String::new();
        if unchanged.is_valid(row) {
            flags.push_str("\"\\\\x");
            for byte in unchanged.value(row) {
                write!(flags, "{byte:02x}").expect("a string takes text");
            }
            flags.push('"');
        }
        shown.push(format!("({},{flags})", ops.value(row)));
    }
    shown
}

#[tokio::test]
async fn a_change_tables_flags_are_staged_as_bytes() {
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
    let mut writer = loading.writer(&orders).await;
    writer.write(SegmentId(1), changes()).await.unwrap();
    writer.flush().await.expect("the flush stages");
    let staged = loading
        .rows("SELECT row(op, unchanged)::text FROM \"_nurt_staging__orders\" ORDER BY seq")
        .await;
    let names = columns.map(|(name, _)| name);
    assert_eq!(staged, as_staged(&changes(), &orders, &names));
    assert_eq!(staged[2], "(1,\"\\\\x000101\")", "name and qty flagged");
}

#[tokio::test]
async fn a_generation_is_staged_under_its_id() {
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
    let generation = TableRef {
        generation: Some(GenerationId(5)),
        ..t
    };
    let mut writer = loading.writer(&generation).await;
    writer.write(SegmentId(1), named(&[1])).await.unwrap();
    writer.flush().await.expect("the flush stages");
    // A second table writer of the generation finds its table made.
    let mut again = loading.writer(&generation).await;
    again.write(SegmentId(2), named(&[2])).await.unwrap();
    again.flush().await.expect("the flush stages");
    let epoch = loading.epoch();
    assert_eq!(
        loading.staged("t", "id, name", "id").await,
        [
            format!("(loading,{epoch},1,5,1,n1)"),
            format!("(loading,{epoch},2,5,2,n2)"),
        ]
    );
    assert_eq!(loading.count("\"_nurt_generation_5__t\"").await, 0);
    assert_eq!(
        loading.recorded().await,
        [
            format!("(loading,{epoch},1,t,5,1)"),
            format!("(loading,{epoch},2,t,5,1)"),
        ]
    );
}

#[tokio::test]
async fn a_table_another_pipeline_owns_has_no_writer() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let t = table("t");
    loading.create(&t, &[("id", LogicalType::Int64)]).await;
    let pipeline = PipelineId::parse("other").expect("a pipeline id");
    let mut other = loading
        .destination
        .open(&OpenContext { pipeline })
        .await
        .expect("an open session");
    let Err(error) = other.session.writer(&t).await else {
        panic!("the table is another pipeline's");
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("table_owned"));
}

#[tokio::test]
async fn a_merged_table_a_publication_takes_without_an_identity_has_no_writer() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let mut keyed = table("keyed");
    keyed.merge = Some(MergeKey {
        columns: vec!["id".into()],
        seq: "seq".into(),
        root: None,
        changes: None,
        history: None,
    });
    let columns = [("id", LogicalType::Int32), ("seq", LogicalType::Binary)];
    loading.create(&keyed, &columns).await;
    drop(loading.writer(&keyed).await);
    let admin = loading.database.admin().await;
    // Made after the session opened: the table has the identity of one a database made before
    // holds, which the next open gives it one in place of, so it is refused as retryable.
    admin
        .batch_execute(
            "ALTER TABLE keyed REPLICA IDENTITY DEFAULT; \
             CREATE PUBLICATION named FOR TABLE keyed WITH (publish = 'delete')",
        )
        .await
        .expect("the publication is made");
    let Err(pending) = loading.opened.session.writer(&keyed).await else {
        panic!("the table is published without an identity");
    };
    assert_eq!(
        (pending.kind(), pending.code()),
        (ConnectorErrorKind::Transient, Some("identity_pending")),
        "{pending}"
    );
    // Its hint the statement that gives it one now, which waits for the lock where an open does
    // not.
    let remedy = "ALTER TABLE \"public\".\"keyed\" REPLICA IDENTITY FULL";
    assert!(pending.to_string().contains("\"named\""), "{pending}");
    let hint = pending.hint().unwrap_or_default();
    assert!(
        hint.starts_with(&format!("to give one now, run {remedy}")),
        "{hint}"
    );
    // One a user took is refused for good, its hint the statement that gives it one.
    admin
        .batch_execute("ALTER TABLE keyed REPLICA IDENTITY NOTHING")
        .await
        .expect("the identity is taken");
    let Err(taken) = loading.opened.session.writer(&keyed).await else {
        panic!("the table is published without an identity");
    };
    assert_eq!(
        (taken.kind(), taken.code()),
        (
            ConnectorErrorKind::Config,
            Some("publication_needs_identity")
        ),
        "{taken}"
    );
    let hint = format!("give it one, as {remedy} does, or leave it out of the publication");
    assert_eq!(taken.hint(), Some(hint.as_str()), "{taken}");
}

#[tokio::test]
async fn a_merged_table_made_again_as_partitioned_is_refused_for_good() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let mut keyed = table("keyed");
    keyed.merge = Some(MergeKey {
        columns: vec!["id".into()],
        seq: "seq".into(),
        root: None,
        changes: None,
        history: None,
    });
    let columns = [("id", LogicalType::Int32), ("seq", LogicalType::Binary)];
    loading.create(&keyed, &columns).await;
    drop(loading.writer(&keyed).await);
    // A user made it again, partitioned, with the default identity and no key, which no open
    // gives an identity: only an ordinary table is given one.
    loading
        .database
        .execute(
            "CREATE TABLE parted (LIKE keyed) PARTITION BY RANGE (id); \
             DROP TABLE keyed; \
             ALTER TABLE parted RENAME TO keyed; \
             CREATE PUBLICATION named FOR TABLE keyed WITH (publish = 'delete')",
        )
        .await;
    let Err(refused) = loading.opened.session.writer(&keyed).await else {
        panic!("the table is published without an identity");
    };
    assert_eq!(
        (refused.kind(), refused.code()),
        (
            ConnectorErrorKind::Config,
            Some("publication_needs_identity")
        ),
        "{refused}"
    );
}

#[tokio::test]
async fn a_table_no_pipeline_created_has_no_writer() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let Err(error) = loading.opened.session.writer(&table("never")).await else {
        panic!("no pipeline created the table");
    };
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("table_unowned"));
    for relation in ["never", "_nurt_staging__never"] {
        let found = loading
            .rows(&format!(
                "SELECT relname::text FROM pg_class WHERE relname = '{relation}'"
            ))
            .await;
        assert!(found.is_empty(), "{relation} was created");
    }
}

#[tokio::test]
async fn a_reserved_column_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let t = table("t");
    loading.create(&t, &[("id", LogicalType::Int64)]).await;
    let mut writer = loading.writer(&t).await;
    let reserved = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![1]))),
        ("_nurt_epoch", Arc::new(Int64Array::from(vec![1]))),
    ]);
    writer.write(SegmentId(1), reserved).await.unwrap();
    let error = refused(writer.flush().await);
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("column_name_reserved"));
    assert_eq!(loading.staged_count("t").await, 0);
}

#[tokio::test]
async fn a_column_the_table_lacks_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let t = table("t");
    loading.create(&t, &[("id", LogicalType::Int64)]).await;
    let mut writer = loading.writer(&t).await;
    writer
        .write(
            SegmentId(1),
            batch(vec![("id", Arc::new(Int64Array::from(vec![1])))]),
        )
        .await
        .unwrap();
    let extra = batch(vec![
        ("id", Arc::new(Int64Array::from(vec![2]))),
        ("extra", Arc::new(Int64Array::from(vec![2]))),
    ]);
    writer.write(SegmentId(1), extra).await.unwrap();
    let error = refused(writer.flush().await);
    assert_eq!(error.kind(), ConnectorErrorKind::Data);
    assert_eq!(error.code(), Some("column_missing"));
    assert_eq!(loading.staged_count("t").await, 0);
    assert!(loading.recorded().await.is_empty());
}

#[tokio::test]
async fn writers_stage_at_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |config| config["writers"] = json!(2)).await;
    let mut writers = Vec::new();
    for index in 0..8 {
        let t = table(&format!("t{index}"));
        loading
            .create(
                &t,
                &[("id", LogicalType::Int64), ("name", LogicalType::Utf8)],
            )
            .await;
        let mut writer = loading.writer(&t).await;
        let ids: Vec<i64> = (0..100).collect();
        writer.write(SegmentId(1), named(&ids)).await.unwrap();
        writer.write(SegmentId(2), named(&ids)).await.unwrap();
        writers.push(writer);
    }
    // Every flush waits behind this lock, so as many staging connections open as the pool lets.
    let admin = loading.database.admin().await;
    let staging: Vec<String> = (0..8)
        .map(|index| format!("\"_nurt_staging__t{index}\""))
        .collect();
    admin
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE {} IN SHARE MODE",
            staging.join(", ")
        ))
        .await
        .unwrap();
    let flushes: Vec<_> = writers
        .into_iter()
        .map(|mut writer| tokio::spawn(async move { writer.flush().await }))
        .collect();
    waiting_for_locks(&loading.database, 2).await;
    // The destination's connections but the session's own, on a connection outside the lock's
    // transaction, whose view of the activity would not move.
    let watcher = loading.database.admin().await;
    let mut most = loading.connections(&watcher).await - 1;
    admin.batch_execute("COMMIT").await.unwrap();
    let sampled = async {
        while !flushes.iter().all(JoinHandle::is_finished) {
            most = most.max(loading.connections(&watcher).await - 1);
        }
    };
    time::timeout(PATIENCE, sampled)
        .await
        .expect("the flushes end");
    assert_eq!(
        most, 2,
        "the most staging connections open at once is the pool's size"
    );
    for flush in flushes {
        let stats = flush
            .await
            .expect("the flush's task ends")
            .expect("the flush stages");
        assert_eq!(stats.rows, 200);
    }
    for index in 0..8 {
        assert_eq!(loading.staged_count(&format!("t{index}")).await, 200);
    }
}
