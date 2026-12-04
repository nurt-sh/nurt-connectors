//! A table writer: what a flush stages and records, what it refuses before staging anything, and
//! how it meets a connection lost under it.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::Array as _;
use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, BinaryArray, DictionaryArray, Int8Array, Int32Array, Int64Array, RecordBatch,
    StringArray,
};
use arrow_schema::{Field as ArrowField, Schema};
use connectors_testkit::{Database, Postgres};
use nurt_connector::sqlgen::{self, Column};
use nurt_connector::{
    ChangeColumns, ChangeOp, ConnectContext, ConnectorError, ConnectorErrorKind, Deletion,
    Destination, DestinationWriter, Field, GenerationId, LogicalType, MergeKey, OpenContext,
    OpenedSession, PipelineId, SchemaVersion, SegmentId, TableChange, TablePath, TableRef,
    TableSchema, WriteStats, destination_factory,
};
use nurt_connector_postgres::PostgresDestination;
use serde_json::{Value, json};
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

    /// Whether the index a commit finds the staged rows of `table` by exists.
    async fn staged_index(&self, table: &str) -> bool {
        let found: i64 = self
            .database
            .admin()
            .await
            .query_one(
                "SELECT count(*) FROM pg_class WHERE relkind = 'i' AND relname = $1",
                &[&format!("_nurt_staged___nurt_staging__{table}")],
            )
            .await
            .expect("the catalog answers")
            .get(0);
        found == 1
    }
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
async fn a_second_writer_of_a_table_waits_for_no_flush() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |config| {
        config["timeouts"] = json!({ "lock": "1s" });
    })
    .await;
    let t = table("t");
    loading
        .create(
            &t,
            &[("id", LogicalType::Int64), ("name", LogicalType::Utf8)],
        )
        .await;
    let mut first = loading.writer(&t).await;
    first.write(SegmentId(1), named(&[1])).await.unwrap();
    // A flush of `t` in flight, as another writer's would be: its `COPY` holds this lock.
    let admin = loading.database.admin().await;
    admin
        .batch_execute("BEGIN; LOCK TABLE \"_nurt_staging__t\" IN ROW EXCLUSIVE MODE")
        .await
        .unwrap();
    let mut second = loading
        .opened
        .session
        .writer(&t)
        .await
        .expect("a second table writer, which waits for no flush");
    admin.batch_execute("COMMIT").await.unwrap();
    second.write(SegmentId(2), named(&[2])).await.unwrap();
    first.flush().await.expect("the flush stages");
    second.flush().await.expect("the flush stages");
    assert_eq!(loading.staged_count("t").await, 2);
}

#[tokio::test]
async fn a_schema_change_readies_its_table_again() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut loading = Loading::new(postgres, |_| {}).await;
    let (t, u) = (table("t"), table("u"));
    for each in [&t, &u] {
        loading.create(each, &[("id", LogicalType::Int64)]).await;
        loading.writer(each).await;
        assert!(loading.staged_index(&each.name).await, "readied");
    }
    loading
        .database
        .admin()
        .await
        .batch_execute(
            "DROP INDEX \"_nurt_staged___nurt_staging__t\", \"_nurt_staged___nurt_staging__u\"",
        )
        .await
        .expect("the indexes are dropped");
    loading.writer(&t).await;
    assert!(
        !loading.staged_index("t").await,
        "a readied table is not readied again"
    );
    let add = TableChange::AddColumn {
        table: t.clone(),
        field: Field::new("name", LogicalType::Utf8, true),
    };
    loading.opened.session.apply_schema(&add).await.unwrap();
    let mut writer = loading.writer(&t).await;
    assert!(
        loading.staged_index("t").await,
        "a changed table is readied again"
    );
    loading.writer(&u).await;
    assert!(
        !loading.staged_index("u").await,
        "an unchanged table stays readied"
    );
    writer.write(SegmentId(1), named(&[1])).await.unwrap();
    writer.flush().await.expect("the flush stages");
    let epoch = loading.epoch();
    assert_eq!(
        loading.staged("t", "id, name", "id").await,
        [format!("(loading,{epoch},1,,1,n1)")]
    );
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
    let mut flushes = Vec::new();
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
        flushes.push(tokio::spawn(async move { writer.flush().await }));
    }
    for flush in flushes {
        let stats = time::timeout(PATIENCE, flush)
            .await
            .expect("the flushes end")
            .expect("the flush's task ends")
            .expect("the flush stages");
        assert_eq!(stats.rows, 200);
    }
    for index in 0..8 {
        assert_eq!(loading.staged_count(&format!("t{index}")).await, 200);
    }
    let connections: i64 = loading
        .database
        .admin()
        .await
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
             AND application_name = 'nurt-postgres-destination'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(
        connections <= 3,
        "the session's and two staging: {connections}"
    );
}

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

/// Flushes `writer` in a task of its own, which gives it back with what the flush came to.
fn flushing(
    mut writer: Box<dyn DestinationWriter>,
) -> tokio::task::JoinHandle<(
    Box<dyn DestinationWriter>,
    Result<WriteStats, ConnectorError>,
)> {
    tokio::spawn(async move {
        let flushed = writer.flush().await;
        (writer, flushed)
    })
}

async fn flushed(
    task: tokio::task::JoinHandle<(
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
