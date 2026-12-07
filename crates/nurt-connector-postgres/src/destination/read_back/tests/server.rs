//! Reading back a database of the testkit's server: what a pipeline published, and what is
//! refused or not there.

use std::fs;
use std::time::Duration;

use connectors_testkit::{Database, Postgres as Server};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::Int64Type;
use nurt_connector::arrow_schema::{DataType, TimeUnit as ArrowTimeUnit};
use nurt_connector::prelude::*;
use nurt_connector::sqlgen::SqlPlanner;
use nurt_connector::{
    DecimalType, Field, GenerationId, PipelineId, SchemaVersion, TablePath, TimeUnit,
};
use serde_json::json;
use tokio::time;

use crate::destination::dialect::Postgres;
use crate::destination::{PostgresDestination, PostgresDestinationConfig, PostgresSession};

async fn database() -> Option<Database> {
    Some(Server::shared().await?.database().await)
}

async fn destination(database: &Database) -> PostgresDestination {
    let config: PostgresDestinationConfig = serde_json::from_value(json!({
        "host": "localhost",
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "ca": fs::read_to_string(&database.ca).expect("the CA file") },
    }))
    .expect("a configuration");
    PostgresDestination::connect(config, &ConnectContext::new())
        .await
        .expect("a destination")
}

fn table(name: &str, generation: Option<u64>) -> TableRef {
    TableRef {
        path: TablePath::new([name]).expect("a table path"),
        name: name.into(),
        version: SchemaVersion(1),
        generation: generation.map(GenerationId),
        merge: None,
    }
}

/// The id and name of a table of orders.
fn orders() -> Vec<Field> {
    vec![
        Field::new("id", LogicalType::Int64, false),
        Field::new("name", LogicalType::Utf8, true),
    ]
}

/// A session of `pipeline` that created `table` of `fields`, which the pipeline then owns.
async fn created(
    destination: &PostgresDestination,
    pipeline: &str,
    table: &TableRef,
    fields: Vec<Field>,
) -> PostgresSession {
    let pipeline = PipelineId::parse(pipeline).expect("a pipeline id");
    let mut opened = destination
        .open(&OpenContext { pipeline })
        .await
        .expect("an open");
    let change = TableChange::Create {
        table: table.clone(),
        schema: TableSchema::new(fields).expect("a schema"),
    };
    opened
        .session
        .apply_schema(&change)
        .await
        .expect("the table is created");
    opened.session
}

/// Runs `statements` as the database's superuser, as someone outside the pipeline would.
async fn outside(database: &Database, statements: &str) {
    database
        .admin()
        .await
        .batch_execute(statements)
        .await
        .expect("the statements run");
}

/// Every batch the destination reads back of `table`.
async fn read(destination: &PostgresDestination, table: &TableRef) -> Result<Vec<RecordBatch>> {
    let (rows, mut batches) = PublishedRows::channel();
    let gathering = async {
        let mut gathered = Vec::new();
        while let Some(batch) = batches.recv().await {
            gathered.push(batch);
        }
        gathered
    };
    let (read, gathered) = tokio::join!(destination.published(table, rows), gathering);
    read.map(|()| gathered)
}

fn ids(batches: &[RecordBatch]) -> Vec<i64> {
    let mut ids = Vec::new();
    for batch in batches {
        ids.extend(batch.column(0).as_primitive::<Int64Type>().values());
    }
    ids
}

#[tokio::test]
async fn a_published_table_is_read_back_in_batches_of_at_most_8192_rows() {
    let Some(database) = database().await else {
        return;
    };
    let destination = destination(&database).await;
    let orders_table = table("orders", None);
    created(&destination, "mine", &orders_table, orders()).await;
    outside(
        &database,
        "INSERT INTO public.orders (id, name) SELECT g, 'n' || g FROM generate_series(1, 10000) g",
    )
    .await;
    let batches = read(&destination, &orders_table).await.expect("a read");
    let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
    assert_eq!(sizes, [8_192, 1_808]);
    let mut read_ids = ids(&batches);
    read_ids.sort_unstable();
    assert_eq!(read_ids, (1..=10_000).collect::<Vec<i64>>());
    for batch in &batches {
        let (ids, names) = (
            batch.column(0).as_primitive::<Int64Type>(),
            batch.column(1).as_string::<i32>(),
        );
        for row in 0..batch.num_rows() {
            assert_eq!(names.value(row), format!("n{}", ids.value(row)));
        }
    }
}

#[tokio::test]
async fn a_table_with_no_rows_is_read_back_as_one_batch_of_none_with_its_columns() {
    let Some(database) = database().await else {
        return;
    };
    let destination = destination(&database).await;
    let kinds = table("kinds", None);
    let decimal = DecimalType::new(12, 2).expect("a decimal");
    let fields = vec![
        Field::new("id", LogicalType::Int64, false),
        Field::new("flag", LogicalType::Bool, true),
        Field::new("amount", LogicalType::Decimal(decimal), true),
        Field::new(
            "at",
            LogicalType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("key", LogicalType::Uuid, true),
        Field::new("doc", LogicalType::Json, true),
    ];
    created(&destination, "mine", &kinds, fields).await;
    let batches = read(&destination, &kinds).await.expect("a read");
    let [batch] = &batches[..] else {
        panic!("{} batches, not one", batches.len());
    };
    assert_eq!(batch.num_rows(), 0);
    let schema = batch.schema();
    let columns: Vec<(&str, &DataType)> = schema
        .fields()
        .iter()
        .map(|field| (field.name().as_str(), field.data_type()))
        .collect();
    let utc = DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into()));
    assert_eq!(
        columns,
        [
            ("id", &DataType::Int64),
            ("flag", &DataType::Boolean),
            ("amount", &DataType::Decimal128(12, 2)),
            ("at", &utc),
            ("key", &DataType::FixedSizeBinary(16)),
            ("doc", &DataType::Utf8),
        ]
    );
}

#[tokio::test]
async fn a_table_that_is_missing_sends_nothing() {
    let Some(database) = database().await else {
        return;
    };
    let destination = destination(&database).await;
    created(&destination, "mine", &table("orders", None), orders()).await;
    let batches = read(&destination, &table("absent", None)).await;
    assert!(batches.expect("a read").is_empty());
}

#[tokio::test]
async fn a_schema_no_pipeline_opened_holds_nothing_to_read_and_a_read_creates_nothing() {
    let Some(database) = database().await else {
        return;
    };
    let destination = destination(&database).await;
    let batches = read(&destination, &table("absent", None)).await;
    assert!(batches.expect("a read").is_empty());
    outside(&database, "CREATE TABLE public.loose (id bigint)").await;
    let refused = read(&destination, &table("loose", None))
        .await
        .expect_err("no pipeline owns the table");
    assert_eq!(refused.code(), Some("table_unowned"));
    let catalog = database
        .admin()
        .await
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_tables WHERE schemaname = 'public'",
            &[],
        )
        .await
        .expect("the tables are counted")
        .get::<_, i64>(0);
    assert_eq!(
        catalog, 1,
        "only the table made outside the pipeline is there"
    );
}

#[tokio::test]
async fn a_table_no_pipeline_owns_is_refused() {
    let Some(database) = database().await else {
        return;
    };
    let destination = destination(&database).await;
    created(&destination, "mine", &table("orders", None), orders()).await;
    outside(&database, "CREATE TABLE public.loose (id bigint)").await;
    let refused = read(&destination, &table("loose", None))
        .await
        .expect_err("no pipeline owns the table");
    assert_eq!(refused.kind(), ConnectorErrorKind::Config);
    assert_eq!(refused.code(), Some("table_unowned"));
}

#[tokio::test]
async fn a_table_dropped_outside_its_pipeline_sends_nothing() {
    let Some(database) = database().await else {
        return;
    };
    let destination = destination(&database).await;
    let orders_table = table("orders", None);
    created(&destination, "mine", &orders_table, orders()).await;
    outside(&database, "DROP TABLE public.orders").await;
    let batches = read(&destination, &orders_table).await;
    assert!(batches.expect("a read").is_empty());
}

#[tokio::test]
async fn a_generation_not_yet_swapped_in_is_not_read() {
    let Some(database) = database().await else {
        return;
    };
    let destination = destination(&database).await;
    let orders_table = table("orders", None);
    let mut session = created(&destination, "mine", &orders_table, orders()).await;
    let filling = table("orders", Some(3));
    session.writer(&filling).await.expect("a table writer");
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    let generation = planner.generation_table("orders", GenerationId(3));
    outside(
        &database,
        &format!(
            "INSERT INTO public.orders (id, name) VALUES (1, 'published'); \
             INSERT INTO public.\"{generation}\" (id, name) VALUES (2, 'filling')"
        ),
    )
    .await;
    let batches = read(&destination, &filling).await.expect("a read");
    assert_eq!(ids(&batches), [1]);
}

#[tokio::test]
async fn a_read_waits_for_no_lock_of_a_session() {
    let Some(database) = database().await else {
        return;
    };
    let destination = destination(&database).await;
    let orders_table = table("orders", None);
    created(&destination, "mine", &orders_table, orders()).await;
    outside(
        &database,
        "INSERT INTO public.orders (id, name) VALUES (1, 'a')",
    )
    .await;
    let holder = database.admin().await;
    holder.batch_execute("BEGIN").await.expect("a transaction");
    for held in [
        "sh.nurt.postgres/public",
        "sh.nurt.postgres:pipeline/mine/public",
    ] {
        holder
            .execute(
                "SELECT pg_catalog.pg_advisory_xact_lock(\
                 pg_catalog.hashtextextended($1::pg_catalog.text, 0))",
                &[&held],
            )
            .await
            .expect("the lock is held");
    }
    let batches = time::timeout(Duration::from_secs(30), read(&destination, &orders_table))
        .await
        .expect("the read waits for no lock")
        .expect("a read");
    assert_eq!(ids(&batches), [1]);
    holder.batch_execute("COMMIT").await.expect("the locks go");
}
