//! The source through its public surface: what it discovers, what `check` says of it, and that
//! a refused login names no part of the connection.

use std::num::NonZeroUsize;

use connectors_testkit::{Database, Postgres};
use nurt_connector::{
    Catalog, Checkpointing, ColumnPath, ConnectContext, ConnectorError, ConnectorErrorKind,
    DecimalType, Field, LogicalType, Partition, ReadMode, ReadRequest, Source, StreamName,
    TableSchema, TimeUnit, partition_channel, source_factory,
};
use nurt_connector_postgres::PostgresSource;
use serde_json::{Value, json};

use super::config;

async fn connect(config: Value) -> Result<Box<dyn Source>, ConnectorError> {
    source_factory::<PostgresSource>()
        .connect(config, ConnectContext::new())
        .await
}

/// The source of `database` with `settings`, its own fields, merged into the connection's.
async fn connected(database: &Database, settings: Value) -> Box<dyn Source> {
    connect(configured(database, settings))
        .await
        .expect("a source")
}

/// The source's configuration for `database`: the connection's, with `settings` merged in.
fn configured(database: &Database, settings: Value) -> Value {
    let mut value = config(database);
    let (Value::Object(value), Value::Object(settings)) = (&mut value, settings) else {
        panic!("settings are an object");
    };
    value.extend(settings);
    Value::Object(value.clone())
}

/// Runs `sql` in `database` as its role, made by the superuser and then given to the role.
async fn given(database: &Database, sql: &str, tables: &[&str]) {
    database.execute(sql).await;
    for table in tables {
        database
            .execute(&format!(
                "ALTER TABLE {table} OWNER TO \"{}\"",
                database.user
            ))
            .await;
    }
}

fn stream(schema: &str, name: &str) -> StreamName {
    StreamName::with_namespace(schema, name).expect("a stream name")
}

/// Each stream's name in `catalog`, in its order.
fn named(catalog: &Catalog) -> Vec<String> {
    catalog.iter().map(|spec| spec.name().to_string()).collect()
}

/// Two tables of `database`, the role's: `orders`, keyed, and `log`, with no key.
async fn shop(database: &Database) {
    given(
        database,
        "CREATE TABLE orders (id bigint, line integer, total numeric(12,2) NOT NULL, \
             placed timestamptz NOT NULL, note text, PRIMARY KEY (id, line)); \
         CREATE TABLE log (at timestamp, said jsonb)",
        &["orders", "log"],
    )
    .await;
}

#[tokio::test]
async fn connect_builds_one_stream_a_table_with_its_spec() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    shop(&database).await;
    let source = connected(
        &database,
        json!({"tables": {"public": {"orders": {"cursor": "placed", "as_text": ["total"]}}}}),
    )
    .await;
    let catalog = source.discover().await.expect("a catalog");
    assert_eq!(named(&catalog), ["public.log", "public.orders"]);
    let orders = catalog
        .get(&stream("public", "orders"))
        .expect("the orders");
    let utc = LogicalType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let fields = vec![
        Field::new("id", LogicalType::Int64, false),
        Field::new("line", LogicalType::Int32, false),
        Field::new("total", LogicalType::Utf8, false),
        Field::new("placed", utc, false),
        Field::new("note", LogicalType::Utf8, true),
    ];
    assert_eq!(orders.schema(), Some(&TableSchema::new(fields).unwrap()));
    assert_eq!(
        orders.primary_key(),
        Some([ColumnPath::from("id"), ColumnPath::from("line")].as_slice())
    );
    assert_eq!(orders.read_modes(), [ReadMode::Full, ReadMode::Incremental]);
    assert_eq!(orders.checkpointing(), Checkpointing::Natural);
    assert!(orders.is_replayable());
    assert_eq!(orders.change_time(), None);
}

/// A table `tables` does not name is read in full, each column as the type table reads it.
#[tokio::test]
async fn a_table_tables_does_not_name_is_read_in_full_as_the_type_table_says() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    shop(&database).await;
    let source = connected(&database, json!({})).await;
    let catalog = source.discover().await.expect("a catalog");
    let log = catalog.get(&stream("public", "log")).expect("the log");
    let at = LogicalType::Timestamp(TimeUnit::Microsecond, None);
    let fields = vec![
        Field::new("at", at, true),
        Field::new("said", LogicalType::Json, true),
    ];
    assert_eq!(log.schema(), Some(&TableSchema::new(fields).unwrap()));
    assert_eq!(log.primary_key(), None);
    assert_eq!(log.read_modes(), [ReadMode::Full]);
    assert!(log.is_replayable());
    let orders = catalog.get(&stream("public", "orders")).expect("orders");
    let total = orders.schema().and_then(|schema| schema.field("total"));
    let decimal = LogicalType::Decimal(DecimalType::new(12, 2).unwrap());
    assert_eq!(total.map(Field::logical_type), Some(&decimal));
    assert_eq!(orders.read_modes(), [ReadMode::Full]);
}

/// Reading comes after discovery: a read is refused, as `Unsupported`, until the source reads.
#[tokio::test]
async fn a_read_is_refused_as_unsupported() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(&database, "CREATE TABLE t (i integer)", &["t"]).await;
    let source = connected(&database, json!({})).await;
    let (sink, _feed) = partition_channel(NonZeroUsize::MIN);
    let request = ReadRequest::new(stream("public", "t"), Partition::single(), None);
    let error = source.read(request, sink).await.expect_err("no read yet");
    assert_eq!(error.kind(), ConnectorErrorKind::Unsupported, "{error}");
    assert!(error.to_string().contains("\"public\".\"t\""), "{error}");
}

#[tokio::test]
async fn discover_is_stable() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let role = &database.user;
    given(
        &database,
        &format!(
            "CREATE SCHEMA zeta AUTHORIZATION \"{role}\"; CREATE SCHEMA \"Alpha\" AUTHORIZATION \
             \"{role}\"; CREATE TABLE zeta.b (i integer); CREATE TABLE zeta.a (i integer); \
             CREATE TABLE \"Alpha\".z (i integer); CREATE TABLE public.m (i integer PRIMARY KEY)"
        ),
        &["zeta.b", "zeta.a", "\"Alpha\".z", "public.m"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let first = source.discover().await.expect("a catalog");
    let second = source.discover().await.expect("a catalog");
    assert_eq!(first, second);
    assert_eq!(
        named(&first),
        ["Alpha.z", "public.m", "zeta.a", "zeta.b"],
        "by schema, then table, as their bytes order them"
    );
    let again = connected(&database, json!({})).await;
    assert_eq!(again.discover().await.expect("a catalog"), first);
}

/// A role that holds what the guide grants, a table its own, with `settings`.
async fn reader(postgres: &Postgres) -> Database {
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE kept (k integer PRIMARY KEY, v text, at timestamptz NOT NULL); \
         CREATE TABLE other (i integer)",
        &["kept", "other"],
    )
    .await;
    database
}

/// `check` passes where every column the source read still stands as it was: a table made since,
/// a column added since, which a read of the columns it found never meets, and a column made
/// `NOT NULL`, whose values its field holds, change nothing.
#[tokio::test]
async fn check_passes_where_reading_can() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = reader(postgres).await;
    let settings = json!({"tables": {"public": {"kept": {"cursor": "at", "as_text": ["v"]}}}});
    let source = connected(&database, settings.clone()).await;
    source.check().await.expect("a check of what stands");
    source.check().await.expect("a check again");
    for change in [
        "CREATE TABLE later (i integer)",
        "ALTER TABLE other ADD COLUMN j integer",
        "ALTER TABLE kept ADD COLUMN added text NOT NULL DEFAULT ''",
        "ALTER TABLE kept ALTER COLUMN v SET NOT NULL",
        "ALTER TABLE other ALTER COLUMN i SET NOT NULL",
    ] {
        database.execute(change).await;
        source
            .check()
            .await
            .unwrap_or_else(|error| panic!("{change}: {error}"));
    }
}

#[tokio::test]
async fn check_fails_where_the_role_lost_select() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    // The tables are the superuser's, and the source reads them as a grantee, which owns none.
    let database = postgres.database().await;
    let grantee = database.grantee().await;
    let role = &grantee.user;
    database
        .execute(&format!(
            "CREATE TABLE other (i integer); GRANT SELECT ON other TO \"{role}\"; \
             CREATE SCHEMA sales; GRANT USAGE ON SCHEMA sales TO \"{role}\"; \
             CREATE TABLE sales.orders (id integer); GRANT SELECT ON sales.orders TO \"{role}\""
        ))
        .await;
    let source = connected(&grantee, json!({})).await;
    database
        .execute(&format!("REVOKE SELECT ON other FROM \"{role}\""))
        .await;
    let error = source.check().await.expect_err("a table the role lost");
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("permission_denied"), "{error}");
    let message = error.to_string();
    assert!(
        message.contains("GRANT SELECT ON TABLE \"public\".\"other\""),
        "{message}"
    );
    assert!(!message.contains(role.as_str()), "{message}");
    database
        .execute(&format!("GRANT SELECT ON other TO \"{role}\""))
        .await;
    source.check().await.expect("the grant is back");

    // `PUBLIC` keeps `USAGE` on `public`, so the schema the role loses is one of its own.
    database
        .execute(&format!("REVOKE USAGE ON SCHEMA sales FROM \"{role}\""))
        .await;
    let error = source.check().await.expect_err("a schema the role lost");
    assert_eq!(error.code(), Some("permission_denied"), "{error}");
    let message = error.to_string();
    assert!(
        message.contains("GRANT USAGE ON SCHEMA \"sales\""),
        "{message}"
    );
    assert!(message.contains("\"sales\".\"orders\""), "{message}");
    database
        .execute(&format!("GRANT USAGE ON SCHEMA sales TO \"{role}\""))
        .await;
    source.check().await.expect("the grant is back");
}

/// A view the role may no longer select from fails `check` for that, `permission_denied`, and is
/// not run for another reason, which would say one not the first.
#[tokio::test]
async fn check_fails_where_the_role_lost_select_on_a_view() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let grantee = database.grantee().await;
    let role = &grantee.user;
    database
        .execute(&format!(
            "CREATE VIEW glance AS SELECT 1 AS i; GRANT SELECT ON glance TO \"{role}\""
        ))
        .await;
    let source = connected(&grantee, json!({})).await;
    database
        .execute(&format!("REVOKE SELECT ON glance FROM \"{role}\""))
        .await;
    let error = source.check().await.expect_err("a view the role lost");
    assert_eq!(error.code(), Some("permission_denied"), "{error}");
    let message = error.to_string();
    assert!(
        message.contains("GRANT SELECT ON TABLE \"public\".\"glance\""),
        "{message}"
    );
}

/// A relation a read could no longer read whole fails `check`: one row-level security came to
/// bind, as `permission_denied`; and a view the server no longer runs, a materialized view
/// emptied, or a table made a partition, as `stream_changed`.
#[tokio::test]
async fn check_fails_where_a_read_could_no_longer_read_whole() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let owner = postgres.database().await;
    let grantee = owner.grantee().await;
    let role = &grantee.user;
    owner
        .execute(&format!(
            "CREATE TABLE secret (owner_name text); \
             CREATE TABLE base (i integer); \
             CREATE VIEW seen AS SELECT i FROM base; \
             CREATE VIEW shown AS SELECT i FROM base; \
             CREATE MATERIALIZED VIEW filled AS SELECT 1 AS i; \
             CREATE TABLE measured (at integer) PARTITION BY RANGE (at); \
             CREATE TABLE loose (at integer); \
             GRANT SELECT ON secret, seen, shown, filled, loose TO \"{role}\""
        ))
        .await;
    let keeper = format!("{}_keeper", owner.name);
    for (change, code, said) in [
        (
            "ALTER TABLE secret ENABLE ROW LEVEL SECURITY".to_owned(),
            "permission_denied",
            "row-level security",
        ),
        (
            "CREATE OR REPLACE VIEW shown AS SELECT (1 / 0)::integer AS i".to_owned(),
            "stream_changed",
            "whose query the server refuses: 22012",
        ),
        (
            format!("CREATE ROLE \"{keeper}\"; ALTER VIEW seen OWNER TO \"{keeper}\""),
            "stream_changed",
            "as where row security binds the view's owner",
        ),
        (
            "REFRESH MATERIALIZED VIEW filled WITH NO DATA".to_owned(),
            "stream_changed",
            "holds no data",
        ),
        (
            "ALTER TABLE measured ATTACH PARTITION loose FOR VALUES FROM (0) TO (10)".to_owned(),
            "stream_changed",
            "partition",
        ),
    ] {
        let source = connected(&grantee, json!({})).await;
        source.check().await.expect("a check of what stands");
        owner.execute(&change).await;
        let error = source.check().await.expect_err(&change);
        assert_eq!(
            error.kind(),
            ConnectorErrorKind::Config,
            "{change}: {error}"
        );
        assert_eq!(error.code(), Some(code), "{change}: {error}");
        assert!(error.to_string().contains(said), "{change}: {error}");
    }
}

/// A table dropped or renamed since the source connected, or a column it read dropped, renamed,
/// retyped or let hold nulls it did not, or a primary key changed, fails `check` as
/// `stream_changed`, whether or not `tables` names the column: the source must be connected
/// again.
#[tokio::test]
async fn check_fails_where_a_table_changed() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for (change, said) in [
        ("DROP TABLE other", "it is gone"),
        ("ALTER TABLE other RENAME TO moved", "it was renamed"),
        ("ALTER SCHEMA public RENAME TO moved", "it was renamed"),
        (
            "ALTER TABLE other ALTER COLUMN i TYPE bigint",
            "its column \"i\" changed type",
        ),
        (
            "ALTER TABLE other DROP COLUMN i",
            "its column \"i\" is gone",
        ),
        (
            "ALTER TABLE kept RENAME COLUMN v TO w",
            "its column \"v\" is gone",
        ),
        ("ALTER TABLE kept DROP COLUMN v", "its column \"v\" is gone"),
        (
            "ALTER TABLE kept ALTER COLUMN at DROP NOT NULL",
            "its column \"at\" may hold nulls",
        ),
        (
            "ALTER TABLE kept DROP CONSTRAINT kept_pkey",
            "its primary key changed",
        ),
        (
            "ALTER TABLE kept DROP CONSTRAINT kept_pkey, ADD PRIMARY KEY (k, at)",
            "its primary key changed",
        ),
    ] {
        let database = reader(postgres).await;
        let settings = json!({"tables": {"public": {"kept": {"cursor": "at", "as_text": ["v"]}}}});
        let source = connected(&database, settings).await;
        database.execute(change).await;
        let error = source.check().await.expect_err(change);
        assert_eq!(
            error.kind(),
            ConnectorErrorKind::Config,
            "{change}: {error}"
        );
        assert_eq!(error.code(), Some("stream_changed"), "{change}: {error}");
        let message = error.to_string();
        assert!(message.contains(said), "{change}: {message}");
        assert!(message.contains("connect the source again"), "{message}");
    }
}

/// The statements of the user's guide that make the source's role, from the first SQL block of
/// its page, each without its `;`.
fn guide_grants() -> Vec<String> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/connectors/postgres/source.md");
    let guide = std::fs::read_to_string(&path).expect("the guide's page of the source");
    let block = guide
        .split("```sql\n")
        .nth(1)
        .and_then(|rest| rest.split("```").next())
        .expect("the guide shows its grants in a SQL block");
    block
        .split(';')
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

#[tokio::test]
async fn the_guides_grants_are_what_reading_needs() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    // The testkit's database grants `PUBLIC` nothing, so the role holds what the guide grants.
    let database = postgres.database().await;
    database
        .execute("CREATE SCHEMA sales; CREATE TABLE sales.orders (id integer PRIMARY KEY)")
        .await;
    let role = format!("{}_reader", database.user);
    let grants: Vec<String> = guide_grants()
        .iter()
        .map(|statement| {
            statement
                .replace("nurt_reader", &role)
                .replace("shop", &database.name)
        })
        .collect();
    let (last, first) = grants.split_last().expect("the guide grants something");
    for statement in first {
        database.execute(statement).await;
    }
    let mut configured = configured(
        &database,
        json!({"schemas": ["sales"], "tables": {"sales": {"orders": {}}}}),
    );
    configured["user"] = json!(role);
    configured["password"] = json!("a password of its own");
    let error = connect(configured.clone())
        .await
        .err()
        .expect("a role without the guide's last grant is refused");
    assert_eq!(error.code(), Some("table_missing"), "{error}");
    database.execute(last).await;
    let source = connect(configured).await.expect("a source");
    source
        .check()
        .await
        .expect("a role with the guide's grants");
    let catalog = source.discover().await.expect("a catalog");
    assert_eq!(named(&catalog), ["sales.orders"]);
}

#[tokio::test]
async fn a_failed_login_names_no_secret() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let password = "wr@ng/p%ss-4f1c";
    let mut configured = configured(&database, json!({"schemas": ["public"]}));
    configured["password"] = json!(password);
    let error = connect(configured).await.err().expect("a refused login");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth, "{error}");
    assert_eq!(error.code(), Some("login_failed"), "{error}");
    for text in [error.to_string(), format!("{error:?}")] {
        for part in [
            password,
            "wr@ng",
            database.user.as_str(),
            database.name.as_str(),
            &database.port.to_string(),
            "localhost",
        ] {
            assert!(!text.contains(part), "{part} in {text}");
        }
    }
}
