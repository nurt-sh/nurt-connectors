//! A session: what a destination opens, checks, creates and discards.

use std::sync::Arc;

use connectors_testkit::{Cut, Database, Postgres, Proxy};
use nurt_connector::sqlgen::{
    CATALOG_EPOCHS, CATALOG_GENERATIONS, CATALOG_OWNERS, CATALOG_SEGMENTS, CATALOG_STATE,
    CATALOG_TABLES,
};
use nurt_connector::{
    ConnectContext, ConnectorError, ConnectorErrorKind, DecimalType, Destination, Field,
    LogicalType, OpenContext, OpenedSession, PipelineId, SchemaVersion, TableChange, TablePath,
    TableRef, TableSchema, TimeUnit, destination_factory,
};
use nurt_connector_postgres::PostgresDestination;
use serde_json::{Value, json};

use super::{config, plain};

async fn connect(config: Value) -> Result<Box<dyn Destination>, ConnectorError> {
    destination_factory::<PostgresDestination>()
        .connect(config, ConnectContext::new())
        .await
}

async fn connected(database: &Database) -> Box<dyn Destination> {
    connect(config(database)).await.expect("a destination")
}

async fn open(
    destination: &dyn Destination,
    pipeline: &str,
) -> Result<OpenedSession, ConnectorError> {
    let pipeline = PipelineId::parse(pipeline).expect("a pipeline id");
    destination.open(&OpenContext { pipeline }).await
}

async fn opened(destination: &dyn Destination, pipeline: &str) -> OpenedSession {
    open(destination, pipeline).await.expect("an open session")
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

fn fields(fields: &[(&str, LogicalType)]) -> TableSchema {
    let fields = fields
        .iter()
        .map(|(name, logical)| Field::new(*name, logical.clone(), true))
        .collect();
    TableSchema::new(fields).expect("a schema")
}

fn create(name: &str, columns: &[(&str, LogicalType)]) -> TableChange {
    TableChange::Create {
        table: table(name),
        schema: fields(columns),
    }
}

fn rejected(result: Result<Box<dyn Destination>, ConnectorError>) -> ConnectorError {
    match result {
        Err(error) => error,
        Ok(_) => panic!("the configuration is refused"),
    }
}

fn refused(result: Result<(), ConnectorError>) -> ConnectorError {
    result.expect_err("the change is refused")
}

/// The columns of the table `name` in schema `public`, in order, as `format_type` prints them.
async fn columns(database: &Database, name: &str) -> Vec<(String, String)> {
    let admin = database.admin().await;
    admin
        .query(
            "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod) \
             FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid \
             WHERE c.relname = $1 AND c.relnamespace = 'public'::regnamespace \
             AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
            &[&name],
        )
        .await
        .expect("the catalog answers")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// How many relations the destination keeps (`_nurt_` tables) the database holds.
async fn kept(database: &Database) -> i64 {
    database
        .admin()
        .await
        .query_one(
            "SELECT count(*) FROM pg_class WHERE relname LIKE '\\_nurt\\_%' \
             AND relnamespace = 'public'::regnamespace",
            &[],
        )
        .await
        .expect("the catalog answers")
        .get(0)
}

/// A database whose role has `USAGE` but not `CREATE` on `public`.
async fn without_create(postgres: &Postgres) -> Database {
    let database = postgres.database().await;
    database
        .execute(&format!(
            "REVOKE CREATE ON SCHEMA public FROM \"{}\"",
            database.user
        ))
        .await;
    database
}

#[tokio::test]
async fn each_open_raises_the_epoch() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let first = opened(&*destination, "raising").await;
    let second = opened(&*destination, "raising").await;
    let third = opened(&*destination, "raising").await;
    assert!(first.epoch < second.epoch);
    assert!(second.epoch < third.epoch);
    let other = opened(&*destination, "another").await;
    assert_eq!(other.epoch, first.epoch, "a pipeline's epochs are its own");
    let again = opened(&*destination, "raising").await;
    assert!(third.epoch < again.epoch);
    for session in [first, second, third, other, again] {
        session.session.close().await.expect("the session closes");
    }
}

#[tokio::test]
async fn an_open_answers_what_was_committed() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let opened = opened(&*destination, "empty").await;
    assert!(opened.landed.is_none());
    assert!(opened.state.is_empty());
    assert!(opened.owned.is_empty());
}

#[tokio::test]
async fn an_open_lists_the_tables_the_pipeline_owns() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut first = opened(&*destination, "owning").await;
    first
        .session
        .apply_schema(&create("mine", &[("id", LogicalType::Int64)]))
        .await
        .expect("the table is created");
    let mut other = opened(&*destination, "other").await;
    other
        .session
        .apply_schema(&create("theirs", &[("id", LogicalType::Int64)]))
        .await
        .expect("the table is created");
    let again = opened(&*destination, "owning").await;
    assert_eq!(again.owned, vec![Arc::<str>::from("mine")]);
}

/// The three roles `check` and `open` are held to: both grants, no `CREATE`, and a schema that is
/// missing, each with the configuration that reaches it.
async fn roles(postgres: &Postgres) -> [(&'static str, Database, Value); 3] {
    let granted = postgres.database().await;
    let stripped = without_create(postgres).await;
    let absent = postgres.database().await;
    let (granted_config, stripped_config) = (config(&granted), config(&stripped));
    let mut absent_config = config(&absent);
    absent_config["schema"] = json!("nobody_made_this");
    [
        ("granted", granted, granted_config),
        ("stripped", stripped, stripped_config),
        ("absent", absent, absent_config),
    ]
}

#[tokio::test]
async fn check_names_a_missing_grant() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let [
        (_, granted, passing),
        (_, stripped, no_create),
        (_, absent, no_schema),
    ] = roles(postgres).await;

    connect(passing)
        .await
        .expect("a destination")
        .check()
        .await
        .expect("a role with both grants passes");
    assert_eq!(kept(&granted).await, 0, "a check leaves nothing behind");

    let error = connect(no_create)
        .await
        .expect("a destination")
        .check()
        .await
        .expect_err("a role without CREATE fails");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth);
    assert_eq!(error.code(), Some("permission_denied"));
    let message = error.to_string();
    assert!(
        message.contains("CREATE on the schema \"public\""),
        "{message}"
    );
    assert_eq!(
        error.hint(),
        Some("GRANT CREATE ON SCHEMA \"public\" TO the role")
    );
    assert!(!message.contains(&stripped.user), "{message}");
    assert_eq!(kept(&stripped).await, 0);

    let error = connect(no_schema)
        .await
        .expect("a destination")
        .check()
        .await
        .expect_err("a schema that does not exist fails");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("schema_missing"));
    assert!(error.to_string().contains("nobody_made_this"));
    assert_eq!(kept(&absent).await, 0);
}

#[tokio::test]
async fn check_names_a_missing_usage() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.execute("CREATE SCHEMA locked").await;
    let mut configured = config(&database);
    configured["schema"] = json!("locked");
    let error = connect(configured)
        .await
        .expect("a destination")
        .check()
        .await
        .expect_err("a role without USAGE fails");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth);
    assert_eq!(error.code(), Some("permission_denied"));
    let message = error.to_string();
    assert!(
        message.contains("USAGE on the schema \"locked\""),
        "{message}"
    );
    assert_eq!(
        error.hint(),
        Some("GRANT USAGE ON SCHEMA \"locked\" TO the role")
    );
}

#[tokio::test]
async fn check_passes_exactly_when_open_does() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for (name, database, config) in roles(postgres).await {
        let destination = connect(config).await.expect("a destination");
        let checked = destination.check().await;
        let opened = open(&*destination, "either").await;
        assert_eq!(
            checked.is_ok(),
            opened.is_ok(),
            "{name}: check and open disagree"
        );
        assert_eq!(
            name == "granted",
            opened.is_ok(),
            "{name}: only the role with both grants opens"
        );
        if let (Err(checked), Err(opened)) = (checked, opened) {
            assert_eq!(checked.code(), opened.code(), "{name}");
        }
        if name != "granted" {
            assert_eq!(kept(&database).await, 0, "{name}: nothing is left behind");
        }
    }
}

/// The tables of the destination's catalog.
const CATALOG: [&str; 6] = [
    CATALOG_EPOCHS,
    CATALOG_STATE,
    CATALOG_TABLES,
    CATALOG_OWNERS,
    CATALOG_GENERATIONS,
    CATALOG_SEGMENTS,
];

#[tokio::test]
async fn check_and_open_need_to_read_and_write_a_catalog_another_role_made() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    drop(opened(&*destination, "first").await);
    // Another role's catalog now, which the role the destination logs in as may not touch.
    for table in CATALOG {
        database
            .execute(&format!("ALTER TABLE {table} OWNER TO CURRENT_USER"))
            .await;
    }
    let checked = destination.check().await.expect_err("refused");
    assert_eq!(checked.kind(), ConnectorErrorKind::Auth, "{checked}");
    assert_eq!(checked.code(), Some("permission_denied"), "{checked}");
    let message = checked.to_string();
    assert!(
        message.contains("on the destination's table \"_nurt_"),
        "{message}"
    );
    let hint = checked.hint().unwrap_or_default();
    assert!(
        hint.starts_with("GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE \"public\".")
            && hint.ends_with(" TO the role"),
        "{hint}"
    );
    assert!(!message.contains(&database.user), "{message}");
    let Err(opening) = open(&*destination, "second").await else {
        panic!("the open is refused as the check is");
    };
    assert_eq!(
        (opening.kind(), opening.code()),
        (checked.kind(), checked.code()),
        "{opening}"
    );
    // Granted what a run does to the catalog, the role checks and opens on it.
    let tables = CATALOG.join(", ");
    let user = &database.user;
    let granted = format!("GRANT SELECT, INSERT, UPDATE, DELETE ON {tables} TO \"{user}\"");
    database.execute(&granted).await;
    destination.check().await.expect("a granted role passes");
    drop(opened(&*destination, "second").await);
}

/// A check whose connection is lost as it rolls back what it made fails: it passes only once the
/// server has answered every step of it.
#[tokio::test]
async fn a_check_cut_as_it_rolls_back_fails() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let destination = connect(plain(&proxy.database()))
        .await
        .expect("a destination");
    let armed = proxy.cut_when(Cut::Before("ROLLBACK"));
    let error = destination
        .check()
        .await
        .expect_err("a check cut short fails");
    assert!(armed.fired(), "the cut never fell");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("connection_lost"));
    assert_eq!(kept(&database).await, 0, "a check leaves nothing behind");
}

/// What the refusal of a publication of `_nurt_segments` without an identity tells the operator to
/// do.
const IDENTIFY_SEGMENTS: &str = "ALTER TABLE \"public\".\"_nurt_segments\" REPLICA IDENTITY FULL";

/// Publications `check` and `open` are held to, each by what it takes, the statements that make
/// it once the catalog stands, and what its refusal tells the operator to do, or none where a run
/// can write under it.
const PUBLICATIONS: [(&str, &str, Option<&str>); 15] = [
    // A fence row is updated at every open and commit, a registration as a generation is readied,
    // and `_nurt_segments` never is.
    (
        "the fence rows a user took the identity of, under a publication of updates",
        "ALTER TABLE _nurt_epochs REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION p FOR TABLE _nurt_epochs WITH (publish = 'update')",
        Some("ALTER TABLE \"public\".\"_nurt_epochs\" REPLICA IDENTITY FULL"),
    ),
    (
        "the registrations a user took the identity of, under a publication of updates",
        "ALTER TABLE _nurt_tables REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION p FOR TABLE _nurt_tables WITH (publish = 'update')",
        Some("ALTER TABLE \"public\".\"_nurt_tables\" REPLICA IDENTITY FULL"),
    ),
    (
        "a table of the destination's own a user took the identity of, under a publication of \
         updates",
        "ALTER TABLE _nurt_segments REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION p FOR TABLE _nurt_segments WITH (publish = 'update')",
        None,
    ),
    ("every table", "CREATE PUBLICATION p FOR ALL TABLES", None),
    (
        "the schema",
        "CREATE PUBLICATION p FOR TABLES IN SCHEMA public",
        None,
    ),
    (
        "every table, one of the destination's own a user took the identity of",
        "ALTER TABLE _nurt_segments REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION p FOR ALL TABLES",
        Some(IDENTIFY_SEGMENTS),
    ),
    (
        "the schema, one of the destination's own a user took the identity of",
        "ALTER TABLE _nurt_segments REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION p FOR TABLES IN SCHEMA public",
        Some(IDENTIFY_SEGMENTS),
    ),
    (
        "a table of the destination's own a user took the identity of",
        "ALTER TABLE _nurt_segments REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION p FOR TABLE _nurt_segments",
        Some(IDENTIFY_SEGMENTS),
    ),
    (
        "every table, but no delete",
        "CREATE PUBLICATION p FOR ALL TABLES WITH (publish = 'insert, update, truncate')",
        None,
    ),
    (
        "another schema",
        "CREATE SCHEMA other; CREATE PUBLICATION p FOR TABLES IN SCHEMA other",
        None,
    ),
    (
        "a table of the destination's own identified by all its columns",
        "ALTER TABLE _nurt_segments REPLICA IDENTITY FULL; \
         CREATE PUBLICATION p FOR TABLE _nurt_segments",
        None,
    ),
    (
        "a table of the destination's own identified by its key",
        "CREATE PUBLICATION p FOR TABLE _nurt_epochs",
        None,
    ),
    (
        "a table of the destination's own identified by an index",
        "ALTER TABLE _nurt_epochs REPLICA IDENTITY USING INDEX _nurt_epochs_pkey; \
         CREATE PUBLICATION p FOR TABLE _nurt_epochs",
        None,
    ),
    (
        "a table of the destination's own identified by nothing",
        "ALTER TABLE _nurt_epochs REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION p FOR TABLE _nurt_epochs",
        Some("ALTER TABLE \"public\".\"_nurt_epochs\" REPLICA IDENTITY FULL"),
    ),
    // Postgres takes no key it checks only as a transaction ends for an identity, and an open
    // gives none to a table with a key.
    (
        "a table of the destination's own whose key is deferred",
        "ALTER TABLE _nurt_segments ADD COLUMN probe bigint GENERATED ALWAYS AS IDENTITY \
         PRIMARY KEY DEFERRABLE; \
         ALTER TABLE _nurt_segments REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION p FOR TABLE _nurt_segments",
        Some(IDENTIFY_SEGMENTS),
    ),
];

#[tokio::test]
async fn check_and_open_refuse_a_published_table_a_user_took_the_identity_of() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for (name, publication, remedy) in PUBLICATIONS {
        let database = postgres.database().await;
        let destination = connected(&database).await;
        opened(&*destination, "published").await;
        database.execute(publication).await;
        let checked = destination.check().await;
        let reopened = open(&*destination, "published").await;
        assert_eq!(checked.is_err(), remedy.is_some(), "{name}: {checked:?}");
        assert_eq!(
            reopened.is_err(),
            remedy.is_some(),
            "{name}: check and open disagree"
        );
        if let (Err(checked), Err(reopened), Some(remedy)) = (checked, reopened, remedy) {
            assert_eq!(checked.kind(), ConnectorErrorKind::Config, "{name}");
            assert_eq!(checked.code(), Some("publication_needs_identity"), "{name}");
            assert_eq!(checked.code(), reopened.code(), "{name}");
            let message = checked.to_string();
            assert!(message.contains("\"p\""), "{name}: {message}");
            // The statement that gives the table its identity is the refusal's hint.
            let hint = checked.hint().unwrap_or_default();
            assert!(hint.contains(remedy), "{name}: {message}; its hint: {hint}");
            assert_eq!(checked.hint(), reopened.hint(), "{name}");
        }
    }
}

/// The statements of the user's guide that make the destination's role, from its first SQL
/// block, each without its `;`.
fn guide_grants() -> Vec<String> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/connectors/postgres/destination.md");
    let guide = std::fs::read_to_string(&path).expect("the guide's page of the destination");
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
async fn the_guides_grants_are_what_check_needs() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    // The testkit's database grants `PUBLIC` nothing, so the role holds what the guide grants.
    let database = postgres.database().await;
    let role = format!("{}_guide", database.user);
    let grants: Vec<String> = guide_grants()
        .iter()
        .map(|statement| {
            statement
                .replace("nurt_loader", &role)
                .replace("analytics", &database.name)
        })
        .collect();
    let (last, first) = grants.split_last().expect("the guide grants something");
    for statement in first {
        database.execute(statement).await;
    }
    let mut configured = config(&database);
    configured["user"] = json!(role);
    configured["password"] = json!("a password of its own");
    configured["schema"] = json!("loads");
    let error = connect(configured.clone())
        .await
        .expect("a destination")
        .check()
        .await
        .expect_err("a role without the guide's last grant fails");
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Auth, Some("permission_denied")),
        "{error}"
    );
    database.execute(last).await;
    let destination = connect(configured).await.expect("a destination");
    destination
        .check()
        .await
        .expect("a role with the guide's grants passes");
    opened(&*destination, "guided").await;
}

/// A column of every type the destination stores, and the type Postgres declares it with.
fn every_type() -> Vec<(&'static str, LogicalType, &'static str)> {
    let micro = TimeUnit::Microsecond;
    let decimal = DecimalType::new(10, 2).expect("a decimal");
    vec![
        ("a_bool", LogicalType::Bool, "boolean"),
        ("a_small", LogicalType::Int16, "smallint"),
        ("an_int", LogicalType::Int32, "integer"),
        ("a_big", LogicalType::Int64, "bigint"),
        ("a_real", LogicalType::Float32, "real"),
        ("a_double", LogicalType::Float64, "double precision"),
        ("a_decimal", LogicalType::Decimal(decimal), "numeric(10,2)"),
        ("a_text", LogicalType::Utf8, "text"),
        ("a_blob", LogicalType::Binary, "bytea"),
        ("a_date", LogicalType::Date, "date"),
        ("a_time", LogicalType::Time(micro), "time without time zone"),
        (
            "a_stamp",
            LogicalType::Timestamp(micro, None),
            "timestamp without time zone",
        ),
        (
            "a_zoned",
            LogicalType::Timestamp(micro, Some("UTC".into())),
            "timestamp with time zone",
        ),
        ("a_uuid", LogicalType::Uuid, "uuid"),
        ("a_json", LogicalType::Json, "jsonb"),
    ]
}

#[tokio::test]
async fn a_table_is_created_with_its_staging() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut session = opened(&*destination, "wide").await;
    let every = every_type();
    let declared: Vec<(&str, LogicalType)> = every
        .iter()
        .map(|(name, logical, _)| (*name, logical.clone()))
        .collect();
    session
        .session
        .apply_schema(&create("every", &declared))
        .await
        .expect("the table is created");
    let expected: Vec<(String, String)> = every
        .iter()
        .map(|(name, _, native)| ((*name).to_owned(), (*native).to_owned()))
        .collect();
    assert_eq!(columns(&database, "every").await, expected);
    let staging = columns(&database, "_nurt_staging__every").await;
    let kept: Vec<&str> = staging[..4].iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        kept,
        [
            "_nurt_pipeline",
            "_nurt_epoch",
            "_nurt_segment",
            "_nurt_generation"
        ]
    );
    assert_eq!(staging[4..], expected[..]);
}

#[tokio::test]
async fn a_schema_change_is_applied_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut session = opened(&*destination, "changing").await;
    session
        .session
        .apply_schema(&create("grown", &[("id", LogicalType::Int32)]))
        .await
        .expect("the table is created");
    let add = TableChange::AddColumn {
        table: table("grown"),
        field: Field::new("note", LogicalType::Utf8, true),
    };
    for _ in 0..2 {
        session
            .session
            .apply_schema(&add)
            .await
            .expect("the column is added, or already is");
    }
    assert_eq!(
        columns(&database, "grown").await,
        [
            ("id".to_owned(), "integer".to_owned()),
            ("note".to_owned(), "text".to_owned())
        ]
    );
    database
        .execute("INSERT INTO grown (id) VALUES (1), (2147483647)")
        .await;
    let widen = TableChange::Widen {
        table: table("grown"),
        column: "id".into(),
        from: LogicalType::Int32,
        to: LogicalType::Int64,
    };
    for _ in 0..2 {
        session
            .session
            .apply_schema(&widen)
            .await
            .expect("the column is widened, or already is");
    }
    assert_eq!(columns(&database, "grown").await[0].1, "bigint");
    assert_eq!(
        columns(&database, "_nurt_staging__grown").await[4].1,
        "bigint"
    );
    let rows: Vec<i64> = database
        .admin()
        .await
        .query("SELECT id FROM grown ORDER BY id", &[])
        .await
        .expect("the rows are read")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(rows, [1, 2_147_483_647]);
}

#[tokio::test]
async fn another_pipelines_table_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut owner = opened(&*destination, "owner").await;
    let mut other = opened(&*destination, "intruder").await;
    owner
        .session
        .apply_schema(&create("shared", &[("id", LogicalType::Int64)]))
        .await
        .expect("the table is created");
    let before = columns(&database, "shared").await;
    let widened = create(
        "shared",
        &[("id", LogicalType::Int64), ("extra", LogicalType::Utf8)],
    );
    let add = TableChange::AddColumn {
        table: table("shared"),
        field: Field::new("extra", LogicalType::Utf8, true),
    };
    for change in [widened, add] {
        let error = refused(other.session.apply_schema(&change).await);
        assert_eq!(error.kind(), ConnectorErrorKind::Config);
        assert_eq!(error.code(), Some("table_owned"));
    }
    assert_eq!(columns(&database, "shared").await, before);
    assert_eq!(
        columns(&database, "_nurt_staging__shared").await.len(),
        before.len() + 4
    );
}

#[tokio::test]
async fn a_table_nobody_created_is_not_adopted() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.execute("CREATE TABLE by_hand (id integer)").await;
    let destination = connected(&database).await;
    let mut session = opened(&*destination, "adopting").await;
    let error = refused(
        session
            .session
            .apply_schema(&create("by_hand", &[("id", LogicalType::Int32)]))
            .await,
    );
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("table_unowned"));
    assert_eq!(
        columns(&database, "by_hand").await,
        [("id".to_owned(), "integer".to_owned())]
    );
}

#[tokio::test]
async fn odd_table_names_are_created_or_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut session = opened(&*destination, "odd").await;
    let long = format!("{}e", "é".repeat(31));
    assert_eq!(long.len(), 63);
    for name in ["a\"b", long.as_str()] {
        session
            .session
            .apply_schema(&create(name, &[("id", LogicalType::Int64)]))
            .await
            .unwrap_or_else(|error| panic!("{name:?} is created: {error}"));
        assert_eq!(
            columns(&database, name).await,
            [("id".to_owned(), "bigint".to_owned())],
            "{name:?}"
        );
    }
    // The staging table's name is longer than Postgres keeps, so the planner fits it.
    let fitted: i64 = database
        .admin()
        .await
        .query_one(
            "SELECT count(*) FROM pg_class WHERE relname LIKE '\\_nurt\\_fit\\_%' AND relkind = 'r'",
            &[],
        )
        .await
        .expect("the catalog answers")
        .get(0);
    assert!(fitted >= 1, "a fitted staging table exists");
    session
        .session
        .apply_schema(&TableChange::AddColumn {
            table: table(&long),
            field: Field::new("more", LogicalType::Utf8, true),
        })
        .await
        .expect("a column is added to the table with the long name");
    assert_eq!(columns(&database, &long).await.len(), 2);
    for name in ["pg_x", "_nurt_x"] {
        let error = refused(
            session
                .session
                .apply_schema(&create(name, &[("id", LogicalType::Int64)]))
                .await,
        );
        assert_eq!(error.kind(), ConnectorErrorKind::Config, "{name}");
        assert_eq!(error.code(), Some("table_name_reserved"), "{name}");
    }
}

/// A table whose derived tables or indexes would take the names of another owned table's is
/// refused as `table_name_clash`, and nothing of it is created: the two would publish each other's
/// rows.
///
/// The names a pipeline may give tables never meet so, so the other's owner record is written by
/// hand, under a name only an operator could give it.
#[tokio::test]
async fn a_table_whose_derived_names_another_tables_take_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut session = opened(&*destination, "clashing").await;
    // The key index of the staging of `t` would take the name of this table's key index.
    database
        .execute("INSERT INTO _nurt_owners (name, pipeline) VALUES ('_nurt_staging__t', 'other')")
        .await;
    let error = refused(
        session
            .session
            .apply_schema(&create("t", &[("id", LogicalType::Int64)]))
            .await,
    );
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("table_name_clash"));
    assert!(columns(&database, "t").await.is_empty());
    assert!(columns(&database, "_nurt_staging__t").await.is_empty());
}

/// Plants a row staged by `pipeline` at `epoch` in the staging table of `table`.
async fn plant(database: &Database, table: &str, pipeline: &str, epoch: u64) {
    database
        .execute(&format!(
            "INSERT INTO \"_nurt_staging__{table}\" \
             (_nurt_pipeline, _nurt_epoch, _nurt_segment, _nurt_generation, id) \
             VALUES ('{pipeline}', {epoch}, 1, NULL, {epoch})"
        ))
        .await;
}

/// Who staged each row of the staging table of `table`, and at which epoch.
async fn staged(database: &Database, table: &str) -> Vec<(String, i64)> {
    database
        .admin()
        .await
        .query(
            &format!(
                "SELECT _nurt_pipeline, _nurt_epoch FROM \"_nurt_staging__{table}\" ORDER BY 1, 2"
            ),
            &[],
        )
        .await
        .expect("the staging is read")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

#[tokio::test]
async fn discard_removes_only_older_sessions_staging() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut first = opened(&*destination, "discarding").await;
    let mut bystander = opened(&*destination, "bystander").await;
    first
        .session
        .apply_schema(&create("staged", &[("id", LogicalType::Int64)]))
        .await
        .expect("the table is created");
    bystander
        .session
        .apply_schema(&create("kept", &[("id", LogicalType::Int64)]))
        .await
        .expect("the table is created");
    let older = first.epoch.0;
    plant(&database, "staged", "discarding", older).await;
    plant(&database, "staged", "discarding", older + 2).await;
    plant(&database, "staged", "bystander", older).await;
    plant(&database, "kept", "bystander", older).await;
    let second = opened(&*destination, "discarding").await;
    assert_eq!(second.epoch.0, older + 1);
    let (older, newer) = (
        older.try_into().expect("an epoch"),
        (older + 2).try_into().expect("an epoch"),
    );
    // The session of epoch 2 discards epoch 1's rows and keeps epoch 3's, and touches no other
    // pipeline's.
    assert_eq!(
        staged(&database, "staged").await,
        [
            ("bystander".to_owned(), older),
            ("discarding".to_owned(), newer)
        ]
    );
    assert_eq!(
        staged(&database, "kept").await,
        [("bystander".to_owned(), older)]
    );
}

#[tokio::test]
async fn a_fenced_session_claims_nothing() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut older = opened(&*destination, "fencing").await;
    let newer = opened(&*destination, "fencing").await;
    let error = refused(
        older
            .session
            .apply_schema(&create("claimed", &[("id", LogicalType::Int64)]))
            .await,
    );
    assert_eq!(error.kind(), ConnectorErrorKind::Fenced);
    assert!(columns(&database, "claimed").await.is_empty());
    assert!(
        columns(&database, "_nurt_staging__claimed")
            .await
            .is_empty()
    );
    // Nothing was claimed, so the newer session's own claim stands.
    let mut newer = newer;
    newer
        .session
        .apply_schema(&create("claimed", &[("id", LogicalType::Int64)]))
        .await
        .expect("the newer session creates the table");
}

#[tokio::test]
async fn a_lost_connection_is_transient() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut session = opened(&*destination, "lost").await;
    postgres.terminate(&database).await;
    for _ in 0..2 {
        let error = refused(
            session
                .session
                .apply_schema(&create("never", &[("id", LogicalType::Int64)]))
                .await,
        );
        assert_eq!(error.kind(), ConnectorErrorKind::Transient);
        assert_eq!(error.code(), Some("connection_lost"));
    }
    // The next attempt opens a session of its own.
    opened(&*destination, "lost").await;
}

#[tokio::test]
async fn a_reserved_schema_is_refused_before_any_connection() {
    // The server is not there: `connect` validates and dials nothing.
    let unreachable = json!({
        "host": "localhost", "port": 1, "database": "d", "user": "u", "password": "p",
        "tls": { "mode": "disable" }, "allow_plaintext": true,
    });
    connect(unreachable.clone())
        .await
        .expect("a configuration is no connection");
    for schema in ["pg_catalog", "pg_", "information_schema"] {
        let mut config = unreachable.clone();
        config["schema"] = json!(schema);
        let error = rejected(connect(config).await);
        assert_eq!(error.kind(), ConnectorErrorKind::Config, "{schema}");
        assert_eq!(error.code(), Some("schema_reserved"), "{schema}");
    }
    for schema in [
        "pg",
        "information_schemas",
        "public",
        "PG_x",
        "Information_Schema",
    ] {
        let mut config = unreachable.clone();
        config["schema"] = json!(schema);
        connect(config)
            .await
            .unwrap_or_else(|error| panic!("{schema} is a schema a pipeline may use: {error}"));
    }
}

#[tokio::test]
async fn an_unknown_field_is_refused() {
    let mut config = json!({
        "host": "localhost", "port": 1, "user": "u", "password": "p",
        "tls": { "mode": "disable" }, "allow_plaintext": true,
    });
    connect(config.clone())
        .await
        .expect("the same configuration without the field is accepted");
    config["colour"] = json!("red");
    let error = rejected(connect(config).await);
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    let message = error.to_string();
    // The engine's message names no field and quotes no value of the configuration.
    assert!(message.contains("no such field"), "{message}");
    assert!(!message.contains("red"), "{message}");
}

#[tokio::test]
async fn tables_are_created_in_the_configured_schema() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute(&format!(
            "CREATE SCHEMA mine; GRANT USAGE, CREATE ON SCHEMA mine TO \"{}\"",
            database.user
        ))
        .await;
    let mut configured = config(&database);
    configured["schema"] = json!("mine");
    let destination = connect(configured).await.expect("a destination");
    destination.check().await.expect("the schema is usable");
    let mut session = opened(&*destination, "elsewhere").await;
    session
        .session
        .apply_schema(&create("here", &[("id", LogicalType::Int64)]))
        .await
        .expect("the table is created");
    let found: i64 = database
        .admin()
        .await
        .query_one(
            "SELECT count(*) FROM pg_class WHERE relname = 'here' \
             AND relnamespace = 'mine'::regnamespace",
            &[],
        )
        .await
        .expect("the catalog answers")
        .get(0);
    assert_eq!(found, 1);
    assert!(columns(&database, "here").await.is_empty(), "not in public");
}

#[tokio::test]
async fn a_json_column_is_declared_as_configured() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut configured = config(&database);
    configured["json"] = json!("json");
    let destination = connect(configured).await.expect("a destination");
    let mut session = opened(&*destination, "texts").await;
    session
        .session
        .apply_schema(&create("documents", &[("body", LogicalType::Json)]))
        .await
        .expect("the table is created");
    assert_eq!(
        columns(&database, "documents").await,
        [("body".to_owned(), "json".to_owned())]
    );
}

#[tokio::test]
async fn close_ends_the_sessions_connection() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let counted = || async {
        database
            .admin()
            .await
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = $1 \
                 AND application_name = 'nurt-postgres-destination'",
                &[&database.name],
            )
            .await
            .expect("the backends are counted")
            .get::<_, i64>(0)
    };
    let session = opened(&*destination, "closing").await;
    assert_eq!(counted().await, 1, "an open session holds one connection");
    session.session.close().await.expect("the session closes");
    for _ in 0..200 {
        if counted().await == 0 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("the connection outlives the session");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_opens_all_succeed() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination: Arc<dyn Destination> = Arc::from(connected(&database).await);
    let opens: Vec<_> = (0..8)
        .map(|index| {
            let destination = Arc::clone(&destination);
            tokio::spawn(async move { open(&*destination, &format!("racing-{index}")).await })
        })
        .collect();
    for open in opens {
        let opened = open
            .await
            .expect("the task ends")
            .unwrap_or_else(|error| panic!("an open of a fresh schema fails: {error:?}"));
        opened.session.close().await.expect("the session closes");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_creates_of_one_table_leave_one_owner() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let (first, second) = (
        opened(&*destination, "left").await,
        opened(&*destination, "right").await,
    );
    let change = create("contested", &[("id", LogicalType::Int64)]);
    let race = |mut opened: OpenedSession| {
        let change = change.clone();
        tokio::spawn(async move { opened.session.apply_schema(&change).await })
    };
    let (left, right) = (race(first), race(second));
    let results = [
        left.await.expect("the task ends"),
        right.await.expect("the task ends"),
    ];
    let failures: Vec<&ConnectorError> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    assert_eq!(
        failures.len(),
        1,
        "exactly one create succeeds: {results:?}"
    );
    assert_eq!(failures[0].kind(), ConnectorErrorKind::Config);
    assert_eq!(failures[0].code(), Some("table_owned"));
    assert_eq!(
        columns(&database, "contested").await,
        [("id".to_owned(), "bigint".to_owned())]
    );
    let owners: i64 = database
        .admin()
        .await
        .query_one(
            "SELECT count(*) FROM _nurt_owners WHERE name = 'contested'",
            &[],
        )
        .await
        .expect("the owners are counted")
        .get(0);
    assert_eq!(owners, 1);
}
