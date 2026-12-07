//! The dialect's statements, run against a server: the testkit's, which these skip where none can
//! run.

use std::sync::Arc;

use connectors_testkit::{Database, Postgres as Server};
use nurt_connector::sqlgen::{SqlDialect as _, SqlPlanner, SqlValue, Statement};
use nurt_connector::{DecimalType, LogicalType, TimeUnit};
use tokio_postgres::Client;
use tokio_postgres::types::ToSql;

use super::super::Postgres;
use crate::JsonColumn;
use crate::connect::tests::server as connect_server;

/// A database of its own, as the role a destination logs in as, and a superuser's client of it for
/// the setup a destination's role cannot make, with the database, which goes as it does.
async fn fixture() -> Option<(Client, Client, Database)> {
    let server = Server::shared().await?;
    let database: Database = server.database().await;
    Some((
        connect_server::connected(&database).await,
        database.admin().await,
        database,
    ))
}

/// The rows `statement` answers, each column as text.
async fn answers(client: &Client, statement: &Statement) -> Vec<Vec<String>> {
    let params: Vec<String> = statement
        .params
        .iter()
        .map(|value| match value {
            SqlValue::Text(text) => text.clone(),
            other => panic!("the catalog binds text alone, not {other:?}"),
        })
        .collect();
    let bound: Vec<&(dyn ToSql + Sync)> = params.iter().map(|param| param as _).collect();
    let rows = client
        .query(&statement.sql, &bound)
        .await
        .expect("the statement runs");
    rows.iter()
        .map(|row| (0..row.len()).map(|at| row.get::<_, String>(at)).collect())
        .collect()
}

async fn run_all(client: &Client, statements: &[Statement]) {
    for statement in statements {
        assert!(statement.params.is_empty(), "{statement:?}");
        client
            .batch_execute(&statement.sql)
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", statement.sql));
    }
}

fn decimal(precision: u8, scale: u8) -> LogicalType {
    LogicalType::Decimal(DecimalType::new(precision, scale).expect("a valid decimal"))
}

#[tokio::test]
async fn the_catalog_is_created() {
    let Some((client, admin, _database)) = fixture().await else {
        return;
    };
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    run_all(&client, &planner.bootstrap(&[])).await;
    // Again, told its tables stand and not their index, as an open that found the index missing:
    // the index's statement takes one that stands.
    run_all(&client, &planner.bootstrap(&planner.catalog())).await;
    // And as every open of a pipeline runs it, told the catalog stands: it plans nothing.
    assert!(planner.bootstrap(&planner.catalog_objects()).is_empty());
    let found = admin
        .query(
            "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = 'public' \
             ORDER BY tablename",
            &[],
        )
        .await
        .expect("the tables");
    let found: Vec<String> = found.iter().map(|row| row.get(0)).collect();
    let mut expected: Vec<String> = planner
        .catalog()
        .iter()
        .map(|&name| name.to_owned())
        .collect();
    expected.sort();
    assert_eq!(found, expected);
}

/// One column's type of every native kind, and of each time unit that is native.
fn native_types() -> Vec<LogicalType> {
    use LogicalType as T;
    use TimeUnit as U;
    vec![
        T::Bool,
        T::Int8,
        T::Int16,
        T::Int32,
        T::Int64,
        T::Float32,
        T::Float64,
        decimal(1, 0),
        decimal(10, 2),
        decimal(38, 38),
        decimal(76, 0),
        decimal(76, 76),
        T::Utf8,
        T::Binary,
        T::Date,
        T::Time(U::Second),
        T::Time(U::Millisecond),
        T::Time(U::Microsecond),
        T::Timestamp(U::Second, None),
        T::Timestamp(U::Millisecond, None),
        T::Timestamp(U::Microsecond, None),
        T::Timestamp(U::Second, Some(Arc::from("UTC"))),
        T::Timestamp(U::Microsecond, Some(Arc::from("UTC"))),
        T::Uuid,
        T::Json,
    ]
}

#[tokio::test]
async fn columns_are_listed_as_declared() {
    let Some((client, admin, _database)) = fixture().await else {
        return;
    };
    let types = native_types();
    for json in [JsonColumn::Jsonb, JsonColumn::Json] {
        let dialect = Postgres::new(json);
        let columns: Vec<String> = types
            .iter()
            .enumerate()
            .map(|(at, logical)| {
                let declared = dialect.column_type(logical).expect("a native type");
                format!("c{at} {declared}")
            })
            .collect();
        let table = format!("typed_{json:?}").to_lowercase();
        client
            .batch_execute(&format!(
                "CREATE TABLE {table} (id bigint, {})",
                columns.join(", ")
            ))
            .await
            .expect("the table is created");
        // A column the table no longer has is not listed.
        admin
            .batch_execute(&format!(
                "ALTER TABLE {table} ADD COLUMN gone integer; ALTER TABLE {table} DROP COLUMN gone"
            ))
            .await
            .expect("a dropped column");
        let listed = answers(&client, &dialect.columns(&table)).await;
        assert_eq!(listed.len(), types.len() + 1, "{listed:?}");
        assert_eq!(listed[0], ["id", "bigint"]);
        for (at, logical) in types.iter().enumerate() {
            let [name, declared] = &listed[at + 1][..] else {
                panic!("a column is a name and a type: {listed:?}");
            };
            assert_eq!(name, &format!("c{at}"));
            assert!(
                dialect.holds(declared, logical),
                "{declared} holds {logical:?}"
            );
            assert_eq!(
                dialect.declares(declared),
                Some(declared.clone()),
                "{declared}"
            );
        }
    }
}

#[tokio::test]
async fn a_table_lists_its_columns_whatever_kind_it_is() {
    let Some((client, admin, _database)) = fixture().await else {
        return;
    };
    let dialect = Postgres::default();
    admin
        .batch_execute(
            "CREATE TABLE parted (id bigint, at date) PARTITION BY RANGE (id); \
             CREATE TABLE parted_one PARTITION OF parted FOR VALUES FROM (0) TO (10); \
             CREATE TABLE plain (id bigint); \
             CREATE VIEW viewed AS SELECT id FROM plain; \
             CREATE SCHEMA other; \
             CREATE TABLE other.plain (other_id bigint); \
             CREATE TABLE other.only_there (id bigint)",
        )
        .await
        .expect("the setup");
    let columns = |table: &'static str| {
        let (client, dialect) = (&client, &dialect);
        async move { answers(client, &dialect.columns(table)).await }
    };
    assert_eq!(columns("parted").await, [["id", "bigint"], ["at", "date"]]);
    assert_eq!(
        columns("parted_one").await,
        [["id", "bigint"], ["at", "date"]]
    );
    // The table of the current schema, not another's of its name.
    assert_eq!(columns("plain").await, [["id", "bigint"]]);
    // A view is not a table, and a table in another schema is not here; nor is one that is missing.
    assert!(columns("viewed").await.is_empty());
    assert!(columns("only_there").await.is_empty());
    assert!(columns("missing").await.is_empty());
    assert!(columns("pg_class").await.is_empty());
}

#[tokio::test]
async fn a_name_resolves_to_whatever_holds_it() {
    let Some((client, admin, _database)) = fixture().await else {
        return;
    };
    let dialect = Postgres::default();
    admin
        .batch_execute(
            "CREATE TABLE tabled (id bigint PRIMARY KEY); \
             CREATE VIEW viewed AS SELECT id FROM tabled; \
             CREATE INDEX indexed ON tabled (id); \
             CREATE SEQUENCE sequenced; \
             CREATE TYPE composed AS (a integer); \
             CREATE TYPE enumerated AS ENUM ('a'); \
             CREATE DOMAIN domained AS bigint; \
             CREATE MATERIALIZED VIEW materialized AS SELECT id FROM tabled; \
             CREATE TABLE parted (id bigint) PARTITION BY RANGE (id); \
             CREATE TABLE parted_one PARTITION OF parted FOR VALUES FROM (0) TO (10); \
             CREATE SCHEMA other; \
             CREATE TABLE other.elsewhere (id bigint)",
        )
        .await
        .expect("the setup");
    for name in [
        "tabled",
        "viewed",
        "indexed",
        "sequenced",
        "composed",
        "enumerated",
        "tabled_pkey",
    ] {
        // Once, though a table and a composite type are two catalog rows.
        let found = answers(&client, &dialect.resolves(name)).await;
        assert_eq!(found, [[name]], "{name}");
    }
    for name in [
        "elsewhere",
        "missing",
        "Tabled",
        "tabled ",
        "int4",
        "pg_class",
    ] {
        let found = answers(&client, &dialect.resolves(name)).await;
        assert!(found.is_empty(), "{name}: {found:?}");
    }
}

#[tokio::test]
async fn odd_names_are_quoted_whole() {
    let Some((client, _, _database)) = fixture().await else {
        return;
    };
    let dialect = Postgres::default();
    // 63 bytes: the longest identifier.
    let long = format!("{}x", "é".repeat(31));
    assert_eq!(long.len(), 63);
    let names = ["a\"b", "Sel ect", "ORDER", "ünï", long.as_str()];
    let columns: Vec<String> = names
        .iter()
        .map(|name| format!("{} bigint", dialect.quote(name)))
        .collect();
    for name in names {
        client
            .batch_execute(&format!(
                "CREATE TABLE {} ({})",
                dialect.quote(name),
                columns.join(", ")
            ))
            .await
            .expect("the table is created");
        let listed = answers(&client, &dialect.columns(name)).await;
        let listed: Vec<&str> = listed.iter().map(|column| column[0].as_str()).collect();
        assert_eq!(listed, names, "the columns of {name}");
        let found = answers(&client, &dialect.resolves(name)).await;
        assert_eq!(found, [[name]], "{name}");
    }
}

/// The values the narrow type of a widening holds at its extremes, as SQL literals.
fn extremes(narrow: &str) -> Vec<String> {
    let numeric = narrow
        .strip_prefix("numeric(")
        .and_then(|rest| rest.strip_suffix(')'))
        .and_then(|rest| rest.split_once(','));
    if let Some((precision, scale)) = numeric {
        let (precision, scale): (usize, usize) = (
            precision.parse().expect("a precision"),
            scale.parse().expect("a scale"),
        );
        let whole = "9".repeat(precision - scale);
        let fraction = "9".repeat(scale);
        let largest = match (whole.is_empty(), fraction.is_empty()) {
            (true, _) => format!("0.{fraction}"),
            (_, true) => whole,
            _ => format!("{whole}.{fraction}"),
        };
        let smallest = if scale == 0 {
            "1".to_owned()
        } else {
            format!("0.{}1", "0".repeat(scale - 1))
        };
        return vec![
            largest.clone(),
            format!("-{largest}"),
            smallest.clone(),
            format!("-{smallest}"),
            "0".to_owned(),
        ];
    }
    match narrow {
        "smallint" => vec!["-32768", "-1", "0", "1", "32767"],
        "integer" => vec!["-2147483648", "-1", "0", "1", "2147483647"],
        "real" => vec![
            "'NaN'",
            "'Infinity'",
            "'-Infinity'",
            "'-0'",
            "'0'",
            "'3.4028235e38'",
            "'-3.4028235e38'",
            "'1.17549435e-38'",
            "'1e-45'",
            "'0.1'",
        ],
        other => panic!("no extremes for {other}"),
    }
    .into_iter()
    .map(str::to_owned)
    .collect()
}

/// A SQL condition that the column `now` holds what the column `was` did, bit for bit where the
/// value is a float.
fn unchanged(narrow: &str) -> &'static str {
    if narrow == "real" {
        "float8send(now.c) = float8send(was.c::double precision)"
    } else {
        "now.c = was.c"
    }
}

/// The widenings the dialect plans, as the narrow type and the wide one.
const PAIRS: [(&str, &str); 10] = [
    ("smallint", "integer"),
    ("smallint", "bigint"),
    ("integer", "bigint"),
    ("real", "double precision"),
    ("numeric(10,2)", "numeric(12,4)"),
    ("numeric(10,0)", "numeric(76,0)"),
    ("numeric(10,2)", "numeric(76,66)"),
    ("numeric(1,1)", "numeric(76,76)"),
    ("numeric(38,10)", "numeric(76,40)"),
    ("numeric(1,0)", "numeric(2,1)"),
];

#[tokio::test]
async fn a_widen_keeps_every_value() {
    let Some((client, admin, _database)) = fixture().await else {
        return;
    };
    let dialect = Postgres::default();
    for (at, (narrow, wide)) in PAIRS.into_iter().enumerate() {
        let table = format!("widened{at}");
        let values = extremes(narrow);
        client
            .batch_execute(&format!(
                "CREATE TABLE {table} (id bigint PRIMARY KEY, c {narrow})"
            ))
            .await
            .expect("the table is created");
        for (id, value) in values.iter().enumerate() {
            client
                .batch_execute(&format!("INSERT INTO {table} VALUES ({id}, {value})"))
                .await
                .unwrap_or_else(|error| panic!("{narrow} holds {value}: {error}"));
        }
        admin
            .batch_execute(&format!(
                "CREATE TABLE {table}_was AS SELECT * FROM {table}"
            ))
            .await
            .expect("the copy");
        let sql = dialect
            .widen(&dialect.quote(&table), &dialect.quote("c"), wide)
            .unwrap_or_else(|| panic!("{narrow} to {wide} is planned"));
        client
            .batch_execute(&sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let listed = answers(&client, &dialect.columns(&table)).await;
        assert_eq!(listed[1], ["c", wide], "{narrow} to {wide}");
        let kept: i64 = admin
            .query_one(
                &format!(
                    "SELECT count(*) FROM {table} now JOIN {table}_was was USING (id) \
                     WHERE {}",
                    unchanged(narrow)
                ),
                &[],
            )
            .await
            .expect("the comparison")
            .get(0);
        assert_eq!(
            usize::try_from(kept),
            Ok(values.len()),
            "{narrow} to {wide}"
        );
    }
}

#[tokio::test]
async fn the_array_type_made_beside_a_table_does_not_take_its_name() {
    let Some((client, _, _database)) = fixture().await else {
        return;
    };
    let dialect = Postgres::default();
    client
        .batch_execute("CREATE TABLE x (id bigint)")
        .await
        .expect("a table");
    // Creating x made the array type _x, which creating a table _x moves aside.
    let found = answers(&client, &dialect.resolves("_x")).await;
    assert!(found.is_empty(), "{found:?}");
    client
        .batch_execute("CREATE TABLE \"_x\" (id bigint)")
        .await
        .expect("a table of the array type's name");
    assert_eq!(answers(&client, &dialect.resolves("_x")).await, [["_x"]]);
    assert_eq!(answers(&client, &dialect.resolves("x")).await, [["x"]]);
}

#[tokio::test]
async fn the_tables_without_an_identity_are_those_of_the_schema_with_no_key_or_one_given() {
    let Some((client, admin, _database)) = fixture().await else {
        return;
    };
    admin
        .batch_execute(
            "CREATE TABLE keyless (id bigint NOT NULL); \
             CREATE TABLE \"Odd name\" (id bigint); \
             CREATE TABLE keyed (id bigint PRIMARY KEY); \
             CREATE TABLE whole (id bigint); \
             ALTER TABLE whole REPLICA IDENTITY FULL; \
             CREATE TABLE nothing (id bigint); \
             ALTER TABLE nothing REPLICA IDENTITY NOTHING; \
             CREATE TABLE indexed (id bigint NOT NULL); \
             CREATE UNIQUE INDEX indexed_id ON indexed (id); \
             ALTER TABLE indexed REPLICA IDENTITY USING INDEX indexed_id; \
             CREATE VIEW viewed AS SELECT id FROM keyless; \
             CREATE MATERIALIZED VIEW materialized AS SELECT id FROM keyless; \
             CREATE TABLE parted (id bigint) PARTITION BY RANGE (id); \
             CREATE SEQUENCE sequenced; \
             CREATE SCHEMA other; \
             CREATE TABLE other.elsewhere (id bigint)",
        )
        .await
        .expect("the setup");
    let unidentified = Postgres::default()
        .unidentified()
        .expect("a query of the tables without an identity");
    // Each a name, as text.
    let mut found = answers(&client, &unidentified).await;
    found.sort();
    assert_eq!(found, [["Odd name"], ["keyless"]]);
    // A table given an identity is none of them.
    admin
        .batch_execute(
            "ALTER TABLE keyless REPLICA IDENTITY FULL; \
             ALTER TABLE \"Odd name\" ADD PRIMARY KEY (id)",
        )
        .await
        .expect("both are given an identity");
    let found = answers(&client, &unidentified).await;
    assert!(found.is_empty(), "{found:?}");
}
