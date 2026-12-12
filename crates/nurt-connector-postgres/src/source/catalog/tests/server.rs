//! Discovery against a server, the testkit's, which these skip where none can run: each test
//! makes a database of its own, whose role holds `CONNECT`, and `USAGE` and `CREATE` on `public`.

mod left_out;
mod probes;

use std::fmt::Write as _;
use std::fs;

use connectors_testkit::{Database, Postgres};
use nurt_connector::limits::MAX_CATALOG_STREAMS;
use nurt_connector::{ConnectorError, ConnectorErrorKind, IdError, LogicalType, StreamName};
use serde_json::{Value, json};

use super::super::cursor_column::ordered;
use super::super::ordering::{Ordering, orderings};
use super::super::{STREAM_CHANGED, Table, TableKind, begin, discover};
use crate::PostgresSourceConfig;
use crate::connect::tests::server::connected;
use crate::connect::{self, Dialer};
use crate::source::purpose;
use crate::types::{CatalogColumn, Order, Tree, Typed, reading};

/// A fresh database of the shared server, and the server; none where no server can run.
async fn database() -> Option<(&'static Postgres, Database)> {
    let server = Postgres::shared().await?;
    Some((server, server.database().await))
}

/// The source's configuration that reaches `database` over TLS as its role, with `settings`,
/// an object of the source's own fields, merged in.
pub(crate) fn config(database: &Database, settings: Value) -> PostgresSourceConfig {
    let mut value = json!({
        "host": "localhost",
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "ca": fs::read_to_string(&database.ca).expect("the CA file") },
    });
    let (Value::Object(value), Value::Object(settings)) = (&mut value, settings) else {
        panic!("settings are an object");
    };
    value.extend(settings);
    serde_json::from_value(Value::Object(value.clone())).expect("a configuration")
}

/// What discovery finds in `database` under `settings`, in one snapshot of a session of the
/// source's.
async fn discovered(database: &Database, settings: Value) -> Result<Vec<Table>, ConnectorError> {
    let config = config(database, settings);
    let mut client = Dialer::new(&config.connection)?.dial(&purpose()).await?;
    let tx = begin(&mut client)
        .await
        .map_err(connect::source_failed("reading the catalog"))?;
    discover(&tx, &config, MAX_CATALOG_STREAMS).await
}

/// Runs `sql` as the database's role, which owns what it creates.
async fn owned(database: &Database, sql: &str) {
    connected(database)
        .await
        .batch_execute(sql)
        .await
        .unwrap_or_else(|error| panic!("{}", database.refused(sql, &error)));
}

/// Each table's schema and name, in the order found.
fn names(tables: &[Table]) -> Vec<(&str, &str)> {
    tables
        .iter()
        .map(|table| (table.schema.as_str(), table.name.as_str()))
        .collect()
}

/// The table `name` of `public` among `tables`.
fn found<'a>(tables: &'a [Table], name: &str) -> &'a Table {
    tables
        .iter()
        .find(|table| table.schema == "public" && table.name == name)
        .unwrap_or_else(|| panic!("{name} is found"))
}

/// Each column of `table`: its name, its type as the catalog prints it, what it lands as, and
/// whether it lands nullable.
fn columns(table: &Table) -> Vec<(&str, &str, LogicalType, bool)> {
    table
        .columns
        .iter()
        .map(|(column, reading)| {
            (
                column.name.as_str(),
                column.declared.as_str(),
                reading.field.logical_type().clone(),
                reading.field.is_nullable(),
            )
        })
        .collect()
}

/// The refusal of a discovery, which must be a `Config` error coded `code` that says each of
/// `said`, for the caller to ask more of.
fn refused(
    result: Result<Vec<Table>, ConnectorError>,
    code: &str,
    said: &[&str],
) -> ConnectorError {
    let error = result.expect_err("discovery is refused");
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some(code), "{error}");
    let message = error.to_string();
    for part in said {
        assert!(message.contains(part), "{part} in {message}");
    }
    error
}

#[tokio::test]
async fn every_readable_table_view_and_materialized_view_is_found_with_its_key() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(
        &database,
        "CREATE TABLE keyed (b text, a integer, c numeric(10,2) NOT NULL, PRIMARY KEY (a, b)); \
         CREATE TABLE included (id bigint, note text, PRIMARY KEY (id) INCLUDE (note)); \
         CREATE TABLE keyless (x date, y jsonb); \
         CREATE VIEW seen AS SELECT a, c FROM keyed; \
         CREATE MATERIALIZED VIEW kept AS SELECT id FROM included; \
         CREATE SEQUENCE counted; \
         CREATE INDEX ON keyless (x)",
    )
    .await;
    let tables = discovered(&database, json!({})).await.expect("discovery");
    assert_eq!(
        names(&tables),
        [
            ("public", "included"),
            ("public", "kept"),
            ("public", "keyed"),
            ("public", "keyless"),
            ("public", "seen"),
        ]
    );
    let decimal = LogicalType::Decimal(nurt_connector::DecimalType::new(10, 2).unwrap());
    let keyed = found(&tables, "keyed");
    assert_eq!(keyed.kind, TableKind::Table);
    assert_eq!(
        columns(keyed),
        [
            ("b", "text", LogicalType::Utf8, false),
            ("a", "integer", LogicalType::Int32, false),
            ("c", "numeric(10,2)", decimal.clone(), false),
        ]
    );
    assert_eq!(keyed.key, [1, 0], "the key in its own order");
    assert_eq!(keyed.cursor, None);
    let included = found(&tables, "included");
    assert_eq!(included.key, [0], "an included column is no key's");
    let keyless = found(&tables, "keyless");
    assert_eq!(
        columns(keyless),
        [
            ("x", "date", LogicalType::Date, true),
            ("y", "jsonb", LogicalType::Json, true),
        ]
    );
    assert!(keyless.key.is_empty());
    views(&tables, &decimal);
    oids(&database, &tables).await;
}

/// The view `seen` and the materialized view `kept` among `tables`, which hold no key and whose
/// columns may hold nulls.
fn views(tables: &[Table], decimal: &LogicalType) {
    let seen = found(tables, "seen");
    assert_eq!(seen.kind, TableKind::View);
    assert_eq!(
        columns(seen),
        [
            ("a", "integer", LogicalType::Int32, true),
            ("c", "numeric(10,2)", decimal.clone(), true),
        ]
    );
    assert!(seen.key.is_empty());
    let kept = found(tables, "kept");
    assert_eq!(kept.kind, TableKind::Materialized);
    assert_eq!(columns(kept), [("id", "bigint", LogicalType::Int64, true)]);
}

/// Each of `tables` holds the oid the catalog of `database` gives its schema and name.
async fn oids(database: &Database, tables: &[Table]) {
    let admin = database.admin().await;
    for table in tables {
        let oid: u32 = admin
            .query_one(
                "SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relname = $2",
                &[&table.schema, &table.name],
            )
            .await
            .expect("the table's oid")
            .get(0);
        assert_eq!(table.oid, oid, "{}", table.name);
    }
}

/// A key is declared only where every row a read reads honours it.
///
/// A unique index is no primary key, and a primary key not yet valid on a partitioned table may
/// stand over rows that repeat it. A table is read alone, without the tables that inherit from
/// it, so its own key holds, and each child is a stream of its own; a partitioned table is read
/// whole.
#[tokio::test]
async fn a_key_is_declared_only_where_every_row_honours_it() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(
        &database,
        "CREATE TABLE unique_only (a integer UNIQUE NOT NULL, b integer); \
         CREATE TABLE repeated (id integer NOT NULL) PARTITION BY RANGE (id); \
         CREATE TABLE repeated_low PARTITION OF repeated FOR VALUES FROM (0) TO (10); \
         INSERT INTO repeated VALUES (1), (1); \
         ALTER TABLE ONLY repeated ADD PRIMARY KEY (id); \
         CREATE TABLE parent (id integer PRIMARY KEY, v text); \
         CREATE TABLE child (extra integer) INHERITS (parent); \
         INSERT INTO parent VALUES (1, 'p'); INSERT INTO child VALUES (1, 'c', 0)",
    )
    .await;
    let tables = discovered(&database, json!({})).await.expect("discovery");
    assert_eq!(
        names(&tables),
        [
            ("public", "child"),
            ("public", "parent"),
            ("public", "repeated"),
            ("public", "unique_only"),
        ]
    );
    assert!(found(&tables, "unique_only").key.is_empty());
    let repeated = found(&tables, "repeated");
    assert!(repeated.key.is_empty(), "an invalid primary key is none");
    assert!(!repeated.only(), "a partitioned table is read whole");
    let parent = found(&tables, "parent");
    assert_eq!(parent.key, [0]);
    assert!(parent.only(), "a table is read without its children");
    let child = found(&tables, "child");
    assert!(child.key.is_empty());
    assert!(child.only());
    assert_eq!(child.columns.len(), 3);
}

#[tokio::test]
async fn system_schemas_and_partitions_are_left_out_and_a_partitioned_table_is_one_stream() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(
        &database,
        "CREATE TABLE measured (at date NOT NULL, v integer, PRIMARY KEY (at)) \
             PARTITION BY RANGE (at); \
         CREATE TABLE measured_2026 PARTITION OF measured \
             FOR VALUES FROM ('2026-01-01') TO ('2027-01-01'); \
         CREATE TABLE measured_2027 PARTITION OF measured \
             FOR VALUES FROM ('2027-01-01') TO ('2028-01-01')",
    )
    .await;
    // A table of a session's own, in a schema of the session's, which discovery leaves out.
    database
        .execute(&format!(
            "GRANT TEMPORARY ON DATABASE \"{}\" TO \"{}\"",
            database.name, database.user
        ))
        .await;
    let session = connected(&database).await;
    session
        .batch_execute("CREATE TEMPORARY TABLE scratch (i integer)")
        .await
        .expect("a temporary table");
    let tables = discovered(&database, json!({})).await.expect("discovery");
    assert_eq!(names(&tables), [("public", "measured")]);
    let measured = &tables[0];
    assert_eq!(measured.kind, TableKind::Partitioned);
    assert_eq!(measured.key, [0]);
    drop(session);
}

#[tokio::test]
async fn a_table_the_role_cannot_select_is_left_out() {
    let Some((_, database)) = database().await else {
        return;
    };
    let role = &database.user;
    database
        .execute(&format!(
            "CREATE TABLE hidden (i integer); \
             CREATE TABLE granted (i integer); \
             GRANT SELECT ON granted TO \"{role}\"; \
             CREATE TABLE partly (a integer, b integer); \
             GRANT SELECT (a) ON partly TO \"{role}\"; \
             CREATE SCHEMA closed; \
             CREATE TABLE closed.t (i integer); \
             GRANT SELECT ON closed.t TO \"{role}\""
        ))
        .await;
    let tables = discovered(&database, json!({})).await.expect("discovery");
    assert_eq!(names(&tables), [("public", "granted")]);
}

#[tokio::test]
async fn schemas_limit_discovery_and_a_missing_schema_is_refused() {
    let Some((_, database)) = database().await else {
        return;
    };
    let role = &database.user;
    database
        .execute(&format!(
            "CREATE SCHEMA sales; \
             GRANT USAGE ON SCHEMA sales TO \"{role}\"; \
             CREATE TABLE sales.orders (id integer PRIMARY KEY); \
             GRANT SELECT ON sales.orders TO \"{role}\"; \
             CREATE SCHEMA closed; \
             CREATE TABLE public.listed (id integer)"
        ))
        .await;
    database
        .execute(&format!("GRANT SELECT ON public.listed TO \"{role}\""))
        .await;
    let everything = discovered(&database, json!({})).await.expect("discovery");
    assert_eq!(
        names(&everything),
        [("public", "listed"), ("sales", "orders")]
    );
    let sales = discovered(&database, json!({"schemas": ["sales"]}))
        .await
        .expect("discovery");
    assert_eq!(names(&sales), [("sales", "orders")]);
    let both = discovered(&database, json!({"schemas": ["sales", "public"]}))
        .await
        .expect("discovery");
    assert_eq!(names(&both), names(&everything));
    refused(
        discovered(&database, json!({"schemas": ["sales", "nowhere"]})).await,
        "schema_missing",
        &["\"nowhere\""],
    );
    refused(
        discovered(&database, json!({"schemas": ["Sales"]})).await,
        "schema_missing",
        &["\"Sales\""],
    );
    let denied = discovered(&database, json!({"schemas": ["closed"]}))
        .await
        .expect_err("a schema the role may not use");
    assert_eq!(
        (denied.kind(), denied.code()),
        (ConnectorErrorKind::Auth, Some("permission_denied")),
        "{denied}"
    );
    assert_eq!(
        denied.to_string(),
        "the role may not use the schema \"closed\""
    );
    assert_eq!(
        denied.hint(),
        Some("GRANT USAGE ON SCHEMA \"closed\" TO <role>")
    );
}

/// Names a user writes: quotes, upper case, a keyword, a dot inside a name, 63 bytes of
/// multi-byte text.
#[tokio::test]
async fn names_are_found_exactly() {
    let Some((_, database)) = database().await else {
        return;
    };
    let long = format!("{}a", "ż".repeat(31));
    assert_eq!(long.len(), 63);
    database.schema("a").await;
    database.schema("a.b").await;
    owned(
        &database,
        &format!(
            "CREATE TABLE \"Quoted \"\"Name\"\"\" (\"Quoted \"\"Name\"\"\" integer); \
             CREATE TABLE \"select\" (\"select\" integer, \"from\" text); \
             CREATE TABLE \"a.b\" (\"a.b\" integer); \
             CREATE TABLE \"{long}\" (\"{long}\" integer); \
             CREATE TABLE \"SELECT\" (i integer); \
             CREATE TABLE a.\"b.c\" (i integer); \
             CREATE TABLE \"a.b\".c (i integer)"
        ),
    )
    .await;
    let tables = discovered(&database, json!({})).await.expect("discovery");
    let mut expected = vec![
        ("a", "b.c"),
        ("a.b", "c"),
        ("public", "Quoted \"Name\""),
        ("public", "SELECT"),
        ("public", "a.b"),
        ("public", "select"),
        ("public", long.as_str()),
    ];
    expected.sort_unstable();
    assert_eq!(names(&tables), expected);
    for table in &tables {
        assert_eq!(
            table.stream,
            StreamName::with_namespace(&table.schema, &table.name).unwrap()
        );
    }
    let select = found(&tables, "select");
    let names: Vec<&str> = select
        .columns
        .iter()
        .map(|(column, reading)| {
            assert_eq!(reading.field.name(), column.name);
            column.name.as_str()
        })
        .collect();
    assert_eq!(names, ["select", "from"]);
    assert_eq!(found(&tables, &long).columns[0].0.name, long);
    assert_eq!(
        found(&tables, "Quoted \"Name\"").columns[0].0.name,
        "Quoted \"Name\""
    );
}

/// A name a stream cannot take, as one holding a character that reorders text, refuses
/// discovery as the SDK refuses one, `stream_name_invalid`: naming the table as the SDK quotes a
/// name, which escapes the character, and saying why, the name's refusal its cause, and how to
/// mend it its hint.
#[tokio::test]
async fn a_name_no_stream_can_take_is_refused() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(&database, "CREATE TABLE \"left\u{202e}right\" (i integer)").await;
    let error = discovered(&database, json!({}))
        .await
        .expect_err("a name no stream takes");
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Config, Some("stream_name_invalid")),
        "{error}"
    );
    assert_eq!(
        error.to_string(),
        concat!(
            r#"table "public"."left\u{202e}right": no stream takes its name: "#,
            r#"stream name contains "\u{202e}", which is not allowed"#,
        )
    );
    assert_eq!(
        error.hint(),
        Some("rename it, or revoke the role's SELECT on it")
    );
    let refused =
        std::error::Error::source(&error).and_then(|cause| cause.downcast_ref::<IdError>());
    assert!(
        matches!(
            refused,
            Some(IdError::InvalidChar {
                character: '\u{202e}',
                ..
            })
        ),
        "{error}: {refused:?}"
    );
    database.schema("other").await;
    let read = discovered(&database, json!({"schemas": ["other"]})).await;
    assert!(read.expect("a discovery of another schema").is_empty());
}

/// Tables in `database` that entries of `tables` find, or would: `t`, `a.b`, `T`, a partition,
/// and `t` in a schema `other`.
async fn entries(database: &Database) {
    database.schema("other").await;
    owned(
        database,
        "CREATE TABLE t (k integer PRIMARY KEY, c integer NOT NULL, v interval); \
         CREATE TABLE \"a.b\" (k integer PRIMARY KEY, v interval); \
         CREATE TABLE \"T\" (k integer); \
         CREATE TABLE measured (at date NOT NULL) PARTITION BY RANGE (at); \
         CREATE TABLE measured_2026 PARTITION OF measured \
             FOR VALUES FROM ('2026-01-01') TO ('2027-01-01'); \
         CREATE TABLE other.t (k integer)",
    )
    .await;
}

#[tokio::test]
async fn a_tables_entry_finds_its_table() {
    let Some((_, database)) = database().await else {
        return;
    };
    entries(&database).await;
    let tables = discovered(
        &database,
        json!({"tables": {"public": {
            "a.b": {"as_text": ["k"]},
            "t": {"cursor": "c", "as_text": ["v"]},
        }}}),
    )
    .await
    .expect("discovery");
    let dotted = found(&tables, "a.b");
    assert_eq!(dotted.columns[0].1.field.logical_type(), &LogicalType::Utf8);
    assert_eq!(dotted.columns[1].1.field.logical_type(), &LogicalType::Utf8);
    assert_eq!(dotted.cursor, None);
    let t = found(&tables, "t");
    let cursor = t.cursor.as_ref().expect("a cursor");
    assert_eq!(
        (cursor.column, cursor.ordering.greater.schema.as_str()),
        (1, "pg_catalog")
    );
    assert_eq!(t.columns[1].1.field.logical_type(), &LogicalType::Int32);
    assert_eq!(t.columns[2].1.field.logical_type(), &LogicalType::Utf8);
    assert_eq!(found(&tables, "T").cursor, None);
}

#[tokio::test]
async fn a_tables_entry_that_finds_nothing_is_refused() {
    let Some((_, database)) = database().await else {
        return;
    };
    entries(&database).await;
    for (settings, said) in [
        (json!({"public": {"missing": {}}}), "\"public\".\"missing\""),
        (json!({"public": {"A.B": {}}}), "\"public\".\"A.B\""),
        (
            json!({"public": {"measured_2026": {}}}),
            "\"measured_2026\"",
        ),
        (json!({"nowhere": {"t": {}}}), "\"nowhere\".\"t\""),
    ] {
        let result = discovered(&database, json!({ "tables": settings })).await;
        refused(result, "table_missing", &[said]);
    }
    let outside = json!({"schemas": ["public"], "tables": {"other": {"t": {}}}});
    refused(
        discovered(&database, outside).await,
        "table_missing",
        &["\"other\".\"t\""],
    );
    for (setting, column) in [
        (json!({"cursor": "missing"}), "\"missing\""),
        (json!({"as_text": ["v", "missing"]}), "\"missing\""),
        (json!({"cursor": "C"}), "\"C\""),
    ] {
        let settings = json!({"tables": {"public": {"t": setting}}});
        refused(
            discovered(&database, settings).await,
            "column_missing",
            &[column, "\"public\".\"t\""],
        );
    }
}

/// A cursor column may hold nulls, as the catalog states it, and discovery takes it as any other.
///
/// A read refuses a null it finds in it. A view's columns may all hold nulls, whatever it selects.
#[tokio::test]
async fn a_nullable_cursor_is_a_cursor() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(
        &database,
        "CREATE TABLE t (k integer PRIMARY KEY, nullable timestamptz, kept timestamptz NOT NULL); \
         CREATE VIEW v AS SELECT kept FROM t",
    )
    .await;
    let cursor =
        |table: &str, column: &str| json!({"tables": {"public": {table: {"cursor": column}}}});
    for (table, column, place) in [
        ("t", "kept", 2),
        ("t", "k", 0),
        ("t", "nullable", 1),
        ("v", "kept", 0),
    ] {
        let tables = discovered(&database, cursor(table, column))
            .await
            .unwrap_or_else(|error| panic!("{table}.{column}: {error}"));
        let found = found(&tables, table);
        let cursor = found.cursor.as_ref().expect("a cursor");
        assert_eq!(cursor.column, place, "{table}.{column}");
    }
}

#[tokio::test]
async fn an_unordered_cursor_is_refused() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(
        &database,
        "CREATE TYPE mood AS ENUM ('sad', 'ok'); \
         CREATE DOMAIN moment AS timestamptz; \
         CREATE TYPE pair AS (a integer, b json); \
         CREATE TABLE t (k integer PRIMARY KEY, \
             v varchar(20) NOT NULL, e mood NOT NULL, d moment NOT NULL, n numeric NOT NULL, \
             i int8 NOT NULL, a integer[] NOT NULL, \
             j json NOT NULL, x xml NOT NULL, p point NOT NULL, js json[] NOT NULL, \
             c pair NOT NULL)",
    )
    .await;
    let cursor = |column: &str| json!({"tables": {"public": {"t": {"cursor": column}}}});
    for column in ["k", "v", "d", "n", "i", "a"] {
        let tables = discovered(&database, cursor(column))
            .await
            .unwrap_or_else(|error| panic!("{column} orders: {error}"));
        assert!(tables[0].cursor.is_some(), "{column}");
    }
    for column in ["j", "x", "p", "js", "c"] {
        let error = refused(
            discovered(&database, cursor(column)).await,
            "cursor_unordered",
            &[&format!("\"{column}\""), "\"public\".\"t\""],
        );
        assert_eq!(
            error.hint(),
            Some("name a column of a type with a default btree ordering"),
            "{column}"
        );
    }
}

/// A cursor of a type whose order hangs on a collation inside it is refused, `cursor_unordered`:
/// a range over `text`, a composite holding a `text`, a domain over either, an array of either, a
/// multirange over such a range, and a domain over a composite that holds one, each of which
/// Postgres orders by its `text`'s collation, which the column's own does not carry.
///
/// One whose collation is its own, as a domain's over `text` and an array's of `text`, or whose
/// type holds no collatable type, as `int4range` and its multirange, is not.
#[tokio::test]
async fn a_cursor_ordered_by_a_collation_inside_its_type_is_refused() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(
        &database,
        "CREATE TYPE textrange AS RANGE (subtype = text); \
         CREATE TYPE named AS (a integer, b text); \
         CREATE TYPE duo AS (a integer, b integer); \
         CREATE DOMAIN span AS textrange; \
         CREATE DOMAIN couple AS named; \
         CREATE DOMAIN label AS text; \
         CREATE TABLE t (k integer PRIMARY KEY, \
             r textrange NOT NULL, c named NOT NULL, s span NOT NULL, dc couple NOT NULL, \
             rs textrange[] NOT NULL, cs named[] NOT NULL, m textmultirange NOT NULL, \
             i int4range NOT NULL, im int4multirange NOT NULL, d duo NOT NULL, \
             l label NOT NULL, ts text[] NOT NULL)",
    )
    .await;
    let cursor = |column: &str| json!({"tables": {"public": {"t": {"cursor": column}}}});
    for column in ["i", "im", "l", "ts"] {
        let tables = discovered(&database, cursor(column))
            .await
            .unwrap_or_else(|error| panic!("{column} orders: {error}"));
        assert!(tables[0].cursor.is_some(), "{column}");
    }
    for column in ["r", "c", "s", "dc", "rs", "cs", "m"] {
        let error = refused(
            discovered(&database, cursor(column)).await,
            "cursor_unordered",
            &[
                &format!("\"{column}\""),
                "\"public\".\"t\"",
                "a collation inside its type",
            ],
        );
        assert_eq!(
            error.hint(),
            Some("name a column of another type"),
            "{column}"
        );
    }
}

/// What makes the table `t`, which `user` may read, of a column of each type the source orders a
/// cursor by or refuses one of, beside its key `k`.
fn of_every_order(user: &str) -> String {
    format!(
        "CREATE EXTENSION IF NOT EXISTS citext; \
         CREATE DOMAIN casing AS citext COLLATE \"C\"; \
         {} \
         CREATE DOMAIN document AS jsonb; \
         CREATE TYPE duo AS (a integer, b integer); \
         CREATE TYPE mood AS ENUM ('sad', 'ok'); \
         CREATE TYPE step AS RANGE (subtype = integer); \
         CREATE TABLE t (k integer PRIMARY KEY, \
             j jsonb NOT NULL, dj document NOT NULL, ja jsonb[] NOT NULL, \
             d duo NOT NULL, e mood NOT NULL, r step NOT NULL, \
             u uuid NOT NULL, n numeric NOT NULL, i int4range NOT NULL, \
             a integer[] NOT NULL, x text NOT NULL, c citext NOT NULL, \
             cc citext COLLATE \"C\" NOT NULL, dc casing NOT NULL, \
             ca citext[] COLLATE \"C\" NOT NULL, o tagged NOT NULL, mo money NOT NULL, \
             rc regclass NOT NULL, nt pg_node_tree NOT NULL); \
         GRANT SELECT ON t TO \"{user}\"",
        ordered_type("tagged", ["~<~", "~<=~", "~=~", "~>=~", "~>~"]),
    )
}

/// A cursor of a type whose order hangs on what no stream's state holds is refused,
/// `cursor_unordered`, naming the cause: `jsonb`, a domain over it and an array of it, which
/// compare its strings by the database's default collation; `citext` of another collation than
/// the default, a domain over one and an array of one, which the default lower-cases; `money`,
/// whose text follows the server's `lc_monetary`; a type whose own definition orders it, which can
/// change under its name: a composite, even of two `integer`s, an enum, a range outside
/// `pg_catalog`, even over `integer`, and a user's own collatable type; a type of the server's own
/// internals, as `pg_node_tree`, which Postgres orders through its cast to `text`; and a type of
/// `pg_catalog` the source does not know the order of, as `regclass`.
///
/// One of a type of `pg_catalog` that the source knows the order of, as `uuid`, `numeric`,
/// `int4range` and `integer[]`, or of a collatable type, whose collation the state holds, as
/// `text` and `citext`, is not.
#[tokio::test]
async fn a_cursor_whose_order_no_state_holds_is_refused_naming_why() {
    let Some((_, database)) = database().await else {
        return;
    };
    database.execute(&of_every_order(&database.user)).await;
    let cursor = |column: &str| json!({"tables": {"public": {"t": {"cursor": column}}}});
    for column in ["u", "n", "i", "a", "x", "c"] {
        let tables = discovered(&database, cursor(column))
            .await
            .unwrap_or_else(|error| panic!("{column} orders: {error}"));
        assert!(tables[0].cursor.is_some(), "{column}");
    }
    let default = "orders its strings by the database's default collation";
    let defined = "is of a type whose own definition orders it";
    let folded = "lower-cases its strings by the database's default collation";
    let monetary = "whose text follows the server's lc_monetary";
    let unknown = "is of a type the source does not know the order of";
    let internal = "is of a type of the server's own internals, as pg_node_tree and the planner's \
        statistics, whose form is the server's own";
    let causes = [
        ("j", default),
        ("dj", default),
        ("ja", default),
        ("d", defined),
        ("e", defined),
        ("r", defined),
        ("o", defined),
        ("cc", folded),
        ("dc", folded),
        ("ca", folded),
        ("mo", monetary),
        ("rc", unknown),
        ("nt", internal),
    ];
    let mut accepted = Vec::new();
    for (column, _) in causes {
        if discovered(&database, cursor(column)).await.is_ok() {
            accepted.push(column);
        }
    }
    assert!(accepted.is_empty(), "accepted as cursors: {accepted:?}");
    for (column, why) in causes {
        let error = refused(
            discovered(&database, cursor(column)).await,
            "cursor_unordered",
            &[&format!("\"{column}\""), "\"public\".\"t\"", why],
        );
        assert_eq!(
            error.hint(),
            Some("name a column of another type"),
            "{column}"
        );
    }
}

/// `citext` installed in `pg_catalog`, as `CREATE EXTENSION citext SCHEMA pg_catalog` puts it on
/// every major from 15, is ordered as its extension's member is in any other schema: a key of it
/// of the database's default collation is read by ranges, and a cursor of it is a cursor; and a
/// cursor of it of another collation is refused as the default lower-cases it, not as of a type of
/// `pg_catalog` the source does not know the order of.
#[tokio::test]
async fn citext_in_pg_catalog_is_ordered_as_its_extension_s_member() {
    let Some((_, database)) = database().await else {
        return;
    };
    database
        .execute(&format!(
            "CREATE EXTENSION citext SCHEMA pg_catalog; \
             CREATE TABLE t (k citext PRIMARY KEY, d citext NOT NULL, \
                 c citext COLLATE \"C\" NOT NULL); \
             GRANT SELECT ON t TO \"{}\"",
            database.user
        ))
        .await;
    let tables = discovered(&database, json!({})).await.expect("discovery");
    let table = found(&tables, "t");
    assert_eq!(table.columns[0].0.typed.schema, "pg_catalog");
    assert!(
        table.ranged(),
        "a key of citext of pg_catalog is read by ranges"
    );
    let cursor = |column: &str| json!({"tables": {"public": {"t": {"cursor": column}}}});
    let tables = discovered(&database, cursor("d"))
        .await
        .unwrap_or_else(|error| panic!("d orders: {error}"));
    assert!(tables[0].cursor.is_some(), "d");
    let error = refused(
        discovered(&database, cursor("c")).await,
        "cursor_unordered",
        &[
            "\"c\"",
            "\"public\".\"t\"",
            "lower-cases its strings by the database's default collation",
        ],
    );
    assert_eq!(error.hint(), Some("name a column of another type"));
}

/// The statements that make a collatable type `name`, stored as `text` is, as `citext` is, with
/// a default btree ordering by its text whose operators, by strategy from 1, are `operators`, each
/// a name a schema may qualify.
///
/// The source orders no such type: it is a user's own, whose definition orders it, which can change
/// under its name, so a key of it is read whole and a cursor of it refused. Discovery still finds
/// its ordering's operators as they are, by strategy, wherever they are named.
fn ordered_type(name: &str, operators: [&str; 5]) -> String {
    let mut made = format!(
        "CREATE TYPE {name}; \
         CREATE FUNCTION {name}_in(cstring) RETURNS {name} LANGUAGE internal IMMUTABLE STRICT \
             AS 'textin'; \
         CREATE FUNCTION {name}_out({name}) RETURNS cstring LANGUAGE internal IMMUTABLE STRICT \
             AS 'textout'; \
         CREATE TYPE {name} (INPUT = {name}_in, OUTPUT = {name}_out, LIKE = text, \
             COLLATABLE = true); \
         CREATE CAST ({name} AS text) WITHOUT FUNCTION; \
         CREATE FUNCTION {name}_cmp({name}, {name}) RETURNS integer IMMUTABLE LANGUAGE sql \
             AS 'SELECT pg_catalog.bttextcmp($1::pg_catalog.text, $2::pg_catalog.text)'; "
    );
    let compared = [
        ("lt", "<"),
        ("le", "<="),
        ("eq", "="),
        ("ge", ">="),
        ("gt", ">"),
    ];
    for ((function, compares), operator) in compared.into_iter().zip(operators) {
        write!(
            made,
            "CREATE FUNCTION {name}_{function}({name}, {name}) RETURNS boolean IMMUTABLE \
                 LANGUAGE sql AS 'SELECT $1::pg_catalog.text OPERATOR(pg_catalog.{compares}) \
                     $2::pg_catalog.text'; \
             CREATE OPERATOR {operator} (LEFTARG = {name}, RIGHTARG = {name}, \
                 FUNCTION = {name}_{function}); "
        )
        .expect("writing to a string");
    }
    let [lt, le, eq, ge, gt] = operators;
    write!(
        made,
        "CREATE OPERATOR CLASS {name}_ops DEFAULT FOR TYPE {name} USING btree AS \
             OPERATOR 1 {lt}, OPERATOR 2 {le}, OPERATOR 3 {eq}, OPERATOR 4 {ge}, \
             OPERATOR 5 {gt}, FUNCTION 1 {name}_cmp({name}, {name}); "
    )
    .expect("writing to a string");
    made
}

/// The operators of `ordering`, by strategy, `<`, `=`, `>=` and `>`, each `schema.name`.
fn operators(ordering: &Ordering) -> String {
    [
        &ordering.less,
        &ordering.equal,
        &ordering.at_least,
        &ordering.greater,
    ]
    .map(|operator| format!("{}.{}", operator.schema, operator.name))
    .join(" ")
}

/// A cursor's values, and a key's, are compared by the operators of their type's default btree
/// ordering, by strategy, each with its schema and its name as the catalog holds them.
///
/// They are an extension's for `citext` and a domain over it, and `pg_catalog`'s for a built-in
/// type, a domain over one, and a type Postgres orders by an operator class of another type, as an
/// enum, `varchar` (by `text`'s) and an array. A type whose ordering's operators bear other names,
/// or are of two schemas, is found by them as they are, never by an operator named `>` of the
/// schema its class is in; the source orders no key or cursor by such a type of a user's.
#[tokio::test]
async fn a_column_s_operators_are_found_by_strategy() {
    let Some((_, database)) = database().await else {
        return;
    };
    let odd = ordered_type("odd", ["~<~", "~<=~", "~=~", "~>=~", "~>~"]);
    let half = ordered_type("half", ["<", "<=", "=", ">=", "~>~"]);
    let split = ordered_type("split", ["<", "<=", "=", ">=", "other.>"]);
    database
        .execute(&format!(
            "CREATE EXTENSION IF NOT EXISTS citext; \
             CREATE DOMAIN folded AS citext; \
             CREATE DOMAIN moment AS timestamptz; \
             CREATE TYPE mood AS ENUM ('sad', 'ok'); \
             CREATE SCHEMA other; {odd} {half} {split} \
             CREATE TABLE t (k integer PRIMARY KEY, c citext NOT NULL, f folded NOT NULL, \
                 m moment NOT NULL, e mood NOT NULL, v varchar(20) NOT NULL, \
                 a integer[] NOT NULL, o odd NOT NULL, h half NOT NULL, s split NOT NULL); \
             CREATE TABLE keyed (a odd, b citext, PRIMARY KEY (a, b)); \
             GRANT SELECT ON t, keyed TO \"{}\"",
            database.user
        ))
        .await;
    let cursor = |column: &str| json!({"tables": {"public": {"t": {"cursor": column}}}});
    for (column, expected) in [
        ("c", "public.< public.= public.>= public.>"),
        ("f", "public.< public.= public.>= public.>"),
        ("k", "pg_catalog.< pg_catalog.= pg_catalog.>= pg_catalog.>"),
        ("m", "pg_catalog.< pg_catalog.= pg_catalog.>= pg_catalog.>"),
        ("v", "pg_catalog.< pg_catalog.= pg_catalog.>= pg_catalog.>"),
        ("a", "pg_catalog.< pg_catalog.= pg_catalog.>= pg_catalog.>"),
    ] {
        let tables = discovered(&database, cursor(column))
            .await
            .unwrap_or_else(|error| panic!("{column} orders: {error}"));
        let found = found(&tables, "t").cursor.as_ref().expect("a cursor");
        assert_eq!(operators(&found.ordering), expected, "{column}");
    }
    // The enum and the user's own types, which the source orders no cursor by, take `anyenum`'s
    // ordering and their own, whose operators are found as they are.
    let own = found_orderings(&database, "public.t", &["e", "o", "h", "s"]).await;
    let expected = [
        "pg_catalog.< pg_catalog.= pg_catalog.>= pg_catalog.>",
        "public.~<~ public.~=~ public.~>=~ public.~>~",
        "public.< public.= public.>= public.~>~",
        "public.< public.= public.>= other.>",
    ];
    assert_eq!(own, expected.map(|operators| Some(operators.to_owned())));
    let tables = discovered(&database, json!({})).await.expect("discovery");
    let keyed = found(&tables, "keyed");
    let compared: Vec<String> = keyed.compared.iter().map(operators).collect();
    assert_eq!(
        compared,
        [
            "public.~<~ public.~=~ public.~>=~ public.~>~",
            "public.< public.= public.>= public.>"
        ]
    );
    // Its leading column is of a user's own type, which the source orders no key by.
    assert!(!keyed.ranged());
}

/// What makes the type `name`, stored as `text` is and of the category `category`, with no
/// ordering of its own and binary-coercible to `text` and to `bpchar`, each of a default btree
/// ordering, as an implicit cast says.
fn like_text(name: &str, category: char) -> String {
    format!(
        "CREATE TYPE {name}; \
         CREATE FUNCTION {name}_in(cstring) RETURNS {name} LANGUAGE internal IMMUTABLE STRICT \
             AS 'textin'; \
         CREATE FUNCTION {name}_out({name}) RETURNS cstring LANGUAGE internal IMMUTABLE STRICT \
             AS 'textout'; \
         CREATE TYPE {name} (INPUT = {name}_in, OUTPUT = {name}_out, LIKE = text, \
             CATEGORY = '{category}'); \
         CREATE CAST ({name} AS text) WITHOUT FUNCTION AS IMPLICIT; \
         CREATE CAST ({name} AS bpchar) WITHOUT FUNCTION AS IMPLICIT;"
    )
}

/// A type of no ordering of its own takes the ordering Postgres takes for it.
///
/// That is the ordering of the single type it is binary-coercible to that is preferred in the
/// type's own category, as `text` is among strings; and none where no such type is and two
/// orderings tie, as for a type of the user's own category, which Postgres then refuses to order.
#[tokio::test]
async fn a_type_takes_the_ordering_its_category_prefers_and_none_on_a_tie() {
    let Some((_, database)) = database().await else {
        return;
    };
    database
        .execute(&format!(
            "{} {} CREATE TABLE typed (t tied, l leaning)",
            like_text("tied", 'U'),
            like_text("leaning", 'S')
        ))
        .await;
    let found = found_orderings(&database, "public.typed", &["t", "l"]).await;
    assert_eq!(found[0], None, "text's and bpchar's tie");
    assert_eq!(
        found[1].as_deref(),
        Some("pg_catalog.< pg_catalog.= pg_catalog.>= pg_catalog.>"),
        "text's, which strings prefer"
    );
}

/// The operators of the ordering of each of `columns` of the relation `relation` of `database`,
/// as [`orderings`] finds them in a session of the source's, in turn; none for a column it finds
/// none of.
async fn found_orderings(
    database: &Database,
    relation: &str,
    columns: &[&str],
) -> Vec<Option<String>> {
    let config = config(database, json!({}));
    let mut client = Dialer::new(&config.connection)
        .expect("a dialer")
        .dial(&purpose())
        .await
        .expect("a session");
    let tx = begin(&mut client).await.expect("a snapshot");
    let oid: u32 = tx
        .query_one(
            "SELECT pg_catalog.to_regclass($1)::pg_catalog.oid",
            &[&relation],
        )
        .await
        .expect("the relation's oid")
        .get(0);
    let asked: Vec<(u32, String)> = columns
        .iter()
        .map(|column| (oid, (*column).to_owned()))
        .collect();
    let found = orderings(&tx, &asked).await.expect("the orderings");
    asked
        .iter()
        .map(|column| found.get(column).map(operators))
        .collect()
}

/// A table `schema`.`name` of one column, `column`, an `integer` that holds no nulls, as discovery
/// could have found it before it orders the column as its cursor.
fn probed(schema: &str, name: &str, column: &str) -> Table {
    let column = CatalogColumn {
        name: column.to_owned(),
        declared: "integer".to_owned(),
        typtype: b'b',
        array: false,
        tree: Tree {
            order: Order::Held,
            ..Tree::default()
        },
        not_null: true,
        domain: false,
        collation: None,
        typed: Typed::default(),
    };
    let read = reading(&column, false);
    Table {
        schema: schema.to_owned(),
        name: name.to_owned(),
        oid: 0,
        stream: StreamName::with_namespace(schema, name).unwrap(),
        kind: TableKind::Table,
        columns: vec![(column, read)],
        key: Vec::new(),
        compared: Vec::new(),
        cursor: None,
    }
}

/// The ordering of a cursor refused for another reason than its type says why: a table or a
/// column gone since the catalog was read is `stream_changed`, which a new attempt discovers
/// again, and a schema the role may not use is as the server refuses it.
#[tokio::test]
async fn an_ordering_refused_otherwise_says_why() {
    use ConnectorErrorKind::{Auth, Transient};
    let Some((_, database)) = database().await else {
        return;
    };
    database
        .execute(
            "CREATE SCHEMA closed; CREATE TABLE closed.t (c integer NOT NULL); \
         CREATE TABLE t (c integer NOT NULL)",
        )
        .await;
    let config = config(&database, json!({}));
    let dialer = Dialer::new(&config.connection).expect("a dialer");
    let mut client = dialer.dial(&purpose()).await.expect("a session");
    for (schema, name, column, kind, code) in [
        ("public", "gone", "c", Transient, STREAM_CHANGED),
        ("public", "t", "gone", Transient, STREAM_CHANGED),
        ("closed", "t", "c", Auth, "permission_denied"),
    ] {
        let tx = begin(&mut client).await.expect("a snapshot");
        let error = ordered(&tx, &probed(schema, name, column), 0)
            .await
            .expect_err("a refused ordering");
        assert_eq!((error.kind(), error.code()), (kind, Some(code)), "{error}");
        let said = if code == STREAM_CHANGED {
            "it, or a column it reads, is gone"
        } else {
            "permission denied for schema"
        };
        assert!(error.to_string().contains(said), "{error}");
    }
}

/// On Postgres 18 and later, a not-null constraint added `NOT VALID` marks its column not null
/// while a null may stand in it: the column lands nullable, and a cursor of it is a cursor that
/// may hold nulls.
#[tokio::test]
async fn a_not_null_constraint_not_validated_leaves_its_column_nullable() {
    let Some((server, database)) = database().await else {
        return;
    };
    if server.major() < 18 {
        eprintln!(
            "skipped: Postgres {} has no not-null constraint NOT VALID",
            server.major()
        );
        return;
    }
    owned(
        &database,
        "CREATE TABLE t (k integer PRIMARY KEY, c integer, d integer); \
         INSERT INTO t VALUES (1, NULL, 1); \
         ALTER TABLE t ADD CONSTRAINT c_held NOT NULL c NOT VALID; \
         ALTER TABLE t ADD CONSTRAINT d_held NOT NULL d NOT VALID; \
         ALTER TABLE t VALIDATE CONSTRAINT d_held",
    )
    .await;
    let marked: bool = database
        .admin()
        .await
        .query_one(
            "SELECT attnotnull FROM pg_attribute WHERE attrelid = 't'::regclass AND attname = 'c'",
            &[],
        )
        .await
        .expect("the column's mark")
        .get(0);
    assert!(marked, "the catalog marks the column not null");
    let tables = discovered(&database, json!({})).await.expect("discovery");
    let t = found(&tables, "t");
    assert_eq!(
        columns(t)[1..],
        [
            ("c", "integer", LogicalType::Int32, true),
            ("d", "integer", LogicalType::Int32, false),
        ]
    );
    assert!(!t.columns[1].0.not_null);
    let tables = discovered(
        &database,
        json!({"tables": {"public": {"t": {"cursor": "c"}}}}),
    )
    .await
    .expect("a cursor that may hold nulls");
    assert!(found(&tables, "t").cursor.is_some());
}
