//! The helpers run against a server: the testkit's, which these skip where none can run.

mod flights;
mod kept;

use bytes::Bytes;
use connectors_testkit::{Database, Postgres as Server};
use nurt_connector::ConnectorErrorKind;
use nurt_connector::sqlgen::{Column, SqlValue, Statement};
use tokio_postgres::Client;

use super::super::{columns, listed, query, run, run_all};
use crate::JsonColumn;
use crate::connect::Statements;
use crate::connect::tests::server as connect_server;
use crate::destination::database::Tx;
use crate::destination::dialect::Postgres;

/// A connection of a database of its own, with the database, which goes as it does.
async fn client() -> Option<(Client, Database)> {
    let database = Server::shared().await?.database().await;
    Some((connect_server::connected(&database).await, database))
}

fn statement(sql: &str, params: Vec<SqlValue>) -> Statement {
    Statement {
        sql: sql.to_owned(),
        params,
    }
}

fn text(value: &str) -> SqlValue {
    SqlValue::Text(value.to_owned())
}

fn blob(value: &'static [u8]) -> SqlValue {
    SqlValue::Blob(Bytes::from_static(value))
}

/// What `SELECT $1::ty` answers to `value`, in a transaction of its own.
async fn selected(
    client: &mut Client,
    ty: &str,
    value: &SqlValue,
) -> nurt_connector::Result<Vec<Vec<SqlValue>>> {
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    let sql = format!("SELECT $1::{ty}");
    query(&tx, &statement(&sql, vec![value.clone()])).await
}

#[tokio::test]
async fn a_value_binds_as_its_placeholders_type() {
    let Some((mut client, _database)) = client().await else {
        return;
    };
    let integer = SqlValue::Integer(-42);
    for ty in ["int2", "int4", "int8", "numeric"] {
        assert_eq!(
            selected(&mut client, ty, &integer).await.unwrap(),
            [[integer.clone()]],
            "{ty}"
        );
    }
    let words = text("ünï \"quoted\" 'text'");
    for ty in ["text", "varchar", "name"] {
        assert_eq!(
            selected(&mut client, ty, &words).await.unwrap(),
            [[words.clone()]],
            "{ty}"
        );
    }
    let bytes = blob(&[0, 1, 255, 0]);
    assert_eq!(
        selected(&mut client, "bytea", &bytes).await.unwrap(),
        [[bytes.clone()]]
    );
    // A null is any type's, whether or not the pair has a value that binds.
    for ty in [
        "int2",
        "int8",
        "numeric",
        "text",
        "name",
        "bytea",
        "float8",
        "bool",
        "timestamptz",
        "uuid",
    ] {
        let rows = selected(&mut client, ty, &SqlValue::Null).await;
        if matches!(ty, "float8" | "bool" | "timestamptz" | "uuid") {
            // The read refuses the column's type, never the bind.
            assert_eq!(
                rows.unwrap_err().kind(),
                ConnectorErrorKind::Internal,
                "{ty}"
            );
        } else {
            assert_eq!(rows.unwrap(), [[SqlValue::Null]], "{ty}");
        }
    }
}

#[tokio::test]
async fn a_value_binds_into_a_typed_column() {
    let Some((mut client, _database)) = client().await else {
        return;
    };
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    run(
        &tx,
        &statement(
            "CREATE TABLE typed (a int2, b int4, c int8, d numeric, e text, f varchar(40), \
             g name, h bytea)",
            vec![],
        ),
    )
    .await
    .unwrap();
    let insert = statement(
        "INSERT INTO typed VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        vec![
            SqlValue::Integer(i64::from(i16::MIN)),
            SqlValue::Integer(i64::from(i32::MAX)),
            SqlValue::Integer(i64::MIN),
            SqlValue::Integer(i64::MAX),
            text("e"),
            text("f"),
            text("g"),
            blob(&[9, 8]),
        ],
    );
    assert_eq!(run(&tx, &insert).await.unwrap(), 1);
    let nulls = statement(
        "INSERT INTO typed VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        vec![SqlValue::Null; 8],
    );
    assert_eq!(run(&tx, &nulls).await.unwrap(), 1);
    let rows = query(
        &tx,
        &statement("SELECT * FROM typed ORDER BY a NULLS LAST", vec![]),
    )
    .await
    .unwrap();
    assert_eq!(rows[0], insert.params);
    assert_eq!(rows[1], vec![SqlValue::Null; 8]);
}

#[tokio::test]
async fn a_value_of_another_type_is_an_internal_error() {
    let Some((mut client, _database)) = client().await else {
        return;
    };
    let secret = text("secret-value");
    for (ty, value, bound) in [
        ("int4", secret.clone(), "text"),
        ("bytea", secret.clone(), "text"),
        ("text", SqlValue::Integer(1), "integer"),
        ("float8", SqlValue::Integer(1), "integer"),
        ("bool", SqlValue::Integer(1), "integer"),
        ("text", blob(b"x"), "blob"),
        ("timestamptz", secret.clone(), "text"),
    ] {
        let kept = Statements::default();
        let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
        let sql = format!("SELECT $1::{ty}");
        let error = run(&tx, &statement(&sql, vec![value])).await.unwrap_err();
        let message = error.to_string();
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{message}");
        assert!(message.contains(bound), "{message}");
        assert!(message.contains(ty), "{message}");
        assert!(!message.contains("secret-value"), "{message}");
    }
}

#[tokio::test]
async fn too_few_or_too_many_values_is_an_internal_error() {
    let Some((mut client, _database)) = client().await else {
        return;
    };
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    for params in [vec![], vec![SqlValue::Integer(1), SqlValue::Integer(2)]] {
        let error = run(&tx, &statement("SELECT $1::int4", params))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    }
}

#[tokio::test]
async fn an_integer_out_of_the_columns_range_is_refused() {
    let Some((mut client, _database)) = client().await else {
        return;
    };
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    run(
        &tx,
        &statement("CREATE TABLE small (a int2, b int4)", vec![]),
    )
    .await
    .unwrap();
    for (column, value) in [("a", 70_000), ("a", -32_769), ("b", 3_000_000_000)] {
        let insert = statement(
            &format!("INSERT INTO small ({column}) VALUES ($1)"),
            vec![SqlValue::Integer(value)],
        );
        let error = run(&tx, &insert).await.unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
        assert!(!error.to_string().contains(&value.to_string()), "{error}");
    }
    let rows = query(&tx, &statement("SELECT count(*)::int8 FROM small", vec![]))
        .await
        .unwrap();
    assert_eq!(rows, [[SqlValue::Integer(0)]]);
}

#[tokio::test]
async fn rows_read_back_as_sql_values() {
    let Some((mut client, _database)) = client().await else {
        return;
    };
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    let rows = query(
        &tx,
        &statement(
            "SELECT 1::int2, 2::int4, 3::int8, 4::numeric, 5.00::numeric(10, 2), 'a'::text, \
             'b'::varchar, 'c'::name, '\\x0100'::bytea, NULL::text, 1::int8 \
             UNION ALL SELECT -1, -2, -3, -4, -5, '', '', '', '\\x', NULL, 2",
            vec![],
        ),
    )
    .await
    .unwrap();
    let integers =
        |first: i64| [first, first * 2, first * 3, first * 4, first * 5].map(SqlValue::Integer);
    assert_eq!(rows.len(), 2);
    let mut first = integers(1).to_vec();
    first.extend([
        text("a"),
        text("b"),
        text("c"),
        blob(&[1, 0]),
        SqlValue::Null,
    ]);
    first.push(SqlValue::Integer(1));
    let mut second = integers(-1).to_vec();
    second.extend([text(""), text(""), text(""), blob(&[]), SqlValue::Null]);
    second.push(SqlValue::Integer(2));
    assert_eq!(rows, [first, second]);

    assert_eq!(
        query(
            &tx,
            &statement(
                "SELECT 9223372036854775807::numeric, (-9223372036854775808)::numeric",
                vec![]
            )
        )
        .await
        .unwrap(),
        [[SqlValue::Integer(i64::MAX), SqlValue::Integer(i64::MIN)]]
    );
    assert!(
        query(&tx, &statement("SELECT 1 WHERE false", vec![]))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_column_outside_the_list_is_not_read() {
    let Some((mut client, _database)) = client().await else {
        return;
    };
    for (select, named) in [
        ("1.5::float8", "float8"),
        ("true", "bool"),
        ("now()", "timestamptz"),
        ("'{}'::jsonb", "jsonb"),
        ("1.5::numeric", "numeric"),
        ("(99999999999999999999)::numeric", "numeric"),
        ("'NaN'::numeric", "numeric"),
        // Refused as it is prepared, so a query that returns no row is refused too.
        ("1.5::float8 WHERE false", "float8"),
    ] {
        let kept = Statements::default();
        let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
        let error = query(&tx, &statement(&format!("SELECT {select}"), vec![]))
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            ConnectorErrorKind::Internal,
            "{select}: {error}"
        );
        assert!(
            error.to_string().contains(named) || named == "numeric",
            "{error}"
        );
    }
}

#[tokio::test]
async fn statements_run_in_order_and_repeat() {
    let Some((mut client, _database)) = client().await else {
        return;
    };
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    let insert = |value| {
        statement(
            "INSERT INTO ordered VALUES ($1)",
            vec![SqlValue::Integer(value)],
        )
    };
    run_all(
        &tx,
        &[
            statement("CREATE TABLE ordered (a int8)", vec![]),
            insert(1),
            insert(2),
            insert(3),
            statement(
                "UPDATE ordered SET a = a + 10 WHERE a > $1",
                vec![SqlValue::Integer(1)],
            ),
        ],
    )
    .await
    .unwrap();
    let rows = query(&tx, &statement("SELECT a FROM ordered ORDER BY a", vec![]))
        .await
        .unwrap();
    assert_eq!(
        rows,
        [[1], [12], [13]].map(|[a]| vec![SqlValue::Integer(a)])
    );
    let update = statement(
        "UPDATE ordered SET a = a WHERE a > $1",
        vec![SqlValue::Integer(1)],
    );
    assert_eq!(run(&tx, &update).await.unwrap(), 2);
    assert_eq!(run(&tx, &update).await.unwrap(), 2);
}

#[tokio::test]
async fn a_server_error_keeps_no_value() {
    let Some((mut client, _database)) = client().await else {
        return;
    };
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    run(
        &tx,
        &statement("CREATE TABLE unique_text (a text PRIMARY KEY)", vec![]),
    )
    .await
    .unwrap();
    let insert = statement(
        "INSERT INTO unique_text VALUES ($1)",
        vec![text("secret-value")],
    );
    run(&tx, &insert).await.unwrap();
    let error = run(&tx, &insert).await.unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert!(
        error.to_string().starts_with("running a statement: 23505"),
        "{error}"
    );
    assert!(!error.to_string().contains("secret-value"), "{error}");
    drop(tx);

    let kept = Statements::default();

    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    let error = run(&tx, &statement("SELECT FROM FROM", vec![]))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert!(
        error
            .to_string()
            .starts_with("preparing a statement: 42601"),
        "{error}"
    );
}

#[tokio::test]
async fn the_columns_of_a_table_are_listed_as_declared() {
    let Some((mut client, _database)) = client().await else {
        return;
    };
    let dialect = Postgres::new(JsonColumn::Jsonb);
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    assert!(columns(&tx, &dialect, "listed").await.unwrap().is_empty());
    run(
        &tx,
        &statement(
            "CREATE TABLE listed (a int8, \"B c\" numeric(10, 2), d text)",
            vec![],
        ),
    )
    .await
    .unwrap();
    let expected =
        [("a", "bigint"), ("B c", "numeric(10,2)"), ("d", "text")].map(|(name, declared)| Column {
            name: name.to_owned(),
            declared: declared.to_owned(),
        });
    assert_eq!(columns(&tx, &dialect, "listed").await.unwrap(), expected);
}

/// The columns of several tables read at once are those each table's own read lists: of both
/// tables, of one where the other is missing, of none, and of one table named twice.
#[tokio::test]
async fn the_columns_of_tables_read_at_once_are_each_tables_own() {
    let Some((mut client, _database)) = client().await else {
        return;
    };
    let dialect = Postgres::new(JsonColumn::Jsonb);
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    tx.transaction()
        .batch_execute(
            "CREATE TABLE \"events\" (id int8, \"B c\" numeric(10, 2)); \
         CREATE TABLE \"_nurt_staging__events\" (_nurt_pipeline text, id int8); \
         CREATE TABLE \"_nurt_g7__events\" (id int8, d text)",
        )
        .await
        .expect("the tables are created");
    let staging = "_nurt_staging__events";
    for tables in [
        ["events", staging],
        [staging, "events"],
        ["events", "_nurt_g7__events"],
        ["events", "missing"],
        ["missing", "events"],
        ["missing", "gone"],
        ["events", "events"],
    ] {
        let [first, second] = tables;
        let each = [
            columns(&tx, &dialect, first).await.unwrap(),
            columns(&tx, &dialect, second).await.unwrap(),
        ];
        let read = query(&tx, &dialect.columns_of(tables)).await.unwrap();
        assert_eq!(listed(tables, &read).unwrap(), each, "{tables:?}");
    }
}
