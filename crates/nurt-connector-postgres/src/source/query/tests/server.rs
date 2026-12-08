//! A value bound as its text against a server, the testkit's, which this skips where none can run.

use connectors_testkit::Postgres;
use serde_json::json;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Row, Statement};

use super::super::Untyped;
use crate::connect::Dialer;
use crate::source::catalog::tests::server::config;
use crate::source::purpose;

/// What the rows of `kept` hold, each as its column's output writes it.
const TEXTS: &str = "SELECT pg_catalog.format('%s', u), pg_catalog.format('%s', n), \
                     pg_catalog.format('%s', at) FROM public.kept";

/// Each value of `row`, its text.
fn texts(row: &Row) -> Vec<String> {
    (0..row.len()).map(|index| row.get(index)).collect()
}

/// The texts of the rows `statement` finds by `values`, each bound as its text.
async fn found(client: &Client, statement: &Statement, values: &[&str]) -> Vec<Vec<String>> {
    let bound: Vec<Untyped<'_>> = values.iter().map(|value| Untyped(value)).collect();
    let parameters: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> =
        bound.iter().map(|value| value as _).collect();
    let rows = client
        .query(statement, &parameters)
        .await
        .expect("values bound as their text");
    rows.iter().map(texts).collect()
}

/// A value of a type that is not text, bound as its text, is typed by its place in the statement
/// and read by that type's input function: it compares as the type does, and its text comes back
/// as the type writes it, a numeric's scale and a uuid's case among it.
#[tokio::test]
async fn a_value_bound_as_its_text_is_typed_by_the_server_and_round_trips() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute(&format!(
            "CREATE TABLE kept (u uuid, n numeric, at timestamptz); \
             INSERT INTO kept VALUES \
                 ('6f1d2c3b-0a9e-4b8d-9c7f-1e2d3c4b5a69', 1.50, '2026-12-08 10:00:00.000001+00'), \
                 ('00000000-0000-0000-0000-000000000000', 1.5, '-infinity'); \
             GRANT SELECT ON kept TO \"{}\"",
            database.user
        ))
        .await;
    let config = config(&database, json!({}));
    let client = Dialer::new(&config.connection)
        .expect("a dialer")
        .dial(&purpose())
        .await
        .expect("a session");
    let statement = client
        .prepare(&format!("{TEXTS} WHERE u = $1 AND n = $2 AND at = $3"))
        .await
        .expect("a statement");
    assert_eq!(
        statement.params(),
        [Type::UUID, Type::NUMERIC, Type::TIMESTAMPTZ],
        "each value is typed by the column it is compared with"
    );
    let values = [
        "6F1D2C3B-0A9E-4B8D-9C7F-1E2D3C4B5A69",
        "1.5",
        "2026-12-08 10:00:00.000001+00",
    ];
    assert_eq!(
        found(&client, &statement, &values).await,
        [[
            "6f1d2c3b-0a9e-4b8d-9c7f-1e2d3c4b5a69",
            "1.50",
            "2026-12-08 10:00:00.000001+00"
        ]],
        "compared as a uuid, a numeric and a timestamptz"
    );
    // The text each value's output gives binds back to that value exactly.
    let rows = client.query(TEXTS, &[]).await.expect("the values' texts");
    assert_eq!(rows.len(), 2);
    for row in rows {
        let texts = texts(&row);
        let values: Vec<&str> = texts.iter().map(String::as_str).collect();
        let back = found(&client, &statement, &values).await;
        assert_eq!(back, [texts]);
    }
}
