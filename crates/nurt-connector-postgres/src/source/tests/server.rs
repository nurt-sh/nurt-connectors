//! The source against a server, the testkit's, which these skip where none can run: what its
//! connect does at the edges the public surface cannot reach.

use connectors_testkit::Postgres;
use nurt_connector::{ConnectorErrorKind, SourceConnector};
use serde_json::json;

use super::super::PostgresSource;
use super::super::catalog::tests::server::config;
use crate::connect::tests::server::connected;
use crate::types::LIMIT_EXCEEDED;

/// With the streams a catalog holds lowered to 2, two tables connect and three are refused,
/// naming the way out.
#[tokio::test]
async fn a_catalog_past_the_limit_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = connected(&database).await;
    client
        .batch_execute("CREATE TABLE a (i integer); CREATE TABLE b (i integer)")
        .await
        .expect("two tables");
    let source = PostgresSource::connected(config(&database, json!({})), 2)
        .await
        .expect("two tables, at the limit");
    assert_eq!(source.streams.len(), 2);
    client
        .batch_execute("CREATE TABLE c (i integer)")
        .await
        .expect("a third table");
    let error = PostgresSource::connected(config(&database, json!({})), 2)
        .await
        .expect_err("three tables, past the limit");
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some(LIMIT_EXCEEDED), "{error}");
    let message = error.to_string();
    assert!(
        message.contains('3') && message.contains('2') && message.contains("schemas"),
        "{message}"
    );
    database.schema("empty").await;
    let narrowed = config(&database, json!({"schemas": ["empty"]}));
    PostgresSource::connected(narrowed, 2)
        .await
        .expect("a schema of no table");
    let source = PostgresSource::connect(
        config(&database, json!({})),
        &nurt_connector::ConnectContext::new(),
    )
    .await
    .expect("the engine's limit");
    assert_eq!(source.streams.len(), 3);
}

/// A configuration the connection or the engine refuses is refused before any connection.
#[tokio::test]
async fn a_refused_configuration_dials_nothing() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut wrong = config(&database, json!({"batch_rows": 1_048_577}));
    let error = PostgresSource::connected(wrong, 2)
        .await
        .expect_err("past the engine's limit");
    assert_eq!(error.code(), Some(LIMIT_EXCEEDED), "{error}");
    wrong = config(&database, json!({"tls": {"mode": "disable"}}));
    let error = PostgresSource::connected(wrong, 2)
        .await
        .expect_err("plaintext not allowed");
    assert_eq!(error.code(), Some("plaintext_refused"), "{error}");
}
