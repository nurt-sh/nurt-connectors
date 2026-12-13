//! The source against a server, the testkit's, which these skip where none can run: what its
//! connect does at the edges the public surface cannot reach.

use connectors_testkit::Postgres;
use nurt_connector::codes::LIMIT_EXCEEDED;
use nurt_connector::{ConnectorErrorKind, LimitExceeded, SourceConnector};
use serde_json::json;

use tokio_postgres::error::SqlState;

use super::super::catalog::tests::server::config;
use super::super::{PostgresSource, purpose};
use crate::connect::Dialer;
use crate::connect::tests::server::connected;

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
    let exceeded = LimitExceeded::new("catalog streams", 2_u64, 3_u64);
    assert_eq!(error.limit(), Some(exceeded), "{error}");
    assert_eq!(
        error.to_string(),
        "schemas: catalog streams is 3, over the limit of 2"
    );
    assert_eq!(error.hint(), Some("list fewer schemas in schemas"));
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

/// A source's session reads a table whole or not at all: where row-level security would filter
/// what it reads, as under a policy added after the source connected, the read is refused.
#[tokio::test]
async fn a_read_row_security_would_filter_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let owner = postgres.database().await;
    owner
        .execute("CREATE TABLE kept (owner_name text); INSERT INTO kept VALUES ('nobody')")
        .await;
    let database = owner.grantee().await;
    owner
        .execute(&format!("GRANT SELECT ON kept TO \"{}\"", database.user))
        .await;
    let config = config(&database, json!({}));
    let dialer = Dialer::new(&config.connection).expect("a dialer");
    let session = dialer.dial(&purpose()).await.expect("a session");
    let rows = session.query("SELECT * FROM public.kept", &[]).await;
    assert_eq!(rows.expect("a whole read").len(), 1);
    owner
        .execute(
            "ALTER TABLE kept ENABLE ROW LEVEL SECURITY; \
             CREATE POLICY mine ON kept USING (owner_name = current_user)",
        )
        .await;
    let refused = session
        .query("SELECT * FROM public.kept", &[])
        .await
        .expect_err("a read the policy would filter");
    assert_eq!(
        refused.code(),
        Some(&SqlState::INSUFFICIENT_PRIVILEGE),
        "{refused}"
    );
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
