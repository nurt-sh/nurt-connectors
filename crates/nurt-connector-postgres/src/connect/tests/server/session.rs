//! What a session is set to, and what an error from the server keeps of what it said.

use std::time::Duration;

use connectors_testkit::Postgres;
use nurt_connector::ConnectorErrorKind;

use super::{configuration, dial, purpose, trusting};
use crate::connect::{Dialer, Purpose, check_client, verify};

#[tokio::test]
async fn a_database_that_is_not_utf8_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let admin = database.admin().await;
    let name = format!("{}_ascii", database.name);
    admin
        .batch_execute(&format!(
            "CREATE DATABASE \"{name}\" ENCODING 'SQL_ASCII' TEMPLATE template0 \
             LC_COLLATE 'C' LC_CTYPE 'C'"
        ))
        .await
        .expect("a database of another encoding");
    let mut ascii = database.clone();
    ascii.name.clone_from(&name);
    let dialed = dial(&configuration(&ascii, "localhost", &trusting(&ascii))).await;
    admin
        .batch_execute(&format!("DROP DATABASE \"{name}\""))
        .await
        .expect("the database is dropped");
    let error = dialed.expect_err("a server that is not UTF-8");
    assert_eq!(error.code(), Some("server_encoding_unsupported"));
    assert!(error.to_string().contains("SQL_ASCII"), "{error}");
}

async fn show(client: &tokio_postgres::Client, name: &str) -> String {
    let row = client
        .query_one(&format!("SHOW {name}"), &[])
        .await
        .expect("a setting");
    row.get(0)
}

#[tokio::test]
async fn a_session_is_set_as_its_purpose_says() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    // A database whose own defaults differ is set all the same.
    database
        .execute(&format!(
            "ALTER DATABASE \"{}\" SET bytea_output = 'escape'; \
             ALTER DATABASE \"{}\" SET quote_all_identifiers = on",
            database.name, database.name
        ))
        .await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let reading = dialer.dial(&purpose(true)).await.expect("a connection");
    assert_eq!(show(&reading, "search_path").await, "public");
    assert_eq!(show(&reading, "default_transaction_read_only").await, "on");
    assert_eq!(show(&reading, "TimeZone").await, "UTC");
    assert_eq!(
        show(&reading, "application_name").await,
        "nurt-postgres-destination"
    );
    assert_eq!(show(&reading, "statement_timeout").await, "30min");
    assert_eq!(show(&reading, "lock_timeout").await, "30s");
    assert_eq!(
        show(&reading, "idle_in_transaction_session_timeout").await,
        "5min"
    );
    assert_eq!(show(&reading, "standard_conforming_strings").await, "on");
    assert_eq!(show(&reading, "client_encoding").await, "UTF8");
    assert_eq!(show(&reading, "DateStyle").await, "ISO, MDY");
    assert_eq!(show(&reading, "IntervalStyle").await, "iso_8601");
    assert_eq!(show(&reading, "extra_float_digits").await, "3");
    assert_eq!(show(&reading, "bytea_output").await, "hex");
    assert_eq!(show(&reading, "quote_all_identifiers").await, "off");
    assert_eq!(show(&reading, "jit").await, "off");
    assert_eq!(
        show(&reading, "client_connection_check_interval").await,
        "5s"
    );
    assert_eq!(show(&reading, "row_security").await, "on");
    let writing = dialer.dial(&purpose(false)).await.expect("a connection");
    assert_eq!(show(&writing, "default_transaction_read_only").await, "off");
    let whole = Purpose {
        row_security: false,
        ..purpose(true)
    };
    let whole = dialer.dial(&whole).await.expect("a connection");
    assert_eq!(show(&whole, "row_security").await, "off");
    // A schema's name is quoted: a name with a quote or a comma is one schema.
    let odd = Purpose {
        search_path: "a\"b,c".to_owned(),
        ..purpose(false)
    };
    let odd = dialer.dial(&odd).await.expect("a connection");
    assert_eq!(show(&odd, "search_path").await, "\"a\"\"b,c\"");
}

/// The server's end of a session's socket is tuned as `timeouts.silence` says, two minutes by
/// default, as the server reads it back from the socket itself.
#[tokio::test]
async fn a_session_s_server_end_bears_a_silent_network_as_long_as_its_silence() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    for (silence, tuned) in [
        (120, ["60", "15", "4", "120000"]),
        (10, ["5", "1", "4", "10000"]),
    ] {
        let mut config = configuration(&database, "localhost", &trusting(&database));
        config.timeouts.silence = Duration::from_secs(silence);
        let session = Dialer::new(&config)
            .expect("a dialer")
            .dial(&purpose(true))
            .await
            .expect("a connection");
        let settings = [
            "tcp_keepalives_idle",
            "tcp_keepalives_interval",
            "tcp_keepalives_count",
            "tcp_user_timeout",
        ];
        for (setting, value) in settings.into_iter().zip(tuned) {
            assert_eq!(
                show(&session, setting).await,
                value,
                "{setting} of {silence}s"
            );
        }
    }
}

#[tokio::test]
async fn a_message_holds_no_detail() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = dial(&configuration(&database, "localhost", &trusting(&database)))
        .await
        .expect("a connection");
    client
        .batch_execute("CREATE TABLE t (id text PRIMARY KEY); INSERT INTO t VALUES ('secret-row')")
        .await
        .expect("a table");
    let error = client
        .batch_execute("INSERT INTO t VALUES ('secret-row')")
        .await
        .map_err(crate::connect::destination_failed("inserting"))
        .expect_err("a duplicate");
    assert_eq!(error.kind(), ConnectorErrorKind::Data);
    assert_eq!(error.code(), Some("value_refused"));
    assert!(error.to_string().starts_with("inserting: 23505: "));
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(!text.contains("secret-row"), "{text}");
    }
}

#[tokio::test]
async fn a_server_message_that_quotes_a_value_is_not_kept() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = dial(&configuration(&database, "localhost", &trusting(&database)))
        .await
        .expect("a connection");
    let error = client
        .batch_execute("SELECT 'nurt-secret-value'::int")
        .await
        .map_err(crate::connect::destination_failed("running"))
        .expect_err("text that is not an integer");
    assert_eq!(error.kind(), ConnectorErrorKind::Data);
    assert_eq!(
        error.to_string(),
        "running: 22P02 invalid_text_representation"
    );
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(!text.contains("nurt-secret-value"), "{text}");
    }
    // A class whose text names a schema object keeps it.
    let error = client
        .batch_execute("SELECT * FROM no_such_table")
        .await
        .map_err(crate::connect::destination_failed("running"))
        .expect_err("a table that is not there");
    assert!(error.to_string().contains("no_such_table"), "{error}");
}

/// A server that refuses the client check as one that cannot make it is gone on with, the check
/// not made, as it is refused here for a value out of its range.
///
/// A connection that is lost fails it.
#[tokio::test]
async fn a_client_check_the_server_refuses_is_gone_on_without() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = dial(&configuration(&database, "localhost", &trusting(&database)))
        .await
        .expect("a connection");
    check_client(&client, -1)
        .await
        .expect("a check the server refuses as invalid");
    assert_eq!(
        show(&client, "client_connection_check_interval").await,
        "5s",
        "the refused setting changed the check"
    );
    postgres.terminate(&database).await;
    let error = check_client(&client, 5_000)
        .await
        .expect_err("a connection that is gone");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("connection_lost"), "{error}");
}

/// A session whose bare names reach a schema other than the configured one, as a transaction
/// behind a pooler in transaction mode may, on a server connection the session's settings never
/// reached, is refused.
///
/// One that reaches none, its schema missing or not granted, is left to `check` and `open`,
/// which name the schema or the grant.
#[tokio::test]
async fn a_session_that_reaches_another_schema_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = dial(&configuration(&database, "localhost", &trusting(&database)))
        .await
        .expect("a connection");
    verify(&client, "public")
        .await
        .expect("the configured schema");
    client
        .batch_execute("SET search_path TO pg_catalog")
        .await
        .expect("another schema");
    let error = verify(&client, "public")
        .await
        .expect_err("a session that reaches another schema");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("search_path_overridden"));
    assert_eq!(
        error.hint(),
        Some("connect to the server directly, or through a pooler in session mode")
    );
    assert!(!error.to_string().contains("pg_catalog"), "{error}");
    assert!(!error.to_string().contains("public"), "{error}");
    client
        .batch_execute("SET search_path TO nurt_no_such_schema")
        .await
        .expect("a schema that is not there");
    verify(&client, "nurt_no_such_schema")
        .await
        .expect("a missing schema, which check names");
}

/// A write the server takes in no transaction, as a standby takes none until it is promoted, is
/// tried again.
#[tokio::test]
async fn a_write_a_server_does_not_take_is_tried_again() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = dial(&configuration(&database, "localhost", &trusting(&database)))
        .await
        .expect("a connection");
    let error = client
        .batch_execute("BEGIN READ ONLY; CREATE TABLE t (id int)")
        .await
        .map_err(crate::connect::destination_failed("creating"))
        .expect_err("a write in a read-only transaction");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient);
    assert_eq!(error.code(), Some("server_read_only"));
    assert!(
        error.to_string().starts_with("creating: 25006: "),
        "{error}"
    );
    assert_eq!(error.hint(), None);
}

/// A write the server refuses in a transaction of the source's, each read only, is the source's
/// own statement's, which every attempt would send again: `Config`, saying what to read instead.
#[tokio::test]
async fn a_write_refused_in_a_transaction_of_the_sources_is_its_own() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = dial(&configuration(&database, "localhost", &trusting(&database)))
        .await
        .expect("a connection");
    let error = client
        .batch_execute("BEGIN READ ONLY; CREATE TABLE t (id int)")
        .await
        .map_err(crate::connect::source_failed("creating"))
        .expect_err("a write in a read-only transaction");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("view_writes"));
    assert!(
        error.to_string().starts_with("creating: 25006: "),
        "{error}"
    );
    assert_eq!(
        error.hint(),
        Some("read a table, or a view whose query only reads")
    );
}

#[tokio::test]
async fn a_database_that_is_not_there_is_named_by_no_message() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut config = configuration(&database, "localhost", &trusting(&database));
    config.database = Some("nurt_no_such_database".to_owned());
    let error = dial(&config)
        .await
        .expect_err("a database that is not there");
    // The role may not connect to it, or it is not there: either is the server's refusal.
    assert!(
        matches!(error.code(), Some("database_missing" | "login_failed")),
        "{error}"
    );
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(!text.contains("nurt_no_such_database"), "{text}");
        assert!(!text.contains(&database.user), "{text}");
    }
}
