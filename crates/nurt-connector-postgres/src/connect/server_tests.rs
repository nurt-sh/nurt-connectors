//! The tests of dialing that need a server: the testkit's, which they skip where none can run.

use std::{fs, time::Duration};

use connectors_testkit::{Database, Postgres};
use nurt_connector::{ConnectorError, ConnectorErrorKind};
use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
    time,
};

use super::{Dialer, Purpose, pool::Pool};
use crate::ConnectionConfig;

fn purpose(read_only: bool) -> Purpose {
    Purpose {
        application_name: "nurt-postgres-destination",
        search_path: "public".to_owned(),
        read_only,
    }
}

/// The configuration that reaches `database` as `host`, with `tls` and `login` merged in.
fn configuration(database: &Database, host: &str, tls: &Value) -> ConnectionConfig {
    serde_json::from_value(json!({
        "host": host,
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": tls,
    }))
    .expect("a configuration")
}

fn trusting(database: &Database) -> Value {
    json!({ "ca": fs::read_to_string(&database.ca).expect("the CA file") })
}

async fn dial(config: &ConnectionConfig) -> Result<tokio_postgres::Client, ConnectorError> {
    Dialer::new(config)?.dial(&purpose(false)).await
}

async fn show(client: &tokio_postgres::Client, name: &str) -> String {
    let row = client
        .query_one(&format!("SHOW {name}"), &[])
        .await
        .expect("a setting");
    row.get(0)
}

#[tokio::test]
async fn verify_full_connects_with_the_servers_ca() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = dial(&configuration(&database, "localhost", &trusting(&database)))
        .await
        .expect("a connection");
    let row = client.query_one("SELECT 1", &[]).await.expect("an answer");
    assert_eq!(row.get::<_, i32>(0), 1);
    let encrypted: bool = client
        .query_one(
            "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
        .expect("the session's TLS")
        .get(0);
    assert!(encrypted, "the session is not encrypted");
}

#[tokio::test]
async fn the_default_mode_verifies() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    // No CA: the system's roots, which do not hold the testkit's.
    let error = dial(&configuration(&database, "localhost", &json!({})))
        .await
        .expect_err("an untrusted certificate");
    assert_eq!(error.code(), Some("tls_untrusted"));
}

#[tokio::test]
async fn an_unknown_ca_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let key = KeyPair::generate().expect("a key");
    let mut params = CertificateParams::new(Vec::new()).expect("parameters");
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let other = params.self_signed(&key).expect("a CA").pem();
    for mode in ["verify-full", "verify-ca"] {
        let error = dial(&configuration(
            &database,
            "localhost",
            &json!({ "ca": other, "mode": mode }),
        ))
        .await
        .expect_err("an unknown CA");
        assert_eq!(error.kind(), ConnectorErrorKind::Config, "{mode}");
        assert_eq!(error.code(), Some("tls_untrusted"), "{mode}");
    }
    let connected = dial(&configuration(
        &database,
        "localhost",
        &json!({ "ca": other, "mode": "require" }),
    ))
    .await;
    assert!(connected.is_ok(), "require trusts any certificate");
}

#[tokio::test]
async fn a_wrong_hostname_is_refused_under_verify_full_and_taken_under_verify_ca() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut full = trusting(&database);
    full["mode"] = json!("verify-full");
    let error = dial(&configuration(&database, "127.0.0.1", &full))
        .await
        .expect_err("a certificate for another name");
    assert_eq!(error.code(), Some("tls_untrusted"));
    let mut ca_only = trusting(&database);
    ca_only["mode"] = json!("verify-ca");
    dial(&configuration(&database, "127.0.0.1", &ca_only))
        .await
        .expect("verify-ca ignores the name");
}

#[tokio::test]
async fn plaintext_connects_only_where_allowed() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let refused = Dialer::new(&configuration(
        &database,
        "localhost",
        &json!({"mode": "disable"}),
    ))
    .expect_err("plaintext not allowed");
    assert_eq!(refused.code(), Some("plaintext_refused"));
    let mut config = configuration(&database, "localhost", &json!({"mode": "disable"}));
    config.allow_plaintext = true;
    let client = dial(&config).await.expect("a plain connection");
    let encrypted: bool = client
        .query_one(
            "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
        .expect("the session's TLS")
        .get(0);
    assert!(!encrypted);
}

#[tokio::test]
async fn a_server_without_tls_is_refused_where_tls_is_required() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("an address").port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("a client");
        let mut request = [0_u8; 8];
        socket
            .read_exact(&mut request)
            .await
            .expect("an SSLRequest");
        socket.write_all(b"N").await.expect("a refusal");
    });
    let config: ConnectionConfig = serde_json::from_value(json!({
        "host": "127.0.0.1", "port": port, "user": "u", "password": "p",
    }))
    .expect("a configuration");
    let error = dial(&config).await.expect_err("no TLS offered");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("tls_unavailable"));
    server.await.expect("the stub ends");
}

#[test]
fn unparsable_tls_material_is_refused_quoting_nothing() {
    let shaped = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
    let keyed = "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n";
    for tls in [
        json!({ "ca": shaped }),
        json!({ "client_cert": shaped, "client_key": keyed }),
    ] {
        let config: ConnectionConfig =
            serde_json::from_value(json!({ "host": "localhost", "tls": tls })).expect("a document");
        let error = Dialer::new(&config).expect_err("material that is not a certificate");
        assert_eq!(error.kind(), ConnectorErrorKind::Config);
        assert_eq!(error.code(), Some("tls_material_invalid"));
        assert!(!error.to_string().contains("AAAA"));
    }
}

#[tokio::test]
async fn a_wrong_password_is_an_auth_error_that_does_not_quote_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let password = "wr@ng/p%ss";
    let mut config = configuration(&database, "localhost", &trusting(&database));
    config.password = Some(nurt_connector::Secret::new(password.to_owned()));
    let error = dial(&config).await.expect_err("a refused login");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth);
    assert_eq!(error.code(), Some("login_failed"));
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(!text.contains(password), "{text}");
        assert!(!text.contains("wr@ng"), "{text}");
    }
}

#[tokio::test]
async fn a_session_is_set_as_its_purpose_says() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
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
    let writing = dialer.dial(&purpose(false)).await.expect("a connection");
    assert_eq!(show(&writing, "default_transaction_read_only").await, "off");
    // A schema's name is quoted: a name with a quote or a comma is one schema.
    let odd = Purpose {
        search_path: "a\"b,c".to_owned(),
        ..purpose(false)
    };
    let odd = dialer.dial(&odd).await.expect("a connection");
    assert_eq!(show(&odd, "search_path").await, "\"a\"\"b,c\"");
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
        .map_err(super::errors::failed("inserting"))
        .expect_err("a duplicate");
    assert_eq!(error.kind(), ConnectorErrorKind::Data);
    assert_eq!(error.code(), Some("value_refused"));
    assert!(error.to_string().starts_with("inserting: 23505: "));
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(!text.contains("secret-row"), "{text}");
    }
}

#[tokio::test]
async fn a_pool_hands_out_no_more_than_its_size() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 2.try_into().expect("two"));
    let first = pool.get().await.expect("a first");
    let _second = pool.get().await.expect("a second");
    let waiting = time::timeout(Duration::from_millis(300), pool.get()).await;
    assert!(waiting.is_err(), "a third connection was handed out");
    drop(first);
    let third = time::timeout(Duration::from_secs(10), pool.get())
        .await
        .expect("a place after one is dropped")
        .expect("a connection");
    third.query_one("SELECT 1", &[]).await.expect("an answer");
}

#[tokio::test]
async fn a_pool_does_not_hand_out_a_dead_connection() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    drop(pool.get().await.expect("a connection"));
    postgres.terminate(&database).await;
    let connection = pool.get().await.expect("a connection that answers");
    connection
        .query_one("SELECT 1", &[])
        .await
        .expect("an answer");
}

#[tokio::test]
async fn a_pool_does_not_keep_a_broken_connection() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    let first = pool.get().await.expect("a connection");
    let pid: i32 = first
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("a pid")
        .get(0);
    first.broken();
    let second = pool.get().await.expect("a connection");
    let again: i32 = second
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("a pid")
        .get(0);
    assert_ne!(pid, again, "a broken connection was handed out again");
}
