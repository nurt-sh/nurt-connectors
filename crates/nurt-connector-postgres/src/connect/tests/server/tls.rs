//! Dialing over TLS: what the connector verifies, and what it refuses.

use std::fs;

use connectors_testkit::{Database, Login, Postgres, Proxy};
use nurt_connector::ConnectorErrorKind;
use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair, generate_simple_self_signed};
use serde_json::json;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;

use super::{configuration, dial, ends, trusting};
use crate::ConnectionConfig;
use crate::connect::Dialer;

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
    // A CA is never silently unused: require trusts any certificate, so a CA has no part in it.
    let unused = Dialer::new(&configuration(
        &database,
        "localhost",
        &json!({ "ca": other, "mode": "require" }),
    ))
    .expect_err("a CA that require would not use");
    assert_eq!(unused.code(), Some("connection_ambiguous"));
    let connected = dial(&configuration(
        &database,
        "localhost",
        &json!({ "mode": "require" }),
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
    ends(server).await;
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

/// The configuration that reaches `database` by its role's certificate, `identity`, or by none,
/// verifying the server, with no password.
fn by_certificate(database: &Database, identity: Option<(String, String)>) -> ConnectionConfig {
    let mut tls = trusting(database);
    if let Some((certificate, key)) = identity {
        tls["client_cert"] = json!(certificate);
        tls["client_key"] = json!(key);
    }
    let mut config = configuration(database, "localhost", &tls);
    config.password = None;
    config
}

/// A role that logs in by certificate: a certificate the server's CA signed for its name logs
/// in; none, or one for another name, is a refused login; one the server does not trust ends
/// the TLS session at the server's word.
///
/// Under TLS 1.3 the server checks the client's certificate after the client's side of the
/// handshake is done, so its refusal is an alert the login's first read meets, which is no lost
/// connection to try again.
#[tokio::test]
async fn a_client_certificate_logs_in_where_the_server_trusts_it() {
    let Some(postgres) = Postgres::asking_for_certificates().await else {
        return;
    };
    let database = postgres
        .database_with(Login::Certificate)
        .await
        .expect("a role that logs in by certificate");
    let identity = |user: &str| {
        let made = postgres
            .client_certificate(user)
            .expect("a certificate of the CA of a server the testkit started");
        Some((made.certificate, made.key))
    };
    let client = dial(&by_certificate(&database, identity(&database.user)))
        .await
        .expect("a login by the role's certificate");
    let presented: String = client
        .query_one(
            "SELECT client_dn FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
        .expect("the session's TLS")
        .get(0);
    assert_eq!(presented, format!("/CN={}", database.user));
    for (identity, what) in [
        (None, "no certificate"),
        (
            identity("nurt_someone_else"),
            "a certificate for another role",
        ),
    ] {
        let error = dial(&by_certificate(&database, identity))
            .await
            .expect_err(what);
        assert_eq!(error.kind(), ConnectorErrorKind::Auth, "{what}: {error}");
        assert_eq!(error.code(), Some("login_failed"), "{what}: {error}");
    }
    let untrusted =
        generate_simple_self_signed(vec![database.user.clone()]).expect("a certificate");
    let identity = (untrusted.cert.pem(), untrusted.signing_key.serialize_pem());
    let error = dial(&by_certificate(&database, Some(identity)))
        .await
        .expect_err("a certificate the server's CA did not sign");
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("tls_handshake_failed"), "{error}");
    assert!(error.to_string().contains("UnknownCA"), "{error}");
    postgres.remove().await;
}

/// Channel binding binds a login to the certificate the connector sees, which through a proxy that
/// ends TLS and passes the login through is the proxy's, not the server's: the server refuses the
/// proof, whether the login prefers binding or requires it, `Auth` coded `login_failed`, so no
/// connection is made through a man in the middle; one with binding disabled logs in, as the
/// guide says a login through such a proxy must be.
#[tokio::test]
async fn a_login_bound_through_a_proxy_that_ends_tls_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::terminating(&database).await;
    let through = proxy.database();
    let binding = |mode: &str| -> ConnectionConfig {
        serde_json::from_value(json!({
            "host": through.host,
            "port": through.port,
            "database": through.name,
            "user": through.user,
            "password": through.password,
            "tls": { "ca": fs::read_to_string(&through.ca).expect("the proxy's CA") },
            "login": { "channel_binding": mode },
        }))
        .expect("a configuration")
    };
    for mode in ["prefer", "require"] {
        let error = dial(&binding(mode))
            .await
            .expect_err("a login bound to the proxy's certificate");
        assert_eq!(error.kind(), ConnectorErrorKind::Auth, "{mode}: {error}");
        assert_eq!(error.code(), Some("login_failed"), "{mode}: {error}");
    }
    let client = dial(&binding("disable"))
        .await
        .expect("a login that binds nothing");
    client.batch_execute("SELECT 1").await.expect("an answer");
}

#[test]
fn a_client_identity_that_parses_is_taken() {
    let certified = generate_simple_self_signed(vec!["client".to_owned()]).expect("a certificate");
    let config: ConnectionConfig = serde_json::from_value(json!({
        "host": "localhost",
        "tls": {
            "client_cert": certified.cert.pem(),
            "client_key": certified.signing_key.serialize_pem(),
        },
    }))
    .expect("a document");
    let dialer = Dialer::new(&config).expect("a dialer that presents the identity");
    assert!(format!("{dialer:?}").contains("Tls"));
}
