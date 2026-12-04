//! The tests of dialing that need a server: the testkit's, which they skip where none can run.

use std::{fs, sync::Arc, time::Duration};

use connectors_testkit::{Database, Postgres};
use nurt_connector::{ConnectorError, ConnectorErrorKind};
use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair, generate_simple_self_signed};
use rustls::{
    ServerConfig,
    crypto::aws_lc_rs,
    pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _},
    net::TcpListener,
    task::JoinHandle,
    time,
};
use tokio_rustls::TlsAcceptor;

use super::{Dialer, Purpose, pool::Pool};
use crate::ConnectionConfig;

/// What a stub server came to, which it does within seconds or its client never reached it.
async fn ends<T>(stub: JoinHandle<T>) -> T {
    time::timeout(Duration::from_secs(10), stub)
        .await
        .expect("the stub's client reached it")
        .expect("the stub ends")
}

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

/// A connection of the role `database` made for a destination, over TLS that trusts the server.
pub(crate) async fn connected(database: &Database) -> tokio_postgres::Client {
    dial(&configuration(database, "localhost", &trusting(database)))
        .await
        .expect("a connection")
}

#[tokio::test]
async fn a_database_that_is_not_utf8_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let admin = database.admin().await;
    admin
        .batch_execute(
            "CREATE DATABASE ascii_text ENCODING 'SQL_ASCII' TEMPLATE template0 \
             LC_COLLATE 'C' LC_CTYPE 'C'",
        )
        .await
        .expect("a database of another encoding");
    let mut ascii = database.clone();
    ascii.name = "ascii_text".to_owned();
    let error = dial(&configuration(&ascii, "localhost", &trusting(&ascii)))
        .await
        .expect_err("a server that is not UTF-8");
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
        assert!(!text.contains(&database.user), "{text}");
        assert!(!text.contains(&database.name), "{text}");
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
    pool.get().await.expect("a connection").release().await;
    postgres.terminate(&database).await;
    let connection = pool.get().await.expect("a connection that answers");
    connection
        .query_one("SELECT 1", &[])
        .await
        .expect("an answer");
}

/// What a stub server read of the client after its request, if anything, in 500 milliseconds.
async fn converse<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S, request: &[u8]) -> Vec<u8> {
    let mut length = [0_u8; 4];
    stream.read_exact(&mut length).await.expect("a startup");
    let size = usize::try_from(u32::from_be_bytes(length)).expect("a size");
    stream
        .read_exact(&mut vec![0_u8; size - 4])
        .await
        .expect("a startup");
    stream.write_all(request).await.expect("a request");
    stream.flush().await.expect("a request");
    let mut sent = [0_u8; 256];
    match time::timeout(Duration::from_millis(500), stream.read(&mut sent)).await {
        Ok(Ok(count)) => sent[..count].to_vec(),
        _ => Vec::new(),
    }
}

/// A TLS server's side for the name `localhost`.
fn acceptor() -> TlsAcceptor {
    let certified =
        generate_simple_self_signed(vec!["localhost".to_owned()]).expect("a certificate");
    let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(
        certified.signing_key.serialize_der(),
    ));
    let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_no_client_auth()
        .with_single_cert(vec![certified.cert.der().clone()], key)
        .expect("a server configuration");
    TlsAcceptor::from(Arc::new(config))
}

/// A server that answers a startup with `request`, an authentication request, and says what the
/// client sent next, if anything.
///
/// It speaks TLS where `tls` is set.
async fn asking(request: Vec<u8>, tls: bool) -> (u16, JoinHandle<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("an address").port();
    let acceptor = tls.then(acceptor);
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("a client");
        let Some(acceptor) = acceptor else {
            return converse(&mut socket, &request).await;
        };
        let mut ssl_request = [0_u8; 8];
        socket
            .read_exact(&mut ssl_request)
            .await
            .expect("an SSLRequest");
        socket.write_all(b"S").await.expect("an answer");
        let mut stream = acceptor.accept(socket).await.expect("a handshake");
        converse(&mut stream, &request).await
    });
    (port, server)
}

fn asked(port: u16, tls: bool, login: &Value) -> ConnectionConfig {
    let mut config: ConnectionConfig = serde_json::from_value(json!({
        "host": "127.0.0.1", "port": port, "user": "u", "password": "secret-password",
        "tls": { "mode": if tls { "require" } else { "disable" } },
        "login": login,
    }))
    .expect("a configuration");
    config.allow_plaintext = !tls;
    config
}

/// An authentication request: `code`, and `rest` after it.
fn request(code: i32, rest: &[u8]) -> Vec<u8> {
    let mut bytes = vec![b'R'];
    bytes.extend(i32::try_from(8 + rest.len()).expect("short").to_be_bytes());
    bytes.extend(code.to_be_bytes());
    bytes.extend(rest);
    bytes
}

#[tokio::test]
async fn a_weak_login_is_refused_unless_allowed() {
    let cases = [
        ("allow_cleartext", request(3, b""), "login.allow_cleartext"),
        ("allow_md5", request(5, b"salt"), "login.allow_md5"),
    ];
    for tls in [false, true] {
        for (allow, bytes, setting) in &cases {
            let (port, server) = asking(bytes.clone(), tls).await;
            let error = dial(&asked(port, tls, &json!({})))
                .await
                .expect_err("a login the configuration does not allow");
            assert_eq!(error.kind(), ConnectorErrorKind::Auth, "{allow} tls {tls}");
            assert_eq!(
                error.code(),
                Some("login_method_refused"),
                "{allow} tls {tls}"
            );
            assert!(error.to_string().contains(setting), "{error}");
            for text in [error.to_string(), format!("{error:?}")] {
                assert!(!text.contains("secret-password"), "{text}");
            }
            assert!(
                ends(server).await.is_empty(),
                "the client answered a request that is refused: {allow} tls {tls}"
            );
        }
    }
}

#[tokio::test]
async fn a_weak_login_is_taken_where_allowed() {
    let cases = [
        (
            "allow_cleartext",
            request(3, b""),
            b"secret-password".as_slice(),
        ),
        ("allow_md5", request(5, b"salt"), b"md5".as_slice()),
    ];
    for tls in [false, true] {
        for (allow, bytes, sent) in &cases {
            let (port, server) = asking(bytes.clone(), tls).await;
            let config = asked(port, tls, &json!({ *allow: true }));
            let dialing = tokio::spawn(async move { dial(&config).await.map(|_| ()) });
            let answer = ends(server).await;
            dialing.abort();
            assert_eq!(answer.first(), Some(&b'p'), "{allow} tls {tls}");
            assert!(
                answer.windows(sent.len()).any(|window| window == *sent),
                "{allow} tls {tls}"
            );
        }
        // The other weak way stays refused.
        let (port, server) = asking(request(5, b"salt"), tls).await;
        let error = dial(&asked(port, tls, &json!({ "allow_cleartext": true })))
            .await
            .expect_err("md5 is not cleartext");
        assert_eq!(error.code(), Some("login_method_refused"));
        ends(server).await;
    }
}

#[tokio::test]
async fn a_login_that_is_not_the_protocols_is_an_internal_error() {
    let mut bytes = vec![b'R'];
    bytes.extend(i32::MAX.to_be_bytes());
    let (port, server) = asking(bytes, false).await;
    let error = dial(&asked(port, false, &json!({})))
        .await
        .expect_err("a message that is not the protocol's");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    assert_eq!(error.code(), None);
    ends(server).await;
}

#[tokio::test]
async fn a_server_that_ends_the_connection_is_a_transient_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("an address").port();
    let server = tokio::spawn(async move {
        // Accepts and ends the connection without a word.
        drop(listener.accept().await.expect("a client"));
    });
    let error = dial(&asked(port, false, &json!({})))
        .await
        .expect_err("a connection that ends");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient);
    assert_eq!(error.code(), Some("connection_lost"));
    assert!(error.to_string().starts_with("connecting: "), "{error}");
    assert!(
        error.to_string().len() > "connecting: xyzzy".len(),
        "{error}"
    );
    ends(server).await;
}

#[tokio::test]
async fn a_password_the_server_asks_for_and_the_configuration_lacks_is_an_auth_error() {
    let (port, server) = asking(request(3, b""), false).await;
    let mut config = asked(port, false, &json!({ "allow_cleartext": true }));
    config.password = None;
    let error = dial(&config).await.expect_err("no password to give");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth);
    assert_eq!(error.code(), Some("login_failed"));
    ends(server).await;
}

#[tokio::test]
async fn a_pool_hands_a_returned_connection_out_again() {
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
    first.release().await;
    let second = pool.get().await.expect("a connection");
    let again: i32 = second
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("a pid")
        .get(0);
    assert_eq!(pid, again, "a returned connection was not kept");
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

/// A database whose role the server asks to log in as `login` says, or `None` where the server
/// refuses to make one, after saying why.
async fn asked_for(postgres: &Postgres, login: connectors_testkit::Login) -> Option<Database> {
    match postgres.database_with(login).await {
        Ok(database) => Some(database),
        Err(reason) => {
            assert_eq!(login, connectors_testkit::Login::Md5, "{reason}");
            eprintln!("skipped, the server makes no role that logs in with MD5: {reason}");
            None
        }
    }
}

#[tokio::test]
async fn an_md5_role_is_refused_unless_allowed() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let Some(database) = asked_for(postgres, connectors_testkit::Login::Md5).await else {
        return;
    };
    let tls = trusting(&database);
    let mut config = configuration(&database, "localhost", &tls);
    let error = dial(&config).await.expect_err("an MD5 login not allowed");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth);
    assert_eq!(error.code(), Some("login_method_refused"));
    assert!(!error.to_string().contains(&database.password), "{error}");
    config.login.allow_md5 = true;
    let client = dial(&config).await.expect("an MD5 login that is allowed");
    client.query_one("SELECT 1", &[]).await.expect("an answer");
}

#[tokio::test]
async fn a_cleartext_role_is_refused_unless_allowed() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let Some(database) = asked_for(postgres, connectors_testkit::Login::Password).await else {
        return;
    };
    let tls = trusting(&database);
    let mut config = configuration(&database, "localhost", &tls);
    let error = dial(&config)
        .await
        .expect_err("a clear-text login not allowed");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth);
    assert_eq!(error.code(), Some("login_method_refused"));
    assert!(!error.to_string().contains(&database.password), "{error}");
    // MD5 being allowed is not clear-text being allowed.
    config.login.allow_md5 = true;
    assert_eq!(
        dial(&config).await.expect_err("still refused").code(),
        Some("login_method_refused")
    );
    config.login.allow_cleartext = true;
    let client = dial(&config)
        .await
        .expect("a clear-text login that is allowed");
    client.query_one("SELECT 1", &[]).await.expect("an answer");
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
        .map_err(super::errors::failed("running"))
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
        .map_err(super::errors::failed("running"))
        .expect_err("a table that is not there");
    assert!(error.to_string().contains("no_such_table"), "{error}");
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

#[tokio::test]
async fn a_failure_of_the_driver_is_not_retried() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = dial(&configuration(&database, "localhost", &trusting(&database)))
        .await
        .expect("a connection");
    // A parameter that cannot be encoded as the statement's type.
    let unencodable = client
        .query("SELECT $1::int4", &[&"not an integer"])
        .await
        .map_err(super::errors::failed("running"))
        .expect_err("a value that is not an integer");
    assert_eq!(unencodable.kind(), ConnectorErrorKind::Internal);
    assert_eq!(unencodable.code(), None);
    // A query that returns no row where one is asked for.
    let none = client
        .query_one("SELECT 1 WHERE false", &[])
        .await
        .map_err(super::errors::failed("running"))
        .expect_err("no row");
    assert_eq!(none.kind(), ConnectorErrorKind::Internal);
    assert_eq!(none.code(), None);
    // The connection is not what failed, and still answers.
    client.query_one("SELECT 1", &[]).await.expect("an answer");
}

/// A server that agrees to TLS, then says `after` instead of a handshake.
async fn agreeing_then(after: &'static [u8]) -> (u16, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("an address").port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("a client");
        let mut request = [0_u8; 8];
        socket
            .read_exact(&mut request)
            .await
            .expect("an SSLRequest");
        socket.write_all(b"S").await.expect("an answer");
        socket.write_all(after).await.expect("a reply");
        // Holds the connection until the client has answered, or ends it where there is nothing.
        if !after.is_empty() {
            time::sleep(Duration::from_millis(500)).await;
        }
    });
    (port, server)
}

#[tokio::test]
async fn a_handshake_the_server_ends_is_told_from_one_the_connection_fails() {
    let (port, server) = agreeing_then(b"\x16\x03\x03\x00\x05garbage").await;
    let error = dial(&asked(port, true, &json!({})))
        .await
        .expect_err("a handshake that is not TLS's");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("tls_handshake_failed"));
    ends(server).await;

    // The connection ends under the handshake.
    let (port, server) = agreeing_then(b"").await;
    let mut config = asked(port, true, &json!({}));
    config.timeouts.connect = Duration::from_millis(200);
    let error = dial(&config)
        .await
        .expect_err("a handshake that does not come");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient);
    assert_eq!(error.code(), Some("connection_lost"));
    ends(server).await;
}

async fn backend_pid(client: &tokio_postgres::Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("a pid")
        .get(0)
}

#[tokio::test]
async fn a_dropped_connection_is_not_kept() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    let first = pool.get().await.expect("a connection");
    let pid = backend_pid(&first).await;
    drop(first);
    let second = pool.get().await.expect("a connection");
    assert_ne!(
        pid,
        backend_pid(&second).await,
        "a dropped connection was kept"
    );
}

#[tokio::test]
async fn a_connection_in_a_transaction_is_not_released() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    for statements in ["BEGIN", "BEGIN; SELECT 1/0"] {
        let first = pool.get().await.expect("a connection");
        let pid = backend_pid(&first).await;
        // The second ends in a failed transaction, which the driver reports as an error.
        first.batch_execute(statements).await.ok();
        first.release().await;
        let second = pool.get().await.expect("a connection");
        assert_ne!(pid, backend_pid(&second).await, "{statements}");
        second.release().await;
    }
}

#[tokio::test]
async fn a_cancelled_write_is_not_committed_by_the_next_holder() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .admin()
        .await
        .batch_execute(&format!(
            "CREATE TABLE written (id int); GRANT ALL ON written TO \"{}\"",
            database.user
        ))
        .await
        .expect("a table");
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    let cancelled = {
        let pool = pool.clone();
        async move {
            let connection = pool.get().await.expect("a connection");
            connection
                .batch_execute("BEGIN")
                .await
                .expect("a transaction");
            connection
                .batch_execute("INSERT INTO written VALUES (1)")
                .await
                .expect("a write");
            // The batch that would end the transaction is never reached: the future is cancelled
            // where it waits, holding the connection.
            std::future::pending::<()>().await;
            connection.release().await;
        }
    };
    assert!(
        time::timeout(Duration::from_millis(300), cancelled)
            .await
            .is_err()
    );
    let next = pool.get().await.expect("a connection");
    // A COMMIT that finds a transaction open would commit the cancelled write.
    next.batch_execute("COMMIT").await.expect("a commit");
    let rows = database
        .admin()
        .await
        .query_one("SELECT count(*) FROM written", &[])
        .await
        .expect("a count");
    assert_eq!(
        rows.get::<_, i64>(0),
        0,
        "the cancelled write was committed"
    );
    next.release().await;
}

/// A server that accepts a login without a password and then never answers a thing.
async fn stalled() -> tokio_postgres::Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("an address").port();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("a client");
        let mut length = [0_u8; 4];
        socket.read_exact(&mut length).await.expect("a startup");
        let size = usize::try_from(u32::from_be_bytes(length)).expect("a size");
        socket
            .read_exact(&mut vec![0_u8; size - 4])
            .await
            .expect("a startup");
        socket
            .write_all(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0, b'Z', 0, 0, 0, 5, b'I'])
            .await
            .expect("a login");
        time::sleep(Duration::from_secs(60)).await;
    });
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("a stalled server");
    let mut config = tokio_postgres::Config::new();
    config
        .user("u")
        .ssl_mode(tokio_postgres::config::SslMode::Disable);
    let (client, connection) = config
        .connect_raw(stream, tokio_postgres::NoTls)
        .await
        .expect("a login");
    tokio::spawn(connection);
    client
}

#[tokio::test]
async fn a_pool_does_not_wait_on_an_idle_connection_that_never_answers() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut config = configuration(&database, "localhost", &trusting(&database));
    config.timeouts.connect = Duration::from_millis(500);
    let pool = Pool::new(
        Dialer::new(&config).expect("a dialer"),
        purpose(false),
        1.try_into().expect("one"),
    );
    pool.park(stalled().await);
    let started = time::Instant::now();
    let connection = pool.get().await.expect("a connection that answers");
    assert!(started.elapsed() < Duration::from_secs(10));
    connection
        .query_one("SELECT 1", &[])
        .await
        .expect("an answer");
}

#[tokio::test]
async fn a_password_of_any_characters_connects_through_the_fields_and_a_dsn() {
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};

    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let password = "p@ss/w%rd: \"q\" 'x' ü?#&=+";
    database
        .admin()
        .await
        .batch_execute(&format!(
            "ALTER ROLE \"{}\" PASSWORD '{}'",
            database.user,
            password.replace('\'', "''")
        ))
        .await
        .expect("a password");
    let tls = trusting(&database);
    let mut fields = configuration(&database, "localhost", &tls);
    fields.password = Some(nurt_connector::Secret::new(password.to_owned()));
    let from_dsn = |password: &str| -> ConnectionConfig {
        serde_json::from_value(json!({
            "dsn": format!(
                "postgres://{}:{}@localhost:{}/{}",
                database.user,
                utf8_percent_encode(password, NON_ALPHANUMERIC),
                database.port,
                database.name
            ),
            "tls": tls,
        }))
        .expect("a configuration")
    };
    for config in [fields, from_dsn(password)] {
        let client = dial(&config).await.expect("a connection");
        client.query_one("SELECT 1", &[]).await.expect("an answer");
    }
    // A wrong one of such characters is refused, and quoted nowhere.
    let wrong = "p@ss/w%rd: \"q\" 'y'";
    let error = dial(&from_dsn(wrong)).await.expect_err("a wrong password");
    assert_eq!(error.code(), Some("login_failed"));
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(
            !text.contains("p@ss") && !text.contains("w%rd") && !text.contains("w%25rd"),
            "{text}"
        );
    }
}

#[tokio::test]
async fn a_server_that_never_answers_is_given_up_on_within_the_connect_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("an address").port();
    let server = tokio::spawn(async move {
        // Accepts, and says nothing.
        let (socket, _) = listener.accept().await.expect("a client");
        time::sleep(Duration::from_secs(5)).await;
        drop(socket);
    });
    let mut config = asked(port, false, &json!({}));
    config.timeouts.connect = Duration::from_millis(300);
    let started = time::Instant::now();
    let error = dial(&config).await.expect_err("a server that is silent");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(error.kind(), ConnectorErrorKind::Transient);
    assert_eq!(error.code(), Some("connection_lost"));
    server.abort();
}

#[tokio::test]
async fn a_connection_that_ends_during_a_login_is_transient_where_a_password_was_asked_for() {
    // The server asks for `SCRAM`, and ends the connection where the client answers.
    let (port, server) = asking(request(10, b"SCRAM-SHA-256\0\0"), false).await;
    let error = dial(&asked(port, false, &json!({})))
        .await
        .expect_err("a login that ends");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient);
    assert_eq!(error.code(), Some("connection_lost"));
    ends(server).await;
}

#[tokio::test]
async fn a_driver_refusal_where_no_password_was_asked_for_is_not_a_login_failure() {
    // A login that needs no password, then a message that is not the protocol's at that point.
    let mut bytes = request(0, b"");
    bytes.extend([b'C', 0, 0, 0, 6, b'x', 0]);
    let (port, server) = asking(bytes, false).await;
    let error = dial(&asked(port, false, &json!({})))
        .await
        .expect_err("a message out of its place");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    assert_eq!(error.code(), None);
    ends(server).await;
}
