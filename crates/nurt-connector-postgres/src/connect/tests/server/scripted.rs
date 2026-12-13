//! Dialing a server that is a script of bytes: its requests to log in, its ends and its silence.

use std::sync::Arc;
use std::time::Duration;

use connectors_testkit::Postgres;
use nurt_connector::ConnectorErrorKind;
use rcgen::generate_simple_self_signed;
use rustls::ServerConfig;
use rustls::crypto::aws_lc_rs;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time;
use tokio_rustls::TlsAcceptor;

use super::{configuration, dial, ends, trusting};
use crate::ConnectionConfig;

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
        .map_err(crate::connect::destination_failed("running"))
        .expect_err("a value that is not an integer");
    assert_eq!(unencodable.kind(), ConnectorErrorKind::Internal);
    assert_eq!(unencodable.code(), None);
    // A query that returns no row where one is asked for.
    let none = client
        .query_one("SELECT 1 WHERE false", &[])
        .await
        .map_err(crate::connect::destination_failed("running"))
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

    // A fatal alert, as a server that shares no protocol version sends, is named.
    let (port, server) = agreeing_then(b"\x15\x03\x03\x00\x02\x02\x46").await;
    let error = dial(&asked(port, true, &json!({})))
        .await
        .expect_err("a handshake the server ends with an alert");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some("tls_handshake_failed"));
    assert!(error.to_string().contains("ProtocolVersion"), "{error}");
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
