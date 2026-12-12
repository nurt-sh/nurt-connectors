pub(crate) mod server;

use futures_util::FutureExt as _;
use nurt_connector::ConnectorErrorKind;
use nurt_connector::ConnectorErrorKind::{Auth, Config, Data, Internal, Transient};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::errors::{Failure, Objects, Whose, classify, source_transient};
use super::{Dialer, Purpose};
use crate::ConnectionConfig;

fn server<'a>(sqlstate: &'a str, message: &'a str) -> Failure<'a> {
    Failure::Server {
        sqlstate,
        message,
        objects: Objects::default(),
    }
}

/// The destination's map of the server's refusals: each `SQLSTATE`'s kind and code.
fn sqlstate_map() -> Vec<(&'static str, ConnectorErrorKind, Option<&'static str>)> {
    vec![
        ("08000", Transient, Some("connection_lost")),
        ("08006", Transient, Some("connection_lost")),
        ("57P01", Transient, Some("connection_lost")),
        ("57P02", Transient, Some("connection_lost")),
        ("57P03", Transient, Some("connection_lost")),
        ("40001", Transient, Some("serialization_failed")),
        ("40P01", Transient, Some("deadlock")),
        ("55P03", Transient, Some("lock_timeout")),
        ("53100", Transient, Some("disk_full")),
        ("53300", Transient, Some("too_many_connections")),
        // Memory, the shared memory locks are kept in, or a limit the server is configured
        // with: what ends as the server's other sessions end their work.
        ("53000", Transient, Some("out_of_resources")),
        ("53200", Transient, Some("out_of_resources")),
        ("53400", Transient, Some("out_of_resources")),
        ("57014", Transient, Some("statement_timeout")),
        ("28000", Auth, Some("login_failed")),
        ("28P01", Auth, Some("login_failed")),
        // A privilege the role lacks is its credentials', as the SDK defines the code.
        ("42501", Auth, Some("permission_denied")),
        ("3D000", Config, Some("database_missing")),
        ("3F000", Config, Some("schema_missing")),
        ("22001", Data, Some("value_refused")),
        ("22P02", Data, Some("value_refused")),
        ("23505", Data, Some("value_refused")),
        ("23502", Data, Some("value_refused")),
        // A value past a limit of Postgres's own, as a key past an index's row size: the state
        // alone, since the rest of its class is what statements and schemas shape.
        ("54000", Data, Some("value_refused")),
        ("54001", Internal, None),
        ("54011", Internal, None),
        ("54023", Internal, None),
        // A server that takes no write, as a standby does until it is promoted.
        ("25006", Transient, Some("server_read_only")),
        // A statement sent into a transaction an earlier error aborted, which the driver lost.
        ("25P02", Transient, Some("transaction_aborted")),
        // A transaction past the timeout of a whole transaction a role or a database sets, on
        // Postgres 17 and later: a new attempt runs it again, as one past a statement's.
        ("25P04", Transient, Some("transaction_timeout")),
        ("25001", Internal, None),
        // A table a view or another object of the reader's depends on, which a swap or a drop
        // would take from under it.
        ("2BP01", Config, Some("table_has_dependents")),
        ("2B000", Internal, None),
        ("42P01", Internal, None),
        ("40002", Internal, None),
        ("57P04", Internal, None),
        ("P0001", Internal, None),
        ("X", Internal, None),
    ]
}

/// The destination's map, which is a connection's as it opens too: a connection's statements
/// write nothing, so a write refused is the server's, as the destination's is.
#[test]
fn the_sqlstate_map() {
    for whose in [Whose::Destination, Whose::Connection] {
        for (sqlstate, kind, code) in sqlstate_map() {
            let error = classify(whose, "running a statement", server(sqlstate, "the text"));
            assert_eq!(error.kind(), kind, "{whose:?} {sqlstate}");
            assert_eq!(error.code(), code, "{whose:?} {sqlstate}");
            assert_eq!(error.hint(), None, "{whose:?} {sqlstate}");
        }
    }
}

/// The source's map is the destination's but for a write the server refuses in a read-only
/// transaction.
///
/// Each of the source's transactions is read only, so the write is its own statement's, a read of
/// a view whose query writes, which every read meets again. It is `Config`, never retried, and its
/// hint says what to read instead.
#[test]
fn the_sources_map_is_the_destinations_but_for_a_write_refused() {
    for (sqlstate, kind, code) in sqlstate_map() {
        let error = classify(
            Whose::Source,
            "reading the rows",
            server(sqlstate, "the text"),
        );
        let expected = if sqlstate == "25006" {
            (
                Config,
                Some("view_writes"),
                Some("read a table, or a view whose query only reads"),
            )
        } else {
            (kind, code, None)
        };
        assert_eq!(
            (error.kind(), error.code(), error.hint()),
            expected,
            "{sqlstate}"
        );
        assert_eq!(
            source_transient(sqlstate),
            expected.0 == Transient,
            "{sqlstate}"
        );
    }
    // The server's words of a write it refuses name the statement, and no value.
    let error = classify(
        Whose::Source,
        "reading the rows",
        server(
            "25006",
            "cannot execute nextval() in a read-only transaction",
        ),
    );
    assert_eq!(
        error.to_string(),
        "reading the rows: 25006: cannot execute nextval() in a read-only transaction"
    );
}

/// A statement its connection kept prepared, refused for what it was prepared against, is stale.
///
/// A new attempt prepares it again: a value of the connector's own refused by a type it was bound
/// as, rows of types it was not prepared with, a statement that is gone. Every other refusal is
/// what it would be of a statement prepared for its one use.
#[test]
fn a_kept_statement_refused_for_what_it_was_prepared_against_is_stale() {
    use super::errors::{stale, stale_from};

    for (sqlstate, is_stale) in [
        ("0A000", true),
        ("26000", true),
        ("42804", true),
        ("22003", true),
        ("22P02", true),
        ("22001", true),
        ("22999", true),
        ("25P02", false),
        ("42P01", false),
        ("42703", false),
        ("23505", false),
        ("40001", false),
        ("55P03", false),
        ("57014", false),
        ("08006", false),
        ("0B000", false),
        ("XX000", false),
    ] {
        assert_eq!(stale(sqlstate), is_stale, "{sqlstate}");
        if !is_stale {
            continue;
        }
        // A data exception's words may quote a value, and are dropped as every such refusal's
        // are; the other classes' words name objects and conditions.
        let said = if sqlstate.starts_with("22") {
            "out of range: \"nurt-secret-value\""
        } else {
            "the server's own text"
        };
        let refused = classify(
            Whose::Destination,
            "running a statement",
            server(sqlstate, said),
        );
        let words = refused.to_string();
        let error = stale_from(refused);
        assert_eq!(error.kind(), Transient, "{sqlstate}");
        assert_eq!(error.code(), Some("statement_stale"), "{sqlstate}");
        assert!(
            error.to_string().starts_with("a statement kept prepared"),
            "{error}"
        );
        assert!(
            error.to_string().ends_with(&format!(": {words}")),
            "{error}"
        );
        assert!(
            !format!("{error:?}").contains("nurt-secret-value"),
            "{error:?}"
        );
    }
    // What a refusal holds beside its words, as a hint, stays with it.
    let hinted = nurt_connector::ConnectorError::internal("refused").with_hint("connect again");
    assert_eq!(stale_from(hinted).hint(), Some("connect again"));
}

/// A failure that is not the server's is retried only where the connection is what failed.
#[test]
fn a_failure_that_is_not_the_servers_is_retried_only_where_the_connection_failed() {
    let lost = classify(
        Whose::Destination,
        "running a statement",
        Failure::Lost("connection closed"),
    );
    assert_eq!(lost.kind(), Transient);
    assert_eq!(lost.code(), Some("connection_lost"));
    for text in [
        "error serializing parameter 1",
        "error deserializing column 2",
        "query returned an unexpected number of rows",
        "invalid configuration",
        "unexpected message from server",
        "error encoding message to server",
    ] {
        let driver = classify(
            Whose::Destination,
            "running a statement",
            Failure::Driver(text),
        );
        assert_eq!(driver.kind(), Internal, "{text}");
        assert_eq!(driver.code(), None, "{text}");
        assert_eq!(driver.to_string(), format!("running a statement: {text}"));
    }
}

#[test]
fn a_message_starts_with_what_was_done() {
    assert_eq!(
        classify(
            Whose::Connection,
            "connecting",
            Failure::Lost("connection closed")
        )
        .to_string(),
        "connecting: connection closed"
    );
    assert_eq!(
        classify(
            Whose::Destination,
            "inserting",
            server("23505", "duplicate key")
        )
        .to_string(),
        "inserting: 23505: duplicate key"
    );
}

#[test]
fn the_text_of_a_class_that_names_no_value_is_kept() {
    for sqlstate in [
        "08006", "0A000", "23505", "25P02", "2BP01", "40001", "42P01", "53100", "54000", "55P03",
        "57014", "58030",
    ] {
        let error = classify(
            Whose::Destination,
            "running",
            server(sqlstate, "the server's own text"),
        );
        assert_eq!(
            error.to_string(),
            format!("running: {sqlstate}: the server's own text")
        );
    }
}

#[test]
fn the_text_of_any_other_class_is_not() {
    for (sqlstate, condition) in [
        ("22P02", "invalid_text_representation"),
        ("22003", "numeric_value_out_of_range"),
        ("22999", "data_exception"),
        ("26000", "invalid_sql_statement_name"),
        ("28P01", "invalid_password"),
        ("28000", "invalid_authorization_specification"),
        ("3D000", "invalid_catalog_name"),
        ("3F000", "invalid_schema_name"),
        ("P0001", "raise_exception"),
        ("P0002", "plpgsql_error"),
        ("XX001", "internal_error"),
        ("99999", "error"),
        ("0B000", "error"),
    ] {
        let error = classify(
            Whose::Destination,
            "running",
            server(sqlstate, "invalid input syntax: \"nurt-secret-value\""),
        );
        assert_eq!(
            error.to_string(),
            format!("running: {sqlstate} {condition}")
        );
        assert!(!format!("{error:?}").contains("nurt-secret-value"));
    }
}

/// A server words its refusal of a login with the role or the database the connection logs in
/// as, which are parts of a connection string: only the condition is told, and the grant a role
/// lacks to connect.
#[test]
fn a_refused_login_is_told_by_its_condition_alone() {
    for (sqlstate, kind, code, said) in [
        (
            "53300",
            Transient,
            Some("too_many_connections"),
            "53300 too_many_connections",
        ),
        (
            "55000",
            Internal,
            None,
            "55000 object_not_in_prerequisite_state",
        ),
        (
            "57P03",
            Transient,
            Some("connection_lost"),
            "57P03 cannot_connect_now",
        ),
        (
            "08P01",
            Transient,
            Some("connection_lost"),
            "08P01 connection_exception",
        ),
        (
            "28P01",
            Auth,
            Some("login_failed"),
            "28P01 invalid_password",
        ),
        (
            "42501",
            Auth,
            Some("permission_denied"),
            "42501 insufficient_privilege: the role the connection logs in as lacks CONNECT on \
             the database",
        ),
    ] {
        let error = classify(Whose::Connection, "connecting", Failure::Refused(sqlstate));
        assert_eq!(error.to_string(), format!("connecting: {said}"));
        assert_eq!(error.kind(), kind, "{sqlstate}");
        assert_eq!(error.code(), code, "{sqlstate}");
        // Only the grant the role lacks has a mend the connector can name.
        let hint = (sqlstate == "42501").then_some("grant the role CONNECT on the database");
        assert_eq!(error.hint(), hint, "{sqlstate}");
    }
}

/// The conditions of a value past a limit, a server that takes no write and a table others
/// depend on are named where their text is not kept.
#[test]
fn a_limit_a_standby_and_a_dependent_are_named() {
    for (sqlstate, condition) in [
        ("25006", "read_only_sql_transaction"),
        ("2BP01", "dependent_objects_still_exist"),
        ("54000", "program_limit_exceeded"),
    ] {
        let error = classify(Whose::Connection, "connecting", Failure::Refused(sqlstate));
        assert_eq!(
            error.to_string(),
            format!("connecting: {sqlstate} {condition}")
        );
    }
}

#[test]
fn the_objects_a_server_names_are_kept_and_nothing_else() {
    let error = classify(
        Whose::Destination,
        "running",
        Failure::Server {
            sqlstate: "22001",
            message: "value too long for type character varying(3): \"nurt-secret-value\"",
            objects: Objects {
                schema: Some("public"),
                table: Some("t"),
                column: Some("c"),
                constraint: None,
                datatype: Some("varchar"),
            },
        },
    );
    assert_eq!(
        error.to_string(),
        "running: 22001 string_data_right_truncation; schema \"public\", table \"t\", column \"c\", data type \"varchar\""
    );
    // Each is quoted as the SDK quotes a name: a run of spaces is told, as one of its spaces.
    let error = classify(
        Whose::Destination,
        "running",
        Failure::Server {
            sqlstate: "22001",
            message: "value too long for type character varying(3)",
            objects: Objects {
                schema: None,
                table: Some("a  b"),
                column: None,
                constraint: Some("k\"…"),
                datatype: None,
            },
        },
    );
    assert_eq!(
        error.to_string(),
        r#"running: 22001 string_data_right_truncation; table "a \u{20}b", constraint "k\"\u{2026}""#
    );
}

#[tokio::test]
async fn a_socket_is_tuned_to_notice_a_peer_that_is_gone() {
    use socket2::SockRef;
    use tokio::net::TcpStream;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("an address").port();
    let stream = TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("a connection");
    super::tune(&stream).expect("a tuned socket");
    assert!(stream.nodelay().expect("nodelay"));
    let socket = SockRef::from(&stream);
    assert!(socket.keepalive().expect("keepalive"));
    assert_eq!(
        socket.tcp_keepalive_time().expect("a time"),
        super::KEEPALIVE_IDLE
    );
    assert_eq!(
        socket.tcp_keepalive_interval().expect("an interval"),
        super::KEEPALIVE_INTERVAL
    );
    #[cfg(target_os = "linux")]
    assert_eq!(
        socket.tcp_user_timeout().expect("a user timeout"),
        Some(super::USER_TIMEOUT)
    );
}

/// A dialer of the server at `port` of the loopback address, configured with `fields` beside it,
/// over TLS that trusts any certificate.
fn dialer(port: u16, fields: Value) -> Dialer {
    let mut config = json!({
        "host": "127.0.0.1", "port": port, "tls": { "mode": "require" },
    });
    let (Some(object), Value::Object(fields)) = (config.as_object_mut(), fields) else {
        panic!("a configuration's fields are an object");
    };
    object.extend(fields);
    let config: ConnectionConfig = serde_json::from_value(config).expect("a configuration");
    Dialer::new(&config).expect("a dialer")
}

fn purpose() -> Purpose {
    Purpose {
        application_name: "nurt-postgres-destination",
        search_path: "public".to_owned(),
        read_only: false,
        row_security: true,
    }
}

#[tokio::test]
async fn a_connection_without_a_user_is_refused_before_anything_is_dialed() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("an address").port();
    let error = dialer(port, json!({ "password": "hunter2" }))
        .dial(&purpose())
        .await
        .expect_err("a connection needs a user");
    assert_eq!(error.kind(), Config);
    assert_eq!(error.code(), Some("connection_missing"));
    assert_eq!(error.to_string(), "the connection needs a user");
    assert!(
        listener.accept().now_or_never().is_none(),
        "the server was dialed"
    );
}

#[tokio::test]
async fn a_server_that_cannot_be_reached_is_a_lost_connection() {
    // A port that was free a moment ago, which nothing listens on now.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("an address").port();
    drop(listener);
    let error = dialer(port, json!({ "user": "u", "password": "hunter2" }))
        .dial(&purpose())
        .await
        .expect_err("nothing listens");
    assert_eq!(error.kind(), Transient);
    assert_eq!(error.code(), Some("connection_lost"));
    assert_eq!(
        error.to_string(),
        "connecting: the server could not be reached"
    );
}

/// A backend whose client is gone ends at its next check, and with it the locks it holds, where
/// it would otherwise run its statement to the end.
#[test]
fn a_session_has_its_client_checked_every_five_seconds() {
    assert_eq!(super::CLIENT_CHECK_MILLISECONDS, 5_000);
}

/// The server that cannot check a session's client refuses the setting as one that cannot be
/// made, and the session goes on without it; any other refusal of it, or a lost connection,
/// fails the dial.
#[test]
fn a_server_that_cannot_check_the_client_is_gone_on_without() {
    use tokio_postgres::error::SqlState;

    assert!(super::unchecked(Some(&SqlState::INVALID_PARAMETER_VALUE)));
    for code in [
        SqlState::UNDEFINED_OBJECT,
        SqlState::INSUFFICIENT_PRIVILEGE,
        SqlState::ADMIN_SHUTDOWN,
        SqlState::QUERY_CANCELED,
    ] {
        assert!(!super::unchecked(Some(&code)), "{code:?}");
    }
    assert!(!super::unchecked(None));
}

#[test]
fn only_a_utf8_server_is_used() {
    super::utf8("UTF8").expect("UTF-8");
    for encoding in ["SQL_ASCII", "LATIN1", "EUC_JP", ""] {
        let error = super::utf8(encoding).expect_err("not UTF-8");
        assert_eq!(error.kind(), Config, "{encoding}");
        assert_eq!(error.code(), Some("server_encoding_unsupported"));
        assert!(error.to_string().contains(encoding), "{error}");
    }
}
