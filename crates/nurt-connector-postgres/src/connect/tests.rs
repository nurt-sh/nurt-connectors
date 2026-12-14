pub(crate) mod server;

use std::time::Duration;

use futures_util::FutureExt as _;
use nurt_connector::ConnectorErrorKind::{Auth, Config, Data, Internal, Transient};
use nurt_connector::{ConnectorError, ConnectorErrorKind};
use proptest::prelude::*;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::errors::{Failure, Objects, Whose, classify, source_transient};
use super::{Dialer, Liveness, Purpose};
use crate::ConnectionConfig;
use crate::tests::properties;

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
        // A statement past its timeout, or cancelled, as `pg_cancel_backend` cancels it: one
        // state, which only the server's words tell apart, and the SDK's code names both.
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
    let hinted = ConnectorError::internal("refused").with_hint("connect again");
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

/// The classes of `SQLSTATE` whose words a refusal keeps: those that name schema objects and
/// conditions, and no value.
const KEPT: [&str; 12] = [
    "08", "0A", "23", "25", "2B", "40", "42", "53", "54", "55", "57", "58",
];

/// Each class of Postgres's `SQLSTATE`s.
const CLASSES: [&str; 43] = [
    "00", "01", "02", "03", "08", "09", "0A", "0B", "0F", "0L", "0P", "0Z", "20", "21", "22", "23",
    "24", "25", "26", "27", "28", "2B", "2D", "2F", "34", "38", "39", "3B", "3D", "3F", "40", "42",
    "44", "53", "54", "55", "57", "58", "72", "F0", "HV", "P0", "XX",
];

/// What a refusal's words hold that no refusal may say: a value of the refused statement's.
const CANARY: &str = "nurt-canary-value";

/// Any `count` characters, past ASCII among them.
fn characters(count: usize) -> impl Strategy<Value = String> {
    prop::collection::vec(any::<char>(), count)
        .prop_map(|characters| characters.into_iter().collect())
}

/// A `SQLSTATE` of five characters: most often of a class of Postgres's, or a state the map names;
/// else of the characters a state is of, or of any, so that a class may end inside a character.
fn sqlstate() -> impl Strategy<Value = String> {
    let states: Vec<&str> = sqlstate_map()
        .into_iter()
        .map(|(state, _, _)| state)
        .collect();
    prop_oneof![
        3 => (prop::sample::select(CLASSES.to_vec()), "[0-9A-Z]{3}")
            .prop_map(|(class, rest)| format!("{class}{rest}")),
        1 => prop::sample::select(states).prop_map(ToOwned::to_owned),
        1 => "[0-9A-Z]{5}",
        1 => characters(5),
    ]
}

/// Whose statement a server refused.
fn whose() -> impl Strategy<Value = Whose> {
    prop::sample::select(vec![Whose::Connection, Whose::Destination, Whose::Source])
}

/// What `error` says: its message, its debug form, its hint and each cause beneath it.
fn said(error: &ConnectorError) -> String {
    let mut said = vec![
        error.to_string(),
        format!("{error:?}"),
        error.hint().unwrap_or_default().to_owned(),
    ];
    let mut cause = std::error::Error::source(error);
    while let Some(next) = cause {
        said.push(format!("{next} {next:?}"));
        cause = std::error::Error::source(next);
    }
    said.join(" ")
}

proptest! {
    #![proptest_config(properties(256))]

    /// A server's words are kept where its refusal's class names no value, and nowhere else: in
    /// no other class, nor in one of no class at all, does a word of them reach the error's
    /// message, its debug form, its hint or a cause.
    #[test]
    fn a_refusal_keeps_the_server_s_words_only_in_a_class_that_names_no_value(
        sqlstate in sqlstate(),
        whose in whose(),
        before in any::<String>(),
        after in any::<String>(),
    ) {
        let message = format!("{before}{CANARY}{after}");
        let error = classify(whose, "running a statement", server(&sqlstate, &message));
        let class: String = sqlstate.chars().take(2).collect();
        let kept = KEPT.contains(&class.as_str());
        prop_assert_eq!(said(&error).contains(CANARY), kept, "{:?}: {}", sqlstate, said(&error));
    }

    /// Any `SQLSTATE` of any statement is classified by a kind and a code its words do not
    /// change, as where it refused a login: a code wherever the kind is not `Internal`, and none
    /// where it is; and the source retries exactly what it classifies as `Transient`.
    #[test]
    fn every_sqlstate_is_classified_by_a_kind_and_a_code_its_words_do_not_change(
        sqlstate in sqlstate(),
        whose in whose(),
        message in any::<String>(),
    ) {
        let error = classify(whose, "running a statement", server(&sqlstate, &message));
        let classified = (error.kind(), error.code());
        let wordless = classify(whose, "running a statement", server(&sqlstate, ""));
        prop_assert_eq!(classified, (wordless.kind(), wordless.code()), "{:?}", sqlstate);
        let refused = classify(whose, "connecting", Failure::Refused(&sqlstate));
        prop_assert_eq!(classified, (refused.kind(), refused.code()), "{:?}", sqlstate);
        prop_assert_eq!(error.code().is_some(), error.kind() != Internal, "{:?}", sqlstate);
        if whose == Whose::Source {
            prop_assert_eq!(source_transient(&sqlstate), error.kind() == Transient);
        }
    }

    /// Every state of class `22`, a data exception, and of class `23`, a constraint a value broke,
    /// is the server's refusal of a value, `Data` coded `value_refused`, of any statement.
    #[test]
    fn every_state_of_classes_22_and_23_is_a_value_refused(
        class in prop::sample::select(vec!["22", "23"]),
        rest in prop_oneof!["[0-9A-Z]{3}", characters(3)],
        whose in whose(),
    ) {
        let sqlstate = format!("{class}{rest}");
        let error = classify(whose, "running a statement", server(&sqlstate, "the words"));
        prop_assert_eq!(
            (error.kind(), error.code()),
            (Data, Some("value_refused")),
            "{:?}",
            sqlstate
        );
    }
}

#[tokio::test]
async fn a_socket_is_tuned_to_notice_a_peer_that_is_gone() {
    use socket2::SockRef;
    use tokio::net::TcpStream;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("an address").port();
    for silence in [120, 10] {
        let stream = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("a connection");
        let liveness = Liveness::of(Duration::from_secs(silence));
        super::tune(&stream, liveness).expect("a tuned socket");
        assert!(stream.nodelay().expect("nodelay"));
        let socket = SockRef::from(&stream);
        assert!(socket.keepalive().expect("keepalive"));
        let tuned = Liveness {
            idle: socket.tcp_keepalive_time().expect("a time"),
            interval: socket.tcp_keepalive_interval().expect("an interval"),
            probes: socket.tcp_keepalive_retries().expect("a count of probes"),
            unacknowledged: liveness.unacknowledged,
        };
        assert_eq!(tuned, liveness, "{silence}s");
        #[cfg(target_os = "linux")]
        assert_eq!(
            socket.tcp_user_timeout().expect("a user timeout"),
            Some(liveness.unacknowledged),
            "{silence}s"
        );
    }
}

/// An idle connection's last probe falls at the silence the configuration bears, or before it,
/// in the whole seconds the systems count probes in, and data unacknowledged for it ends one: a
/// silent network ends a connection within it, whether the connector waits or writes.
#[test]
fn a_silent_network_ends_a_connection_within_its_silence_either_way() {
    let of = |seconds| Liveness::of(Duration::from_secs(seconds));
    let liveness = |idle, interval, unacknowledged| Liveness {
        idle: Duration::from_secs(idle),
        interval: Duration::from_secs(interval),
        probes: 4,
        unacknowledged: Duration::from_secs(unacknowledged),
    };
    assert_eq!(of(120), liveness(60, 15, 120), "the default");
    assert_eq!(of(10), liveness(5, 1, 10));
    assert_eq!(of(8), liveness(4, 1, 8), "the least");
    assert_eq!(of(8 * 3600), liveness(4 * 3600, 3600, 8 * 3600), "the most");
    for seconds in [8, 9, 10, 13, 120, 121, 8 * 3600] {
        let liveness = of(seconds);
        let last = liveness.idle + liveness.interval * liveness.probes;
        assert!(last <= liveness.unacknowledged, "{seconds}s: {last:?}");
    }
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
