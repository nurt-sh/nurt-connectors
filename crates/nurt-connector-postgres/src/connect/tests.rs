use nurt_connector::ConnectorErrorKind::{Auth, Config, Data, Internal, Transient};

use super::errors::classified;

#[test]
fn the_sqlstate_map() {
    let table = [
        (None, Transient, Some("connection_lost")),
        (Some("08000"), Transient, Some("connection_lost")),
        (Some("08006"), Transient, Some("connection_lost")),
        (Some("57P01"), Transient, Some("connection_lost")),
        (Some("57P02"), Transient, Some("connection_lost")),
        (Some("57P03"), Transient, Some("connection_lost")),
        (Some("40001"), Transient, Some("serialization_failed")),
        (Some("40P01"), Transient, Some("deadlock")),
        (Some("55P03"), Transient, Some("lock_timeout")),
        (Some("53100"), Transient, Some("disk_full")),
        (Some("53300"), Transient, Some("too_many_connections")),
        (Some("57014"), Transient, Some("statement_timeout")),
        (Some("28000"), Auth, Some("login_failed")),
        (Some("28P01"), Auth, Some("login_failed")),
        (Some("42501"), Config, Some("permission_denied")),
        (Some("3D000"), Config, Some("database_missing")),
        (Some("3F000"), Config, Some("schema_missing")),
        (Some("22001"), Data, Some("value_refused")),
        (Some("22P02"), Data, Some("value_refused")),
        (Some("23505"), Data, Some("value_refused")),
        (Some("23502"), Data, Some("value_refused")),
        (Some("42P01"), Internal, None),
        (Some("40002"), Internal, None),
        (Some("57P04"), Internal, None),
        (Some("53200"), Internal, None),
        (Some("X"), Internal, None),
    ];
    for (sqlstate, kind, code) in table {
        let error = classified("running a statement", sqlstate, "the text");
        assert_eq!(error.kind(), kind, "{sqlstate:?}");
        assert_eq!(error.code(), code, "{sqlstate:?}");
    }
}

#[test]
fn a_message_starts_with_what_was_done_and_holds_the_state_and_the_text() {
    let error = classified("running a statement", Some("23505"), "duplicate key");
    assert_eq!(
        error.to_string(),
        "running a statement: 23505: duplicate key"
    );
    let error = classified("connecting", None, "connection closed");
    assert_eq!(error.to_string(), "connecting: connection closed");
}
