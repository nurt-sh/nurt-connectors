//! What Postgres's errors are to the engine: a kind and a code, and a message that holds no value.

use std::error::Error as _;

use nurt_connector::{ConnectorError, ConnectorErrorKind};
use tokio_postgres::Error;

/// The code of a connection that was lost, or never made, or ended by the server.
pub(crate) const CONNECTION_LOST: &str = "connection_lost";
/// The code of a transaction the server aborted so that another could go on.
pub(crate) const SERIALIZATION_FAILED: &str = "serialization_failed";
/// The code of a transaction the server aborted to break a deadlock.
pub(crate) const DEADLOCK: &str = "deadlock";
/// The code of a statement that waited for a lock longer than the session allows.
pub(crate) const LOCK_TIMEOUT: &str = "lock_timeout";
/// The code of a server whose disk is full.
pub(crate) const DISK_FULL: &str = "disk_full";
/// The code of a server that holds as many connections as it allows.
pub(crate) const TOO_MANY_CONNECTIONS: &str = "too_many_connections";
/// The code of a statement that ran longer than the session allows.
pub(crate) const STATEMENT_TIMEOUT: &str = "statement_timeout";
/// The code of a login the server refused.
pub(crate) const LOGIN_FAILED: &str = "login_failed";
/// The code of a server that asked for a way of logging in the configuration does not allow.
pub(crate) const LOGIN_METHOD_REFUSED: &str = "login_method_refused";
/// The code of a statement the role is not allowed.
pub(crate) const PERMISSION_DENIED: &str = "permission_denied";
/// The code of a database that does not exist.
pub(crate) const DATABASE_MISSING: &str = "database_missing";
/// The code of a schema that does not exist.
pub(crate) const SCHEMA_MISSING: &str = "schema_missing";
/// The code of a value the server refused, or a constraint it broke.
pub(crate) const VALUE_REFUSED: &str = "value_refused";
/// The code of a server certificate that does not verify.
pub(crate) const TLS_UNTRUSTED: &str = "tls_untrusted";
/// The code of a server that offers no TLS where the configuration requires it.
pub(crate) const TLS_UNAVAILABLE: &str = "tls_unavailable";

/// `error` as the connector's error for `what` was being done, which the message starts with.
///
/// The message is `what`, then the SQLSTATE and Postgres's own message text. It never holds the
/// `DETAIL` field, which quotes row values, nor any parameter, and no source is attached, since
/// a driver error's `Debug` holds both.
pub(crate) fn failed(what: &'static str) -> impl Fn(Error) -> ConnectorError {
    move |error| match error.as_db_error() {
        Some(db) => classified(what, Some(db.code().code()), db.message()),
        None => classified(what, None, &described(&error)),
    }
}

/// What a driver error that is not the server's says of itself: its own line and its cause,
/// which for a failed login or a lost connection is an operating system's or the driver's text.
pub(super) fn described(error: &Error) -> String {
    match error.source() {
        Some(source) => format!("{error}: {source}"),
        None => error.to_string(),
    }
}

/// The error for `what` that the server answered `sqlstate` and `text` to, or, with no SQLSTATE,
/// that the connection failed with `text`.
pub(super) fn classified(what: &str, sqlstate: Option<&str>, text: &str) -> ConnectorError {
    let (kind, code) = match sqlstate {
        None => (ConnectorErrorKind::Transient, Some(CONNECTION_LOST)),
        Some(state) => match (state, state.get(..2).unwrap_or_default()) {
            ("57P01" | "57P02" | "57P03", _) | (_, "08") => {
                (ConnectorErrorKind::Transient, Some(CONNECTION_LOST))
            }
            ("40001", _) => (ConnectorErrorKind::Transient, Some(SERIALIZATION_FAILED)),
            ("40P01", _) => (ConnectorErrorKind::Transient, Some(DEADLOCK)),
            ("55P03", _) => (ConnectorErrorKind::Transient, Some(LOCK_TIMEOUT)),
            ("53100", _) => (ConnectorErrorKind::Transient, Some(DISK_FULL)),
            ("53300", _) => (ConnectorErrorKind::Transient, Some(TOO_MANY_CONNECTIONS)),
            ("57014", _) => (ConnectorErrorKind::Transient, Some(STATEMENT_TIMEOUT)),
            (_, "28") => (ConnectorErrorKind::Auth, Some(LOGIN_FAILED)),
            ("42501", _) => (ConnectorErrorKind::Config, Some(PERMISSION_DENIED)),
            ("3D000", _) => (ConnectorErrorKind::Config, Some(DATABASE_MISSING)),
            ("3F000", _) => (ConnectorErrorKind::Config, Some(SCHEMA_MISSING)),
            (_, "22" | "23") => (ConnectorErrorKind::Data, Some(VALUE_REFUSED)),
            _ => (ConnectorErrorKind::Internal, None),
        },
    };
    let message = match sqlstate {
        Some(state) => format!("{what}: {state}: {text}"),
        None => format!("{what}: {text}"),
    };
    let error = ConnectorError::new(kind, message);
    match code {
        Some(code) => error.with_code(code),
        None => error,
    }
}
