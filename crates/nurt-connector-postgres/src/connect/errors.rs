//! What Postgres's errors are to the engine: a kind and a code, and a message that holds no value.
//!
//! A server's message text can quote what it was given: a value that is not an integer, the
//! user a login failed for, the database that does not exist. So its text is kept only for the
//! classes of `SQLSTATE` whose messages name schema objects and conditions, which [`TEXT_CLASSES`]
//! lists, and every other class, and any class that is not listed, is described by its `SQLSTATE`
//! and the condition's name, with the identifiers of the schema objects the server names in
//! fields of their own. The `DETAIL`, `HINT` and `WHERE` fields are never kept, and no driver
//! error is attached as a cause, since its `Debug` holds them.
//!
//! A server's refusal of a login is worded with the role or the database the connection logs in
//! as, parts of a connection string, whatever its class: it is described by its `SQLSTATE` and
//! condition alone ([`Failure::Refused`]).
//!
//! Each mapper's name says whose error it builds: a connection's as it opens, for either role
//! ([`connection_failed`]), the destination's ([`destination_failed`]) or the source's
//! ([`source_failed`]). One refusal means one thing to the source and another to the others,
//! which [`Whose`] tells apart: a write the server refuses in a read-only transaction, `25006`.

use std::{error::Error as _, io};

use nurt_connector::codes::{PERMISSION_DENIED, SCHEMA_MISSING};
use nurt_connector::{ConnectorError, ConnectorErrorKind, in_quotes};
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
/// The code of a server out of another resource: its memory, the shared memory it keeps locks in,
/// or a limit it is configured with.
pub(crate) const OUT_OF_RESOURCES: &str = "out_of_resources";
/// The code of a statement that ran longer than the session allows.
pub(crate) const STATEMENT_TIMEOUT: &str = "statement_timeout";
/// The code of a transaction that ran longer than a role or a database allows a whole one, on
/// Postgres 17 and later.
pub(crate) const TRANSACTION_TIMEOUT: &str = "transaction_timeout";
/// The code of a statement sent into a transaction an earlier error aborted, which a new
/// transaction runs again.
pub(crate) const TRANSACTION_ABORTED: &str = "transaction_aborted";
/// The code of a statement its connection kept prepared that no longer fits what it was prepared
/// against, as where a table of the destination's catalog was altered from outside: a new attempt
/// prepares it again.
pub(crate) const STATEMENT_STALE: &str = "statement_stale";
/// The code of a login the server refused.
pub(crate) const LOGIN_FAILED: &str = "login_failed";
/// The code of a server that asked for a way of logging in the configuration does not allow.
pub(crate) const LOGIN_METHOD_REFUSED: &str = "login_method_refused";
/// The code of a server whose database stores text in an encoding other than UTF-8.
pub(crate) const SERVER_ENCODING_UNSUPPORTED: &str = "server_encoding_unsupported";
/// The code of a session whose bare names reach a schema other than the configured one.
pub(crate) const SEARCH_PATH_OVERRIDDEN: &str = "search_path_overridden";
/// The code of a database that does not exist.
pub(crate) const DATABASE_MISSING: &str = "database_missing";
/// The code of a value the server refused, or a constraint it broke.
pub(crate) const VALUE_REFUSED: &str = "value_refused";
/// The code of a server that takes no write, as a standby does until it is promoted.
pub(crate) const SERVER_READ_ONLY: &str = "server_read_only";
/// The code of a view whose query writes, or takes a sequence's next value, which the source's
/// read-only transaction refuses at every read.
pub(crate) const VIEW_WRITES: &str = "view_writes";
/// The code of a table that a view or another object depends on, which the statement would drop.
pub(crate) const TABLE_HAS_DEPENDENTS: &str = "table_has_dependents";
/// The code of a server certificate that does not verify.
pub(crate) const TLS_UNTRUSTED: &str = "tls_untrusted";
/// The code of a server that offers no TLS where the configuration requires it.
pub(crate) const TLS_UNAVAILABLE: &str = "tls_unavailable";
/// The code of a TLS handshake that failed for a reason other than the server's certificate: the
/// server refused the client's certificate, or shares no protocol version with the connector.
///
/// A server that asks for a certificate and is given none does not fail the handshake for it: it
/// refuses the login where its `pg_hba.conf` needs one, `login_failed`.
pub(crate) const TLS_HANDSHAKE_FAILED: &str = "tls_handshake_failed";

/// The classes of `SQLSTATE` whose message text is kept: connection and feature conditions, the
/// violations of constraints (their values are in `DETAIL`, which is dropped), transaction
/// states, the objects that depend on another, aborts, syntax and access rule violations,
/// resource limits and operator interventions, and system errors.
const TEXT_CLASSES: [&str; 12] = [
    "08", "0A", "23", "25", "2B", "40", "42", "53", "54", "55", "57", "58",
];

/// The names of the conditions most often met, by `SQLSTATE`; a class's own name stands for the
/// others.
const CONDITIONS: [(&str, &str); 22] = [
    ("22001", "string_data_right_truncation"),
    ("22003", "numeric_value_out_of_range"),
    ("22007", "invalid_datetime_format"),
    ("22008", "datetime_field_overflow"),
    ("22012", "division_by_zero"),
    ("22021", "character_not_in_repertoire"),
    ("22P02", "invalid_text_representation"),
    ("22P05", "untranslatable_character"),
    ("25006", "read_only_sql_transaction"),
    ("26000", "invalid_sql_statement_name"),
    ("28000", "invalid_authorization_specification"),
    ("28P01", "invalid_password"),
    ("2BP01", "dependent_objects_still_exist"),
    ("3D000", "invalid_catalog_name"),
    ("3F000", "invalid_schema_name"),
    (INSUFFICIENT_PRIVILEGE, "insufficient_privilege"),
    ("53300", "too_many_connections"),
    ("54000", "program_limit_exceeded"),
    ("55000", "object_not_in_prerequisite_state"),
    ("57P03", "cannot_connect_now"),
    ("P0001", "raise_exception"),
    ("XX000", "internal_error"),
];

/// The names of the classes.
const CLASSES: [(&str, &str); 12] = [
    ("08", "connection_exception"),
    ("0A", "feature_not_supported"),
    ("22", "data_exception"),
    ("28", "invalid_authorization_specification"),
    ("3D", "invalid_catalog_name"),
    ("3F", "invalid_schema_name"),
    ("42", "syntax_error_or_access_rule_violation"),
    ("53", "insufficient_resources"),
    ("55", "object_not_in_prerequisite_state"),
    ("57", "operator_intervention"),
    ("P0", "plpgsql_error"),
    ("XX", "internal_error"),
];

/// The `SQLSTATE` of a privilege the role lacks: at a login, `CONNECT` on the database, which
/// every login needs.
const INSUFFICIENT_PRIVILEGE: &str = "42501";

/// What to do about a view whose query writes.
const VIEW_WRITES_HINT: &str = "read a table, or a view whose query only reads";

/// Whose statement failed, which decides what a write the server refuses in a read-only
/// transaction is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Whose {
    /// A connection's as it opens, for either role, whose statements set its session and read
    /// its settings, and write nothing: a write refused is the server's, as the destination's is.
    Connection,
    /// The destination's, whose transactions write: a write refused is the server's, which takes
    /// none, as a standby until it is promoted.
    Destination,
    /// The source's, each of whose transactions is read only: a write refused in one is its own
    /// statement's, a read of a view whose query writes or takes a sequence's next value, which
    /// every read meets again.
    Source,
}

/// The schema objects a server names in fields of their own, which hold identifiers and no value.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Objects<'a> {
    pub(super) schema: Option<&'a str>,
    pub(super) table: Option<&'a str>,
    pub(super) column: Option<&'a str>,
    pub(super) constraint: Option<&'a str>,
    pub(super) datatype: Option<&'a str>,
}

/// What failed, as far as the connector tells apart.
#[derive(Clone, Copy, Debug)]
pub(super) enum Failure<'a> {
    /// The server answered with an error.
    Server {
        sqlstate: &'a str,
        message: &'a str,
        objects: Objects<'a>,
    },
    /// The server refused a login with an error of this `SQLSTATE`: its words name the role or
    /// the database the connection logs in as (`too many connections for role "…"`, `permission
    /// denied for database "…"`), which are parts of a connection string, and are never read.
    Refused(&'a str),
    /// The connection ended, or could not be used: an I/O error, or the driver's report that it
    /// is closed.
    ///
    /// Its text is the operating system's or the driver's.
    Lost(&'a str),
    /// The driver refused to do what was asked, as it does for a value it cannot encode or a
    /// row that is not the shape asked for: a mistake of the caller's or of the connector's,
    /// which retrying does not mend.
    Driver(&'a str),
}

/// `error` as a connection's error for `what` it was doing as it opened, for either role, which
/// the message starts with: as [`destination_failed`] has it, since a connection's statements
/// write nothing.
pub(super) fn connection_failed(what: impl AsRef<str>) -> impl Fn(Error) -> ConnectorError {
    failed(Whose::Connection, what)
}

/// `error` as the destination's error for `what` it was doing, which the message starts with.
pub(crate) fn destination_failed(what: impl AsRef<str>) -> impl Fn(Error) -> ConnectorError {
    failed(Whose::Destination, what)
}

/// `error` as the source's error for `what` it was doing, which the message starts with: as
/// [`destination_failed`] has it, but that a write the server refuses is the source's own
/// statement's, `Config` coded `view_writes`.
pub(crate) fn source_failed(what: impl AsRef<str>) -> impl Fn(Error) -> ConnectorError {
    failed(Whose::Source, what)
}

/// `error` as the error of `whose` statement for `what` was being done, which the message starts
/// with.
fn failed(whose: Whose, what: impl AsRef<str>) -> impl Fn(Error) -> ConnectorError {
    move |error| match error.as_db_error() {
        Some(db) => classify(
            whose,
            what.as_ref(),
            Failure::Server {
                sqlstate: db.code().code(),
                message: db.message(),
                objects: Objects {
                    schema: db.schema(),
                    table: db.table(),
                    column: db.column(),
                    constraint: db.constraint(),
                    datatype: db.datatype(),
                },
            },
        ),
        None if lost(&error) => classify(whose, what.as_ref(), Failure::Lost(&described(&error))),
        // The driver's own line only: the cause of a value it could not encode is the value's
        // type's to word.
        None => classify(whose, what.as_ref(), Failure::Driver(&error.to_string())),
    }
}

/// `error` as [`source_failed`] has it for `what` the source was doing, named by `subject`, as
/// `table "public"."orders"`, which the message starts with.
pub(crate) fn source_failed_on<'a>(
    subject: &'a str,
    what: &'a str,
) -> impl Fn(Error) -> ConnectorError + 'a {
    move |error| source_failed(what)(error).context(subject)
}

/// Whether the server's refusal `sqlstate` of a statement of the source's is one a retry mends, as
/// [`source_failed`] classes it: a connection lost, a lock or a statement past its timeout, a
/// server out of resources, a deadlock or a serialization failure.
pub(crate) fn source_transient(sqlstate: &str) -> bool {
    kind_and_code(sqlstate, Whose::Source).0 == ConnectorErrorKind::Transient
}

/// Whether a statement its connection kept prepared, refused with `sqlstate`, was refused for
/// what it was prepared against rather than for what it was asked: its rows' types are no longer
/// those it was prepared with (`0A000`), it is gone (`26000`), or the types its values were bound
/// as no longer fit the columns they go into, a data exception (class `22`) or `42804`, since a
/// statement kept prepared binds only the connector's own values, which fit the types they were
/// prepared for.
pub(crate) fn stale(sqlstate: &str) -> bool {
    matches!(sqlstate, "0A000" | "26000" | "42804") || class(sqlstate) == "22"
}

/// `error`, the refusal of a statement its connection kept prepared that [`stale`] says is no
/// longer fit, as the destination's error for `what` it was doing: `Transient`, coded
/// `statement_stale`, its text as [`destination_failed`] keeps it.
pub(crate) fn destination_failed_stale(what: &'static str) -> impl Fn(Error) -> ConnectorError {
    move |error| stale_from(destination_failed(what)(error))
}

/// `failed`, a server's refusal of a statement its connection kept prepared, as a stale
/// statement's error: `Transient`, coded `statement_stale`, saying so before the server's words,
/// and keeping the rest of what `failed` holds.
pub(super) fn stale_from(failed: ConnectorError) -> ConnectorError {
    failed
        .context(
            "a statement kept prepared on its connection no longer fits what it was prepared \
             against, as where a table of the destination's catalog was altered, and is prepared \
             again",
        )
        .with_kind(ConnectorErrorKind::Transient)
        .with_code(STATEMENT_STALE)
}

/// Whether `error` is the connection's: the driver's report that it is closed, or an I/O error.
pub(super) fn lost(error: &Error) -> bool {
    error.is_closed()
        || error
            .source()
            .is_some_and(<dyn std::error::Error>::is::<io::Error>)
}

/// What a driver error says of itself: its own line and its cause.
pub(super) fn described(error: &Error) -> String {
    match error.source() {
        Some(source) => format!("{error}: {source}"),
        None => error.to_string(),
    }
}

/// The kind and the code of an error the server answered `sqlstate` to, of `whose` statement.
fn kind_and_code(sqlstate: &str, whose: Whose) -> (ConnectorErrorKind, Option<&'static str>) {
    use ConnectorErrorKind::{Auth, Config, Data, Internal, Transient};
    match (sqlstate, class(sqlstate)) {
        ("57P01" | "57P02" | "57P03", _) | (_, "08") => (Transient, Some(CONNECTION_LOST)),
        ("40001", _) => (Transient, Some(SERIALIZATION_FAILED)),
        ("40P01", _) => (Transient, Some(DEADLOCK)),
        ("55P03", _) => (Transient, Some(LOCK_TIMEOUT)),
        ("53100", _) => (Transient, Some(DISK_FULL)),
        ("53300", _) => (Transient, Some(TOO_MANY_CONNECTIONS)),
        (_, "53") => (Transient, Some(OUT_OF_RESOURCES)),
        ("57014", _) => (Transient, Some(STATEMENT_TIMEOUT)),
        ("25P04", _) => (Transient, Some(TRANSACTION_TIMEOUT)),
        // An earlier error is classified where it arrives, so this comes only where the driver
        // lost that error: the transaction is dead, and a new attempt runs it again.
        ("25P02", _) => (Transient, Some(TRANSACTION_ABORTED)),
        ("25006", _) => match whose {
            Whose::Source => (Config, Some(VIEW_WRITES)),
            Whose::Connection | Whose::Destination => (Transient, Some(SERVER_READ_ONLY)),
        },
        (_, "28") => (Auth, Some(LOGIN_FAILED)),
        (INSUFFICIENT_PRIVILEGE, _) => (Auth, Some(PERMISSION_DENIED)),
        ("3D000", _) => (Config, Some(DATABASE_MISSING)),
        ("3F000", _) => (Config, Some(SCHEMA_MISSING)),
        ("2BP01", _) => (Config, Some(TABLE_HAS_DEPENDENTS)),
        // A value past a limit of Postgres's own, such as a key longer than an index's row;
        // the rest of class 54 is what statements and schemas shape, not values.
        ("54000", _) | (_, "22" | "23") => (Data, Some(VALUE_REFUSED)),
        _ => (Internal, None),
    }
}

/// The class of a `SQLSTATE`: its first two characters.
fn class(sqlstate: &str) -> &str {
    sqlstate.get(..2).unwrap_or_default()
}

/// The condition `sqlstate` names, as the server's documentation does.
fn condition(sqlstate: &str) -> &'static str {
    let named = |table: &[(&'static str, &'static str)], key: &str| {
        table
            .iter()
            .find(|(state, _)| *state == key)
            .map(|(_, name)| *name)
    };
    named(&CONDITIONS, sqlstate)
        .or_else(|| named(&CLASSES, class(sqlstate)))
        .unwrap_or("error")
}

/// The error for `what` that `failure` came to, of `whose` statement.
pub(super) fn classify(whose: Whose, what: &str, failure: Failure<'_>) -> ConnectorError {
    use ConnectorErrorKind::{Internal, Transient};
    let (kind, code, message, hint) = match failure {
        Failure::Lost(text) => (
            Transient,
            Some(CONNECTION_LOST),
            format!("{what}: {text}"),
            None,
        ),
        Failure::Driver(text) => (Internal, None, format!("{what}: {text}"), None),
        Failure::Server {
            sqlstate,
            message,
            objects,
        } => {
            let (kind, code) = kind_and_code(sqlstate, whose);
            let text = if TEXT_CLASSES.contains(&class(sqlstate)) {
                format!("{what}: {sqlstate}: {message}")
            } else {
                format!(
                    "{what}: {sqlstate} {}{}",
                    condition(sqlstate),
                    named_objects(objects)
                )
            };
            let hint = (code == Some(VIEW_WRITES)).then_some(VIEW_WRITES_HINT);
            (kind, code, text, hint)
        }
        Failure::Refused(sqlstate) => {
            let (kind, code) = kind_and_code(sqlstate, whose);
            let said = format!("{what}: {sqlstate} {}", condition(sqlstate));
            if sqlstate == INSUFFICIENT_PRIVILEGE {
                let text = format!(
                    "{said}: the role the connection logs in as lacks CONNECT on the database"
                );
                (
                    kind,
                    code,
                    text,
                    Some("grant the role CONNECT on the database"),
                )
            } else {
                (kind, code, said, None)
            }
        }
    };
    ConnectorError::new(kind, message)
        .with_code(code)
        .with_hint(hint)
}

/// The objects the server named, as `; table "t", column "c"`, each quoted as the SDK quotes a
/// name, or nothing.
fn named_objects(objects: Objects<'_>) -> String {
    let named: Vec<String> = [
        ("schema", objects.schema),
        ("table", objects.table),
        ("column", objects.column),
        ("constraint", objects.constraint),
        ("data type", objects.datatype),
    ]
    .into_iter()
    .filter_map(|(what, name)| name.map(|name| format!("{what} {}", in_quotes(name))))
    .collect();
    if named.is_empty() {
        String::new()
    } else {
        format!("; {}", named.join(", "))
    }
}
