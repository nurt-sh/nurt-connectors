//! Opening connections to the server a configuration names: TLS, the login, then the session's
//! settings.
//!
//! The destination and the sources dial only through this.

mod errors;
pub(crate) mod login;
mod pool;
mod statements;
#[cfg(test)]
pub(crate) mod tests;
mod tls;
mod watch;

use std::io;
use std::sync::Arc;
use std::time::Duration;

use nurt_connector::codes::{
    LOGIN_FAILED, LOGIN_METHOD_REFUSED, SERVER_ENCODING_UNSUPPORTED, TLS_HANDSHAKE_FAILED,
    TLS_UNAVAILABLE, TLS_UNTRUSTED,
};
use nurt_connector::{ConnectorError, ConnectorErrorKind, Result};
use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::time;
use tokio_postgres::config::{ChannelBinding, SslMode};
use tokio_postgres::error::SqlState;
use tokio_postgres::tls::TlsStream;
use tokio_postgres::{Client, Connection, NoTls};

use self::errors::{Failure, Whose, classify, connection_failed};
use self::login::{Allowed, Method, Stop};
use self::tls::{Cause, Tls};
use self::watch::Watch;
use crate::config::{CONNECTION_MISSING, Target};
use crate::{ConnectionConfig, Timeouts};
pub(crate) use errors::{
    destination_failed, destination_failed_stale, source_failed, source_transient, stale,
};
pub(crate) use pool::{Pool, commit};
pub(crate) use statements::Statements;

/// What a connection is for, which decides its session settings.
#[derive(Clone, Debug)]
pub(crate) struct Purpose {
    /// The name the server shows for the session.
    pub application_name: &'static str,
    /// The only schema a bare name may reach.
    pub search_path: String,
    /// Whether the session's transactions are read only unless they say otherwise.
    pub read_only: bool,
    /// Whether row-level security may filter what a statement reads; where it may not, the
    /// session sets `row_security` off, and a statement it would filter is refused.
    pub row_security: bool,
}

/// Opens connections one way: TLS, login, then the session's settings.
#[derive(Clone, Debug)]
pub(crate) struct Dialer {
    target: Arc<Target>,
    /// `None` where the configuration allows plaintext and asks for no TLS.
    tls: Option<Tls>,
    channel_binding: ChannelBinding,
    allowed: Allowed,
    timeouts: Timeouts,
}

impl Dialer {
    /// The dialer for `config`, which is refused where it is invalid, or where its TLS material
    /// is not usable.
    pub(crate) fn new(config: &ConnectionConfig) -> Result<Self> {
        let target = config.resolved()?;
        let tls = match config.tls.mode {
            crate::TlsMode::Disable => None,
            _ => Some(Tls::new(&config.tls)?),
        };
        Ok(Self {
            target: Arc::new(target),
            tls,
            channel_binding: match config.login.channel_binding {
                crate::ChannelBinding::Prefer => ChannelBinding::Prefer,
                crate::ChannelBinding::Require => ChannelBinding::Require,
                crate::ChannelBinding::Disable => ChannelBinding::Disable,
            },
            allowed: Allowed {
                cleartext: config.login.allow_cleartext,
                md5: config.login.allow_md5,
            },
            timeouts: config.timeouts,
        })
    }

    /// How long a connection may take to be made, and to answer where a pool asks.
    pub(super) fn connect_timeout(&self) -> Duration {
        self.timeouts.connect
    }

    /// The settings a connection of `purpose` runs as it opens, as [`dial`](Self::dial) runs
    /// them, its check of its client among them, one batch of statements: what a bench's bare
    /// baseline sets its own sessions with, on a server that checks its clients, as Linux's do.
    #[cfg(feature = "bench")]
    pub(crate) fn session(&self, purpose: &Purpose) -> String {
        let settings = settings(purpose, &self.timeouts);
        format!("{settings}; {}", client_check(CLIENT_CHECK_MILLISECONDS))
    }

    /// A connection whose driver task is spawned and ends with it.
    pub(crate) async fn dial(&self, purpose: &Purpose) -> Result<Client> {
        let dialed = async {
            let client = self.open().await?;
            client
                .batch_execute(&settings(purpose, &self.timeouts))
                .await
                .map_err(connection_failed("setting up the session"))?;
            check_client(&client, CLIENT_CHECK_MILLISECONDS).await?;
            verify(&client, &purpose.search_path).await?;
            Ok(client)
        };
        time::timeout(self.timeouts.connect, dialed)
            .await
            .unwrap_or_else(|_| {
                Err(classify(
                    Whose::Connection,
                    "connecting",
                    Failure::Lost("it took too long"),
                ))
            })
    }

    /// The connection, logged in, before its session is set.
    async fn open(&self) -> Result<Client> {
        let Some(user) = &self.target.user else {
            return Err(
                ConnectorError::config("the connection needs a user").with_code(CONNECTION_MISSING)
            );
        };
        let mut config = tokio_postgres::Config::new();
        config
            .user(user)
            .channel_binding(self.channel_binding)
            .ssl_mode(if self.tls.is_some() {
                SslMode::Require
            } else {
                SslMode::Disable
            });
        if let Some(database) = &self.target.database {
            config.dbname(database);
        }
        if let Some(password) = &self.target.password {
            config.password(password.expose());
        }
        let stream = self.socket().await?;
        // The only place the stream the protocol runs over is made: above TLS, or in plaintext
        // the socket itself, and either way one that watches the login go by.
        let watch = Watch::new(self.allowed);
        let client = if let Some(tls) = &self.tls {
            let secured = tls.connector(&self.target.host, watch.clone());
            let (client, connection) = config
                .connect_raw(stream, secured)
                .await
                .map_err(|error| refused(error, &watch))?;
            drive(connection);
            client
        } else {
            let (client, connection) = config
                .connect_raw(watch.over(stream), NoTls)
                .await
                .map_err(|error| refused(error, &watch))?;
            drive(connection);
            client
        };
        Ok(client)
    }

    /// A TCP connection to the first address of the host that accepts one.
    async fn socket(&self) -> Result<TcpStream> {
        let lost = || {
            classify(
                Whose::Connection,
                "connecting",
                Failure::Lost("the server could not be reached"),
            )
        };
        let addresses = tokio::net::lookup_host((self.target.host.as_str(), self.target.port))
            .await
            .map_err(|_| lost())?;
        for address in addresses {
            if let Ok(stream) = TcpStream::connect(address).await {
                tune(&stream, Liveness::of(self.timeouts.silence)).map_err(|_| lost())?;
                return Ok(stream);
            }
        }
        Err(lost())
    }
}

/// How many probes of an idle peer go unanswered before a connection ends.
const KEEPALIVE_PROBES: u32 = 4;

/// How each end of a connection notices a network gone silent, which answers neither, within
/// `timeouts.silence`, where the systems' own defaults wait two hours for an idle peer and a
/// quarter of an hour for data unacknowledged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Liveness {
    /// How long a connection is idle before the first probe of a peer that may have gone.
    idle: Duration,
    /// How long between probes.
    interval: Duration,
    /// How many probes go unanswered before the connection ends.
    probes: u32,
    /// How long written data, or a probe, may go unacknowledged before the system ends the
    /// connection, where the system bounds it.
    unacknowledged: Duration,
}

impl Liveness {
    /// The liveness of `silence`: the first probe at its half, then [`KEEPALIVE_PROBES`] an
    /// eighth of it apart, each in whole seconds, as the systems count them, so the last falls at
    /// `silence` or before; and data unacknowledged for `silence`.
    fn of(silence: Duration) -> Self {
        let seconds = |duration: Duration| Duration::from_secs(duration.as_secs().max(1));
        Self {
            idle: seconds(silence / 2),
            interval: seconds(silence / 8),
            probes: KEEPALIVE_PROBES,
            unacknowledged: silence,
        }
    }
}

/// Sets the socket as every connection's is: no delay, keepalive probes, and on Linux a user
/// timeout, as `liveness` says, so that a network gone silent ends the connection, and with it
/// the statement that waits on it, within `timeouts.silence`, whether the connector writes or
/// waits.
fn tune(stream: &TcpStream, liveness: Liveness) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let socket = SockRef::from(stream);
    socket.set_tcp_keepalive(
        &TcpKeepalive::new()
            .with_time(liveness.idle)
            .with_interval(liveness.interval)
            .with_retries(liveness.probes),
    )?;
    #[cfg(target_os = "linux")]
    socket.set_tcp_user_timeout(Some(liveness.unacknowledged))?;
    Ok(())
}

/// Runs `connection` in a task of its own, which ends with it.
fn drive<S, T>(connection: Connection<S, T>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    T: TlsStream + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        connection.await.ok();
    });
}

/// `error`, which ended a login, as the connector's: a login method refused, a certificate that
/// does not verify, a handshake the server ended, a server with no TLS, a login that did not
/// complete, or as `connection_failed` has it.
fn refused(error: tokio_postgres::Error, watch: &Watch) -> ConnectorError {
    match watch.stopped() {
        Some(Stop::Refused(method)) => {
            let (way, setting) = match method {
                Method::Cleartext => ("the password in the clear", "login.allow_cleartext"),
                Method::Md5 => ("an MD5 login", "login.allow_md5"),
            };
            return ConnectorError::new(
                ConnectorErrorKind::Auth,
                format!("connecting: the server asked for {way}, which {setting} does not allow"),
            )
            .with_code(LOGIN_METHOD_REFUSED);
        }
        Some(Stop::Malformed) => {
            return ConnectorError::internal(
                "connecting: the server's messages of the login are not the protocol's",
            );
        }
        None => {}
    }
    if let Some(cause) = tls::cause(&error) {
        return handshake_failed(cause);
    }
    if tls::unavailable(&error) {
        return ConnectorError::config(
            "connecting: the server offers no TLS, which the configuration requires",
        )
        .with_code(TLS_UNAVAILABLE);
    }
    // The server refused the login, in words that name the role or the database.
    if let Some(db) = error.as_db_error() {
        return classify(
            Whose::Connection,
            "connecting",
            Failure::Refused(db.code().code()),
        );
    }
    // The driver refused the login itself, which it does where the server asked for a password
    // the configuration lacks, or proved it does not know the password given: the login failed.
    if !errors::lost(&error) && watch.asked_for_password() {
        return ConnectorError::new(
            ConnectorErrorKind::Auth,
            "connecting: the login did not complete",
        )
        .with_code(LOGIN_FAILED);
    }
    connection_failed("connecting")(error)
}

/// Refuses a session `client` holds whose database does not store text as UTF-8, or whose bare
/// names reach a schema other than `schema`.
async fn verify(client: &Client, schema: &str) -> Result<()> {
    let reading = connection_failed("reading the session's settings");
    let session = client
        .query_one(
            "SELECT pg_catalog.current_setting('server_encoding'), \
             pg_catalog.current_schema()::text",
            &[],
        )
        .await
        .map_err(&reading)?;
    utf8(session.try_get(0).map_err(&reading)?)?;
    reaches(session.try_get(1).map_err(&reading)?, schema)
}

/// Refuses a session whose bare names reach `current`, a schema other than `schema`, which the
/// session set: behind a pooler in transaction mode, a transaction runs on whichever server
/// connection is free, where neither the session's `search_path` nor its other settings are.
///
/// A session that reaches no schema, `schema` missing or the role not granted its use, is left
/// to `check` and `open`, which name the schema or the grant.
fn reaches(current: Option<&str>, schema: &str) -> Result<()> {
    match current {
        Some(current) if current != schema => Err(ConnectorError::config(
            "the session's bare names reach a schema other than the one it set, as they do \
             behind a pooler in transaction mode, which the connector does not support",
        )
        .with_code(errors::SEARCH_PATH_OVERRIDDEN)
        .with_hint("connect to the server directly, or through a pooler in session mode")),
        _ => Ok(()),
    }
}

/// A login's TLS handshake that failed for `cause`, as the connector's error.
///
/// A server that asks for a certificate and is given none does not fail the handshake for it: it
/// refuses the login where its `pg_hba.conf` needs one, `login_failed`.
fn handshake_failed(cause: Cause) -> ConnectorError {
    match cause {
        Cause::Certificate => {
            ConnectorError::config("connecting: the server's certificate does not verify")
                .with_code(TLS_UNTRUSTED)
        }
        Cause::Alert(alert) => ConnectorError::config(format!(
            "connecting: the server ended the TLS handshake with the alert {alert:?}: it refused \
             the client's certificate, or shares no protocol version with the connector"
        ))
        .with_code(TLS_HANDSHAKE_FAILED),
        Cause::Protocol => ConnectorError::config(
            "connecting: the TLS handshake failed, for a reason other than the server's \
             certificate",
        )
        .with_code(TLS_HANDSHAKE_FAILED),
        Cause::Io => classify(
            Whose::Connection,
            "connecting",
            Failure::Lost("the connection failed during the TLS handshake"),
        ),
    }
}

/// Whether text is stored in `encoding` as the connector reads it: a name of at most 63 bytes
/// of UTF-8 may be longer in another encoding than the server keeps.
fn utf8(encoding: &str) -> Result<()> {
    if encoding.eq_ignore_ascii_case("UTF8") {
        return Ok(());
    }
    Err(ConnectorError::config(format!(
        "the server's database stores text as {encoding}, and the connector needs UTF8"
    ))
    .with_code(SERVER_ENCODING_UNSUPPORTED))
}

/// How often, in milliseconds, the server checks while a statement runs that the session's client
/// is still there: a backend whose client was killed ends at the next check, and the locks it
/// holds with it, where it would otherwise run its statement to the end, holding the pipeline's
/// lock.
const CLIENT_CHECK_MILLISECONDS: i64 = 5_000;

/// Has the server check the session's client every `milliseconds` while a statement runs, where
/// it can: a server whose platform cannot tell that a connection closed refuses the setting as
/// `invalid_parameter_value`, and the session goes on without it.
async fn check_client(client: &Client, milliseconds: i64) -> Result<()> {
    match client.batch_execute(&client_check(milliseconds)).await {
        Ok(()) => Ok(()),
        Err(error) if unchecked(error.code()) => {
            tracing::debug!(
                "the server does not check a session's client while a statement runs, so a \
                 statement whose connector was killed runs to its end"
            );
            Ok(())
        }
        Err(error) => Err(connection_failed("setting up the session")(error)),
    }
}

/// The statement that has the server check the session's client every `milliseconds` while a
/// statement runs.
fn client_check(milliseconds: i64) -> String {
    format!("SET client_connection_check_interval TO {milliseconds}")
}

/// Whether the server answered the setting of its client check with `code` as a server answers
/// that cannot make the check, which the session goes on without.
fn unchecked(code: Option<&SqlState>) -> bool {
    code == Some(&SqlState::INVALID_PARAMETER_VALUE)
}

/// The statements that set a session as `purpose` says, sent in one batch.
///
/// JIT is off: it compiles a statement over a wide table into hundreds of functions, whose
/// memory a backend can run out of, for statements that gain little from it.
/// `quote_all_identifiers` is off, which a role or a database may turn on, and first, since a
/// setting's value is rendered as it is set, as the search path's: the names the catalog renders,
/// as `format_type` renders a type, which the type mapping reads, are then as a server renders
/// them by default, whoever's session reads them.
///
/// The server's end of the connection is tuned as the connector's socket is ([`tune`]), so a
/// backend whose network went silent ends within `timeouts.silence` too, its snapshot and its
/// locks with it: the client check ([`check_client`]) sees only a connection its system knows is
/// gone, which a silent network never tells it. A server whose platform cannot set one of these
/// says so in its own log, naming the socket's option alone, and goes on.
fn settings(purpose: &Purpose, timeouts: &Timeouts) -> String {
    let milliseconds = |duration: Duration| {
        duration
            .as_millis()
            .min(u128::from(i32::MAX.unsigned_abs()))
    };
    let liveness = Liveness::of(timeouts.silence);
    let read_only = if purpose.read_only { "on" } else { "off" };
    // Left as the server sets it where a purpose lets row-level security filter its reads.
    let row_security = if purpose.row_security {
        ""
    } else {
        "; SET row_security TO off"
    };
    format!(
        "SET quote_all_identifiers TO off; \
         SET search_path TO {schema}; \
         SET application_name TO '{name}'; \
         SET statement_timeout TO {statement}; \
         SET lock_timeout TO {lock}; \
         SET idle_in_transaction_session_timeout TO {idle}; \
         SET default_transaction_read_only TO {read_only}; \
         SET standard_conforming_strings TO on; \
         SET client_encoding TO 'UTF8'; \
         SET TimeZone TO 'UTC'; \
         SET DateStyle TO 'ISO'; \
         SET IntervalStyle TO 'iso_8601'; \
         SET extra_float_digits TO 3; \
         SET bytea_output TO 'hex'; \
         SET tcp_keepalives_idle TO {keepalive_idle}; \
         SET tcp_keepalives_interval TO {keepalive_interval}; \
         SET tcp_keepalives_count TO {probes}; \
         SET tcp_user_timeout TO {user_timeout}; \
         SET jit TO off{row_security}",
        schema = quoted(&purpose.search_path),
        name = purpose.application_name.replace('\'', "''"),
        statement = milliseconds(timeouts.statement),
        lock = milliseconds(timeouts.lock),
        idle = milliseconds(timeouts.idle_in_transaction),
        keepalive_idle = liveness.idle.as_secs(),
        keepalive_interval = liveness.interval.as_secs(),
        probes = liveness.probes,
        user_timeout = milliseconds(liveness.unacknowledged),
    )
}

/// `name` as one quoted identifier.
pub(crate) fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}
