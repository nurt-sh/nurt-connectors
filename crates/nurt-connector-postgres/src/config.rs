//! The configuration both roles of the connector share to reach a PostgreSQL server.

mod login;
#[cfg(test)]
mod tests;
mod tls;

use std::fmt;
use std::net::IpAddr;
use std::time::Duration;

use nurt_connector::units::{self, DurationText};
use nurt_connector::{ConnectorError, Secret, in_quotes};
use percent_encoding::percent_decode_str;
use schemars::JsonSchema;
use serde::Deserialize;
use url::{Host, Url};

pub use login::{ChannelBinding, Login};
pub use tls::{TlsConfig, TlsMode};

/// The code of a configuration that names a target by a `dsn` and by fields.
pub(crate) const CONNECTION_AMBIGUOUS: &str = "connection_ambiguous";
/// The code of a configuration that names no target.
pub(crate) const CONNECTION_MISSING: &str = "connection_missing";
/// The code of a configuration that turns TLS off without allowing plaintext.
pub(crate) const PLAINTEXT_REFUSED: &str = "plaintext_refused";
/// The code of a configuration with a client certificate or key, but not both.
pub(crate) const CLIENT_IDENTITY_INCOMPLETE: &str = "client_identity_incomplete";
/// The code of TLS material that is not PEM.
pub(crate) const TLS_MATERIAL_INVALID: &str = "tls_material_invalid";
/// The code of `tls.mode` `verify-ca` without the CA it checks the server against.
pub(crate) const TLS_CA_MISSING: &str = "tls_ca_missing";
/// The code of a `dsn` that is not a URL this connector reads.
pub(crate) const DSN_INVALID: &str = "dsn_invalid";

/// The code of a schema the connector refuses to write in or read: one Postgres keeps for
/// itself.
pub(crate) const SCHEMA_RESERVED: &str = "schema_reserved";

/// The port a server listens on where the configuration names none.
const DEFAULT_PORT: u16 = 5432;

/// A `Config` error with `code` and a message that quotes no value of the configuration.
fn refusal(code: &'static str, message: impl Into<String>) -> ConnectorError {
    ConnectorError::config(message).with_code(code)
}

/// How to reach a PostgreSQL server: its address and login as fields or as one `dsn`, and the
/// TLS, login policy and timeouts that apply to either.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConnectionConfig {
    /// The server's host name or address.
    pub host: Option<String>,
    /// The server's port; 5432 where absent.
    pub port: Option<u16>,
    /// The database to connect to.
    pub database: Option<String>,
    /// The user to log in as.
    pub user: Option<String>,
    /// The user's password.
    pub password: Option<Secret<String>>,
    /// A whole connection string, in place of the five fields above: a `postgres://` or
    /// `postgresql://` URL whose only parameter is `sslmode`, which may not be weaker than
    /// `tls.mode`.
    pub dsn: Option<Secret<String>>,
    /// How the connection is secured.
    #[serde(default)]
    pub tls: TlsConfig,
    /// Which ways of logging in are accepted.
    #[serde(default)]
    pub login: Login,
    /// How long each step of a connection may take.
    #[serde(default)]
    pub timeouts: Timeouts,
    /// Allow `tls.mode` `disable`, which sends everything, the password included, in the clear.
    #[serde(default)]
    pub allow_plaintext: bool,
}

impl fmt::Debug for ConnectionConfig {
    /// Names nothing of the connection, as `Target`'s does: its host, port, database, user,
    /// password and `dsn` are a connection string's parts.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConnectionConfig")
            .field("tls", &self.tls)
            .field("login", &self.login)
            .field("timeouts", &self.timeouts)
            .field("allow_plaintext", &self.allow_plaintext)
            .finish_non_exhaustive()
    }
}

/// How long each step of a connection may take, written as a pipeline document writes a
/// duration: `"30s"`, `"5m"`, `"250ms"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, default)]
#[schemars(transform = timeout_defaults)]
pub struct Timeouts {
    // `schema_with` writes each duration's schema in place, where `with` would refer to one
    // shared definition.
    /// Reaching the server and logging in; 10 seconds.
    #[serde(deserialize_with = "units::duration::deserialize")]
    #[schemars(schema_with = "DurationText::json_schema")]
    pub connect: Duration,
    /// Running one statement; 30 minutes.
    #[serde(deserialize_with = "units::duration::deserialize")]
    #[schemars(schema_with = "DurationText::json_schema")]
    pub statement: Duration,
    /// Waiting for one lock; 30 seconds.
    #[serde(deserialize_with = "units::duration::deserialize")]
    #[schemars(schema_with = "DurationText::json_schema")]
    pub lock: Duration,
    /// Holding a transaction open without a statement; 5 minutes.
    #[serde(deserialize_with = "units::duration::deserialize")]
    #[schemars(schema_with = "DurationText::json_schema")]
    pub idle_in_transaction: Duration,
    /// Bearing a network gone silent, which answers neither end, before either ends the
    /// connection: from 8 seconds to 8 hours; 2 minutes.
    #[serde(deserialize_with = "silence")]
    #[schemars(schema_with = "DurationText::json_schema")]
    pub silence: Duration,
}

/// The shortest `timeouts.silence`: its eighth, the time between two probes of an idle peer, is
/// a second, which the systems count probes in.
pub(crate) const SILENCE_LEAST: Duration = Duration::from_secs(8);

/// The longest `timeouts.silence`: its half, the time a connection is idle before its first
/// probe, is within what the systems take, nine hours and some.
pub(crate) const SILENCE_MOST: Duration = Duration::from_hours(8);

/// A `timeouts.silence`, as a document writes a duration, from [`SILENCE_LEAST`] to
/// [`SILENCE_MOST`]; a refusal names the bounds and never the value.
fn silence<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
    let silence = units::duration::deserialize(deserializer)?;
    if (SILENCE_LEAST..=SILENCE_MOST).contains(&silence) {
        Ok(silence)
    } else {
        Err(serde::de::Error::custom(
            "a silence is from 8s to 8h: no system probes a connection more often than every \
             second, nor waits more than nine hours before it first does",
        ))
    }
}

/// Writes each timeout's default into the schema as the text a document writes, where the
/// derive writes the `Duration` itself, which is no duration of the schema's.
fn timeout_defaults(schema: &mut schemars::Schema) {
    for (name, text) in [
        ("connect", "10s"),
        ("statement", "30m"),
        ("lock", "30s"),
        ("idle_in_transaction", "5m"),
        ("silence", "2m"),
    ] {
        let property = schema
            .pointer_mut(&format!("/properties/{name}"))
            .expect("the schema of `Timeouts` has a property of each of its fields");
        property["default"] = text.into();
    }
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(10),
            statement: Duration::from_mins(30),
            lock: Duration::from_secs(30),
            idle_in_transaction: Duration::from_mins(5),
            silence: Duration::from_mins(2),
        }
    }
}

/// The server a connection reaches and the login it makes: host, port, database, user and
/// password, from the fields or parsed from the `dsn`.
#[derive(PartialEq, Eq)]
pub(crate) struct Target {
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) database: Option<String>,
    pub(crate) user: Option<String>,
    pub(crate) password: Option<Secret<String>>,
}

impl fmt::Debug for Target {
    /// Names nothing of the connection: its parts are those of a connection string.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Target").finish_non_exhaustive()
    }
}

impl ConnectionConfig {
    /// The connection this configuration names, or a `Config` error that quotes no value.
    pub(crate) fn resolved(&self) -> Result<Target, ConnectorError> {
        let fields = self.host.is_some()
            || self.port.is_some()
            || self.database.is_some()
            || self.user.is_some()
            || self.password.is_some();
        if self.dsn.is_some() && fields {
            return Err(refusal(
                CONNECTION_AMBIGUOUS,
                "the connection is given both as a dsn and as fields",
            )
            .with_hint("give it as a dsn or as fields, not both"));
        }
        if self.dsn.is_none() && self.host.as_deref().is_none_or(str::is_empty) {
            return Err(refusal(
                CONNECTION_MISSING,
                "the connection needs a dsn or a host",
            ));
        }
        if self.tls.mode == TlsMode::Disable && !self.allow_plaintext {
            return Err(refusal(
                PLAINTEXT_REFUSED,
                "tls.mode disable sends the password in the clear",
            )
            .with_hint("set allow_plaintext to accept it"));
        }
        self.tls.validate()?;
        if self.tls.mode == TlsMode::Disable
            && self.login.channel_binding == ChannelBinding::Require
        {
            return Err(refusal(
                CONNECTION_AMBIGUOUS,
                "login.channel_binding require binds the login to a TLS channel, and tls.mode \
                 disable makes none",
            ));
        }
        if let Some(dsn) = &self.dsn {
            return parse_dsn(dsn.expose(), self.tls.mode);
        }
        Ok(Target {
            host: canonical(self.host.clone().unwrap_or_default()),
            port: self.port.unwrap_or(DEFAULT_PORT),
            database: self.database.clone().filter(|text| !text.is_empty()),
            user: self.user.clone().filter(|text| !text.is_empty()),
            password: self
                .password
                .as_ref()
                .filter(|text| !text.expose().is_empty())
                .map(Secret::duplicate),
        })
    }
}

/// `host` as a target holds it: an address of IPv4 or of IPv6 as its canonical text, as a dsn's
/// reader writes an address in brackets, whatever text names it; any other host as it is.
fn canonical(host: String) -> String {
    host.parse::<IpAddr>()
        .map_or(host, |address| address.to_string())
}

/// How far a `sslmode` or a TLS mode checks the server, weakest first.
fn strength(sslmode: &str) -> Option<u8> {
    Some(match sslmode {
        "disable" => 0,
        "allow" | "prefer" => 1,
        "require" => 2,
        "verify-ca" => 3,
        "verify-full" => 4,
        _ => return None,
    })
}

/// The target a `postgres://` or `postgresql://` URL names, refused where it is anything else
/// or where its `sslmode` checks the server less than `mode`.
fn parse_dsn(dsn: &str, mode: TlsMode) -> Result<Target, ConnectorError> {
    let invalid = |why: &'static str| refusal(DSN_INVALID, format!("the dsn {why}"));
    let url = Url::parse(dsn).map_err(|_| invalid("is not a URL"))?;
    if !matches!(url.scheme(), "postgres" | "postgresql") {
        return Err(invalid("is not a postgres:// or postgresql:// URL"));
    }
    if url.fragment().is_some() {
        return Err(invalid("has a fragment"));
    }
    let decode = |text: &str| -> Result<String, ConnectorError> {
        percent_decode_str(text)
            .decode_utf8()
            .map(std::borrow::Cow::into_owned)
            .map_err(|_| invalid("has escapes that are not UTF-8"))
    };
    let mut sslmode = None;
    for (name, value) in url.query_pairs() {
        if name != "sslmode" || sslmode.replace(value).is_some() {
            return Err(invalid("has a parameter other than one sslmode"));
        }
    }
    if let Some(sslmode) = sslmode {
        let wanted = match mode {
            TlsMode::Disable => 0,
            TlsMode::Require => 2,
            TlsMode::VerifyCa => 3,
            TlsMode::VerifyFull => 4,
        };
        let given = strength(&sslmode).ok_or_else(|| invalid("has an sslmode that is unknown"))?;
        if given < wanted {
            return Err(refusal(
                CONNECTION_AMBIGUOUS,
                "the dsn's sslmode is weaker than tls.mode, which decides",
            )
            .with_hint("drop the sslmode"));
        }
    }
    let host = match url.host() {
        Some(Host::Domain(domain)) => canonical(decode(domain)?),
        Some(Host::Ipv4(address)) => address.to_string(),
        Some(Host::Ipv6(address)) => address.to_string(),
        None => return Err(invalid("has no host")),
    };
    let path = written_path(dsn);
    if path.contains('/') {
        return Err(invalid("names a database with a slash"));
    }
    let present = |text: &str| -> Result<Option<String>, ConnectorError> {
        if text.is_empty() {
            Ok(None)
        } else {
            decode(text).map(Some)
        }
    };
    Ok(Target {
        host,
        port: url.port().unwrap_or(DEFAULT_PORT),
        database: present(path.as_str())?,
        user: present(url.username())?,
        password: url.password().map_or(Ok(None), present)?.map(Secret::new),
    })
}

/// The path of the URL `dsn` as written, after its first `/`, which names its database as libpq
/// reads it: [`Url`] takes a segment `.` or `..`, or either escaped, as a step of a path, which
/// would leave no database, or name a database after it, where libpq reads the database of that
/// name.
///
/// It reads `dsn` as [`Url`] does before it parses, without the tabs and line breaks in it and the
/// control characters and spaces around it: from the end of the authority, at the first `/`, `?`
/// or `#` after the scheme's `://`, to the query or the fragment.
fn written_path(dsn: &str) -> String {
    let read: String = dsn
        .trim_matches(|character: char| character <= ' ')
        .chars()
        .filter(|character| !matches!(character, '\t' | '\n' | '\r'))
        .collect();
    let after = read.split_once("://").map_or("", |(_, after)| after);
    let path = &after[after.find(['/', '?', '#']).unwrap_or(after.len())..];
    let path = path.split(['?', '#']).next().unwrap_or_default();
    path.strip_prefix('/').unwrap_or_default().to_owned()
}

/// Whether Postgres keeps `schema` for itself: it starts with `pg_`, or is `information_schema`.
pub(crate) fn system(schema: &str) -> bool {
    schema.starts_with("pg_") || schema == "information_schema"
}

/// Refuses a `schema` that starts with `pg_` or is `information_schema`, which Postgres keeps for
/// itself, as a `Config` error coded `schema_reserved`.
pub(crate) fn reserved(schema: &str) -> Result<(), ConnectorError> {
    if system(schema) {
        return Err(refusal(
            SCHEMA_RESERVED,
            format!(
                "the schema {} is one Postgres keeps for itself",
                in_quotes(schema)
            ),
        ));
    }
    Ok(())
}
