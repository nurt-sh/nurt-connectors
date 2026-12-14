//! What goes wrong in starting a Postgres server of the testkit, or in reaching one.

use std::error::Error as _;
use std::io;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::time::Duration;

use super::container::{MEMORY_VARIABLE, VERSION_VARIABLE};
use super::{CA_VARIABLE, URL_VARIABLE};

/// Why the testkit could not start a server, attach to one, or set it up.
#[derive(Debug, thiserror::Error)]
pub(crate) enum SetupError {
    /// The version asked for has no image.
    #[error("{}={major} has no image pinned; the majors are {}", VERSION_VARIABLE, majors(.known))]
    NoImage { major: u32, known: Vec<u32> },
    /// The server the testkit started is not of the major whose image it started: the digest the
    /// table of images holds for that major is another major's image.
    #[error(
        "the testkit started the image pinned for Postgres {asked}, and the server is Postgres \
         {served}: the digest pinned for {asked} is another major's"
    )]
    WrongMajor { asked: u32, served: u32 },
    /// The version variable holds something that is no major version.
    #[error("{} is {text:?}, which is not a major version", VERSION_VARIABLE)]
    NotAMajor { text: String },
    /// The memory variable holds something that is no memory size.
    #[error(
        "{} is {text:?}, which is not a memory size: a whole number above zero, then `k`, `m` or \
         `g`, such as `8g`",
        MEMORY_VARIABLE
    )]
    NotAMemorySize { text: String },
    /// A server's memory limit and the bytes of its tmpfs, which count against it, add up to more
    /// bytes than a limit can hold.
    #[error(
        "a memory limit of {limit} bytes and a tmpfs of {tmpfs} bytes on top of it add up to more \
         bytes than a limit can hold"
    )]
    MemoryPastTmpfs { limit: u64, tmpfs: u64 },
    /// The directory a container's files are written into could not be made.
    #[error("making {} failed: {source}", path.display())]
    Directory { path: PathBuf, source: io::Error },
    /// The `pg_hba.conf` a container mounts could not be written.
    #[error("writing pg_hba.conf failed: {0}")]
    HbaFile(io::Error),
    /// The test CA and certificate could not be made.
    #[error("making the test certificates failed: {0}")]
    Certificates(rcgen::Error),
    /// The test CA and certificate could not be written.
    #[error("writing {} failed: {source}", directory.display())]
    CertificateFiles {
        directory: PathBuf,
        source: io::Error,
    },
    /// The runtime could not start the container, or not within the attempts allowed.
    #[error("starting the Postgres container failed: {0}")]
    Launch(CommandError),
    /// The runtime could not create the named volume a bench server's data is on.
    #[error("creating the volume of the Postgres server's data failed: {0}")]
    Volume(CommandError),
    /// The runtime could not create a network of the testkit's own, or join a container to one.
    #[error("{what} failed: {source}")]
    Network {
        what: &'static str,
        source: CommandError,
    },
    /// No port to publish the server on was found.
    #[error("finding a free port failed: {0}")]
    FreePort(io::Error),
    /// The process that removes the container when this one ends could not start.
    #[error("starting the process that cleans up failed: {0}")]
    Watchdog(io::Error),
    /// The server's container ended before the server answered.
    #[error(
        "the Postgres server's container ended with code {code} before the server answered \
         (last: {last})\n{logs}"
    )]
    Exited {
        code: i64,
        last: String,
        logs: String,
    },
    /// The server's container ended before the server answered, and the runtime says a process of
    /// it was killed at its memory limit.
    #[error(
        "the Postgres server's container ended with code {code} before the server answered, a \
         process of it killed at the container's memory limit of {limit} bytes, which {} sets \
         (last: {last})\n{logs}",
        MEMORY_VARIABLE
    )]
    KilledForMemory {
        code: i64,
        limit: u64,
        last: String,
        logs: String,
    },
    /// The server did not answer within the time allowed.
    #[error("the Postgres server did not answer in {limit:?} (last: {last})\n{logs}")]
    NotReady {
        limit: Duration,
        last: String,
        logs: String,
    },
    /// The server did not answer within the time allowed, and the runtime says a process of its
    /// container was killed at the container's memory limit.
    #[error(
        "the Postgres server did not answer in {limit:?}, a process of its container killed at the \
         container's memory limit of {memory} bytes, which {} sets (last: {last})\n{logs}",
        MEMORY_VARIABLE
    )]
    NotReadyKilledForMemory {
        limit: Duration,
        memory: u64,
        last: String,
        logs: String,
    },
    /// A server is named by its URL, but no CA is.
    #[error(
        "{} names a server, and {} must name the PEM file of the CA that signed its certificate; \
         it is not set",
        URL_VARIABLE,
        CA_VARIABLE
    )]
    NoCa,
    /// The CA the variable names is no file.
    #[error("{} names {}, which is not a file", CA_VARIABLE, path.display())]
    CaNotFile { path: PathBuf },
    /// The URL does not parse.
    #[error("{} is not a connection URL: {source}", URL_VARIABLE)]
    NotAUrl { source: tokio_postgres::Error },
    /// The URL names no host to dial over TCP.
    #[error("{} names no host to dial over TCP", URL_VARIABLE)]
    NoHost,
    /// The URL names no user.
    #[error("{} names no user", URL_VARIABLE)]
    NoUser,
    /// The server refused a step of the setup, or could not be reached, as [`told`] words it.
    #[error("{what} failed: {told}")]
    Server { what: &'static str, told: String },
    /// A runtime to drop a test's database on could not be built.
    #[error("building a runtime to drop a test database failed: {0}")]
    Runtime(io::Error),
}

/// What `error` says of a step of the testkit's own that failed: the server's `SQLSTATE` and
/// message, or the client's words and their causes, where the server did not answer, with each
/// of `parts` left out, as [`left_out`] leaves them.
///
/// `parts` are what names the connection and the database it reaches, and its secrets: its host,
/// port, role and password, its database, and the names a statement quoted. A server's message
/// may name a role or a database, as a refused login does, and a client's the host and port it
/// dialled.
pub(crate) fn told(error: &tokio_postgres::Error, parts: &[String]) -> String {
    if let Some(db) = error.as_db_error() {
        let said = format!("{}: {}", db.code().code(), db.message());
        return left_out(said, parts);
    }
    let mut said = error.to_string();
    let mut cause = error.source();
    while let Some(inner) = cause {
        said = format!("{said}: {inner}");
        cause = inner.source();
    }
    left_out(said, parts)
}

/// `said` with each of `parts` put as `…`: a part of digits, as a port is, only where it stands
/// as a whole number, so the numbers of a message that hold its digits are left as they are.
///
/// The longest part goes first, so a part inside another, as a role that starts a database's
/// name, or a port among its letters, does not break the other's match and leave the rest of it.
pub(crate) fn left_out(said: String, parts: &[String]) -> String {
    let mut longest_first: Vec<&String> = parts.iter().filter(|part| !part.is_empty()).collect();
    longest_first.sort_by_key(|part| std::cmp::Reverse(part.len()));
    longest_first.into_iter().fold(said, |said, part| {
        if !part.bytes().all(|byte| byte.is_ascii_digit()) {
            return said.replace(part.as_str(), "…");
        }
        let mut left = String::with_capacity(said.len());
        let mut rest = said.as_str();
        while let Some(at) = rest.find(part.as_str()) {
            left.push_str(&rest[..at]);
            rest = &rest[at + part.len()..];
            let digit = |character: Option<char>| character.is_some_and(|c| c.is_ascii_digit());
            if digit(left.chars().next_back()) || digit(rest.chars().next()) {
                left.push_str(part);
            } else {
                left.push('…');
            }
        }
        left.push_str(rest);
        left
    })
}

/// The names `statement` quotes, between double quotes, and the strings it holds, between single
/// quotes, as the testkit writes them, with no quote doubled.
pub(crate) fn quoted(statement: &str) -> Vec<String> {
    let mut quoted = Vec::new();
    let mut rest = statement;
    while let Some(at) = rest.find(['"', '\'']) {
        let mark = &rest[at..=at];
        let after = &rest[at + 1..];
        let Some(end) = after.find(mark) else {
            break;
        };
        quoted.push(after[..end].to_owned());
        rest = &after[end + 1..];
    }
    quoted
}

/// Why a command of the container runtime did not give its output.
#[derive(Debug, thiserror::Error)]
pub(crate) enum CommandError {
    /// It did not end within the limit.
    #[error("no end to the command in {limit:?}")]
    TimedOut { limit: Duration },
    /// It could not be started or waited for.
    #[error("{0}")]
    Spawn(io::Error),
    /// It ended with a failure, and said why on its standard error.
    #[error("{status}: {stderr}")]
    Failed { status: ExitStatus, stderr: String },
}

/// The server refused to make a role that logs in as asked, which the server's own code and
/// message say why.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct Refused {
    message: String,
}

impl Refused {
    /// The refusal `error` says, as [`told`] words it, with each of `parts` left out.
    pub(super) fn of(error: &tokio_postgres::Error, parts: &[String]) -> Self {
        Self {
            message: told(error, parts),
        }
    }

    /// The server's code and message, or the client's where the server did not answer, without
    /// the names and secrets of the connection and of the role asked for.
    pub fn message(&self) -> &str {
        &self.message
    }
}

fn majors(known: &[u32]) -> String {
    known
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}
