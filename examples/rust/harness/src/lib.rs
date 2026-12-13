#![forbid(unsafe_code)]
//! The harness that runs each CLI example of the repository as its README shows.
//!
//! A CLI example is a directory `examples/<connector>/<example>/` of files alone: its `nurt.yaml`,
//! the `compose.yaml` of the server it runs against, and a README whose ` ```console ` blocks are
//! one shell session. [`examples`] finds each, and [`Example::run`] runs its session: each `nurt`
//! command as it is written, on a pseudo-terminal, as a user's terminal shows it, with the
//! `nurt` and the connectors' binaries `just examples` built, installed as a user installs them;
//! and in place of `docker compose`, `psql` and `sqlite3`, the testkit's server and the same SQL.
//! What each command prints is held to what the README shows, but for the bytes, durations and
//! rates `nurt` prints, which differ from run to run.

mod command;
mod compose;
mod example;
mod machine;
mod postgres;
mod session;
mod sqlite;
mod steps;
mod terminal;

use std::fmt;

pub use example::{Example, examples};

/// Why an example failed, said with no part of a connection string.
#[derive(Debug)]
pub struct Failure {
    message: String,
}

impl Failure {
    /// The failure `message` says.
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for Failure {}
