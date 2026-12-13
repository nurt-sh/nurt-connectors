//! Starts one Postgres as `Postgres::shared` does, prints the variables that make tests use it
//! as `export` lines, and removes it when interrupted, or when the process that started it ends,
//! a start in progress included.
//!
//! Each recipe that runs tests runs it once, through `scripts/postgres/server.sh`, so every test
//! process of the run, each mutant's among them, shares one server.

#![forbid(unsafe_code)]

use std::env;
use std::os::unix::process::parent_id;
use std::process::ExitCode;
use std::time::Duration;

use connectors_testkit::Postgres;
use tokio::signal;
use tokio::signal::unix::{self, SignalKind};
use tokio::time;

#[tokio::main]
#[expect(
    clippy::print_stdout,
    reason = "the export lines are this program's output"
)]
#[expect(clippy::print_stderr, reason = "a refusal is for whoever ran it")]
async fn main() -> ExitCode {
    // Taken before anything else, from the caller where it says who it is, so that a caller that
    // ends while the server is still starting, a pull included, is noticed too.
    let expected = env::args()
        .nth(1)
        .and_then(|pid| pid.parse().ok())
        .unwrap_or_else(parent_id);
    let orphaned = async {
        while parent_id() == expected {
            time::sleep(Duration::from_secs(1)).await;
        }
    };
    tokio::pin!(orphaned);

    let started = tokio::select! {
        biased;
        () = &mut orphaned => None,
        postgres = Postgres::shared() => Some(postgres),
    };
    let Some(started) = started else {
        eprintln!("the process that started this has ended: the server's start is abandoned");
        return ExitCode::FAILURE;
    };
    let Some(postgres) = started else {
        return ExitCode::FAILURE;
    };
    if !postgres.restartable() {
        eprintln!("NURT_TEST_POSTGRES_URL is set: that server is running already");
        return ExitCode::FAILURE;
    }
    println!("export NURT_TEST_POSTGRES_URL='{}'", postgres.url());
    println!("export NURT_TEST_POSTGRES_CA='{}'", postgres.ca().display());

    let mut terminated = unix::signal(SignalKind::terminate()).expect("listening for SIGTERM");
    tokio::select! {
        biased;
        _ = signal::ctrl_c() => {}
        _ = terminated.recv() => {}
        () = &mut orphaned => {}
    }
    postgres.remove().await;
    ExitCode::SUCCESS
}
