//! Starts one Postgres as `Postgres::shared` does, prints the variables that make tests use it
//! as `export` lines, and removes it when interrupted.
//!
//! `just mutants-diff` runs it once, so every mutant's tests share one server.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use connectors_testkit::Postgres;
use tokio::signal::{
    self,
    unix::{self, SignalKind},
};

#[tokio::main]
#[expect(
    clippy::print_stdout,
    reason = "the export lines are this program's output"
)]
#[expect(clippy::print_stderr, reason = "a refusal is for whoever ran it")]
async fn main() -> ExitCode {
    let Some(postgres) = Postgres::shared().await else {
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
    }
    postgres.remove().await;
    ExitCode::SUCCESS
}
