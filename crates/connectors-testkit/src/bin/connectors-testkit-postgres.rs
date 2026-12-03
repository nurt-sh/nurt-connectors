//! Starts one Postgres as `Postgres::shared` does, prints the variables that make tests use it
//! as `export` lines, and removes it when interrupted, or when the process that started it ends.
//!
//! `just mutants-diff` runs it once, so every mutant's tests share one server.

#![forbid(unsafe_code)]

use std::{os::unix::process::parent_id, process::ExitCode, time::Duration};

use connectors_testkit::Postgres;
use tokio::{
    signal::{
        self,
        unix::{self, SignalKind},
    },
    time,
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
    let parent = parent_id();
    let orphaned = async {
        while parent_id() == parent {
            time::sleep(Duration::from_secs(1)).await;
        }
    };
    tokio::select! {
        biased;
        _ = signal::ctrl_c() => {}
        _ = terminated.recv() => {}
        () = orphaned => {}
    }
    postgres.remove().await;
    ExitCode::SUCCESS
}
