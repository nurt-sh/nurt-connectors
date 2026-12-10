//! The Postgres source and destination, served to a host that spawns them or reaches them where
//! they listen.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use nurt_connector::serve::Served;
use nurt_connector::{destination_factory, source_factory};
use nurt_connector_postgres::{PostgresDestination, PostgresSource};

fn main() -> ExitCode {
    Served::serve(|| {
        Served::new()
            .with_source(source_factory::<PostgresSource>())
            .with_destination(destination_factory::<PostgresDestination>())
    })
}
