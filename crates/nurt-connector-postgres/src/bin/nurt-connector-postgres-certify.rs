//! The Postgres source and destination as the shipped binary serves them, the destination reading
//! back what it published for certification over the wire: built only with the `certify` feature,
//! and never shipped.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use nurt_connector::serve::Served;
use nurt_connector::{readable_destination_factory, source_factory};
use nurt_connector_postgres::{PostgresDestination, PostgresSource};

fn main() -> ExitCode {
    Served::serve(|| {
        Served::new()
            .with_source(source_factory::<PostgresSource>())
            .with_destination(readable_destination_factory::<PostgresDestination>())
    })
}
