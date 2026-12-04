//! The Postgres destination, served to a host that spawns it or reaches it where it listens.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use nurt_connector::destination_factory;
use nurt_connector::serve::Served;
use nurt_connector_postgres::PostgresDestination;

fn main() -> ExitCode {
    Served::serve(|| Served::new().with_destination(destination_factory::<PostgresDestination>()))
}
