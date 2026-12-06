//! The Postgres destination, served as the shipped binary serves it, panicking once a session is
//! open with all it was configured with and all it holds.
//!
//! The secret scan spawns it, to read what a host hears of a connector's panic on its standard
//! error. It is built only with the `panicking` feature, and never shipped.

#![forbid(unsafe_code)]

use std::process::ExitCode;

use nurt_connector::destination_factory;
use nurt_connector::prelude::*;
use nurt_connector::serve::Served;
use nurt_connector_postgres::{PostgresDestination, PostgresDestinationConfig, PostgresSession};

/// What starts the panic's message: text found nowhere else, which the scan must hear.
const SAID: &str = "canary-spawned-panic-said-4c8e";

/// The Postgres destination, which panics once its session is open.
#[derive(Debug)]
struct Panicking {
    destination: PostgresDestination,
    /// The configuration it was connected with, as `Debug` writes it.
    configured: String,
}

#[destination(id = "test.postgres-panicking")]
impl DestinationConnector for Panicking {
    type Config = PostgresDestinationConfig;
    type Session = PostgresSession;

    fn capabilities(&self) -> Capabilities {
        self.destination.capabilities()
    }

    async fn connect(config: PostgresDestinationConfig, context: &ConnectContext) -> Result<Self> {
        let configured = format!("{config:?}");
        let destination = PostgresDestination::connect(config, context).await?;
        Ok(Self {
            destination,
            configured,
        })
    }

    async fn check(&self) -> Result<()> {
        self.destination.check().await
    }

    async fn open(&self, context: &OpenContext) -> Result<Opened<PostgresSession>> {
        let opened = self.destination.open(context).await?;
        let (configured, destination) = (&self.configured, &self.destination);
        panic!("{SAID}: {configured} {destination:?} {:?}", opened.session);
    }
}

fn main() -> ExitCode {
    Served::serve(|| Served::new().with_destination(destination_factory::<Panicking>()))
}
