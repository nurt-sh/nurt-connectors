//! A panic injected in the connector: a destination of this test alone that is the Postgres
//! destination, and panics once its session is open, saying all the destination was configured
//! with and all it and its session hold, as a panic that formats the connector's state would.
//!
//! Another says the password it was configured with, raw, as a panic that formats a secret it
//! holds would.
//!
//! It is a test's path, compiled into this test alone: the shipped binary holds no way to panic
//! on purpose.

use nurt_connector::prelude::*;
use nurt_connector_postgres::{PostgresDestination, PostgresDestinationConfig, PostgresSession};

/// The id the destination answers to.
pub(super) const ID: &str = "test.postgres-panicking";

/// What starts the panic's message: text found nowhere else, which the scan must find where the
/// panic is reported, so it is seen to look there.
pub(super) const SAID: &str = "canary-panic-said-7d1f";

/// The Postgres destination, which panics once its session is open.
#[derive(Debug)]
pub(super) struct Panicking {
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

/// The id the telling destination answers to.
pub(super) const TELLING_ID: &str = "test.postgres-telling";

/// The Postgres destination, which panics once its session is open saying the password it was
/// configured with, as a panic that formats a secret it holds would: only a host that resolved
/// the password knows it for one, so it is planted by reference alone.
#[derive(Debug)]
pub(super) struct Telling {
    destination: PostgresDestination,
    /// The password it was connected with, as it was sent.
    password: String,
}

#[destination(id = "test.postgres-telling")]
impl DestinationConnector for Telling {
    type Config = PostgresDestinationConfig;
    type Session = PostgresSession;

    fn capabilities(&self) -> Capabilities {
        self.destination.capabilities()
    }

    async fn connect(config: PostgresDestinationConfig, context: &ConnectContext) -> Result<Self> {
        let password = config.connection.password.as_ref();
        let password = password.map(|password| password.expose().clone());
        let destination = PostgresDestination::connect(config, context).await?;
        Ok(Self {
            destination,
            password: password.unwrap_or_default(),
        })
    }

    async fn check(&self) -> Result<()> {
        self.destination.check().await
    }

    async fn open(&self, context: &OpenContext) -> Result<Opened<PostgresSession>> {
        drop(self.destination.open(context).await?);
        panic!("{SAID}: the password is {}", self.password);
    }
}
