//! The Postgres source: the tables of a database, each a stream, which it discovers as it
//! connects.

#[cfg(feature = "bench")]
mod bench;
mod boundary;
mod catalog;
mod config;
mod cursor;
#[cfg(feature = "fuzzing")]
pub(crate) mod fuzzing;
mod part;
mod query;
mod ranges;
mod read;
mod snapshot;
mod stream;
#[cfg(test)]
mod tests;

use std::num::{NonZeroU32, NonZeroU64};

use nurt_connector::limits::MAX_CATALOG_STREAMS;
use nurt_connector::prelude::*;

use crate::connect::{Dialer, Pool, Purpose, commit, source_failed};
use catalog::Table;
use stream::QueriedTable;

#[cfg(test)]
pub(crate) use catalog::columns;
pub use config::{PostgresSourceConfig, TableConfig};
#[cfg(feature = "bench")]
pub(crate) use query::SET_BOUNDS;
pub(crate) use ranges::RANGE_BYTES;

/// The name the server shows for the source's connections.
pub(crate) const APPLICATION_NAME: &str = "nurt-postgres-source";

/// How the source's connections are made: read only, and bare names reach the system's catalog
/// alone.
pub(crate) fn purpose() -> Purpose {
    Purpose {
        application_name: APPLICATION_NAME,
        search_path: "pg_catalog".to_owned(),
        read_only: true,
        row_security: false,
    }
}

/// Reads the tables, partitioned tables, views and materialized views of a PostgreSQL database,
/// each a stream named by its schema and its name.
///
/// It discovers them as it connects, in one snapshot of the catalog: the source's streams are
/// those it found then, and `check` fails once one no longer stands as it was found.
#[derive(Debug)]
pub struct PostgresSource {
    dialer: Dialer,
    /// The connections that read, at most `readers` of them.
    readers: Pool,
    /// The most rows a batch holds.
    batch_rows: NonZeroU32,
    /// The bytes of a table each range of a split reads, about: [`RANGE_BYTES`], but where a bench
    /// gives the source another size.
    range_bytes: NonZeroU64,
    streams: Vec<QueriedTable>,
}

#[source(id = "sh.nurt.postgres")]
impl SourceConnector for PostgresSource {
    type Config = PostgresSourceConfig;

    async fn connect(config: PostgresSourceConfig, _context: &ConnectContext) -> Result<Self> {
        Self::connected(config, MAX_CATALOG_STREAMS).await
    }

    async fn check(&self) -> Result<()> {
        let mut client = self.dialer.dial(&purpose()).await?;
        let tx = catalog::begin(&mut client)
            .await
            .map_err(source_failed("reading the catalog"))?;
        let held: Vec<&Table> = self.streams.iter().map(QueriedTable::table).collect();
        catalog::holds(&tx, &held).await?;
        tx.rollback().await.map_err(source_failed("ending a check"))
    }

    fn streams(&self) -> Streams<Self> {
        let mut streams = Streams::new();
        for stream in &self.streams {
            streams = streams.with(stream.clone());
        }
        streams
    }
}

impl PostgresSource {
    /// The source `config` names, whose discovery finds at most `most` tables.
    ///
    /// The connection discovery runs on is the first of the readers'.
    async fn connected(config: PostgresSourceConfig, most: usize) -> Result<Self> {
        config.checked()?;
        let dialer = Dialer::new(&config.connection)?;
        let readers = Pool::new(dialer.clone(), purpose(), config.readers);
        let mut pooled = readers.get().await?;
        let ticket = pooled.ticket();
        let tx = catalog::begin(&mut pooled)
            .await
            .map_err(source_failed("reading the catalog"))?;
        let tables = catalog::discover(&tx, &config, most).await?;
        let committed = commit(tx, ticket)
            .await
            .map_err(source_failed("ending the catalog's read"))?;
        pooled.release(committed);
        let streams = tables
            .into_iter()
            .map(QueriedTable::new)
            .collect::<Result<_>>()?;
        Ok(Self {
            dialer,
            readers,
            batch_rows: config.batch_rows,
            range_bytes: RANGE_BYTES,
            streams,
        })
    }
}
