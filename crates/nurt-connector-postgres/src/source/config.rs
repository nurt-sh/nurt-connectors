//! The source's configuration: the server, the schemas discovery reads, the settings of its
//! tables, and how much is read at once.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::num::{NonZeroU16, NonZeroU32};

use nurt_connector::{ConnectorError, Result};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::ConnectionConfig;
use crate::types::LIMIT_EXCEEDED;

/// The most rows a batch may hold: the engine's limit, `nurt_wire::limits::BATCH_ROWS`, which no
/// crate the connector builds on offers.
pub(crate) const MAX_BATCH_ROWS: u32 = 1_048_576;

/// Configuration of [`PostgresSource`](super::PostgresSource).
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PostgresSourceConfig {
    /// How to reach the server.
    #[serde(flatten)]
    pub connection: ConnectionConfig,
    /// The schemas whose tables are discovered; every schema but the system's where absent.
    #[serde(default)]
    pub schemas: Option<Vec<String>>,
    /// Settings of tables, by schema and then by table, each name as the catalog keeps it.
    #[serde(default)]
    pub tables: BTreeMap<String, BTreeMap<String, TableConfig>>,
    /// The most connections reading at once.
    #[serde(default = "four")]
    pub readers: NonZeroU16,
    /// The most rows a batch holds, at most 1,048,576.
    #[serde(default = "batch_rows")]
    #[schemars(range(max = 1_048_576))]
    pub batch_rows: NonZeroU32,
}

/// The settings of one table.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableConfig {
    /// The column the table is read in the order of, and read incrementally by: a column that
    /// holds no nulls, of a type Postgres orders.
    pub cursor: Option<String>,
    /// The columns read as their exact text, whatever their type: the way to read a value its
    /// type's row of the type table refuses.
    #[serde(default)]
    pub as_text: Vec<String>,
}

fn four() -> NonZeroU16 {
    NonZeroU16::new(4).expect("4 is non-zero")
}

fn batch_rows() -> NonZeroU32 {
    NonZeroU32::new(65_536).expect("65,536 is non-zero")
}

impl PostgresSourceConfig {
    /// Refuses a configuration whose connection is invalid, or that asks for batches larger than
    /// the engine takes, as a `Config` error that quotes no value of the connection.
    pub(crate) fn checked(&self) -> Result<()> {
        self.connection.resolved()?;
        if self.batch_rows.get() > MAX_BATCH_ROWS {
            return Err(ConnectorError::config(format!(
                "batch_rows is {}, over the engine's limit of {MAX_BATCH_ROWS} rows a batch",
                self.batch_rows
            ))
            .with_code(LIMIT_EXCEEDED));
        }
        Ok(())
    }
}
