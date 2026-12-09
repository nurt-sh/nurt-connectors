//! The source's configuration: the server, the schemas discovery reads, the settings of its
//! tables, and how much is read at once.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::num::{NonZeroU16, NonZeroU32};

use nurt_connector::{ConnectorError, LimitExceeded, Result};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::ConnectionConfig;
use crate::config::{SCHEMA_RESERVED, system};

/// The most rows a batch may hold: the engine's limit, `nurt_wire::limits::BATCH_ROWS`.
///
/// It is a copy, which a test holds to the engine's: `nurt_connector` offers it only as the
/// default of [`Limits`](nurt_connector::Limits), which no constant, such as the configuration's
/// schema needs, can read, at the engine's commit this workspace builds against.
pub(crate) const MAX_BATCH_ROWS: u32 = 1_048_576;

/// The code of a configuration whose `schemas` lists no schema.
pub(crate) const SCHEMAS_EMPTY: &str = "schemas_empty";

/// The code of a name the configuration holds that no Postgres name is: one that holds a NUL.
pub(crate) const NAME_INVALID: &str = "name_invalid";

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
    /// The column the table is read incrementally by, in full and past the last value a read
    /// read: of a type Postgres orders by a default btree ordering whose operators a statement
    /// can name.
    ///
    /// The source checks its type as it connects, and a read refuses the table while the column
    /// holds a null, which no read past a value reads.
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
    /// Refuses a configuration whose connection is invalid, that asks for batches larger than the
    /// engine takes, whose `schemas` lists none or one of the system's, or that names anything by
    /// a name no Postgres name is, as a `Config` error that quotes no value of the connection.
    pub(crate) fn checked(&self) -> Result<()> {
        self.connection.resolved()?;
        if self.batch_rows.get() > MAX_BATCH_ROWS {
            return Err(ConnectorError::config_exceeds(LimitExceeded {
                name: "batch_rows",
                limit: u64::from(MAX_BATCH_ROWS),
                actual: u64::from(self.batch_rows.get()),
            }));
        }
        if let Some(schemas) = &self.schemas {
            if schemas.is_empty() {
                return Err(ConnectorError::config(
                    "schemas lists no schema, so the source would read nothing: list one, or \
                     leave schemas out to read every schema but the system's",
                )
                .with_code(SCHEMAS_EMPTY));
            }
            for schema in schemas {
                named("schemas", schema)?;
                if system(schema) {
                    return Err(ConnectorError::config(
                        "schemas lists a schema Postgres keeps for itself, one whose name starts \
                         with pg_ or information_schema, which discovery never reads",
                    )
                    .with_code(SCHEMA_RESERVED));
                }
            }
        }
        for (schema, tables) in &self.tables {
            named("tables", schema)?;
            for (table, settings) in tables {
                named("tables", table)?;
                let columns = settings.cursor.iter().chain(&settings.as_text);
                for column in columns {
                    named("tables", column)?;
                }
            }
        }
        Ok(())
    }
}

/// Refuses `name`, which the configuration's `field` holds, where it holds a NUL, which no
/// Postgres name does.
fn named(field: &str, name: &str) -> Result<()> {
    if name.contains('\0') {
        return Err(ConnectorError::config(format!(
            "{field} names something by a name that holds a NUL, which no Postgres name holds"
        ))
        .with_code(NAME_INVALID));
    }
    Ok(())
}
