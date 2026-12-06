//! The Postgres destination: what it declares, and the dialect of the statements it runs.

mod database;
mod dialect;
#[cfg(feature = "certify")]
mod read_back;
mod session;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::num::NonZeroU16;
use std::sync::Arc;

use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{STAGING_COLUMNS, SqlPlanner, TABLE_PREFIX};
use nurt_connector::{
    DecimalType, DeleteModes, IdentifierCase, IdentifierChars, IdentifierRules, LogicalType,
    NestedSupport, SchemaChanges, TimeUnit, TypeKind, WriteModes,
};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::connect::{Dialer, Pool, Purpose, Statements, failed};
use crate::types;
use crate::{ConnectionConfig, JsonColumn};
use dialect::Postgres;
pub use session::{PostgresSession, PostgresWriter};

/// The code of a schema the destination refuses to write in: one Postgres keeps for itself.
pub(crate) const SCHEMA_RESERVED: &str = "schema_reserved";

/// The name the server shows for the destination's connections.
const APPLICATION_NAME: &str = "nurt-postgres-destination";

/// The longest identifier Postgres keeps, in bytes.
pub(crate) const MAX_IDENTIFIER: NonZeroU16 = NonZeroU16::new(63).expect("63 is non-zero");

/// Configuration of [`PostgresDestination`].
#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PostgresDestinationConfig {
    /// How to reach the server.
    #[serde(flatten)]
    pub connection: ConnectionConfig,
    /// The schema tables are created in.
    #[serde(default = "public")]
    pub schema: String,
    /// The most table writers staging at once.
    #[serde(default = "eight")]
    pub writers: NonZeroU16,
    /// The type a JSON column is declared with.
    #[serde(default)]
    pub json: JsonColumn,
}

fn public() -> String {
    "public".to_owned()
}

fn eight() -> NonZeroU16 {
    NonZeroU16::new(8).expect("8 is non-zero")
}

/// Loads into a PostgreSQL database: each commit is one transaction that reads the pipeline's
/// fence row, publishes the staged rows, writes the state and writes its receipt into the row,
/// fenced by the pipeline's epoch and the key that landed last.
///
/// Every table has a staging table beside it, in the configured schema.
#[derive(Debug)]
pub struct PostgresDestination {
    dialer: Dialer,
    staging: Pool,
    planner: Arc<SqlPlanner<Postgres>>,
    schema: String,
    json: JsonColumn,
    writers: NonZeroU16,
}

#[destination(id = "sh.nurt.postgres")]
impl DestinationConnector for PostgresDestination {
    type Config = PostgresDestinationConfig;
    type Session = PostgresSession;

    fn capabilities(&self) -> Capabilities {
        capabilities(self.json, self.writers)
    }

    async fn connect(config: PostgresDestinationConfig, _context: &ConnectContext) -> Result<Self> {
        reserved(&config.schema)?;
        let dialer = Dialer::new(&config.connection)?;
        let staging = Pool::new(dialer.clone(), purpose(&config.schema), config.writers);
        Ok(Self {
            dialer,
            staging,
            planner: Arc::new(SqlPlanner::try_new(Postgres::new(config.json))?),
            schema: config.schema,
            json: config.json,
            writers: config.writers,
        })
    }

    async fn check(&self) -> Result<()> {
        let mut client = self.dialer.dial(&purpose(&self.schema)).await?;
        let kept = Statements::default();
        let tx = session::begin(&mut client, &kept).await?;
        session::prepared(&tx, &self.planner, &self.schema).await?;
        tx.rollback().await.map_err(failed("ending a check"))
    }

    async fn open(&self, context: &OpenContext) -> Result<Opened<PostgresSession>> {
        let client = self.dialer.dial(&purpose(&self.schema)).await?;
        PostgresSession::open(
            client,
            self.staging.clone(),
            Arc::clone(&self.planner),
            &self.schema,
            context.pipeline.clone(),
        )
        .await
    }
}

#[cfg(feature = "certify")]
impl ReadBack for PostgresDestination {
    async fn published(&self, table: &TableRef, rows: PublishedRows) -> Result<()> {
        read_back::published(
            &self.dialer,
            &self.planner,
            &self.schema,
            &table.name,
            &rows,
        )
        .await
    }
}

/// How connections are made: one purpose for every one the destination holds, whose bare names
/// reach `schema` alone.
fn purpose(schema: &str) -> Purpose {
    Purpose {
        application_name: APPLICATION_NAME,
        search_path: schema.to_owned(),
        read_only: false,
    }
}

/// Refuses a `schema` that starts with `pg_` or is `information_schema`, which Postgres keeps for
/// itself, as a `Config` error coded `schema_reserved`.
fn reserved(schema: &str) -> Result<()> {
    if schema.starts_with("pg_") || schema == "information_schema" {
        return Err(ConnectorError::config(format!(
            "the schema {schema:?} is one Postgres keeps for itself"
        ))
        .with_code(SCHEMA_RESERVED));
    }
    Ok(())
}

/// What the destination stores: every type of the native type table, widened in place only where
/// no value changes, with names kept as given.
pub(crate) fn capabilities(json: JsonColumn, writers: NonZeroU16) -> Capabilities {
    Capabilities {
        write_modes: WriteModes {
            append: true,
            replace: true,
            merge: true,
            history: true,
        },
        delete_modes: DeleteModes {
            hard: true,
            soft: true,
        },
        partial_updates: true,
        merge_changes: true,
        drop_tables: true,
        nested: NestedSupport {
            structs: false,
            lists: false,
            json: true,
        },
        types: stored_kinds(json),
        schema_changes: SchemaChanges {
            add_column: true,
            widenings: widenings(),
        },
        identifiers: IdentifierRules {
            case: IdentifierCase::Preserve,
            max_len: MAX_IDENTIFIER,
            chars: IdentifierChars::Any,
            reserved: STAGING_COLUMNS
                .iter()
                .map(|&name| name.to_owned())
                .collect(),
            reserved_table_prefixes: [TABLE_PREFIX, "pg_"].map(str::to_owned).into(),
        },
        max_parallel_writers: writers,
    }
}

/// The kinds the native type table stores, found by asking it about one type of each kind the
/// engine knows.
fn stored_kinds(json: JsonColumn) -> BTreeSet<TypeKind> {
    let decimal = DecimalType::new(1, 0).expect("a valid decimal");
    let micro = TimeUnit::Microsecond;
    let kinds = [
        LogicalType::Null,
        LogicalType::Bool,
        LogicalType::Int8,
        LogicalType::Int16,
        LogicalType::Int32,
        LogicalType::Int64,
        LogicalType::Float32,
        LogicalType::Float64,
        LogicalType::Decimal(decimal),
        LogicalType::Utf8,
        LogicalType::Binary,
        LogicalType::Date,
        LogicalType::Time(micro),
        LogicalType::Timestamp(micro, None),
        LogicalType::Duration(micro),
        LogicalType::Uuid,
        LogicalType::Json,
    ];
    kinds
        .iter()
        .filter(|logical| types::native(logical, json).is_some())
        .map(LogicalType::kind)
        .collect()
}

/// The widenings that change no value: a wider integer, `real` to `double precision`, and a
/// numeric that keeps its digits on both sides of the point.
///
/// `Int8` and `Int16` are both `smallint`, so widening one to the other changes nothing.
fn widenings() -> BTreeSet<(TypeKind, TypeKind)> {
    use TypeKind as K;
    BTreeSet::from([
        (K::Int8, K::Int16),
        (K::Int8, K::Int32),
        (K::Int8, K::Int64),
        (K::Int16, K::Int32),
        (K::Int16, K::Int64),
        (K::Int32, K::Int64),
        (K::Float32, K::Float64),
        (K::Decimal, K::Decimal),
    ])
}
