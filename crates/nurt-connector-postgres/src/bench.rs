//! What the benches reach: rows as one binary `COPY` in the destination's own encoding, which a
//! bench's bare baseline sends and the source's bench loads its table with; the source, its tables
//! split one range a size the bench names; and the statements the source's reads send, which the
//! source's bare baselines send alone.
//!
//! Built only with the `bench` feature, and not a surface to rely on.

#[cfg(test)]
mod tests;

use std::num::NonZeroU64;

use bytes::{Bytes, BytesMut};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::codes::TYPE_UNSTORABLE;
use nurt_connector::{
    ConnectContext, ConnectorError, PartitionId, Result, SourceConnector as _, SourceFactory,
    StreamName, in_quotes, parse_config, source_factory_from,
};

use crate::source;
use crate::types::{self, COPY_HEADER, COPY_TRAILER};
use crate::{PostgresSource, PostgresSourceConfig};

/// The bytes of a table each range of the source's split reads, about, where a bench names no
/// other size: a split reads a table in one range a `RANGE_BYTES` of its size, as `pg_table_size`
/// counts it.
pub const RANGE_BYTES: NonZeroU64 = source::RANGE_BYTES;

/// The name the server shows for the source's connections, by which a bench counts them.
pub const APPLICATION_NAME: &str = source::APPLICATION_NAME;

/// What sets a read's bounds, `$1`, as the setting `nurt.bounds`, for its transaction alone: the
/// statement a read of the source runs before its `COPY`, where it holds its rows to bounds.
pub const SET_BOUNDS: &str = source::SET_BOUNDS;

/// What the source sends to read the partitions of a plan of each of its streams.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Statements {
    /// The settings each of the source's connections runs as it opens, one batch of statements.
    pub session: String,
    /// Each partition's read, in the order of its stream and its plan.
    pub reads: Vec<Read>,
}

/// What one read of a partition sends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Read {
    /// The stream it reads.
    pub stream: StreamName,
    /// The partition it reads.
    pub partition: PartitionId,
    /// The bounds it sets by [`SET_BOUNDS`] in its transaction before its `COPY`, as JSON; none
    /// where it reads none.
    pub bounds: Option<String>,
    /// Its `COPY (SELECT …) TO STDOUT (FORMAT binary)`, which reads its partition from its start.
    pub copy: String,
}

/// `batches`' rows as one binary `COPY` into columns declared `declared`, each as `format_type`
/// prints it: its header, each row's tuple as the destination encodes it, without the columns a
/// staging table adds, and its trailer.
///
/// # Errors
///
/// A `Data` error coded `type_unstorable` for a declared type the destination does not write, and
/// the destination's refusal of a value it does not store.
pub fn copy(batches: &[RecordBatch], declared: &[&str]) -> Result<Bytes> {
    let columns = declared
        .iter()
        .map(|text| {
            types::declared(text).ok_or_else(|| {
                let declared = in_quotes(text);
                ConnectorError::data(format!("{declared} names no type the destination writes"))
                    .with_code(TYPE_UNSTORABLE)
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut out = BytesMut::from(COPY_HEADER);
    for batch in batches {
        types::storable(batch, &columns)?;
        types::encode(batch, &columns, &[], 0, &mut out)?;
    }
    out.extend_from_slice(COPY_TRAILER);
    Ok(out.freeze())
}

/// The engine-facing factory of the source, as `source_factory::<PostgresSource>()` makes it, but
/// whose sources split their tables one range a `range_bytes` of their size, in place of
/// [`RANGE_BYTES`]: a size at least a table's reads it whole.
pub fn source_factory(range_bytes: NonZeroU64) -> Box<dyn SourceFactory> {
    let spec = nurt_connector::source_factory::<PostgresSource>()
        .spec()
        .clone();
    source_factory_from::<PostgresSource, _, _>(
        spec,
        move |config, _| Box::pin(async move { connected(&config, range_bytes).await }),
        |_, _| None,
    )
}

/// What the source `config` names, its tables split one range a `range_bytes` of their size, sends
/// to read each partition a plan of each of its streams names from empty state, as
/// [`source_factory`]'s source reads them.
///
/// # Errors
///
/// The source's own refusal of `config`, of its connection or of its discovery, and of a plan or a
/// read's transaction.
pub async fn statements(config: &serde_json::Value, range_bytes: NonZeroU64) -> Result<Statements> {
    let source = connected(config, range_bytes).await?;
    Ok(Statements {
        session: source.session(),
        reads: source.reads().await?,
    })
}

/// The source `config` names, as the engine connects it, its tables split one range a
/// `range_bytes` of their size.
async fn connected(config: &serde_json::Value, range_bytes: NonZeroU64) -> Result<PostgresSource> {
    let config = parse_config::<PostgresSourceConfig>(config)?;
    let source = PostgresSource::connect(config, &ConnectContext::new()).await?;
    Ok(source.with_range_bytes(range_bytes))
}
