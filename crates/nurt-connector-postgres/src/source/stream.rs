//! A table as a stream: what the stream declares of it, the partitions a plan of it reads, and
//! their reads.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use nurt_connector::prelude::*;
use nurt_connector::{Checkpointing, ReadMode, TableSchema};

use super::PostgresSource;
use super::catalog::Table;
use super::cursor::Position;
use super::part::Part;
use super::{ranges, read};

/// A table the source discovered, which it offers as one stream.
#[derive(Clone, Debug)]
pub(crate) struct QueriedTable {
    table: Arc<Table>,
    /// What the stream declares, made once as the table was discovered.
    spec: StreamSpec,
}

impl QueriedTable {
    /// The stream `table` is; refused where its columns make no schema.
    pub(crate) fn new(table: Table) -> Result<Self> {
        let spec = spec(&table)?;
        Ok(Self {
            table: Arc::new(table),
            spec,
        })
    }

    /// The table the stream reads.
    pub(crate) fn table(&self) -> &Table {
        &self.table
    }
}

/// What the stream of `table` declares: its columns as they land, its primary key, a full read,
/// and an incremental one where the configuration gives it a cursor column, whose read ends at a
/// checkpoint past the last value it read, from which the next reads on.
///
/// A queried table can be read again from any cursor, and checkpoints where its read chooses.
fn spec(table: &Table) -> Result<StreamSpec> {
    let fields = table
        .columns
        .iter()
        .map(|(_, reading)| reading.field.clone())
        .collect();
    let schema = TableSchema::new(fields).map_err(|error| {
        ConnectorError::internal(format!(
            "the columns of {} are no schema: {error}",
            table.stream
        ))
    })?;
    let modes = if table.cursor.is_some() {
        vec![ReadMode::Full, ReadMode::Incremental]
    } else {
        vec![ReadMode::Full]
    };
    let spec = StreamSpec::new(table.stream.clone())
        .with_schema(schema)
        .with_read_modes(modes)
        .with_checkpointing(Checkpointing::Natural)
        .with_replayable(true);
    if table.key.is_empty() {
        return Ok(spec);
    }
    let key = table
        .key
        .iter()
        .map(|&index| table.columns[index].0.name.as_str());
    Ok(spec.with_primary_key(key))
}

impl ReadStream<PostgresSource> for QueriedTable {
    type Cursor = Position;

    fn spec(&self) -> StreamSpec {
        self.spec.clone()
    }

    /// Partitions that end: the whole table, ranges of its key, or the partition a table read by
    /// its cursor column is read in, as [`ranges::planned`] plans them.
    async fn partitions(
        &self,
        source: &PostgresSource,
        state: &StreamState,
    ) -> Result<Vec<Partition>> {
        ranges::planned(source, &self.table, state).await
    }

    async fn read(
        &self,
        source: &PostgresSource,
        partition: &Partition,
        cursor: Position,
        out: &mut Emitter<Position>,
    ) -> Result<()> {
        let part = Part::of(&self.table, partition)?;
        read::read(source, &self.table, &part, &cursor, out).await
    }
}
