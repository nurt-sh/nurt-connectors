//! What a bench reaches of the source: the source split one range a size the bench names, and the
//! statements its reads send, which a bench's bare baseline sends alone.
//!
//! Built only with the `bench` feature, as [`crate::bench`] is, whose surface this serves.

use std::num::NonZeroU64;

use nurt_connector::{ContextExt as _, Exclusion, Result, StreamState};

use super::cursor::Position;
use super::part::Part;
use super::{PostgresSource, catalog, purpose, query, ranges, snapshot};
use crate::bench::Read;
use crate::connect::{commit, source_failed};

impl PostgresSource {
    /// The source, its tables split one range a `range_bytes` of their size, in place of
    /// [`RANGE_BYTES`](super::RANGE_BYTES).
    pub(crate) fn with_range_bytes(mut self, range_bytes: NonZeroU64) -> Self {
        self.range_bytes = range_bytes;
        self
    }

    /// The settings each of the source's connections runs as it opens, one batch of statements.
    pub(crate) fn session(&self) -> String {
        self.dialer.session(&purpose())
    }

    /// What each read of a plan of each of the source's streams from empty state sends: its
    /// partition, the bounds it sets, and its `COPY`, read from its start of every column, in the
    /// plan's order.
    ///
    /// Each statement is what a read builds, its bounds populated over the base the read's own
    /// transaction finds, which this takes of each table as a read does, and ends.
    pub(crate) async fn reads(&self) -> Result<Vec<Read>> {
        let mut reads = Vec::new();
        for stream in &self.streams {
            let table = stream.table();
            for partition in ranges::planned(self, table, &StreamState::default()).await? {
                let part = Part::of(table, &partition)?;
                let subject = format!("table {}", catalog::named(&table.schema, &table.name));
                let mut pooled = self.readers.get().await.about(&subject)?;
                let ticket = pooled.ticket();
                let snapshot::Taken { tx, base, .. } =
                    snapshot::taken(&mut pooled, table, &subject).await?;
                let excluded = Exclusion::default();
                let read = query::query(table, &part, &Position::Start, &excluded, base);
                let committed = commit(tx, ticket)
                    .await
                    .map_err(source_failed("ending the read"))
                    .about(&subject)?;
                pooled.release(committed);
                reads.push(Read {
                    stream: table.stream.clone(),
                    partition: partition.id().clone(),
                    bounds: read.bounds,
                    copy: read.sql,
                });
            }
        }
        Ok(reads)
    }
}
