//! Certification of a destination in process: the probe that reads back what it published.

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use arrow_array::RecordBatch;
use nurt_connector::testing::Probe;
use nurt_connector::{
    BoxFuture, ConnectContext, PublishedReader, PublishedRows, ReadBack, Result, TableRef,
    readable_destination_factory,
};

/// What drops a column of a table as someone outside the pipeline would.
type Dropping = Box<dyn Fn(&TableRef, &str) -> BoxFuture<'static, Result<()>> + Send + Sync>;

/// A probe that reads a destination's tables through its own `ReadBack`, and drops a
/// column as someone outside the pipeline would, through `drop`.
pub struct ReadingProbe<D> {
    reader: Arc<dyn PublishedReader>,
    drop: Dropping,
    destination: PhantomData<fn() -> D>,
}

impl<D: ReadBack> ReadingProbe<D> {
    /// A probe reading what destination `D`, connected with `config` as certification connects
    /// it, published, which drops a column through `drop`.
    ///
    /// # Errors
    ///
    /// Why `D` did not connect with `config`.
    pub async fn connect(
        config: serde_json::Value,
        drop: impl Fn(&TableRef, &str) -> BoxFuture<'static, Result<()>> + Send + Sync + 'static,
    ) -> Result<Self> {
        let (_, reader) = readable_destination_factory::<D>()
            .connect_reading(config, ConnectContext::new())
            .await?;
        Ok(Self {
            reader,
            drop: Box::new(drop),
            destination: PhantomData,
        })
    }
}

impl<D> fmt::Debug for ReadingProbe<D> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReadingProbe")
            .finish_non_exhaustive()
    }
}

impl<D: Send + Sync> Probe for ReadingProbe<D> {
    fn published<'a>(&'a self, table: &'a TableRef) -> BoxFuture<'a, Result<Vec<RecordBatch>>> {
        Box::pin(PublishedRows::gather(self.reader.as_ref(), table))
    }

    fn drops_columns(&self) -> bool {
        true
    }

    fn drop_column<'a>(
        &'a self,
        table: &'a TableRef,
        column: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        (self.drop)(table, column)
    }
}
