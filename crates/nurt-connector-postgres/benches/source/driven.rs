//! The source driven as the engine drives it in its own process: each partition's read on a task
//! of its own, no more at once than the engine's read slots, into a channel of the engine's
//! buffer held to the limits an in-process read is held to, drained as the engine takes each
//! event, and every batch let go of at once.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nurt::arrow::compute::concat_batches;
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::Int64Type;
use nurt_connector::{
    Limits, Partition, PartitionFeed, Push, ReadRequest, Source, SourceEvent, StreamName,
    partition_channel,
};
use nurt_engine::EngineConfig;
use tokio::sync::Semaphore;

use crate::mixed::mixed;

/// What the engine drives a source's reads with in its own process, at its defaults.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Engine {
    /// The partitions it reads at once.
    pub(crate) partitions: usize,
    /// The events each partition's channel buffers.
    pub(crate) buffer: NonZeroUsize,
    /// The limits it holds each read's pushes to.
    pub(crate) limits: Limits,
}

impl Engine {
    /// The engine's own, at its defaults.
    pub(crate) fn defaults() -> Self {
        let config = EngineConfig::default();
        Self {
            partitions: config.partitions().get(),
            buffer: config.partition_buffer(),
            limits: config.limits(),
        }
    }
}

/// What one batch the source pushed held, kept as it is let go of: its rows, the ids of its first
/// and last, and its first row, copied apart from it.
#[derive(Clone, Debug)]
pub(crate) struct Batched {
    pub(crate) rows: usize,
    pub(crate) first: i64,
    pub(crate) last: i64,
    pub(crate) sample: RecordBatch,
}

impl Batched {
    fn of(batch: &RecordBatch) -> Self {
        let ids = batch
            .column_by_name("id")
            .and_then(|ids| ids.as_primitive_opt::<Int64Type>())
            .expect("a batch's ids are bigints");
        let sample = concat_batches(&batch.schema(), [&batch.slice(0, 1)])
            .expect("a batch's first row, copied");
        Self {
            rows: batch.num_rows(),
            first: ids.value(0),
            last: ids.value(ids.len() - 1),
            sample,
        }
    }
}

/// What one partition's read sent, and how long it took from when it took its slot.
#[derive(Clone, Debug, Default)]
pub(crate) struct Drained {
    pub(crate) took: Duration,
    pub(crate) batches: Vec<Batched>,
    pub(crate) checkpoints: usize,
    /// Events neither a batch nor a checkpoint.
    pub(crate) others: usize,
}

/// Takes each event `feed` gives until the read ends, keeping what [`Batched`] keeps of each
/// batch and counting the rest.
async fn drain(mut feed: PartitionFeed) -> Drained {
    let mut drained = Drained::default();
    while let Some(event) = feed.recv().await {
        match event {
            SourceEvent::Push(Push::Arrow(batch)) => drained.batches.push(Batched::of(&batch)),
            SourceEvent::Checkpoint { .. } => drained.checkpoints += 1,
            _ => drained.others += 1,
        }
    }
    drained
}

/// Reads `partitions` of `stream` from `source`, each from its start, as `engine` reads them:
/// how long from the first read's start to the last one's end, and what each sent, in the plan's
/// order.
///
/// # Panics
///
/// Where a read fails.
pub(crate) async fn read(
    source: &Arc<dyn Source>,
    stream: &StreamName,
    partitions: &[Partition],
    engine: Engine,
) -> (Duration, Vec<Drained>) {
    let slots = Arc::new(Semaphore::new(engine.partitions));
    let started = Instant::now();
    let mut reads = Vec::with_capacity(partitions.len());
    for partition in partitions {
        let (source, slots) = (Arc::clone(source), Arc::clone(&slots));
        let request = ReadRequest::new(stream.clone(), partition.clone(), None);
        reads.push(tokio::spawn(async move {
            let _slot = slots.acquire_owned().await.expect("the slots stay open");
            let began = Instant::now();
            let (sink, feed) = partition_channel(engine.buffer);
            let sink = sink.within(engine.limits);
            let (read, mut drained) = tokio::join!(source.read(request, sink), drain(feed));
            read.unwrap_or_else(|error| panic!("a read fails: {error}"));
            drained.took = began.elapsed();
            drained
        }));
    }
    let mut drained = Vec::with_capacity(reads.len());
    for read in reads {
        drained.push(read.await.expect("a read's task ends"));
    }
    (started.elapsed(), drained)
}

/// Holds what a run's reads sent to the table of `rows` rows read from its start, in batches of
/// `batch_rows` rows: every row once; every batch of a read but its last of `batch_rows` rows, so
/// no limit but the batch size bounds them, and its last of no more; no event but batches and
/// checkpoints, a checkpoint after each batch but each read's last; and each batch's first row as
/// the engine's fixtures make it.
///
/// # Panics
///
/// Where any of it does not hold.
pub(crate) fn check(drained: &[Drained], rows: i64, batch_rows: u32) {
    let size = usize::try_from(batch_rows).expect("a batch size");
    let mut batches: Vec<&Batched> = drained.iter().flat_map(|read| &read.batches).collect();
    batches.sort_by_key(|batch| batch.first);
    let mut next = 0;
    for batch in &batches {
        let held = i64::try_from(batch.rows).expect("a batch's rows");
        assert_eq!(
            batch.first, next,
            "the batches read every row once, in order"
        );
        assert_eq!(batch.last - batch.first + 1, held, "a batch's ids run on");
        next = batch.last + 1;
    }
    assert_eq!(next, rows, "every row is read");
    for read in drained {
        assert_eq!(read.others, 0, "a read sends batches and checkpoints alone");
        assert_eq!(
            read.checkpoints + 1,
            read.batches.len(),
            "a read checkpoints after each batch but its last"
        );
        let (last, full) = read.batches.split_last().expect("a read sends a batch");
        for batch in full {
            assert_eq!(batch.rows, size, "a batch of a read but its last is full");
        }
        assert!(
            last.rows <= size,
            "a read's last batch of {} rows",
            last.rows
        );
    }
    for batch in batches {
        let expected = RecordBatch::try_from_iter(mixed(&[batch.first], &[Some(0)]))
            .expect("a row of the fixtures");
        for (column, field) in batch.sample.schema().fields().iter().enumerate() {
            let wanted = expected
                .column_by_name(field.name())
                .expect("a mixed column");
            assert_eq!(
                batch.sample.column(column).as_ref(),
                wanted.as_ref(),
                "the column {} of the row {}",
                field.name(),
                batch.first
            );
        }
    }
}
