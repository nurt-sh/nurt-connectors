//! The round trips, statements and preparations a flush and a commit take, counted by a proxy in
//! front of the server: what a load of many small commits pays for each, whatever its rows.
//!
//! A cycle is that of the bench's case of ten thousand rows a commit: one batch a flush, then a
//! commit of what it staged, into a table that appends. The first cycle dials the pool's
//! connection, which a later one finds idle; every cycle after it repeats what the second does,
//! and the counts are those of the cycles after the first.
//!
//! The counts are exact on this test's one thread: a request is queued as its future is first
//! polled, so statements a connector sends at once are written before the proxy reads any of
//! them, and so before the server can answer one.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use connectors_testkit::{Counts, Postgres, Proxy};
use nurt_connector::{
    CommitKey, CommitMeta, ConnectContext, DestinationWriter, Field, LogicalType, OpenContext,
    OpenedSession, PipelineId, SchemaVersion, SegmentId, SegmentSet, TableChange, TablePath,
    TableRef, TableSchema, destination_factory,
};
use nurt_connector_postgres::PostgresDestination;

use crate::plain;

/// How many cycles of a flush and a commit the test runs.
const CYCLES: u64 = 3;

/// The rows of each cycle's batch.
const ROWS: i64 = 1_000;

/// What a flush asks of its server: the pool's probe of the idle connection, `START`, the staging
/// table's lock, its owner and name read, both column lists read at once, the `COPY` and the
/// segment's record, then `COMMIT`, whose answer says the connection can go back to the pool.
const FLUSH: Counts = Counts {
    trips: 16,
    statements: 9,
    parses: 6,
};

/// What a commit asks of its server: `START`, the commit made durable, the pipeline's lock, the
/// fence row and what was staged read, the table's owner and name read, both column lists read at
/// once, the publish's two statements, the segments forgotten and the receipt landed, then
/// `COMMIT`.
const COMMIT: Counts = Counts {
    trips: 23,
    statements: 13,
    parses: 10,
};

/// A session of a destination reached through a proxy, with a table writer of one table, which
/// stages a batch and commits it, cycle after cycle.
struct Cycling {
    proxy: Proxy,
    opened: OpenedSession,
    writer: Box<dyn DestinationWriter>,
    /// The key of the commit that landed last, which the next one expects.
    landed: Option<CommitKey>,
}

impl Cycling {
    /// A session of a new database of `postgres`, through a proxy, that created `table` with
    /// `fields` and opened a table writer of it.
    async fn new(postgres: &Postgres, table: &TableRef, fields: Vec<Field>) -> Self {
        let database = postgres.database().await;
        let proxy = Proxy::before(&database).await;
        let destination = destination_factory::<PostgresDestination>()
            .connect(plain(&proxy.database()), ConnectContext::new())
            .await
            .expect("a destination");
        let pipeline = PipelineId::parse("tripping").expect("a pipeline id");
        let mut opened = destination
            .open(&OpenContext { pipeline })
            .await
            .expect("an open session");
        let create = TableChange::Create {
            table: table.clone(),
            schema: TableSchema::new(fields).expect("a schema"),
        };
        opened
            .session
            .apply_schema(&create)
            .await
            .expect("the table is created");
        let writer = opened.session.writer(table).await.expect("a table writer");
        let landed = opened.landed.as_ref().map(|receipt| receipt.key);
        Self {
            proxy,
            opened,
            writer,
            landed,
        }
    }

    /// Stages `batch` in `segment` and commits it: what its flush asked, and what its commit did.
    async fn cycle(&mut self, segment: u64, batch: RecordBatch) -> [Counts; 2] {
        let rows = batch.num_rows();
        self.writer
            .write(SegmentId(segment), batch)
            .await
            .expect("the batch is taken");
        let before = self.proxy.counts();
        self.writer.flush().await.expect("the flush stages");
        let flushed = self.proxy.counts();
        let meta = CommitMeta {
            key: CommitKey {
                epoch: self.opened.epoch,
                seq: self.landed.map_or(1, |key| key.seq + 1),
            },
            after: self.landed,
            segments: SegmentSet::from_iter([SegmentId(segment)]),
            abandoned: SegmentSet::new(),
            state_delta: Vec::new(),
            finish_generations: Vec::new(),
            child_tables: Vec::new(),
            drop_tables: Vec::new(),
        };
        let receipt = self
            .opened
            .session
            .commit(&meta)
            .await
            .expect("the commit lands");
        assert_eq!(receipt.rows, u64::try_from(rows).expect("rows"));
        self.landed = Some(receipt.key);
        [flushed.since(before), self.proxy.counts().since(flushed)]
    }
}

/// The table the cycles load, which appends.
fn events() -> TableRef {
    TableRef {
        path: TablePath::new(["events"]).expect("a table path"),
        name: "events".into(),
        version: SchemaVersion(1),
        generation: None,
        merge: None,
    }
}

/// A batch of [`ROWS`] ids from `first`, each with a name.
fn batch(first: i64) -> RecordBatch {
    let ids: Vec<i64> = (first..first + ROWS).collect();
    let names: Vec<String> = ids.iter().map(|id| format!("n{id}")).collect();
    let id: ArrayRef = Arc::new(Int64Array::from(ids));
    let name: ArrayRef = Arc::new(StringArray::from(names));
    RecordBatch::try_from_iter([("id", id), ("name", name)]).expect("a batch")
}

#[tokio::test]
async fn a_flush_and_a_commit_take_their_round_trips() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let fields = vec![
        Field::new("id", LogicalType::Int64, true),
        Field::new("name", LogicalType::Utf8, true),
    ];
    let mut cycling = Cycling::new(postgres, &events(), fields).await;
    let mut counted = Vec::new();
    for cycle in 1..=CYCLES {
        let first = i64::try_from(cycle).expect("a cycle") * ROWS;
        counted.push(cycling.cycle(cycle, batch(first)).await);
    }
    println!("each cycle's flush and commit: {counted:?}");
    for (cycle, [flush, commit]) in (1..).zip(&counted).skip(1) {
        assert_eq!(*flush, FLUSH, "cycle {cycle}'s flush");
        assert_eq!(*commit, COMMIT, "cycle {cycle}'s commit");
    }
}
