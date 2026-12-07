//! The round trips, statements and preparations a flush and a commit take, counted by a proxy in
//! front of the server: what a load of many small commits pays for each, whatever its rows.
//!
//! A cycle is that of the bench's case of 10,000 rows a commit: one batch a flush, then a
//! commit of what it staged, into a table that appends. The first cycle dials the pool's
//! connection, which a later one finds idle; every cycle after it repeats what the second does,
//! and the counts are those of the cycles after the first.
//!
//! The counts are exact on this test's one thread: a request is queued as its future is first
//! polled, so statements a connector sends at once are written before the proxy reads any of
//! them, and so before the server can answer one.
//!
//! An open is counted too, on the connection it dials, which keeps no statement prepared: what
//! every attempt of a run pays once.

use std::sync::Arc;

use bytes::Bytes;
use connectors_testkit::{Counts, Postgres, Proxy};
use nurt_connector::arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch, StringArray};
use nurt_connector::{
    CommitKey, CommitMeta, ConnectContext, Destination, DestinationWriter, Field, LogicalType,
    MergeKey, OpenContext, OpenedSession, PipelineId, SchemaVersion, SegmentId, SegmentSet,
    StateChange, StateRecord, TableChange, TablePath, TableRef, TableSchema, destination_factory,
};
use nurt_connector_postgres::PostgresDestination;

use crate::plain;

/// How many cycles of a flush and a commit the test runs.
const CYCLES: u64 = 3;

/// The rows of each cycle's batch.
const ROWS: i64 = 1_000;

/// What a flush asks of its server.
///
/// It is the pool's probe of the idle connection, `START`, then at once the staging table's lock,
/// its owner and name read and both column lists read, then the `COPY`'s start, then at once its
/// data, its end and the segment's record, then `COMMIT`, whose answer says the connection can go
/// back to the pool. Every statement but `START`, `COMMIT` and the probe is kept prepared on its
/// connection.
const FLUSH: Counts = Counts {
    trips: 6,
    statements: 9,
    parses: 0,
};

/// What a commit asks of its server.
///
/// It is `START`, then at once the commit made durable, the pipeline's lock, and the fence row and
/// what was staged read, then at once the table's owner and name read and both column lists read,
/// then the publish's statement and its staging's delete prepared for this commit, then at once
/// the publish, the read of whether its table inserts otherwise, which tells whether its count is
/// checked, the delete, the segments forgotten and the receipt landed, then `COMMIT`. Every
/// statement but the publish's, the delete, `START`, `COMMIT` and the commit made durable is kept
/// prepared on its connection.
const COMMIT: Counts = Counts {
    trips: 6,
    statements: 14,
    parses: 2,
};

/// What a merging commit asks of its server.
///
/// It is an appending one's, but that the publish is two statements, deleting the rows the
/// commit replaces and inserting each id's last row, which follow the `ANALYZE` of the staging
/// table in their flight, before the delete of what was staged. The publish's statements and the
/// delete are each prepared for this commit, and `ANALYZE` is a simple query.
const MERGING_COMMIT: Counts = Counts {
    trips: 6,
    statements: 15,
    parses: 3,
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

    /// Stages `batch` in `segment` and commits it with `state`: what its flush asked, and what
    /// its commit did.
    async fn cycle(
        &mut self,
        segment: u64,
        batch: RecordBatch,
        state: Vec<StateChange>,
    ) -> [Counts; 2] {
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
            state_delta: state,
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
        counted.push(cycling.cycle(cycle, batch(first), Vec::new()).await);
    }
    println!("each cycle's flush and commit: {counted:?}");
    for (cycle, [flush, commit]) in (1..).zip(&counted).skip(1) {
        assert_eq!(*flush, FLUSH, "cycle {cycle}'s flush");
        assert_eq!(*commit, COMMIT, "cycle {cycle}'s commit");
    }
}

/// The rows of each cycle whose commit empties its staging: as many as a staging alone in a
/// commit must hold to be emptied.
const ALONE: i64 = 10_000;

/// What a commit that empties its staging asks of its server.
///
/// It is an appending commit's, but that its publish's flight reads whether the catalog records
/// another segment of the table in place of the delete, which is not prepared, and turns index
/// scans off for the publish where it records none, and back on after it; then at once a
/// savepoint, the staging's lock, which fails rather than waits, and the read under it; then at
/// once the emptying, the savepoint released, the segments forgotten and the receipt landed; then
/// `COMMIT`: two round trips more.
const EMPTYING_COMMIT: Counts = Counts {
    trips: 8,
    statements: 21,
    parses: 1,
};

/// A batch of [`ALONE`] ids from `first`, each with a name.
fn alone(first: i64) -> RecordBatch {
    let ids: Vec<i64> = (first..first + ALONE).collect();
    let names: Vec<String> = ids.iter().map(|id| format!("n{id}")).collect();
    let id: ArrayRef = Arc::new(Int64Array::from(ids));
    let name: ArrayRef = Arc::new(StringArray::from(names));
    RecordBatch::try_from_iter([("id", id), ("name", name)]).expect("a batch")
}

#[tokio::test]
async fn a_commit_that_empties_its_staging_takes_two_round_trips_more() {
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
        let first = i64::try_from(cycle).expect("a cycle") * ALONE;
        counted.push(cycling.cycle(cycle, alone(first), Vec::new()).await);
    }
    println!("each emptying cycle's flush and commit: {counted:?}");
    for (cycle, [_, commit]) in (1..).zip(&counted).skip(1) {
        assert_eq!(*commit, EMPTYING_COMMIT, "cycle {cycle}'s commit");
    }
}

/// What a commit that carries a state record asks of its server.
///
/// It is an appending commit's, with the state record's two statements, deleting the key and
/// inserting its value, the source's values, each prepared for this commit in the publish's
/// prepare flight and run in its last: no round trip more.
const STATEFUL_COMMIT: Counts = Counts {
    trips: 6,
    statements: 16,
    parses: 4,
};

/// The state record of the cursor at `cycle`.
fn cursor(cycle: u64) -> Vec<StateChange> {
    vec![StateChange::Put(StateRecord {
        key: "cursor".to_owned(),
        value: Bytes::from(cycle.to_string()),
    })]
}

#[tokio::test]
async fn a_commit_that_carries_state_takes_no_more_round_trips() {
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
        counted.push(cycling.cycle(cycle, batch(first), cursor(cycle)).await);
    }
    println!("each stateful cycle's flush and commit: {counted:?}");
    for (cycle, [flush, commit]) in (1..).zip(&counted).skip(1) {
        assert_eq!(*flush, FLUSH, "cycle {cycle}'s flush");
        assert_eq!(*commit, STATEFUL_COMMIT, "cycle {cycle}'s commit");
    }
}

/// The table the merging cycles load, which keeps the last row of each id, by `seq`.
fn keyed() -> TableRef {
    TableRef {
        merge: Some(MergeKey {
            columns: vec!["id".into()],
            seq: "seq".into(),
            root: None,
            changes: None,
            history: None,
        }),
        ..events()
    }
}

/// A batch of [`ROWS`] ids from `first`, each sequenced by `cycle` and with a name.
fn sequenced(first: i64, cycle: u64) -> RecordBatch {
    let ids: Vec<i64> = (first..first + ROWS).collect();
    let mut seq = [0; 16];
    seq[8..].copy_from_slice(&cycle.to_be_bytes());
    let seqs: Vec<[u8; 16]> = ids.iter().map(|_| seq).collect();
    let names: Vec<String> = ids.iter().map(|id| format!("n{id}")).collect();
    let id: ArrayRef = Arc::new(Int64Array::from(ids));
    let seq: ArrayRef = Arc::new(BinaryArray::from_iter_values(seqs));
    let name: ArrayRef = Arc::new(StringArray::from(names));
    RecordBatch::try_from_iter([("id", id), ("seq", seq), ("name", name)]).expect("a batch")
}

/// A merging commit's publish is planned with the statistics of what it staged, so each of its
/// statements is prepared, and planned, for each commit, as the first commit's are.
#[tokio::test]
async fn a_merging_commit_prepares_its_publish_each_time() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let fields = vec![
        Field::new("id", LogicalType::Int64, true),
        Field::new("seq", LogicalType::Binary, true),
        Field::new("name", LogicalType::Utf8, true),
    ];
    let mut cycling = Cycling::new(postgres, &keyed(), fields).await;
    let mut counted = Vec::new();
    for cycle in 1..=CYCLES {
        // Half of each batch's ids are the last batch's, which the merge replaces.
        let first = i64::try_from(cycle).expect("a cycle") * ROWS / 2;
        counted.push(
            cycling
                .cycle(cycle, sequenced(first, cycle), Vec::new())
                .await,
        );
    }
    println!("each merging cycle's flush and commit: {counted:?}");
    for (cycle, [flush, commit]) in (1..).zip(&counted).skip(1) {
        assert_eq!(*flush, FLUSH, "cycle {cycle}'s flush");
        assert_eq!(*commit, MERGING_COMMIT, "cycle {cycle}'s commit");
    }
}

/// The tables the pipeline whose opens are counted owns.
const OWNED: [&str; 3] = ["a", "b", "c"];

/// What an open of a pipeline whose tables all have their replica identity asks of its server,
/// on the connection it dials, past its login, with the discard that follows it.
///
/// It is the session's settings and the server's check of its client, the read of the tables
/// without an identity, which finds none, then the open's transaction and the discard's, each
/// read and lock of them as before the destination gave its tables an identity, with the read of
/// the publications that take a table without one. The open resolves each of the catalog's
/// tables and their index, and reads what the role may do to each table, in one round trip,
/// finds them all, and creates none of them.
const USUAL_OPEN: Counts = Counts {
    trips: 50,
    statements: 41,
    parses: 17,
};

/// What the same open asks where the schema holds a table without a key that is not the
/// pipeline's: the usual open's, and the migration's transaction, which reads again the tables
/// without an identity and the indexes to retire, then the tables the pipeline owns and their
/// witnesses at once, whatever their number, and finds none to give an identity to.
const OPEN_BESIDE_A_KEYLESS_TABLE: Counts = Counts {
    trips: 55,
    statements: 57,
    parses: 20,
};

/// What an open of the pipeline `tripping` on `destination` asks of its server, which `proxy`
/// counts; the session is returned, so its connection, which a drop would close, sends nothing
/// while another open is counted.
async fn opening(destination: &dyn Destination, proxy: &Proxy) -> (Counts, OpenedSession) {
    let before = proxy.counts();
    let pipeline = PipelineId::parse("tripping").expect("a pipeline id");
    let opened = destination
        .open(&OpenContext { pipeline })
        .await
        .expect("an open session");
    (proxy.counts().since(before), opened)
}

#[tokio::test]
async fn an_open_takes_its_round_trips_whatever_keyless_table_the_schema_holds() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let destination = destination_factory::<PostgresDestination>()
        .connect(plain(&proxy.database()), ConnectContext::new())
        .await
        .expect("a destination");
    let (_, mut first) = opening(&*destination, &proxy).await;
    for name in OWNED {
        let table = TableRef {
            path: TablePath::new([name]).expect("a table path"),
            name: name.into(),
            ..events()
        };
        let fields = vec![Field::new("id", LogicalType::Int64, true)];
        let create = TableChange::Create {
            table,
            schema: TableSchema::new(fields).expect("a schema"),
        };
        first
            .session
            .apply_schema(&create)
            .await
            .expect("the table is created");
    }
    let (usual, _second) = opening(&*destination, &proxy).await;
    database
        .admin()
        .await
        .batch_execute("CREATE TABLE theirs (id bigint)")
        .await
        .expect("a table of the user's");
    let (beside, _third) = opening(&*destination, &proxy).await;
    println!("an open: {usual:?}; beside a table without a key: {beside:?}");
    assert_eq!(usual, USUAL_OPEN);
    assert_eq!(beside, OPEN_BESIDE_A_KEYLESS_TABLE);
}

/// What the usual open asks where the schema holds an index led by a column named as a staging's
/// pipeline column that is not the pipeline's to drop, as a user's index or another pipeline's
/// retired one: the usual open's, and the migration's transaction, which reads the names of the
/// tables the pipeline owns and checks none of them, since the index names none of their
/// stagings: a round trip and seven statements fewer than the open beside a table without a key,
/// which checks each.
const OPEN_BESIDE_AN_INDEX_TO_RETIRE: Counts = Counts {
    trips: 54,
    statements: 50,
    parses: 19,
};

#[tokio::test]
async fn an_open_beside_another_index_to_retire_checks_none_of_its_tables() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let destination = destination_factory::<PostgresDestination>()
        .connect(plain(&proxy.database()), ConnectContext::new())
        .await
        .expect("a destination");
    let (_, mut first) = opening(&*destination, &proxy).await;
    for name in OWNED {
        let table = TableRef {
            path: TablePath::new([name]).expect("a table path"),
            name: name.into(),
            ..events()
        };
        let fields = vec![Field::new("id", LogicalType::Int64, true)];
        let create = TableChange::Create {
            table,
            schema: TableSchema::new(fields).expect("a schema"),
        };
        first
            .session
            .apply_schema(&create)
            .await
            .expect("the table is created");
    }
    let (usual, _second) = opening(&*destination, &proxy).await;
    // A user's table with a key, so it lacks no identity, and an index led by such a column.
    database
        .admin()
        .await
        .batch_execute(
            "CREATE TABLE theirs (id bigint PRIMARY KEY, \"_nurt_pipeline\" text); \
             CREATE INDEX theirs_by_pipeline ON theirs (\"_nurt_pipeline\")",
        )
        .await
        .expect("a table of the user's");
    let (beside, _third) = opening(&*destination, &proxy).await;
    println!("an open: {usual:?}; beside an index to retire: {beside:?}");
    assert_eq!(usual, USUAL_OPEN);
    assert_eq!(beside, OPEN_BESIDE_AN_INDEX_TO_RETIRE);
}
