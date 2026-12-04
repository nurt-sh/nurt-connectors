//! The Postgres destination beside bare `COPY`: a million rows appended at one commit and at a
//! commit every 10k rows, beside one binary `COPY` of the same rows, encoded by the destination's
//! own encoder, into a plain table in one transaction; a million rows merged by key into a table
//! of a million, a tenth of them updates, beside `INSERT … ON CONFLICT (id) DO UPDATE` from a
//! staging table the same `COPY` fills; and a thousand changes into a table of a million, its
//! deletes hard and soft, with no baseline.
//!
//! The rows are the engine's passthrough bench's ten mixed columns with the columns the engine
//! adds, built through `nurt-testkit` (`rows`). The destination's own `COPY`, into its staging
//! table, carries four more fields a row than the baselines' does: the pipeline, epoch, segment and
//! generation that staged it. The destination is driven through its session as the engine drives
//! it, so each load commits exactly where it says: each batch a segment, an append's batches of 10k
//! rows, the merge's of 50k; `once` writes every batch, flushes once and commits once, `10000`
//! flushes and commits after each batch. A load is timed from its session's open to its last
//! commit's answer, the table's creation included where it appends; a baseline from its
//! transaction's start to its commit's answer, its table made before it, and its bytes encoded once
//! before any run, both outside its time. Both reach the server in the clear.
//!
//! Each run takes a database of its own, copied from one that holds what it starts from: the
//! merge's table is the destination's merge of a million rows; the changes' table is created by
//! the destination and its million rows, those a merge of their inserts leaves, copied in bare,
//! since a first commit of a million changes is not what those cases measure. Each start is
//! vacuumed and analyzed once it is made, so every run starts from the same settled tables: the
//! table a merge or the changes go into holds the statistics autovacuum would take of it, which
//! the destination never takes itself, beside an empty staging table. A commit that merges
//! analyzes its staging before it publishes, so the merge and the changes are planned from the
//! rows they staged; an append's staging is never analyzed, and its publish reads the staged
//! rows once. Autovacuum runs as the server's defaults have it. The timed run prints this
//! preparation beside the server's settings. After a checkpoint a run loads, then reads the
//! table back for its rows, checks its staging is empty and, where it appends, that the fence
//! row holds the commits it made, and drops the database; none of that but the load is timed.
//!
//! Timed (`--bench`), the cases run against a server of the bench's own, which the testkit starts
//! with its bench settings, and each prints its median beside its baseline's. As a test, each runs
//! once against the tests' shared server where `NURT_CHECK_BENCHES=1` asks for it, as
//! `just bench-check` does, and returns at once otherwise, or where no server can run.

#![forbid(unsafe_code)]

#[path = "destination/loads.rs"]
mod loads;
#[path = "destination/rows.rs"]
mod rows;

use std::collections::BTreeMap;
use std::env;
use std::time::Duration;

use arrow_array::RecordBatch;
use bytes::Bytes;
use connectors_testkit::{Database, Postgres};
use criterion::{BenchmarkId, Criterion, SamplingMode, Throughput};
use nurt_connector::{ChangeOp, DELETED_AT_COLUMN, LogicalType};
use tokio::runtime::Runtime;

use loads::{
    Commits, STAGING, bare_copy, bare_table, bare_upsert, count, declared, fill, landed, load,
    settle,
};
use rows::{
    APPEND_BATCH, CHANGES, Deletes, ROWS, TABLE, Written, appended, as_changed, as_merged,
    change_ops, changes, merged, schema, stored, table,
};

/// The variable that, set to `1`, asks for the cases as tests.
const CHECK: &str = "NURT_CHECK_BENCHES";

/// Samples criterion takes of each case, each of one run, and the runs the summary's median is of.
const SAMPLES: usize = 10;

/// Where the segments of a run's load start: past those of the load that filled its table.
const RUN_SEGMENTS: u64 = 1_000;

/// The staging table the destination keeps beside the table.
const DESTINATION_STAGING: &str = "_nurt_staging__events";

/// What a run starts from, as the timed run prints it.
const PREPARED: &str = "each case's start is made once, then vacuumed and analyzed, and each run \
    loads into a copy of it after a checkpoint; the merge's table is the destination's merge, the \
    changes' million rows are copied in bare, and the table a merge or the changes go into holds \
    the statistics autovacuum would take, which the destination never takes; a commit that merges \
    analyzes its own staging before it publishes, an append's staging is never analyzed; \
    autovacuum is as the server's defaults have it";

/// A case, or the bare baseline of one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Case {
    /// The rows appended, committed as it says.
    Append(Commits),
    /// The appends' baseline: the rows copied into a plain table in one transaction.
    Copy,
    /// The merge into a table of a million rows.
    Merge,
    /// The merge's baseline: its rows copied into a staging table and upserted from it.
    Upsert,
    /// The changes into a table of a million rows, its deletes as it says.
    Changes(Deletes),
}

/// The cases, each baseline after what it is the baseline of.
const CASES: [Case; 7] = [
    Case::Append(Commits::Once),
    Case::Append(Commits::Every(1)),
    Case::Copy,
    Case::Merge,
    Case::Upsert,
    Case::Changes(Deletes::Hard),
    Case::Changes(Deletes::Soft),
];

/// What a run starts from: a database of the bench's role, empty or holding a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Start {
    /// Nothing: the appends create their table.
    Empty,
    /// An empty plain table.
    BareEmpty,
    /// A table of a million rows a merge of a million rows through the destination left.
    Merged,
    /// A plain table of a million rows keyed by `id`, and an empty staging table.
    BareMerged,
    /// A change stream's table of a million rows, its deletes as it says: the destination creates
    /// it, and its rows, those a merge of a million inserts would leave, are copied in bare.
    Changed(Deletes),
}

impl Case {
    /// Its name within the group: what it does, then its rows and how it writes them.
    fn name(self) -> (&'static str, String) {
        match self {
            Self::Append(Commits::Once) => ("append", format!("{ROWS}/once")),
            Self::Append(Commits::Every(batches)) => {
                ("append", format!("{ROWS}/{}", batches * APPEND_BATCH))
            }
            Self::Copy => ("bare-copy", ROWS.to_string()),
            Self::Merge => ("merge", ROWS.to_string()),
            Self::Upsert => ("bare-upsert", ROWS.to_string()),
            Self::Changes(Deletes::Hard) => ("changes", format!("{CHANGES}/hard")),
            Self::Changes(Deletes::Soft) => ("changes", format!("{CHANGES}/soft")),
        }
    }

    /// Its id within the group, as [`Case::name`] names it.
    fn id(self) -> BenchmarkId {
        let (function, parameter) = self.name();
        BenchmarkId::new(function, parameter)
    }

    /// The rows it writes.
    fn rows(self) -> u64 {
        let rows = match self {
            Self::Changes(_) => CHANGES,
            _ => ROWS,
        };
        u64::try_from(rows).expect("rows are positive")
    }

    /// What it starts from.
    fn start(self) -> Start {
        match self {
            Self::Append(_) => Start::Empty,
            Self::Copy => Start::BareEmpty,
            Self::Merge => Start::Merged,
            Self::Upsert => Start::BareMerged,
            Self::Changes(deletes) => Start::Changed(deletes),
        }
    }

    /// Its bare baseline, where it has one.
    fn baseline(self) -> Option<Self> {
        match self {
            Self::Append(_) => Some(Self::Copy),
            Self::Merge => Some(Self::Upsert),
            _ => None,
        }
    }
}

/// What a case loads: batches through the destination, or the bytes of one binary `COPY`.
enum Data {
    Batches(Vec<RecordBatch>),
    Copy(Bytes),
}

/// The server the cases run against.
enum Server {
    /// The bench's own, which its process removes once the cases ran.
    Own(Postgres),
    /// The tests' shared one.
    Shared(&'static Postgres),
    /// None: none can run here, and the cases return.
    Absent,
}

impl Server {
    /// The bench's own server when the cases are timed, or else, where `NURT_CHECK_BENCHES=1`
    /// asks for the cases as tests, the tests' shared one; [`Server::Absent`] where the cases are
    /// not asked for, or none can run.
    #[expect(
        clippy::print_stderr,
        reason = "why the cases returned is for whoever runs them"
    )]
    fn start(runtime: &Runtime) -> Self {
        if timed() {
            let own = runtime.block_on(Postgres::bench());
            let own = own.expect("a timed bench needs a server of its own, in a container");
            runtime.block_on(describe(&own));
            Self::Own(own)
        } else if env::var(CHECK).as_deref() == Ok("1") {
            runtime
                .block_on(Postgres::shared())
                .map_or(Self::Absent, Self::Shared)
        } else {
            eprintln!(
                "destination: skipped, each case loads a million rows: {CHECK}=1 asks for them, \
                 as `just bench-check` does"
            );
            Self::Absent
        }
    }

    fn postgres(&self) -> Option<&Postgres> {
        match self {
            Self::Own(postgres) => Some(postgres),
            Self::Shared(postgres) => Some(postgres),
            Self::Absent => None,
        }
    }
}

/// Whether criterion times the cases, rather than running each once as a test.
fn timed() -> bool {
    env::args().any(|arg| arg == "--bench")
}

/// The bytes of one binary `COPY` of `batches` into a table of `columns`.
fn copied(batches: &[RecordBatch], columns: &[(String, LogicalType)]) -> Bytes {
    let types: Vec<&str> = columns
        .iter()
        .map(|(_, logical)| declared(logical))
        .collect();
    nurt_connector_postgres::bench::copy(batches, &types).expect("the destination stores the rows")
}

/// What the cases share, each part made when a case first needs it.
struct Lab {
    runtime: Runtime,
    /// The server, once a case asked for it.
    server: Option<Server>,
    /// The rows every case starts from: what each append loads.
    appended: Option<Vec<RecordBatch>>,
    /// What each case loads.
    data: BTreeMap<Case, Data>,
    /// The database each start is copied from.
    starts: BTreeMap<Start, Database>,
    /// What each case's runs took.
    took: BTreeMap<Case, Vec<Duration>>,
}

impl Lab {
    fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        Self {
            runtime,
            server: None,
            appended: None,
            data: BTreeMap::new(),
            starts: BTreeMap::new(),
            took: BTreeMap::new(),
        }
    }

    /// Runs `case` `runs` times, each on a database of its own; how long its loads took, none
    /// where no server can run.
    fn measure(&mut self, case: Case, runs: u64) -> Duration {
        if !self.ready(case) {
            return Duration::ZERO;
        }
        let Self {
            runtime,
            server,
            data,
            starts,
            took,
            ..
        } = self;
        let postgres = server.as_ref().and_then(Server::postgres);
        let postgres = postgres.expect("a case is ready only where a server runs");
        let (start, data) = (&starts[&case.start()], &data[&case]);
        let mut all = Duration::ZERO;
        for _ in 0..runs {
            let run = runtime.block_on(run(postgres, start, case, data));
            took.entry(case).or_default().push(run);
            all += run;
        }
        all
    }

    /// Starts the server, and makes what `case` loads and starts from, where it has not yet;
    /// whether a server runs.
    fn ready(&mut self, case: Case) -> bool {
        let Self {
            runtime, server, ..
        } = self;
        let server = server.get_or_insert_with(|| Server::start(runtime));
        if server.postgres().is_none() {
            return false;
        }
        if !self.data.contains_key(&case) {
            let data = self.data_of(case);
            self.data.insert(case, data);
        }
        if !self.starts.contains_key(&case.start()) {
            let start = self.start_of(case.start());
            self.starts.insert(case.start(), start);
        }
        true
    }

    /// The rows every case starts from, built once.
    fn appended(&mut self) -> &[RecordBatch] {
        self.appended.get_or_insert_with(appended)
    }

    /// What `case` loads.
    fn data_of(&mut self, case: Case) -> Data {
        match case {
            Case::Append(_) => Data::Batches(self.appended().to_vec()),
            Case::Copy => Data::Copy(copied(self.appended(), &stored(Written::Appended))),
            Case::Merge => Data::Batches(merged(RUN_SEGMENTS)),
            Case::Upsert => Data::Copy(copied(&merged(RUN_SEGMENTS), &stored(Written::Merged))),
            Case::Changes(deletes) => Data::Batches(vec![changes(deletes)]),
        }
    }

    /// A database holding what `start` says, settled, which no session holds open.
    fn start_of(&mut self, start: Start) -> Database {
        let base: Vec<RecordBatch> = match start {
            Start::Empty | Start::BareEmpty => Vec::new(),
            Start::Merged | Start::BareMerged => as_merged(self.appended(), 1),
            Start::Changed(deletes) => as_changed(self.appended(), deletes),
        };
        let Self {
            runtime, server, ..
        } = self;
        let postgres = server.as_ref().and_then(Server::postgres);
        let postgres = postgres.expect("a start is made only where a server runs");
        runtime.block_on(async {
            let database = postgres.database().await;
            match start {
                Start::Empty => {}
                Start::BareEmpty => {
                    bare_table(&database, &stored(Written::Appended), false, None).await;
                }
                Start::Merged => {
                    let created = (&table(Written::Merged), Some(&schema(Written::Merged)));
                    load(&database, created, &base, 1, Commits::Once).await;
                }
                Start::BareMerged => {
                    let columns = stored(Written::Merged);
                    let data = copied(&base, &columns);
                    bare_table(&database, &columns, true, Some(&data)).await;
                }
                Start::Changed(deletes) => {
                    let written = Written::Changed(deletes);
                    let created = (&table(written), Some(&schema(written)));
                    load(&database, created, &[], 1, Commits::Once).await;
                    let columns = stored(written);
                    fill(&database, &columns, &copied(&base, &columns)).await;
                }
            }
            settle(&database).await;
            database
        })
    }

    /// Prints each case's median over its last runs, and its share of its baseline's rate, where
    /// the cases were timed; then removes the bench's own server.
    #[expect(
        clippy::print_stdout,
        reason = "criterion reports each case's time; its share of its baseline is printed beside"
    )]
    fn finish(self) {
        if timed() {
            let median = |case: &Case| {
                let took = self.took.get(case)?;
                let mut last = took[took.len().saturating_sub(SAMPLES)..].to_vec();
                last.sort();
                last.get(last.len() / 2).copied()
            };
            for case in CASES {
                let Some(took) = median(&case) else {
                    continue;
                };
                let (function, parameter) = case.name();
                let base = case.baseline().and_then(|baseline| median(&baseline));
                let share = base.map_or_else(String::new, |base| {
                    let share = base.as_secs_f64() / took.as_secs_f64() * 100.0;
                    format!(", {share:.0} % of its baseline's rate ({base:.3?} a run)")
                });
                println!(
                    "destination/{function}/{parameter}: {took:.3?} a run, the median of its \
                     last runs{share}"
                );
            }
        }
        if let Some(Server::Own(postgres)) = &self.server {
            self.runtime.block_on(postgres.remove());
        }
    }
}

/// Prints the server's version and the settings the bench runs with.
#[expect(
    clippy::print_stdout,
    reason = "the server a record's figures were measured on is printed beside them"
)]
async fn describe(postgres: &Postgres) {
    let database = postgres.database().await;
    let admin = database.admin().await;
    let settings = [
        "server_version",
        "fsync",
        "synchronous_commit",
        "shared_buffers",
        "data_directory",
    ];
    let mut shown = Vec::with_capacity(settings.len());
    for setting in settings {
        let row = admin
            .query_one(&format!("SHOW {setting}"), &[])
            .await
            .expect("the server shows its settings");
        shown.push(format!("{setting} {}", row.get::<_, String>(0)));
    }
    drop(admin);
    postgres.discard(&database).await;
    println!(
        "destination: the bench's own server, on a named volume: {}",
        shown.join(", ")
    );
    println!("destination: {PREPARED}");
}

/// One run of `case`, loading `data` into a copy of `start`, checked once it is done; how long its
/// load took.
async fn run(postgres: &Postgres, start: &Database, case: Case, data: &Data) -> Duration {
    let database = postgres.copy(start).await;
    postgres.checkpoint().await;
    let took = match (case, data) {
        (Case::Append(commits), Data::Batches(batches)) => {
            let created = (&table(Written::Appended), Some(&schema(Written::Appended)));
            let took = load(&database, created, batches, RUN_SEGMENTS, commits).await;
            let every = match commits {
                Commits::Once => batches.len(),
                Commits::Every(every) => every,
            }
            .max(1);
            let last = batches.chunks(every).last().unwrap_or_default();
            let expected = (
                batches.len().div_ceil(every),
                last.iter().map(RecordBatch::num_rows).sum(),
            );
            assert_eq!(landed(&database).await, expected, "the commits of {case:?}");
            took
        }
        (Case::Merge, Data::Batches(batches)) => {
            let merged = (&table(Written::Merged), None);
            load(&database, merged, batches, RUN_SEGMENTS, Commits::Once).await
        }
        (Case::Changes(deletes), Data::Batches(batches)) => {
            let changed = (&table(Written::Changed(deletes)), None);
            load(&database, changed, batches, RUN_SEGMENTS, Commits::Once).await
        }
        (Case::Copy, Data::Copy(data)) => {
            bare_copy(&database, data, &stored(Written::Appended)).await
        }
        (Case::Upsert, Data::Copy(data)) => {
            bare_upsert(&database, data, &stored(Written::Merged)).await
        }
        _ => unreachable!("{case:?} loads what it is given"),
    };
    check(&database, case).await;
    postgres.discard(&database).await;
    took
}

/// Reads back what a run of `case` left in `database`: the table's rows, those it wrote holding
/// its values, and its staging empty.
async fn check(database: &Database, case: Case) {
    let admin = database.admin().await;
    let rows = count(&admin, TABLE, "true").await;
    // A merged or changed row holds its values shifted by one.
    let shifted = count(&admin, TABLE, "a = id * 7 + 1").await;
    let ops = change_ops();
    let of = |wanted: ChangeOp| i64::try_from(ops.iter().filter(|(op, _)| *op == wanted).count());
    let of = |wanted| of(wanted).expect("few changes");
    let (inserts, updates, deletes) = (
        of(ChangeOp::Insert),
        of(ChangeOp::Update),
        of(ChangeOp::Delete),
    );
    let merged = ROWS + ROWS - ROWS / 10;
    let (expected, written) = match case {
        Case::Append(_) | Case::Copy => (ROWS, 0),
        Case::Merge | Case::Upsert => (merged, ROWS),
        Case::Changes(Deletes::Hard) => (ROWS + inserts - deletes, inserts + updates),
        Case::Changes(Deletes::Soft) => (ROWS + inserts, inserts + updates),
    };
    assert_eq!(rows, expected, "the rows {case:?} left");
    assert_eq!(shifted, written, "the rows {case:?} wrote");
    if case == Case::Changes(Deletes::Soft) {
        let marked = count(
            &admin,
            TABLE,
            &format!("\"{DELETED_AT_COLUMN}\" IS NOT NULL"),
        )
        .await;
        assert_eq!(marked, deletes, "the rows {case:?} marked deleted");
    }
    let staging = match case {
        Case::Copy => None,
        Case::Upsert => Some(STAGING),
        _ => Some(DESTINATION_STAGING),
    };
    if let Some(staging) = staging {
        assert_eq!(
            count(&admin, staging, "true").await,
            0,
            "{staging} after {case:?}"
        );
    }
}

fn main() {
    let mut criterion = Criterion::default().configure_from_args();
    let mut lab = Lab::new();
    let mut group = criterion.benchmark_group("destination");
    // One run warms a case up and each sample is one run: criterion sizes a flat sample by the
    // warm-up's time a run against the measurement time, which a millisecond keeps below any
    // run, where each run's untimed copy, checkpoint and checks would otherwise multiply.
    group
        .sample_size(SAMPLES)
        .sampling_mode(SamplingMode::Flat)
        .warm_up_time(Duration::from_millis(1))
        .measurement_time(Duration::from_millis(1));
    for case in CASES {
        group.throughput(Throughput::Elements(case.rows()));
        group.bench_function(case.id(), |b| b.iter_custom(|runs| lab.measure(case, runs)));
    }
    group.finish();
    lab.finish();
    criterion.final_summary();
}
