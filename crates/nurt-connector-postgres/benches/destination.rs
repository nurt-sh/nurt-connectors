//! The Postgres destination beside bare `COPY`: a million rows appended at one commit and at a
//! commit every 10,000 rows, beside one binary `COPY` of the same rows, encoded by the
//! destination's own encoder, into a plain table in one transaction; a million rows merged by key
//! into a table of a million, a tenth of them updates, beside
//! `INSERT … ON CONFLICT (id) DO UPDATE` from a staging table the same `COPY` fills; a thousand
//! changes into a table of a million, its deletes hard and soft, with no baseline; and a million
//! rows appended in 1, 2, 4 or 8 shares at once, by as many table writers or pipelines, beside as
//! many bare `COPY`s at once.
//!
//! The rows are the engine's passthrough bench's ten mixed columns with the columns the engine
//! adds, built through `nurt-testkit` (`rows`). The destination's own `COPY`, into its staging
//! table, carries four more fields a row than the baselines' does: the pipeline, epoch, segment and
//! generation that staged it. The destination is driven through its session as the engine drives
//! it, so each load commits exactly where it says: each batch a segment, an append's batches of
//! 10,000 rows, the merge's of 50,000; `once` writes every batch, flushes once and commits once,
//! `10000` flushes and commits after each batch. A load is timed from its session's open to its
//! last commit's answer, the table's creation included where it appends, and its parts apart: the
//! setup, to its table writer's open, its writes and flushes, and its commits, each from its call
//! to its answer; a baseline from its transaction's start to its commit's answer, its table made
//! before it, and its bytes encoded once before any run, both outside its time. Both reach the
//! server in the clear, and where `NURT_POSTGRES_BENCH_DELAY_US` is set, through the testkit's
//! proxy, which holds each message for that many microseconds each way, as a network's latency
//! would: a round trip pays the delay twice, however many statements it carries. The runtime's
//! timer has a millisecond's granularity: a hold ends no sooner than the end of the millisecond its
//! delay falls in, so a round trip pays more than twice the delay. `0` takes the proxy's path with
//! no hold and no timer, so it measures the proxy's copying alone. The timed run prints the delay
//! with the server's settings, and beside it the median and 90th percentile of [`ROUND_TRIPS`]
//! round trips of `SELECT 1` through the proxy: the latency its runs were measured under.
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
//! # Loading at once
//!
//! `parallel/tables/N`, `parallel/writers/N` and `parallel/pipelines/N`, at N = 1, 2, 4 and 8,
//! each append the million rows every append loads, its 100 batches of 10,000 rows, in N shares
//! at once, committed once a pipeline. Share `k` holds every N-th batch from the `k`-th, as a load
//! of the engine numbers every partition's segments from a counter they share, so at N = 8 a share
//! holds 12 or 13 batches. The destination is driven through its API, as the other cases drive
//! it, with the concurrency the engine gives it: a session takes one call at a time, so its tables
//! are created and its table writers opened in turn; each table writer writes and flushes on a
//! task of its own, as each of the engine's writers flushes its own table writers, every flush at
//! once; and a pipeline commits once every flush of its own has answered. The destination keeps its
//! default eight writers, a pool of eight connections a destination, enough for N = 8.
//!
//! - `parallel/tables/N`: one session, a table of each share, `events_<k>`, and a table writer of
//!   each.
//! - `parallel/writers/N`: one session, one table and a table writer of each share.
//! - `parallel/pipelines/N`: N pipelines, `bench-<k>`, each with a destination, a session, a table
//!   and a table writer of its own, all at once, none waiting for another, as a host runs them.
//! - `bare-copy/tables/N`, the baseline of `tables` and of `pipelines`: N clients, each one
//!   transaction with one binary `COPY` of its share into a plain table of its own, all at once.
//! - `bare-copy/one-table/N`, the baseline of `writers`: the same, every share into one plain
//!   table.
//!
//! A case is timed from when its first session begins to open to its last commit's answer, as an
//! append is; a baseline from when its first transaction begins to its last commit's answer, its
//! clients connected and its tables made before. A case also times its parts apart: the setup,
//! which is its sessions' opening, its tables' creation and its table writers' opening; the
//! staging, from the first write to the last flush's answer, in which each table writer's first
//! flush dials its connection from the destination's pool, where the baselines' clients connect
//! before their time; and the commit. For several pipelines, which do not wait for one another,
//! the setup and the commit are each the longest among them and the staging is the span from the
//! first pipeline's end of setup to the last pipeline's last flush's answer: the parts overlap, and
//! do not add up to the run.
//!
//! These cases do not show how the engine routes writes to its writers. They flush N table writers
//! at once, which the engine gives N streams of one partition each only while it routes each
//! stream to a writer of its own. Today it routes stream `i` to writer `2i mod W`, where W is a
//! writer a core, at most the destination's eight: on the bench's four performance cores, W = 4,
//! streams 0 to 3 write through writers 0, 2, 0 and 2, each writer flushing two table writers in
//! turn. So `parallel/tables/4` measures what the engine gives once that is fixed. Showing the
//! routing itself takes the engine's runtime and a source of the bench's rows.
//!
//! At N = 8 the cases overstate what the engine gives on four cores, routing fixed or not. With
//! W = 4 the engine flushes at most four table writers at once, each writer flushing its second
//! after its first, and a stream of eight partitions shares four table writers; so
//! `parallel/tables/8` and `parallel/writers/8` are what it gives only where a pipeline sets its
//! writers to eight, or the host has eight cores. The bench's runtime, which checks and encodes
//! each flush's rows, has a worker a CPU it runs on, four on the performance cores, where the
//! engine's runtime in process has two there, half the cores.
//!
//! # Readings
//!
//! Beside each run's time, and none of them timed: the WAL the server wrote while the run loaded
//! and the checkpoints it counted; the CPU time this process took; the most anonymous and shared
//! memory the server's container held in any sample, read every 10 ms from its cgroup on the host
//! while the run loaded; how often the container met its memory limit while the case ran; and this
//! process's peak resident set since its case began. Each destination case reads the definitions
//! of its staging table's indexes, which the record names beside its figures, and how each run's
//! commits cleared their staging tables: emptied, or deleted from and why, as each commit tells
//! it at debug level, which the bench's process counts; where a lock of a staging was refused,
//! beside it, how many vacuums and analyzes autovacuum made of a staging as the run loaded, as
//! the run's checks read them, since each holds a lock that refuses it. A run whose clears fell
//! back is read apart. Run once as a test,
//! `parallel/tables/1` also prints Postgres's plan of its commit's publish, and fails where it
//! plans a `Gather`. A run fails, loudly, where the container's memory limit killed a process of
//! the server's since its case began. Timed, a run also fails where the server held more than half
//! its limit or this process more than 2 GiB, as the record's plan stops a round there, since
//! either means the plan's model of memory is wrong; and the bench does not start where it cannot
//! read the server's memory and its limit. Timed, a case prints its readings once its runs are
//! done; as tests, every case shares one server, so what it held, the WAL it wrote and the
//! checkpoints it counted count every case that ran beside it.
//!
//! # Decision rules
//!
//! The rules that read these cases' timed figures, which the record's plan repeats. Each compares
//! figures of the same rounds, on the same server under the same memory limit, with the engine at
//! the same commit and the same staging index, a case's figure the median of its rounds.
//!
//! - A case's scaling efficiency at N is its rows a second at N over N times its rows a second at
//!   N = 1, read beside its baseline's efficiency at the same N.
//! - The engine is asked to spread one partition's writes over its writers only if
//!   `parallel/writers/4` moves at least 1.3 times the rows a second of `parallel/writers/1`, the
//!   ranges of their rounds apart, read at the staging index the record names beside them.
//! - The destination splits one table writer's flush over several connections only if that rule
//!   passes and the engine declines to spread the writes on the engine's own merits.
//! - Several pipelines become the documented way to load much data fast only if
//!   `parallel/pipelines/4` moves at least 1.5 times the rows a second of `parallel/tables/4`, the
//!   ranges of their rounds apart.
//! - A case is profiled by its server's wait events before anything is built on it where its
//!   staging at N = 4 scales under half as well as its baseline does: its staging time at N = 1
//!   over its staging time at N = 4, against its baseline's whole time at N = 1 over N = 4. Where
//!   the baseline's own figure is under 2, the rig is examined first, the path to the server among
//!   it, since a baseline that does not scale lets any staging pass.
//! - The commit is taken as independent of N while the commit of `parallel/tables/N` and of
//!   `parallel/writers/N` at no N has the range of its rounds apart from the same case's at N = 1;
//!   where one has, the commit is examined before any rule above is applied. That it runs on one
//!   backend rests on the plan above, with no `Gather`, not on these times.
//!
//! Timed (`--bench`, as `just bench postgres destination` runs them), the cases run against a
//! server of the bench's own, which the testkit starts with its bench settings, and each prints its
//! median beside its baseline's, with its readings. As a test, each runs once against the tests'
//! shared server where `NURT_CHECK_BENCHES=1` asks for it, as `just bench-check` does, and prints
//! its readings; it returns at once otherwise, or where no server can run.

#![forbid(unsafe_code)]
#![expect(
    clippy::disallowed_methods,
    reason = "the bench may read a row with Row::get, whose panic fails it as an expect would"
)]

#[path = "destination/cleared.rs"]
mod cleared;
#[path = "destination/loads.rs"]
mod loads;
#[path = "shared/memory.rs"]
mod memory;
#[path = "shared/mixed.rs"]
mod mixed;
#[path = "destination/parallel.rs"]
mod parallel;
#[path = "destination/rows.rs"]
mod rows;

use std::collections::BTreeMap;
use std::env;
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use connectors_testkit::bench::{Memory, MemoryEvents};
use connectors_testkit::{Database, Postgres, Proxy};
use criterion::{BenchmarkId, Criterion, SamplingMode, Throughput};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::{ChangeOp, DELETED_AT_COLUMN, LogicalType, Signed as _};
use tokio::runtime::Runtime;
use tokio_postgres::Client;

use cleared::Clears;
use loads::{
    Commits, PIPELINE, STAGING, bare_copy, bare_table, bare_upsert, count, declared, fill, landed,
    load, settle,
};
use memory::{SAMPLED_EVERY, Sampling, cpu_time, peak_resident, reset_peak};
use parallel::{AtOnce, Bare, Parallel, Phases, table_of};
use rows::{
    APPEND_BATCH, CHANGES, Deletes, ROWS, TABLE, Written, appended, as_changed, as_merged,
    change_ops, changes, merged, schema, stored, table,
};

/// The variable that, set to `1`, asks for the cases as tests.
const CHECK: &str = "NURT_CHECK_BENCHES";

/// The variable that names the delay, in microseconds, a proxy holds each message of a run for,
/// each way, `0` for none, which measures the proxy's own cost; where it is unset, a run reaches
/// its server directly.
const DELAY: &str = "NURT_POSTGRES_BENCH_DELAY_US";

/// The round trips of `SELECT 1` through a delayed run's proxy that tell the latency it runs
/// under.
const ROUND_TRIPS: usize = 200;

/// Samples criterion takes of each case, each of one run, and the runs the summary's median is of.
const SAMPLES: usize = 10;

/// Where the segments of a run's load start: past those of the load that filled its table.
const RUN_SEGMENTS: u64 = 1_000;

/// The staging table the destination keeps beside the table.
const DESTINATION_STAGING: &str = "_nurt_staging__events";

/// The shares the cases that load at once load in.
const SHARES: [usize; 4] = [1, 2, 4, 8];

/// The most this process may hold, timed, before a run fails: 2 GiB.
const MOST_RESIDENT: u64 = 2 << 30;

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
    /// The rows appended in so many shares at once, as it says.
    AtOnce(AtOnce, usize),
}

/// The cases, each baseline after the first case it is the baseline of.
fn cases() -> Vec<Case> {
    let mut cases = vec![
        Case::Append(Commits::Once),
        Case::Append(Commits::Every(1)),
        Case::Copy,
        Case::Merge,
        Case::Upsert,
        Case::Changes(Deletes::Hard),
        Case::Changes(Deletes::Soft),
    ];
    let loads = [
        AtOnce::Destination(Parallel::Tables),
        AtOnce::Bare(Bare::Tables),
        AtOnce::Destination(Parallel::Writers),
        AtOnce::Bare(Bare::OneTable),
        AtOnce::Destination(Parallel::Pipelines),
    ];
    for at_once in loads {
        cases.extend(SHARES.map(|shares| Case::AtOnce(at_once, shares)));
    }
    cases
}

/// What a run starts from: a database of the bench's role, empty or holding a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Start {
    /// Nothing: the appends create their table.
    Empty,
    /// An empty plain table.
    BareEmpty,
    /// An empty plain table of each of so many shares.
    BareTables(usize),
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
            Self::AtOnce(at_once, shares) => {
                let (function, into) = at_once.name();
                (function, format!("{into}/{shares}"))
            }
        }
    }

    /// Its id within the group, as [`Case::name`] names it.
    fn id(self) -> BenchmarkId {
        let (function, parameter) = self.name();
        BenchmarkId::new(function, parameter)
    }

    /// Its name as a run prints it: the group, then its id.
    fn printed(self) -> String {
        let (function, parameter) = self.name();
        format!("destination/{function}/{parameter}")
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
            Self::Append(_) | Self::AtOnce(AtOnce::Destination(_), _) => Start::Empty,
            Self::Copy | Self::AtOnce(AtOnce::Bare(Bare::OneTable), _) => Start::BareEmpty,
            Self::AtOnce(AtOnce::Bare(Bare::Tables), shares) => Start::BareTables(shares),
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
            Self::AtOnce(at_once, shares) => {
                at_once.baseline().map(|bare| Self::AtOnce(bare, shares))
            }
            _ => None,
        }
    }

    /// The shares it loads in at once: one, but where it loads at once.
    const fn shares(self) -> usize {
        match self {
            Self::AtOnce(_, shares) => shares,
            _ => 1,
        }
    }

    /// The same load in one share, which its scaling is read against, where it loads in more.
    fn single(self) -> Option<Self> {
        match self {
            Self::AtOnce(at_once, shares) if shares > 1 => Some(Self::AtOnce(at_once, 1)),
            _ => None,
        }
    }
}

/// What a case loads: batches through the destination, or the bytes of binary `COPY`s, one or one
/// a share.
enum Data {
    Batches(Vec<RecordBatch>),
    Copy(Bytes),
    Shares(Vec<Bytes>),
}

/// What one run of a case took and read.
#[derive(Clone, Copy, Debug)]
struct Run {
    took: Duration,
    /// Its parts, where its case times them apart.
    phases: Option<Phases>,
    /// The bytes of WAL the server wrote while it loaded.
    wal: i64,
    /// The checkpoints the server counted while it loaded.
    checkpoints: i64,
    /// The CPU time this process took while it loaded; none where it could not be read.
    cpu: Option<Duration>,
    /// The most the server's container held in any sample while it loaded; none where it was not
    /// sampled.
    held: Option<u64>,
    /// How its commits cleared their staging tables.
    clears: Clears,
    /// The vacuums and analyzes autovacuum made of a staging table while it loaded, those it had
    /// begun as the run's checks read them among them.
    vacuumed: i64,
}

/// What a case held of memory once its last run was done.
#[derive(Clone, Copy, Debug, Default)]
struct Peaks {
    /// Whether this process's peak resident set started again as the case began; where not, it is
    /// the process's since it began.
    since_case: bool,
    /// This process's peak resident set.
    resident: Option<u64>,
    /// The server's container's memory events as the case began, since the container started.
    began: Option<MemoryEvents>,
    /// The same once its last run was done.
    events: Option<MemoryEvents>,
}

impl Peaks {
    /// The processes the container's memory limit killed since the case began, and since the
    /// container started; none where its events were not read.
    fn killed(self) -> Option<(u64, u64)> {
        let events = self.events?;
        let began = self.began.unwrap_or_default();
        Some((events.killed.saturating_sub(began.killed), events.killed))
    }
}

/// The server the cases run against.
enum Server {
    /// The bench's own, which its process removes once the cases ran.
    Own(Box<Postgres>),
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
            Self::Own(Box::new(own))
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

/// Whether criterion times the cases, rather than running each once as a test: `--bench` asks
/// for it, and `--test` beside it, as `cargo bench -- --test` passes, runs each once.
fn timed() -> bool {
    env::args().any(|arg| arg == "--bench") && !env::args().any(|arg| arg == "--test")
}

/// The delay [`DELAY`] names, where it is set.
///
/// # Panics
///
/// Where it names no count of microseconds.
fn delay() -> Option<Duration> {
    let named = env::var(DELAY).ok()?;
    let micros: u64 = named
        .parse()
        .unwrap_or_else(|_| panic!("{DELAY} must be a count of microseconds, such as 500"));
    Some(Duration::from_micros(micros))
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
    /// The memory of the server's container, where it can be read, and its limit.
    memory: Option<(Memory, Option<u64>)>,
    /// The rows every case starts from: what each append loads.
    appended: Option<Vec<RecordBatch>>,
    /// What each case loads, until its runs are done.
    data: BTreeMap<Case, Data>,
    /// The database each start is copied from.
    starts: BTreeMap<Start, Database>,
    /// What each case's runs took and read.
    runs: BTreeMap<Case, Vec<Run>>,
    /// What each case held of memory.
    peaks: BTreeMap<Case, Peaks>,
    /// The definitions of the indexes of the staging table each destination case staged into.
    indexes: BTreeMap<Case, String>,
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
            memory: None,
            appended: None,
            data: BTreeMap::new(),
            starts: BTreeMap::new(),
            runs: BTreeMap::new(),
            peaks: BTreeMap::new(),
            indexes: BTreeMap::new(),
        }
    }

    /// Runs `case` `runs` times, each on a database of its own; how long its loads took, none
    /// where no server can run.
    ///
    /// # Panics
    ///
    /// Where [`guard`] stops the case, once what its runs and the cases before it took and read
    /// is printed.
    fn measure(&mut self, case: Case, runs: u64) -> Duration {
        if !self.ready(case) {
            return Duration::ZERO;
        }
        let (all, stopped) = self.runs_of(case, runs);
        if let Some(stopped) = stopped {
            self.print(case);
            self.summary();
            panic!("{stopped}");
        }
        all
    }

    /// Runs `case`, which is ready, `runs` times, keeping what each run took and read; how long
    /// its loads took, and why [`guard`] stopped it after a run, where it did.
    fn runs_of(&mut self, case: Case, runs: u64) -> (Duration, Option<String>) {
        let Self {
            runtime,
            server,
            memory,
            data,
            starts,
            runs: done,
            peaks,
            indexes,
            ..
        } = self;
        let postgres = server.as_ref().and_then(Server::postgres);
        let postgres = postgres.expect("a case is ready only where a server runs");
        let (start, data) = (&starts[&case.start()], &data[&case]);
        let memory = memory.as_ref();
        let explained = Explained {
            case,
            memory: memory.map(|(memory, _)| memory),
            began: peaks.get(&case).and_then(|peaks| peaks.began),
        };
        let mut all = Duration::ZERO;
        for _ in 0..runs {
            let sampled = memory.map(|(memory, _)| memory);
            let (run, index) = runtime.block_on(run(postgres, start, case, data, sampled));
            let peak = peaks.entry(case).or_default();
            peak.resident = peak_resident();
            peak.events = memory.and_then(|(memory, _)| memory.events().ok());
            if let Some(index) = index {
                indexes.entry(case).or_insert(index);
            }
            done.entry(case).or_default().push(run);
            all += run.took;
            let stopped = guard(case, &run, *peak, memory.and_then(|(_, limit)| *limit));
            if stopped.is_some() {
                return (all, stopped);
            }
        }
        drop(explained);
        (all, None)
    }

    /// Starts the server and reads its memory, and makes what `case` loads and starts from, where
    /// that is not done yet; whether a server runs.
    ///
    /// # Panics
    ///
    /// Where the cases are timed on Linux and what the server holds, its memory events or its
    /// limit cannot be read, or it has no limit, so the guard that stops a round could not work.
    fn ready(&mut self, case: Case) -> bool {
        if self.server.is_none() {
            let server = Server::start(&self.runtime);
            if let Some(postgres) = server.postgres() {
                self.memory = self.runtime.block_on(memory_of(postgres));
                let limited = matches!(self.memory, Some((_, Some(_))));
                assert!(
                    limited || !timed() || !cfg!(target_os = "linux"),
                    "a timed run reads what its server holds, its memory events and its memory \
                     limit, so its guard can stop a round whose memory the plan's model gets \
                     wrong, and this one could not read them all, or found no limit"
                );
            }
            self.server = Some(server);
        }
        if self.server.as_ref().and_then(Server::postgres).is_none() {
            return false;
        }
        let memory = self.memory.as_ref().map(|(memory, _)| memory);
        self.peaks.entry(case).or_insert_with(|| Peaks {
            since_case: reset_peak(),
            began: memory.and_then(|memory| memory.events().ok()),
            ..Peaks::default()
        });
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
            Case::Append(_) | Case::AtOnce(AtOnce::Destination(_), _) => {
                Data::Batches(self.appended().to_vec())
            }
            Case::Copy => Data::Copy(copied(self.appended(), &stored(Written::Appended))),
            Case::Merge => Data::Batches(merged(RUN_SEGMENTS)),
            Case::Upsert => Data::Copy(copied(&merged(RUN_SEGMENTS), &stored(Written::Merged))),
            Case::Changes(deletes) => Data::Batches(vec![changes(deletes)]),
            Case::AtOnce(AtOnce::Bare(_), shares) => {
                let columns = stored(Written::Appended);
                let shares = parallel::shares(self.appended(), shares);
                Data::Shares(shares.iter().map(|share| copied(share, &columns)).collect())
            }
        }
    }

    /// A database holding what `start` says, settled, which no session holds open.
    fn start_of(&mut self, start: Start) -> Database {
        let base: Vec<RecordBatch> = match start {
            Start::Empty | Start::BareEmpty | Start::BareTables(_) => Vec::new(),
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
            let appended = stored(Written::Appended);
            match start {
                Start::Empty => {}
                Start::BareEmpty => {
                    bare_table(&database, TABLE, &appended, false, None).await;
                }
                Start::BareTables(shares) => {
                    for share in 0..shares {
                        bare_table(&database, &table_of(share), &appended, false, None).await;
                    }
                }
                Start::Merged => {
                    let created = (&table(Written::Merged), Some(&schema(Written::Merged)));
                    load(&database, created, &base, 1, Commits::Once).await;
                }
                Start::BareMerged => {
                    let columns = stored(Written::Merged);
                    let data = copied(&base, &columns);
                    bare_table(&database, TABLE, &columns, true, Some(&data)).await;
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

    /// Lets go of what `case` loaded, once its runs are done, and prints what they took and read,
    /// so they are printed before a later case can stop the round.
    fn done(&mut self, case: Case) {
        self.data.remove(&case);
        self.print(case);
    }

    /// Prints what the last runs of `case` took and read: timed, their medians; as a test, its
    /// one run.
    #[expect(
        clippy::print_stdout,
        reason = "what a case's runs took and read is for whoever runs it, as it is read"
    )]
    fn print(&self, case: Case) {
        let Some(runs) = self.last(case) else {
            return;
        };
        let name = case.printed();
        let of = if timed() {
            "the median of its last runs"
        } else {
            "run once as a test"
        };
        let took = median(runs.iter().map(|run| run.took)).unwrap_or_default();
        let phases: Vec<Phases> = runs.iter().filter_map(|run| run.phases).collect();
        let phases =
            median_parts(&phases).map_or_else(String::new, |phases| format!("; {}", parts(phases)));
        println!("{name}: {took:.3?} a run, {of}{phases}");
        let read = Read {
            wal: median(runs.iter().map(|run| run.wal)).unwrap_or_default(),
            checkpoints: median(runs.iter().map(|run| run.checkpoints)).unwrap_or_default(),
            cpu: median(runs.iter().filter_map(|run| run.cpu)),
            held: runs.iter().filter_map(|run| run.held).max(),
        };
        let peaks = self.peaks.get(&case).copied().unwrap_or_default();
        println!("{name}: {}", readings(read, peaks, self.limit()));
        if let Some(index) = self.indexes.get(&case) {
            println!("{name}: its staging table's indexes: {index}");
        }
        // A run whose clears fell back is read apart, so each run's are told.
        let cleared: Vec<String> = runs.iter().map(|run| cleared(*run)).collect();
        if runs.iter().any(|run| run.clears != Clears::default()) {
            println!("{name}: its runs' clears: {}", cleared.join("; "));
        }
    }

    /// The last runs of `case`, as many as a timed case's samples; none where it did not run.
    fn last(&self, case: Case) -> Option<Vec<Run>> {
        let runs = self.runs.get(&case)?;
        Some(runs[runs.len().saturating_sub(SAMPLES)..].to_vec())
    }

    /// The memory limit of the server's container, where it is read.
    fn limit(&self) -> Option<u64> {
        self.memory.as_ref().and_then(|(_, limit)| *limit)
    }

    /// Prints, where the cases were timed, the shares and scaling of the cases that ran; then
    /// drops the databases the runs were copied from, and only then removes the bench's own
    /// server, which their drop needs.
    fn finish(mut self) {
        self.summary();
        self.starts.clear();
        if let Some(Server::Own(postgres)) = &self.server {
            self.runtime.block_on(postgres.remove());
        }
    }

    /// Prints, where the cases are timed, each case's median over its last runs, its share of its
    /// baseline's rate and its scaling where it has them, of the cases that ran so far.
    #[expect(
        clippy::print_stdout,
        reason = "criterion reports each case's time; its share of its baseline is printed beside"
    )]
    fn summary(&self) {
        if timed() {
            let took = |case: &Case| median(self.last(*case)?.iter().map(|run| run.took));
            for case in cases() {
                let Some(median_took) = took(&case) else {
                    continue;
                };
                let name = case.printed();
                let base = case.baseline().and_then(|baseline| took(&baseline));
                let share = base.map_or_else(String::new, |base| {
                    let share = base.as_secs_f64() / median_took.as_secs_f64() * 100.0;
                    format!(", {share:.0} % of its baseline's rate ({base:.3?} a run)")
                });
                println!("{name}: {median_took:.3?} a run, the median of its last runs{share}");
                if let Some(mine) = efficiency(case, &took) {
                    let baseline = case
                        .baseline()
                        .and_then(|baseline| efficiency(baseline, &took));
                    let baseline = baseline.map_or_else(String::new, |baseline| {
                        format!(", its baseline's {baseline:.2}")
                    });
                    println!(
                        "{name}: scaling efficiency {mine:.2}, its rows a second over {} times \
                         its rows a second in one share{baseline}",
                        case.shares()
                    );
                }
            }
        }
    }
}

/// The scaling efficiency of `case`, where it loads in more than one share: its rows a second over
/// its shares times its rows a second in one share, from the times `took` gives.
fn efficiency(case: Case, took: &dyn Fn(&Case) -> Option<Duration>) -> Option<f64> {
    let single = took(&case.single()?)?;
    let shares = f64::from(u32::try_from(case.shares()).ok()?);
    Some(single.as_secs_f64() / (shares * took(&case)?.as_secs_f64()))
}

/// The median of `values`, the upper of the two middle ones where they are even.
fn median<T: Ord + Copy>(values: impl Iterator<Item = T>) -> Option<T> {
    let mut values: Vec<T> = values.collect();
    values.sort_unstable();
    values.get(values.len() / 2).copied()
}

/// The median of each part of `phases`, each of a run.
fn median_parts(phases: &[Phases]) -> Option<Phases> {
    Some(Phases {
        setup: median(phases.iter().map(|phases| phases.setup))?,
        staging: median(phases.iter().map(|phases| phases.staging))?,
        commit: median(phases.iter().map(|phases| phases.commit))?,
    })
}

/// The parts of a run, as a run prints them.
fn parts(phases: Phases) -> String {
    let Phases {
        setup,
        staging,
        commit,
    } = phases;
    format!("setup {setup:.3?}, staging {staging:.3?}, commit {commit:.3?}")
}

/// `bytes` in gibibytes, as a run prints them.
#[expect(clippy::cast_precision_loss, reason = "a figure printed to two places")]
fn gib(bytes: u64) -> String {
    format!("{:.2} GiB", bytes as f64 / f64::from(1_u32 << 30))
}

/// What a case's runs read beside their time: the medians of the WAL, the checkpoints and the CPU
/// time, and the most the server held.
#[derive(Clone, Copy, Debug)]
struct Read {
    wal: i64,
    checkpoints: i64,
    cpu: Option<Duration>,
    held: Option<u64>,
}

/// What a case read beside its time, as a run prints it.
fn readings(read: Read, peaks: Peaks, limit: Option<u64>) -> String {
    let Read {
        wal,
        checkpoints,
        cpu,
        held,
    } = read;
    let wal = gib(wal.saturating_into());
    let cpu = cpu.map_or_else(
        || "this process's CPU time was not read".to_owned(),
        |cpu| format!("this process took {cpu:.2?} of CPU"),
    );
    let server = match (held, limit) {
        (Some(held), Some(limit)) => format!(
            "the server held at most {} of anonymous and shared memory of its {} limit, sampled \
             every {SAMPLED_EVERY:?}",
            gib(held),
            gib(limit)
        ),
        (Some(held), None) => format!(
            "the server held at most {} of anonymous and shared memory, with no limit, sampled \
             every {SAMPLED_EVERY:?}",
            gib(held)
        ),
        (None, _) => "the server's memory was not read".to_owned(),
    };
    let events = peaks.events.zip(peaks.killed()).map_or_else(
        String::new,
        |(events, (killed, ever))| {
            let began = peaks.began.unwrap_or_default();
            format!(
                ", met its limit {} times while the case ran, reclaiming memory, and had {killed} \
                 processes killed there while it ran, {ever} since it started",
                events.reached.saturating_sub(began.reached),
            )
        },
    );
    let since = if peaks.since_case {
        "since the case began"
    } else {
        "since the process began"
    };
    let resident = peaks.resident.map_or_else(
        || "this process's peak resident set was not read".to_owned(),
        |resident| format!("this process's peak resident set {} {since}", gib(resident)),
    );
    format!("WAL {wal} and {checkpoints} checkpoints a run, {cpu}; {server}{events}; {resident}")
}

/// The memory of `postgres`'s container and its limit, where everything the guard reads of it can
/// be read: what the server holds, its memory events and its limit, none where it has none.
#[expect(
    clippy::print_stdout,
    reason = "whether the server's memory is read is printed beside what the cases read"
)]
async fn memory_of(postgres: &Postgres) -> Option<(Memory, Option<u64>)> {
    let Some(memory) = postgres.memory().await else {
        println!(
            "destination: the server's memory is not read: no cgroup of a container of the \
             testkit's that holds it was found on this host"
        );
        return None;
    };
    let read = (memory.held(), memory.events(), memory.limit());
    let limit = match read {
        (Ok(_), Ok(_), Ok(limit)) => limit,
        (held, events, limit) => {
            let unread = [
                held.err().map(|error| format!("what it holds ({error})")),
                events
                    .err()
                    .map(|error| format!("its memory events ({error})")),
                limit
                    .err()
                    .map(|error| format!("its memory limit ({error})")),
            ];
            let unread: Vec<String> = unread.into_iter().flatten().collect();
            println!(
                "destination: the server's memory is not read: its container's cgroup was found, \
                 and could not read {}",
                unread.join(", ")
            );
            return None;
        }
    };
    let shown = limit.map_or_else(|| "none".to_owned(), gib);
    println!(
        "destination: the server's container has a memory limit of {shown}, its memory sampled \
         every {SAMPLED_EVERY:?} from its cgroup while a run loads"
    );
    Some((memory, limit))
}

/// Why `case` stops after `run`, where it does: the server's container had a process killed at its
/// memory limit since the case began, or, timed, `run` found the server holding more than half its
/// limit or this process more than [`MOST_RESIDENT`].
///
/// The record's plan stops a round on any, as its model of memory is then wrong.
fn guard(case: Case, run: &Run, peaks: Peaks, limit: Option<u64>) -> Option<String> {
    let name = case.printed();
    if let Some((killed, ever)) = peaks.killed().filter(|(killed, _)| *killed > 0) {
        return Some(format!(
            "{name}: THE SERVER'S CONTAINER HAD {killed} OF ITS PROCESSES KILLED AT ITS MEMORY \
             LIMIT while this case ran, {ever} since it started, of {}, which ends every \
             connection to the server: the model of the memory the cases hold is wrong (the most \
             sampled in this run: {})",
            limit.map_or_else(|| "none".to_owned(), gib),
            run.held.map_or_else(|| "none".to_owned(), gib),
        ));
    }
    if !timed() {
        return None;
    }
    if let (Some(held), Some(limit)) = (run.held, limit)
        && held > limit / 2
    {
        return Some(format!(
            "{name}: the server held {} of anonymous and shared memory, more than half its limit \
             of {}: the model of the memory the cases hold is wrong, so the round stops",
            gib(held),
            gib(limit)
        ));
    }
    if let Some(resident) = peaks.resident.filter(|resident| *resident > MOST_RESIDENT) {
        return Some(format!(
            "{name}: this process's resident set reached {}, past {}: the model of the memory \
             the cases hold is wrong, so the round stops",
            gib(resident),
            gib(MOST_RESIDENT)
        ));
    }
    None
}

/// Says, where a run of `case` fails, whether the server's container had a process killed at its
/// memory limit, which fails a run before it can be checked for it.
struct Explained<'a> {
    case: Case,
    memory: Option<&'a Memory>,
    /// The container's memory events as the case began.
    began: Option<MemoryEvents>,
}

impl Drop for Explained<'_> {
    #[expect(
        clippy::print_stderr,
        reason = "why a run failed is for whoever runs it, beside its failure"
    )]
    fn drop(&mut self) {
        if !thread::panicking() {
            return;
        }
        let Some(events) = self.memory.and_then(|memory| memory.events().ok()) else {
            return;
        };
        let killed = events
            .killed
            .saturating_sub(self.began.unwrap_or_default().killed);
        if killed > 0 {
            eprintln!(
                "{}: THE SERVER'S CONTAINER HAD {killed} OF ITS PROCESSES KILLED AT ITS MEMORY \
                 LIMIT while this case ran, which ends every connection to the server: that is \
                 why this run failed",
                self.case.printed(),
            );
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
        "max_wal_size",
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
    let measured = match delay() {
        Some(delay) => Some(round_trips(&database, delay).await),
        None => None,
    };
    postgres.discard(&database).await;
    println!(
        "destination: the bench's own server, on a named volume: {}",
        shown.join(", ")
    );
    let Some(RoundTrips {
        delay,
        median,
        ninetieth,
    }) = measured
    else {
        println!("destination: each run reaches its server directly, with no delay");
        println!("destination: {PREPARED}");
        return;
    };
    let held = if delay.is_zero() {
        "holds no message and sets no timer".to_owned()
    } else {
        format!(
            "holds each message for {} µs each way, or longer, as the runtime's timer ends it",
            delay.as_micros()
        )
    };
    println!(
        "destination: each run reaches its server through a proxy that {held} ({DELAY}): \
         {ROUND_TRIPS} round trips of `SELECT 1` through it took {} at the median and {} at the \
         90th percentile",
        milliseconds(median),
        milliseconds(ninetieth)
    );
    println!("destination: {PREPARED}");
}

/// How long the round trips of `SELECT 1` through a proxy that holds each message for `delay`
/// took.
struct RoundTrips {
    delay: Duration,
    median: Duration,
    ninetieth: Duration,
}

/// [`ROUND_TRIPS`] round trips of `SELECT 1` to `database` through a proxy that holds each message
/// for `delay` each way, as a delayed run's proxy does, timed one by one.
async fn round_trips(database: &Database, delay: Duration) -> RoundTrips {
    let proxy = Proxy::before(database).await;
    proxy.delay(delay);
    let client = proxy.database().admin().await;
    let mut took = Vec::with_capacity(ROUND_TRIPS);
    for _ in 0..ROUND_TRIPS {
        let started = Instant::now();
        client
            .simple_query("SELECT 1")
            .await
            .expect("the server answers through the proxy");
        took.push(started.elapsed());
    }
    took.sort_unstable();
    RoundTrips {
        delay,
        median: took[ROUND_TRIPS / 2],
        ninetieth: took[ROUND_TRIPS * 9 / 10],
    }
}

/// `took` in milliseconds, to the hundredth.
fn milliseconds(took: Duration) -> String {
    format!("{:.2} ms", took.as_secs_f64() * 1_000.0)
}

/// Where the server's WAL ends, in bytes from its start, and the checkpoints it has counted,
/// whether their time came or they were asked for.
async fn written(admin: &Client, major: u32) -> (i64, i64) {
    let checkpoints = if major >= 17 {
        "SELECT num_timed + num_requested FROM pg_stat_checkpointer"
    } else {
        "SELECT checkpoints_timed + checkpoints_req FROM pg_stat_bgwriter"
    };
    let sql =
        format!("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint, ({checkpoints})");
    let row = admin
        .query_one(&sql, &[])
        .await
        .expect("the server's WAL and checkpoints read");
    (row.get(0), row.get(1))
}

/// How `run`'s commits cleared their staging tables, and, where a lock of one was refused,
/// whether autovacuum vacuumed or analyzed a staging as it ran, which holds a lock that refuses
/// it.
fn cleared(run: Run) -> String {
    if run.clears.locked() {
        format!("{} (autovacuum of a staging: {})", run.clears, run.vacuumed)
    } else {
        run.clears.to_string()
    }
}

/// One run of `case`, loading `data` into a copy of `start`, checked once it is done; how long its
/// load took, and what was read beside it, the server's memory from `memory` where it is given;
/// and the definitions of the indexes of the staging table it staged into, where it staged.
async fn run(
    postgres: &Postgres,
    start: &Database,
    case: Case,
    data: &Data,
    memory: Option<&Memory>,
) -> (Run, Option<String>) {
    let database = postgres.copy(start).await;
    // The load reaches the copy through a proxy that delays each message, where a delay is named.
    let proxy = match delay() {
        Some(delay) => {
            let proxy = Proxy::before(&database).await;
            proxy.delay(delay);
            Some(proxy)
        }
        None => None,
    };
    let through = proxy
        .as_ref()
        .map_or_else(|| database.clone(), Proxy::database);
    postgres.checkpoint().await;
    let admin = database.admin().await;
    let before = written(&admin, postgres.major()).await;
    let cpu = cpu_time();
    let sampling = memory.map(Sampling::start);
    let told = Clears::told();
    let (took, phases) = loaded(&through, case, data).await;
    let clears = Clears::told().since(told);
    let vacuumed = vacuumed(&admin).await;
    drop(proxy);
    let held = match sampling {
        Some(sampling) => sampling.stop().await,
        None => None,
    };
    let cpu = cpu
        .zip(cpu_time())
        .map(|(before, after)| after.saturating_sub(before));
    let after = written(&admin, postgres.major()).await;
    let index = staging_index(&admin).await;
    drop(admin);
    match case {
        Case::AtOnce(at_once, shares) => parallel::check(&database, at_once, shares).await,
        _ => check(&database, case).await,
    }
    postgres.discard(&database).await;
    let run = Run {
        took,
        phases,
        wal: after.0 - before.0,
        checkpoints: after.1 - before.1,
        cpu,
        held,
        clears,
        vacuumed,
    };
    (run, index)
}

/// The vacuums and analyzes autovacuum made of the destination's staging tables in the database
/// `admin` reaches, those under way among them: the run's database is a copy of its start, which
/// counts none.
async fn vacuumed(admin: &Client) -> i64 {
    let made = "SELECT (SELECT coalesce(sum(autovacuum_count + autoanalyze_count), 0) \
        FROM pg_stat_all_tables WHERE relname LIKE '\\_nurt\\_staging\\_\\_%')::bigint \
        + (SELECT count(*) FROM pg_stat_progress_vacuum p JOIN pg_class c ON c.oid = p.relid \
        WHERE p.datname = current_database() AND c.relname LIKE '\\_nurt\\_staging\\_\\_%') \
        + (SELECT count(*) FROM pg_stat_progress_analyze p JOIN pg_class c ON c.oid = p.relid \
        WHERE p.datname = current_database() AND c.relname LIKE '\\_nurt\\_staging\\_\\_%')";
    admin
        .query_one(made, &[])
        .await
        .expect("the staging's vacuums read")
        .get(0)
}

/// The definitions of the indexes of the first staging table of the destination's in the database
/// `admin` reaches, by name; none where it holds none.
async fn staging_index(admin: &Client) -> Option<String> {
    let staged = "SELECT string_agg(indexdef, '; ' ORDER BY indexname) FROM pg_indexes \
        WHERE tablename = (SELECT min(tablename) FROM pg_indexes \
        WHERE tablename LIKE '\\_nurt\\_staging\\_\\_%')";
    let row = admin
        .query_one(staged, &[])
        .await
        .expect("the staging table's indexes read");
    row.get(0)
}

/// Loads `data` into `database` as `case` does; how long its load took, and its parts where it
/// times them apart.
async fn loaded(database: &Database, case: Case, data: &Data) -> (Duration, Option<Phases>) {
    match (case, data) {
        (Case::Append(commits), Data::Batches(batches)) => {
            let created = (&table(Written::Appended), Some(&schema(Written::Appended)));
            let (took, phases) = load(database, created, batches, RUN_SEGMENTS, commits).await;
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
            let landed = landed(database, PIPELINE).await;
            assert_eq!(landed, expected, "the commits of {case:?}");
            (took, Some(phases))
        }
        (Case::Merge, Data::Batches(batches)) => {
            let merged = (&table(Written::Merged), None);
            let (took, phases) = load(database, merged, batches, RUN_SEGMENTS, Commits::Once).await;
            (took, Some(phases))
        }
        (Case::Changes(deletes), Data::Batches(batches)) => {
            let changed = (&table(Written::Changed(deletes)), None);
            let loaded = load(database, changed, batches, RUN_SEGMENTS, Commits::Once).await;
            let (took, phases) = loaded;
            (took, Some(phases))
        }
        (Case::Copy, Data::Copy(data)) => {
            let took = bare_copy(database, data, &stored(Written::Appended)).await;
            (took, None)
        }
        (Case::Upsert, Data::Copy(data)) => {
            let took = bare_upsert(database, data, &stored(Written::Merged)).await;
            (took, None)
        }
        (Case::AtOnce(AtOnce::Destination(parallel), shares), Data::Batches(batches)) => {
            // Run once as a test, one case reads the plan of its commit's publish.
            let explained = !timed() && parallel == Parallel::Tables && shares == 1;
            let segments = (RUN_SEGMENTS, explained);
            let (took, phases) =
                parallel::load(database, parallel, shares, batches, segments).await;
            (took, Some(phases))
        }
        (Case::AtOnce(AtOnce::Bare(bare), _), Data::Shares(data)) => {
            let took = parallel::bare(database, bare, data, &stored(Written::Appended)).await;
            (took, None)
        }
        _ => unreachable!("{case:?} loads what it is given"),
    }
}

/// Reads back what a run of `case`, which loads into one table, left in `database`: the table's
/// rows, those it wrote holding its values, and its staging empty.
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
        Case::Append(_) | Case::Copy | Case::AtOnce(..) => (ROWS, 0),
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
    cleared::count();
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
    for case in cases() {
        group.throughput(Throughput::Elements(case.rows()));
        group.bench_function(case.id(), |b| b.iter_custom(|runs| lab.measure(case, runs)));
        lab.done(case);
    }
    group.finish();
    lab.finish();
    criterion.final_summary();
}
