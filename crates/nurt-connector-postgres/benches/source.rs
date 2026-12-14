//! The Postgres source's snapshot beside bare `COPY`: a table of 2,200,000 rows of the engine's
//! ten mixed columns, keyed by `id`, read by the source whole, in one partition, and in the ranges
//! of its key a plan splits it in, beside the same statements run bare by `tokio-postgres`, each
//! `COPY` drained and discarded.
//!
//! The table is built through `nurt-testkit`, as the destination's bench builds its rows
//! (`shared/mixed.rs`), copied in by binary `COPY` in the destination's encoding in the key's
//! order, keyed by `id` once filled, then frozen, analysed and checkpointed as the server's
//! superuser, once a process: no run writes to it, so every run reads the same table. The bench
//! server's 1 GB of shared buffers holds the table and its key's index, so once a case's first
//! run has read them every run reads from memory.
//!
//! # How the source is driven
//!
//! As the engine drives it in its own process, through its engine-facing calls. A case connects
//! once, which dials one connection and discovers the catalog, through the bench's factory
//! (`nurt_connector_postgres::bench::source_factory`), whose source splits a table one range a
//! size the case names: `whole` by a size larger than any table, so the plan names one partition,
//! `whole:<tag>`, as it names one for any keyed table of a range's bytes or less; the ranged cases
//! by their own size, the default the source's own `RANGE_BYTES`. Each run plans the stream from
//! empty state, then reads every partition the plan names from its start, each on a task of its
//! own, no more at once than the engine reads (`EngineConfig::partitions`, 16), each into a
//! channel of the engine's buffer (`EngineConfig::partition_buffer`, 16 events) held to the
//! limits an in-process read is held to (`EngineConfig::limits`). The source's own pool of
//! `readers` connections decides how many read at once, in the order they asked. Each event is
//! taken as it comes and let go of: of each batch, its rows, the ids of its first and last row,
//! and its first row, copied apart, are kept for the checks; checkpoints are counted.
//!
//! The bench's runtime is the engine's own in a process of its own, as its CLI builds it for the
//! CPUs the bench may use: `nurt::Cores::runtime_workers` of them, half and two at least where
//! there are two, so two workers on the four performance cores. The source's reads decode on
//! those workers. The record prints their count beside the CPUs the bench runs on.
//!
//! # The baselines
//!
//! Each shape of read has its baseline: the statements the source sends for it
//! (`nurt_connector_postgres::bench::statements`), run bare. Its clients, one for `whole` and as
//! many as the source's readers for a ranged case, are connected before the case's first run, set
//! as a session the source dials is set, its check of its client among it, and kept. A run hands
//! each range to the next client free, all at once: `BEGIN`, the read's bounds set where it has
//! some, the exact `COPY (SELECT …) TO STDOUT (FORMAT binary)` the source sends, its messages
//! drained and let go of, and `COMMIT`.
//!
//! # What a run times
//!
//! A source case from its first read's start to its last read's end, every batch taken: each
//! read's wait for a slot of the engine's and for a connection of the pool, the connection's check
//! by `SELECT 1`, its transaction, lock and check of the catalog, the timeouts it lifts, its
//! bounds, its `COPY`, the decoding, the pushes and the checkpoints, its `COMMIT`, and the copy of
//! each batch's first row the checks read. The connection, the discovery and the plan are outside
//! it: the plan, a transaction of its own, is timed apart and printed. A case's source connects
//! once, so the pool's connections past the first are dialed in its first run, which criterion's
//! warm-up takes, and every timed run takes them idle, as the baseline's clients are connected
//! before its time. A baseline from its first `BEGIN` to its last `COMMIT`'s answer.
//!
//! # Checks
//!
//! After each run, none of it timed:
//!
//! - A source case's batches hold every row once, each id from 0 to the last read once. Every
//!   batch of a read but its last holds the case's batch size, so no limit but it bounds them, and
//!   its last no more; timed, where every partition holds more rows than a batch, the largest
//!   batch holds the batch size. Each read sends batches and checkpoints alone, a checkpoint after
//!   each batch but its last, and each batch's first row holds the values the engine's fixtures
//!   make for its id.
//! - The source holds exactly the connections it reads with, its readers, or its partitions where
//!   they are fewer: those of its name the server counts in the case's database, opened since the
//!   case connected.
//! - A plan names the partitions its case names: one for `whole`, and 16, 8 and 4 ranges for range
//!   sizes of 16, 32 and 64 MiB. Every plan of a range size, and every baseline's statements of
//!   it, name the same partitions, those the first of them named: the source and its baseline
//!   read one split of one table, run after run.
//! - A baseline's `COPY`s send one message a row and one for each read's trailer, as the seam's
//!   test holds the server to; every run of a case the same bytes as its first; and the bytes of
//!   their rows, each read's header and trailer left out, those of one `COPY` of the whole table,
//!   run bare once a process before its first baseline, so ranges that overlap and leave a gap
//!   fail.
//!
//! Before any case, the defaults the sweeps run around, 65,536 rows a batch and four readers, are
//! held to what a configuration that names neither takes, and the default range size to the
//! source's `RANGE_BYTES`.
//!
//! # Readings
//!
//! Beside each case's time, none of them timed: its plan's time; the longest and shortest read of
//! a partition, each from when it took its slot to its end, its wait for a connection among it;
//! the batches and checkpoints a run sent and its largest batch's rows; this process's CPU time a
//! run, and what that is a second of the run; the most anonymous and shared memory the server's
//! container held in any sample, read every 10 ms; and this process's peak resident set. A run
//! fails, loudly, where the container's memory limit killed a process of the server's since its
//! case began, and a run that fails otherwise says whether one was; timed on Linux, the bench does
//! not start where it cannot read the server's memory, its memory events and its limit.
//!
//! # Decision rules
//!
//! For the source on the engine's own runtime as its CLI builds it on the bench's CPUs, two
//! workers on four. Each reads the same two rounds, the first running the cases in their order and
//! the second in reverse, `NURT_POSTGRES_BENCH_SOURCE_ORDER=reverse`, so a drift within a round
//! falls on other knobs in each and shows in their ranges. A case's figure in a round is
//! criterion's median of its ten timed runs, the mean of the 5th and the 6th, which the bench
//! prints too; its figure is the mean of its two rounds' figures; and its rows a second are the
//! table's rows over that figure. Each knob is swept alone, around the current defaults, and no
//! candidate moves a default unless the ranges of their rounds are apart, the candidate's slowest
//! round faster than the default's fastest. The source's paper,
//! `docs/connectors/postgres/perf/source.md`, reads them on its rounds.
//!
//! - `batch_rows`: of 8,192, 16,384 and 65,536, 65,536 stays unless a candidate is within 3 % of
//!   the best rows a second both in `whole` and in `ranges/32MiB/4`, its slowest round faster than
//!   65,536's fastest in one of them at least; the smallest such candidate is then the default.
//! - `readers`: of 2, 4 and 8, 4 stays unless a candidate is within 5 % of the best rows a second
//!   in `ranges/32MiB/*/65536`, its slowest round faster than 4's fastest; the smallest such
//!   candidate is then the default.
//! - `RANGE_BYTES`: of 16, 32 and 64 MiB, which split the table in 16, 8 and 4 ranges, 32 MiB stays
//!   unless a candidate moves at least 5 % more rows a second than 32 MiB with the ranges of their
//!   rounds apart, the candidate's slowest round faster than 32 MiB's fastest. Its share of its
//!   baseline is printed beside it.
//! - `MAX_RANGES` is not measured: on one table its effect on speed is the count of ranges, which
//!   the range-size sweep traces, and it bounds state and the engine's partitions, which no speed
//!   figure moves.
//! - Where two or more rules move defaults, `whole` and `ranges` run at the new defaults beside
//!   the old, two rounds more; the new defaults stand where neither case is slower than at the old
//!   beyond the ranges of their rounds, and otherwise only the rule of the largest gain moves its
//!   default.
//!
//! The new defaults' cases come from the same build: `NURT_POSTGRES_BENCH_SOURCE_DEFAULTS` names a
//! set of them, `<batch_rows>,<readers>,<MiB>`, such as `16384,2,32`, each a candidate of its rule,
//! and the bench adds that set's `whole/<batch_rows>` and `ranges/<MiB>MiB/<readers>/<batch_rows>`,
//! each beside its bare case, where the sweeps do not hold them already, after the sweeps' cases.
//! A value that names no such set, or a value no rule weighs, fails the bench before any case
//! runs, as does a `NURT_POSTGRES_BENCH_SOURCE_ORDER` of any value but `reverse`.
//!
//! Timed (`--bench`, without `--test`, as `just bench postgres source` runs them), the cases run
//! against a server of the bench's own, which the testkit starts with its bench settings. As a
//! test, each runs once against the tests' shared server where `NURT_CHECK_BENCHES=1` asks for it,
//! as `just bench-check` does, on a table of a twentieth of the rows, each ranged case's range size
//! a twentieth of its own, so each plans the partitions it plans when timed; it returns at once
//! otherwise, or where no server can run. Run as tests, the bench stands in for either variable
//! that is unset as though `NURT_POSTGRES_BENCH_SOURCE_DEFAULTS=8192,2,16` and
//! `NURT_POSTGRES_BENCH_SOURCE_ORDER=reverse` were set, so its check lists every case, those the
//! set adds among them, `ranges/16MiB/2/8192` and `bare-ranges/16MiB/2`, in reverse, through the
//! same reading of a set and of the order as a timed round's.

#![forbid(unsafe_code)]
#![expect(
    clippy::disallowed_methods,
    reason = "the bench may read a row with Row::get, whose panic fails it as an expect would"
)]

#[path = "source/bare.rs"]
mod bare;
#[path = "source/cases.rs"]
mod cases;
#[path = "source/driven.rs"]
mod driven;
#[path = "shared/memory.rs"]
mod memory;
#[path = "shared/mixed.rs"]
mod mixed;
#[path = "source/table.rs"]
mod table;

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{env, fs, mem, thread};

use connectors_testkit::bench::{Memory, MemoryEvents};
use connectors_testkit::{Database, Postgres};
use criterion::{Criterion, SamplingMode, Throughput};
use nurt::Cores;
use nurt_connector::{ConnectContext, PartitionId, Source, StreamName, StreamState};
use nurt_connector_postgres::bench::{self, APPLICATION_NAME, SET_BOUNDS, Statements};
use tokio::runtime::Runtime;
use tokio_postgres::Client;

use bare::Copied;
use cases::{BATCH_ROWS, Case, Listing, READERS, Shape, cases, defaults_hold};
use driven::Engine;
use memory::{SAMPLED_EVERY, Sampling, cpu_time, peak_resident, reset_peak};
use table::{Facts, ROWS, SCALE, TABLE, config, facts, make};

/// The variable that, set to `1`, asks for the cases as tests.
const CHECK: &str = "NURT_CHECK_BENCHES";

/// Samples criterion takes of each case, each of one run, and the runs the summary's median is of.
const SAMPLES: usize = 10;

/// Whether criterion times the cases, rather than running each once as a test: `--bench` asks
/// for it, and `--test` beside it, as `cargo bench -- --test` passes, runs each once.
fn timed() -> bool {
    env::args().any(|arg| arg == "--bench") && !env::args().any(|arg| arg == "--test")
}

/// Whether the cases run once each as tests, against the tests' shared server: where they are
/// not timed, and `NURT_CHECK_BENCHES=1` asks for them.
fn checked() -> bool {
    !timed() && env::var(CHECK).as_deref() == Ok("1")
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
            Self::Own(Box::new(own))
        } else if checked() {
            runtime
                .block_on(Postgres::shared())
                .map_or(Self::Absent, Self::Shared)
        } else {
            eprintln!(
                "source: skipped, each case reads a table of thousands of rows: {CHECK}=1 asks \
                 for them, as `just bench-check` does"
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

/// What a case reads with, made as its first run needs it and let go of once its runs are done.
enum Reader {
    /// The source, connected, the stream it reads, and the server's time as it began to connect,
    /// as text, from which its connections are counted.
    Source {
        source: Arc<dyn Source>,
        stream: StreamName,
        since: String,
    },
    /// The statements the source sends, the clients that run them bare, and what the case's first
    /// run copied.
    Bare {
        statements: Arc<Statements>,
        clients: Vec<Client>,
        first: Option<Vec<Copied>>,
    },
}

/// What one run of a case took and read.
#[derive(Clone, Copy, Debug)]
struct Run {
    took: Duration,
    /// How long the plan took, before the run's time, where it is a source case's.
    plan: Option<Duration>,
    /// The longest and shortest read of a partition, where it is a source case's.
    reads: Option<(Duration, Duration)>,
    /// The batches and checkpoints the reads sent, and the largest batch's rows.
    batches: usize,
    checkpoints: usize,
    largest: usize,
    /// The CPU time this process took during the run, where it could be read.
    cpu: Option<Duration>,
    /// The most the server's container held in any sample during the run, where it was sampled.
    held: Option<u64>,
}

/// What the cases share, each part made when a case first needs it.
struct Lab {
    runtime: Runtime,
    /// The workers of the runtime, as many as the engine's own runtime has on the bench's CPUs.
    workers: usize,
    server: Option<Server>,
    /// The database that holds the table, once it is made.
    database: Option<Database>,
    /// The bytes of the rows one `COPY` of the whole table sends, run bare, once a process, as
    /// its first baseline readies.
    whole: Option<u64>,
    /// The memory of the server's container, where it can be read, and its limit.
    memory: Option<(Memory, Option<u64>)>,
    /// The rows of the table: [`ROWS`] timed, a twentieth as a test.
    rows: i64,
    /// What the ranged cases' range sizes are divided by: 1 timed, [`SCALE`] as a test.
    scale: u64,
    engine: Engine,
    readers: BTreeMap<Case, Reader>,
    runs: BTreeMap<Case, Vec<Run>>,
    /// The server's container's memory events as each case began.
    began: BTreeMap<Case, Option<MemoryEvents>>,
    /// The shapes whose first statement's plan was printed.
    explained: BTreeSet<Shape>,
    /// The partitions the first plan or baseline's statements of each range size named, by its
    /// bytes, which every later one of the size must name.
    splits: BTreeMap<u64, Vec<PartitionId>>,
}

impl Lab {
    fn new() -> Self {
        let cores = Cores::try_from_host().expect("the host says the CPUs this process may use");
        let workers = cores.runtime_workers().get();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .enable_all()
            .build()
            .expect("a runtime");
        let (rows, scale) = if timed() {
            (ROWS, 1)
        } else {
            (ROWS / i64::try_from(SCALE).expect("a scale"), SCALE)
        };
        Self {
            runtime,
            workers,
            server: None,
            database: None,
            whole: None,
            memory: None,
            rows,
            scale,
            engine: Engine::defaults(),
            readers: BTreeMap::new(),
            runs: BTreeMap::new(),
            began: BTreeMap::new(),
            explained: BTreeSet::new(),
            splits: BTreeMap::new(),
        }
    }

    /// Runs `case` `runs` times; how long its runs took, none where no server can run.
    fn measure(&mut self, case: Case, runs: u64) -> Duration {
        if !self.ready(case) {
            return Duration::ZERO;
        }
        // Where a run fails, as one whose server's processes the limit killed does, this says
        // whether the limit killed one, which fails the run before its guard can tell.
        let explained = Explained {
            case,
            memory: self.memory.as_ref().map(|(memory, _)| memory.clone()),
            began: self.began.get(&case).copied().flatten(),
        };
        let mut all = Duration::ZERO;
        for _ in 0..runs {
            let run = self.run(case);
            self.guard(case, &run);
            all += run.took;
            self.runs.entry(case).or_default().push(run);
        }
        drop(explained);
        all
    }

    /// Starts the server and makes the table where that is not done yet, and what `case` reads
    /// with; whether a server runs.
    ///
    /// # Panics
    ///
    /// Where the cases are timed on Linux and what the server holds, its memory events or its
    /// limit cannot be read, or it has no limit, so its guard could not work.
    fn ready(&mut self, case: Case) -> bool {
        if self.server.is_none() {
            let server = Server::start(&self.runtime);
            if let Some(postgres) = server.postgres() {
                let database = self.runtime.block_on(async {
                    describe(postgres).await;
                    let database = postgres.database().await;
                    make(postgres, &database, self.rows).await;
                    database
                });
                self.memory = self.runtime.block_on(memory_of(postgres));
                let limited = matches!(self.memory, Some((_, Some(_))));
                assert!(
                    limited || !timed() || !cfg!(target_os = "linux"),
                    "a timed run reads what its server holds, its memory events and its memory \
                     limit, so its guard can say where the limit killed a server's process, and \
                     this one could not read them all, or found no limit"
                );
                let facts = self.runtime.block_on(facts(&database));
                self.print_lab(facts);
                self.database = Some(database);
            }
            self.server = Some(server);
        }
        let Some(database) = self.database.clone() else {
            return false;
        };
        let memory = self.memory.as_ref().map(|(memory, _)| memory);
        self.began
            .entry(case)
            .or_insert_with(|| memory.and_then(|memory| memory.events().ok()));
        if matches!(case, Case::Bare(_)) && self.whole.is_none() {
            let whole = self.runtime.block_on(whole(&database, self.rows));
            self.whole = Some(whole);
        }
        if !self.readers.contains_key(&case) {
            let reader = self.runtime.block_on(reader(&database, case, self.scale));
            if let Reader::Bare { statements, .. } = &reader {
                let named = statements.reads.iter().map(|read| read.partition.clone());
                split_held(&mut self.splits, (case, self.scale), named.collect());
                if self.explained.insert(case.shape()) {
                    self.runtime.block_on(explain(&database, case, statements));
                }
            }
            self.readers.insert(case, reader);
            reset_peak();
        }
        true
    }

    /// One run of `case`, checked once it is done.
    fn run(&mut self, case: Case) -> Run {
        let Self {
            runtime,
            database,
            whole,
            memory,
            rows,
            scale,
            engine,
            readers,
            splits,
            ..
        } = self;
        let database = database.as_ref().expect("a case runs where a server does");
        let memory = memory.as_ref().map(|(memory, _)| memory);
        let reader = readers
            .get_mut(&case)
            .expect("a case is ready before it runs");
        runtime.block_on(async {
            match (case, reader) {
                (
                    Case::Source { shape, batch_rows },
                    Reader::Source {
                        source,
                        stream,
                        since,
                    },
                ) => {
                    let read = (&*source, &*stream, *engine);
                    let (run, named) = source_run(read, (shape, batch_rows), *rows, memory).await;
                    split_held(splits, (case, *scale), named);
                    let held = backends(database, since).await;
                    let readers = shape.partitions().min(usize::from(shape.readers()));
                    assert_eq!(
                        usize::try_from(held).expect("a count"),
                        readers,
                        "the connections the source of {case:?} reads with"
                    );
                    run
                }
                (
                    Case::Bare(_),
                    Reader::Bare {
                        statements,
                        clients,
                        first,
                    },
                ) => {
                    let whole = whole.expect("one COPY of the whole table runs before a baseline");
                    bare_run((statements, clients, first), (*rows, whole), memory).await
                }
                _ => unreachable!("{case:?} reads with its own reader"),
            }
        })
    }

    /// Fails `case`, loudly, where the server's container had a process killed at its memory
    /// limit since the case began, which ends every connection to the server.
    fn guard(&self, case: Case, run: &Run) {
        let Some((memory, limit)) = &self.memory else {
            return;
        };
        let (Ok(events), Some(Some(began))) = (memory.events(), self.began.get(&case)) else {
            return;
        };
        let killed = events.killed.saturating_sub(began.killed);
        assert!(
            killed == 0,
            "{}: THE SERVER'S CONTAINER HAD {killed} OF ITS PROCESSES KILLED AT ITS MEMORY LIMIT \
             of {} while this case ran (the most sampled in this run: {})",
            case.printed(),
            limit.map_or_else(|| "none".to_owned(), gib),
            run.held.map_or_else(|| "none".to_owned(), gib),
        );
    }

    /// Lets go of what `case` read with, once its runs are done, and prints what they took and
    /// read.
    fn done(&mut self, case: Case) {
        self.readers.remove(&case);
        self.print(case);
    }

    /// Prints what the table is, what drives the source and the runtime it runs on.
    #[expect(
        clippy::print_stdout,
        reason = "what the cases read and run on is printed beside what they took"
    )]
    fn print_lab(&self, facts: Facts) {
        let Facts {
            bytes,
            main,
            index,
            bounds,
        } = facts;
        let counted = |bytes: i64| mib(u64::try_from(bytes).expect("a relation's bytes"));
        println!(
            "source: the table {TABLE}: {} rows, {bytes} bytes as pg_table_size counts it, {} \
             ({} of it its main fork), its key's index {}, {bounds} bounds in the histogram of id",
            self.rows,
            counted(bytes),
            counted(main),
            counted(index),
        );
        let Engine {
            partitions,
            buffer,
            limits,
        } = self.engine;
        println!(
            "source: reads as the engine reads in its process: {partitions} partitions at once, \
             {buffer} events a partition's channel, frames of {} and batches of {} rows at most",
            mib(limits.frame_bytes),
            limits.batch_rows,
        );
        let cpus = fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status
                    .lines()
                    .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
                    .map(|cpus| cpus.trim().to_owned())
            })
            .unwrap_or_else(|| "not read".to_owned());
        println!(
            "source: the bench's runtime has {} workers, as the engine's own runtime has in a \
             process of its own, as its CLI builds it, on the CPUs this process may use (CPUs \
             {cpus})",
            self.workers
        );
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
            "the median of its last ten runs, the mean of the 5th and the 6th"
        } else {
            "run once as a test"
        };
        let took = median(runs.iter().map(|run| run.took)).unwrap_or_default();
        println!("{name}: {took:.3?} a run, {of}");
        if let Some(plan) = median(runs.iter().filter_map(|run| run.plan)) {
            let longest = median(
                runs.iter()
                    .filter_map(|run| run.reads.map(|(most, _)| most)),
            );
            let shortest = median(
                runs.iter()
                    .filter_map(|run| run.reads.map(|(_, least)| least)),
            );
            let last = runs.last().expect("a run");
            println!(
                "{name}: its plan {plan:.3?}, before its time; its longest read of a partition, \
                 from its slot to its end, {:.3?}, and its shortest {:.3?}; {} batches, the \
                 largest of {} rows, and {} checkpoints a run",
                longest.unwrap_or_default(),
                shortest.unwrap_or_default(),
                last.batches,
                last.largest,
                last.checkpoints,
            );
        }
        let cpu = median(runs.iter().filter_map(|run| run.cpu)).map_or_else(
            || "this process's CPU time was not read".to_owned(),
            |cpu| {
                let busy = cpu.as_secs_f64() / took.as_secs_f64();
                format!("this process took {cpu:.2?} of CPU a run, {busy:.2} CPUs busy")
            },
        );
        let held = runs.iter().filter_map(|run| run.held).max().map_or_else(
            || "the server's memory was not read".to_owned(),
            |held| {
                format!(
                    "the server held at most {} of anonymous and shared memory, sampled every \
                     {SAMPLED_EVERY:?}",
                    gib(held)
                )
            },
        );
        let resident = peak_resident().map_or_else(
            || "this process's peak resident set was not read".to_owned(),
            |resident| format!("this process's peak resident set {}", gib(resident)),
        );
        println!("{name}: {cpu}; {held}; {resident}");
    }

    /// The last runs of `case`, as many as a timed case's samples; none where it did not run.
    fn last(&self, case: Case) -> Option<Vec<Run>> {
        let runs = self.runs.get(&case)?;
        Some(runs[runs.len().saturating_sub(SAMPLES)..].to_vec())
    }

    /// Prints, where the cases were timed, each of `cases`' median, its rows a second and its share
    /// of its baseline; then drops the table's database, and only then removes the bench's own
    /// server, which the drop needs.
    #[expect(
        clippy::print_stdout,
        reason = "criterion reports each case's time; its share of its baseline is printed beside"
    )]
    fn finish(mut self, cases: &[Case]) {
        if timed() {
            let took = |case: &Case| median(self.last(*case)?.iter().map(|run| run.took));
            let rows = f64::from(u32::try_from(self.rows).expect("a few million rows"));
            for &case in cases {
                let Some(median_took) = took(&case) else {
                    continue;
                };
                let rate = rows / median_took.as_secs_f64();
                let base = case.baseline().and_then(|baseline| took(&baseline));
                let share = base.map_or_else(String::new, |base| {
                    let share = base.as_secs_f64() / median_took.as_secs_f64() * 100.0;
                    format!(", {share:.1} % of its baseline's rate ({base:.3?} a run)")
                });
                println!(
                    "{}: {median_took:.3?} a run, {:.0} k rows a second, the median of its last \
                     ten runs{share}",
                    case.printed(),
                    rate / 1000.0
                );
            }
        }
        drop(self.database.take());
        if let Some(Server::Own(postgres)) = &self.server {
            self.runtime.block_on(postgres.remove());
        }
    }
}

/// The CPU time this process took since it had taken `before`, where both could be read.
fn spent(before: Option<Duration>) -> Option<Duration> {
    before
        .zip(cpu_time())
        .map(|(before, after)| after.saturating_sub(before))
}

/// One run of a source case, `shape` read in batches of `batch_rows` rows at most by `source`,
/// planned before its time, of `stream`, as `engine` reads, from the table of `rows` rows, checked
/// once it is done, the server's memory sampled from `memory` where it is given; and the
/// partitions its plan named.
async fn source_run(
    (source, stream, engine): (&Arc<dyn Source>, &StreamName, Engine),
    (shape, batch_rows): (Shape, u32),
    rows: i64,
    memory: Option<&Memory>,
) -> (Run, Vec<PartitionId>) {
    let planning = Instant::now();
    let plan = source
        .plan(stream, &StreamState::default())
        .await
        .expect("a plan");
    let plan_took = planning.elapsed();
    assert_eq!(
        plan.partitions.len(),
        shape.partitions(),
        "the partitions {shape:?} plans"
    );
    let sampling = memory.map(Sampling::start);
    let cpu = cpu_time();
    let (took, drained) = driven::read(source, stream, &plan.partitions, engine).await;
    let cpu = spent(cpu);
    let held = match sampling {
        Some(sampling) => sampling.stop().await,
        None => None,
    };
    driven::check(&drained, rows, batch_rows);
    let reads: Vec<Duration> = drained.iter().map(|read| read.took).collect();
    let largest = drained
        .iter()
        .flat_map(|read| &read.batches)
        .map(|batch| batch.rows)
        .max()
        .unwrap_or_default();
    // Timed, every partition holds more rows than a batch, so a batch of the batch size is read.
    if timed() {
        let size = usize::try_from(batch_rows).expect("a batch size");
        assert_eq!(largest, size, "the largest batch {shape:?} reads");
    }
    let run = Run {
        took,
        plan: Some(plan_took),
        reads: reads.iter().max().copied().zip(reads.iter().min().copied()),
        batches: drained.iter().map(|read| read.batches.len()).sum(),
        checkpoints: drained.iter().map(|read| read.checkpoints).sum(),
        largest,
        cpu,
        held,
    };
    let named = plan
        .partitions
        .iter()
        .map(|partition| partition.id().clone());
    (run, named.collect())
}

/// Holds `named`, the partitions a plan, or a baseline's statements, of `case` name, its range
/// size divided by `scale`, to those the first of that size in `splits` named, and records them
/// where none did: a source and its baseline read one split of one table, run after run.
///
/// # Panics
///
/// Where they differ.
fn split_held(
    splits: &mut BTreeMap<u64, Vec<PartitionId>>,
    (case, scale): (Case, u64),
    named: Vec<PartitionId>,
) {
    let size = case.shape().range_bytes(scale).get();
    match splits.entry(size) {
        Entry::Vacant(vacant) => {
            vacant.insert(named);
        }
        Entry::Occupied(first) => assert_eq!(
            *first.get(),
            named,
            "the partitions {case:?} names, against those its range size named first"
        ),
    }
}

/// One run of a bare case: `statements` run bare on `clients`, which it hands back, from the table
/// of `rows` rows, checked once it is done against `whole`, the bytes of the rows one `COPY` of
/// the whole table sends, and what its case's `first` run copied, which this run is where it is
/// none; the server's memory sampled from `memory` where it is given.
async fn bare_run(
    (statements, clients, first): (&Arc<Statements>, &mut Vec<Client>, &mut Option<Vec<Copied>>),
    (rows, whole): (i64, u64),
    memory: Option<&Memory>,
) -> Run {
    let sampling = memory.map(Sampling::start);
    let cpu = cpu_time();
    let (took, back, copied) = bare::read(mem::take(clients), statements).await;
    let cpu = spent(cpu);
    *clients = back;
    let held = match sampling {
        Some(sampling) => sampling.stop().await,
        None => None,
    };
    bare::check(&copied, rows, whole, first.as_deref());
    first.get_or_insert(copied);
    Run {
        took,
        plan: None,
        reads: None,
        batches: 0,
        checkpoints: 0,
        largest: 0,
        cpu,
        held,
    }
}

/// What `case` reads with in `database`: its source, connected through the bench's factory at its
/// range size, divided by `scale`, and the stream it reads, which its discovery finds; or the
/// statements the source sends for its shape and the clients that run them bare.
async fn reader(database: &Database, case: Case, scale: u64) -> Reader {
    let shape = case.shape();
    let range_bytes = shape.range_bytes(scale);
    match case {
        Case::Source { shape, batch_rows } => {
            let config = config(database, shape.readers(), batch_rows);
            let since = now(database).await;
            let source = bench::source_factory(range_bytes)
                .connect(config, ConnectContext::new())
                .await
                .expect("the source connects");
            let stream = StreamName::with_namespace("public", TABLE).expect("a stream name");
            let catalog = source.discover().await.expect("the catalog");
            assert!(
                catalog.iter().any(|spec| *spec.name() == stream),
                "the source discovers {stream}"
            );
            Reader::Source {
                source: Arc::from(source),
                stream,
                since,
            }
        }
        Case::Bare(_) => {
            let config = config(database, READERS, BATCH_ROWS);
            let statements = bench::statements(&config, range_bytes)
                .await
                .expect("the source's statements");
            assert_eq!(
                statements.reads.len(),
                shape.partitions(),
                "the reads {case:?} runs bare"
            );
            let clients = bare::clients(database, &statements, shape.clients()).await;
            Reader::Bare {
                statements: Arc::new(statements),
                clients,
                first: None,
            }
        }
    }
}

/// The server's time now, as text, which the server reads back as a `timestamptz`.
async fn now(database: &Database) -> String {
    let admin = database.admin().await;
    let row = admin
        .query_one("SELECT pg_catalog.now()::pg_catalog.text", &[])
        .await
        .expect("the server's time");
    row.get(0)
}

/// The connections the source holds to `database` that the server counts, by the name it shows
/// for them, of those opened at `since` or after.
async fn backends(database: &Database, since: &str) -> i64 {
    let admin = database.admin().await;
    let counted = "SELECT pg_catalog.count(*) FROM pg_catalog.pg_stat_activity \
        WHERE datname = pg_catalog.current_database() AND application_name = $1 \
        AND backend_start >= $2::pg_catalog.text::pg_catalog.timestamptz";
    let row = admin
        .query_one(counted, &[&APPLICATION_NAME, &since])
        .await
        .expect("the source's connections");
    row.get(0)
}

/// The bytes of the rows one `COPY` of the whole table of `rows` rows in `database` sends, the
/// statement the source sends to read it whole, run bare once on a client set as its sessions
/// are, its messages held to a message a row and one for its trailer.
async fn whole(database: &Database, rows: i64) -> u64 {
    let config = config(database, READERS, BATCH_ROWS);
    let statements = bench::statements(&config, NonZeroU64::MAX)
        .await
        .expect("the source's statements");
    let clients = bare::clients(database, &statements, 1).await;
    let (_, _, copied) = bare::read(clients, &Arc::new(statements)).await;
    let whole = bare::data(&copied);
    bare::check(&copied, rows, whole, None);
    whole
}

/// Prints Postgres's plan of the first statement the source sends for `case`'s shape, its
/// `SELECT`, as a session of the source's plans it with its bounds set.
#[expect(
    clippy::print_stdout,
    reason = "the plan a case's statements run by is printed beside its figures"
)]
async fn explain(database: &Database, case: Case, statements: &Statements) {
    let read = &statements.reads[0];
    let select = read
        .copy
        .strip_prefix("COPY (")
        .and_then(|select| select.strip_suffix(") TO STDOUT (FORMAT binary)"))
        .expect("a COPY of a SELECT");
    let mut client = table::client(database).await;
    client
        .batch_execute(&statements.session)
        .await
        .expect("the source's session settings");
    let tx = client.transaction().await.expect("a transaction starts");
    if let Some(bounds) = &read.bounds {
        tx.execute(SET_BOUNDS, &[bounds])
            .await
            .expect("the bounds are set");
    }
    let rows = tx
        .simple_query(&format!("EXPLAIN (COSTS OFF) {select}"))
        .await
        .expect("the plan");
    let lines: Vec<String> = rows
        .iter()
        .filter_map(|row| match row {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(ToOwned::to_owned),
            _ => None,
        })
        .collect();
    println!(
        "{}: the plan of its first statement's SELECT, of {} it sends:\n{}",
        case.printed(),
        statements.reads.len(),
        lines.join("\n")
    );
}

/// The median of `values`, as criterion takes a median: the middle one, or the mean of the two
/// middle ones where they are even, of ten the mean of the 5th and the 6th; none of no values.
fn median(values: impl Iterator<Item = Duration>) -> Option<Duration> {
    let mut values: Vec<Duration> = values.collect();
    values.sort_unstable();
    let middle = values.len() / 2;
    match values.len() {
        0 => None,
        count if count % 2 == 1 => Some(values[middle]),
        _ => Some((values[middle - 1] + values[middle]) / 2),
    }
}

/// `bytes` in mebibytes, as the bench prints a table's and a frame's.
#[expect(clippy::cast_precision_loss, reason = "a figure printed to two places")]
fn mib(bytes: u64) -> String {
    format!("{:.2} MiB", bytes as f64 / f64::from(1_u32 << 20))
}

/// `bytes` in gibibytes, as a run prints them.
#[expect(clippy::cast_precision_loss, reason = "a figure printed to two places")]
fn gib(bytes: u64) -> String {
    format!("{:.2} GiB", bytes as f64 / f64::from(1_u32 << 30))
}

/// Says, where a run of `case` fails, whether the server's container had a process killed at its
/// memory limit, which fails a run before it can be checked for it.
struct Explained {
    case: Case,
    memory: Option<Memory>,
    /// The container's memory events as the case began.
    began: Option<MemoryEvents>,
}

impl Drop for Explained {
    #[expect(
        clippy::print_stderr,
        reason = "why a run failed is for whoever runs it, beside its failure"
    )]
    fn drop(&mut self) {
        if !thread::panicking() {
            return;
        }
        let Some(events) = self.memory.as_ref().and_then(|memory| memory.events().ok()) else {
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

/// The memory of `postgres`'s container and its limit, where what the server holds, its memory
/// events and its limit can be read.
async fn memory_of(postgres: &Postgres) -> Option<(Memory, Option<u64>)> {
    let memory = postgres.memory().await?;
    let (Ok(_), Ok(_), Ok(limit)) = (memory.held(), memory.events(), memory.limit()) else {
        return None;
    };
    Some((memory, limit))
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
        "work_mem",
        "max_parallel_workers_per_gather",
        "jit",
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
    let whose = if timed() {
        "the bench's own server, on a named volume"
    } else {
        "the tests' shared server"
    };
    println!("source: {whose}: {}", shown.join(", "));
}

fn main() {
    defaults_hold();
    // Read before anything runs, so a set of defaults the rules do not weigh stops the bench first.
    let cases = cases(if checked() {
        Listing::Checked
    } else {
        Listing::Named
    });
    let mut criterion = Criterion::default().configure_from_args();
    let mut lab = Lab::new();
    let mut group = criterion.benchmark_group("snapshot");
    // One run warms a case up and each sample is one run: criterion sizes a flat sample by the
    // warm-up's time a run against the measurement time, which a millisecond keeps below any
    // run, where each run's untimed plan and checks would otherwise multiply.
    group
        .sample_size(SAMPLES)
        .sampling_mode(SamplingMode::Flat)
        .warm_up_time(Duration::from_millis(1))
        .measurement_time(Duration::from_millis(1));
    let rows = u64::try_from(lab.rows).expect("rows");
    for &case in &cases {
        group.throughput(Throughput::Elements(rows));
        group.bench_function(case.id(), |b| b.iter_custom(|runs| lab.measure(case, runs)));
        lab.done(case);
    }
    group.finish();
    lab.finish(&cases);
    criterion.final_summary();
}
