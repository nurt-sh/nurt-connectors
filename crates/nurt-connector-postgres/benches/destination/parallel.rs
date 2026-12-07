//! The rows loaded at once, in shares, each share by a task of its own: through the destination,
//! by several table writers of one session into a table each or into one table, or by several
//! pipelines, a session each, into a table each; and bare, by several clients' `COPY`s into a
//! plain table each or into one.
//!
//! Share `k` of `n` holds every `n`-th batch from the `k`-th, as a load of the engine numbers the
//! segments of all its partitions from a counter they share; batch `i` is segment `first + i`.

use std::time::{Duration, Instant};

use bytes::Bytes;
use connectors_testkit::Database;
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::{Destination, DestinationWriter, Epoch, LogicalType, SegmentId, TableRef};
use tokio::task::JoinSet;
use tokio_postgres::Client;

use crate::loads::{PIPELINE, Session, client, copy_in, count, destination, landed};
use crate::rows::{APPEND_BATCH, ROWS, TABLE, Written, named, schema, stored};

/// How the destination loads the shares at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Parallel {
    /// One session, with a table and a table writer of each share: as the engine loads streams of
    /// one partition each, a writer each.
    Tables,
    /// One session, one table, a table writer of each share: as the engine loads a stream of a
    /// partition a share, a writer each.
    Writers,
    /// A pipeline of each share, with a destination, a session, a table and a table writer of its
    /// own: as a host runs pipelines, none waiting for another.
    Pipelines,
}

/// Where several bare `COPY`s load the shares at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Bare {
    /// A plain table of each share.
    Tables,
    /// One plain table.
    OneTable,
}

/// What loads the shares at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum AtOnce {
    /// The destination, as it says.
    Destination(Parallel),
    /// Bare `COPY`s, into the tables it says.
    Bare(Bare),
}

impl AtOnce {
    /// Its name within the group, before the shares: what loads, then where.
    pub(crate) const fn name(self) -> (&'static str, &'static str) {
        match self {
            Self::Destination(Parallel::Tables) => ("parallel", "tables"),
            Self::Destination(Parallel::Writers) => ("parallel", "writers"),
            Self::Destination(Parallel::Pipelines) => ("parallel", "pipelines"),
            Self::Bare(Bare::Tables) => ("bare-copy", "tables"),
            Self::Bare(Bare::OneTable) => ("bare-copy", "one-table"),
        }
    }

    /// The bare loads it is set beside, where the destination loads: a plain table of each share
    /// beside a table of each share, one beside one.
    pub(crate) const fn baseline(self) -> Option<Self> {
        match self {
            Self::Destination(Parallel::Tables | Parallel::Pipelines) => {
                Some(Self::Bare(Bare::Tables))
            }
            Self::Destination(Parallel::Writers) => Some(Self::Bare(Bare::OneTable)),
            Self::Bare(_) => None,
        }
    }
}

/// How long each part of a load took: the setup, the sessions' opening, the tables' creation and
/// the table writers' opening; the staging, from the first write to the last flush's answer; and
/// the commit.
///
/// Each table writer's first flush dials its connection from the destination's pool, within the
/// staging, where the bare `COPY`s' clients connect before their time starts. For several
/// pipelines, which do not wait for one another, the setup and the commit are each the longest
/// among them, and the staging is the span from the first pipeline's end of setup to the last
/// pipeline's last flush's answer: the parts overlap, and do not add up to the run.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Phases {
    pub(crate) setup: Duration,
    pub(crate) staging: Duration,
    pub(crate) commit: Duration,
}

/// The table share `share` loads into where each share has its own.
pub(crate) fn table_of(share: usize) -> String {
    format!("{TABLE}_{share}")
}

/// The pipeline of share `share` where each share has its own.
fn pipeline_of(share: usize) -> String {
    format!("{PIPELINE}-{share}")
}

/// The batches of share `share` of `shares` of `batches`, each with its segment.
fn share(
    batches: &[RecordBatch],
    shares: usize,
    share: usize,
    first: u64,
) -> Vec<(SegmentId, RecordBatch)> {
    (first..)
        .zip(batches)
        .skip(share)
        .step_by(shares)
        .map(|(segment, batch)| (SegmentId(segment), batch.clone()))
        .collect()
}

/// The batches of each of `shares` shares of `batches`, as [`share`] makes them, without their
/// segments: what a bare `COPY` of each share sends.
pub(crate) fn shares(batches: &[RecordBatch], shares: usize) -> Vec<Vec<RecordBatch>> {
    (0..shares)
        .map(|index| {
            share(batches, shares, index, 0)
                .into_iter()
                .map(|(_, batch)| batch)
                .collect()
        })
        .collect()
}

/// The rows of share `share` of `shares` of the rows every case starts from, whose every batch
/// holds [`APPEND_BATCH`] rows.
fn rows_of(shares: usize, share: usize) -> i64 {
    let batches = usize::try_from(ROWS).expect("rows are positive") / APPEND_BATCH;
    let rows = (batches - share).div_ceil(shares) * APPEND_BATCH;
    i64::try_from(rows).expect("a share's rows fit")
}

/// What one pipeline loads: the tables its session creates, and each of its table writers, the
/// table it writes by its place among them and the batches it writes; and, where it is given, the
/// database whose plan of the publish of its first table it prints before it commits.
struct Plan {
    pipeline: String,
    tables: Vec<TableRef>,
    writers: Vec<(usize, Vec<(SegmentId, RecordBatch)>)>,
    explained: Option<Database>,
}

/// When one pipeline's parts ended.
struct Ended {
    set_up: Instant,
    staged: Instant,
    committed: Instant,
}

/// Loads `batches`, the rows of segments numbered from `first`, into `database` through the
/// destination, in `shares` shares at once, as `parallel` says; how long it took from when the
/// first session began to open to the last commit's answer, and how long its parts took.
///
/// Each pipeline's destination is connected before the time starts, as the bare `COPY`s' clients
/// are; it dials nothing until its session opens. Where `explained`, the first pipeline prints
/// Postgres's plan of its first table's publish once it has staged, which its time then holds.
pub(crate) async fn load(
    database: &Database,
    parallel: Parallel,
    shares: usize,
    batches: &[RecordBatch],
    (first, explained): (u64, bool),
) -> (Duration, Phases) {
    let each = |index| share(batches, shares, index, first);
    let appended = |name: &str| named(name, Written::Appended);
    let mut plans: Vec<Plan> = match parallel {
        Parallel::Tables => vec![Plan {
            pipeline: PIPELINE.to_owned(),
            tables: (0..shares)
                .map(|index| appended(&table_of(index)))
                .collect(),
            writers: (0..shares).map(|index| (index, each(index))).collect(),
            explained: None,
        }],
        Parallel::Writers => vec![Plan {
            pipeline: PIPELINE.to_owned(),
            tables: vec![appended(TABLE)],
            writers: (0..shares).map(|index| (0, each(index))).collect(),
            explained: None,
        }],
        Parallel::Pipelines => (0..shares)
            .map(|index| Plan {
                pipeline: pipeline_of(index),
                tables: vec![appended(&table_of(index))],
                writers: vec![(0, each(index))],
                explained: None,
            })
            .collect(),
    };
    if explained && let Some(plan) = plans.first_mut() {
        plan.explained = Some(database.clone());
    }
    let mut destinations = Vec::with_capacity(plans.len());
    for _ in &plans {
        destinations.push(destination(database).await);
    }
    let started = Instant::now();
    let mut pipelines = JoinSet::new();
    for (destination, plan) in destinations.into_iter().zip(plans) {
        pipelines.spawn(pipeline(destination, plan));
    }
    let mut ends = Vec::with_capacity(shares);
    while let Some(ended) = pipelines.join_next().await {
        ends.push(ended.expect("a pipeline loads its shares"));
    }
    let longest = |part: fn(&Ended, Instant) -> Duration| {
        let parts = ends.iter().map(|ended| part(ended, started));
        parts.max().unwrap_or_default()
    };
    let took = longest(|ended, started| ended.committed.saturating_duration_since(started));
    let set_up = ends.iter().map(|ended| ended.set_up).min();
    let staged = ends.iter().map(|ended| ended.staged).max();
    let staging = set_up
        .zip(staged)
        .map(|(set_up, staged)| staged.saturating_duration_since(set_up));
    let phases = Phases {
        setup: longest(|ended, started| ended.set_up.saturating_duration_since(started)),
        staging: staging.unwrap_or_default(),
        commit: longest(|ended, _| ended.committed.saturating_duration_since(ended.staged)),
    };
    (took, phases)
}

/// Loads what `plan` says through a session of `destination`: opens it, creates its tables and
/// opens its table writers in turn, as a session takes one call at a time; then writes and flushes
/// with every table writer at once, each on a task of its own as each of the engine's writers
/// flushes its own; then commits every segment once, while the table writers stay open.
async fn pipeline(destination: Box<dyn Destination>, plan: Plan) -> Ended {
    let mut session = Session::open(destination.as_ref(), &plan.pipeline).await;
    let created = schema(Written::Appended);
    for table in &plan.tables {
        session.create(table, &created).await;
    }
    let mut writers = Vec::with_capacity(plan.writers.len());
    let mut segments = Vec::new();
    for (table, writes) in plan.writers {
        segments.extend(writes.iter().map(|(segment, _)| *segment));
        writers.push((session.writer(&plan.tables[table]).await, writes));
    }
    let set_up = Instant::now();
    let mut staging = JoinSet::new();
    for (writer, writes) in writers {
        staging.spawn(staged(writer, writes));
    }
    let mut flushed = Vec::with_capacity(staging.len());
    while let Some(writer) = staging.join_next().await {
        flushed.push(writer.expect("a table writer stages its share"));
    }
    let staged = Instant::now();
    if let (Some(database), Some(table)) = (&plan.explained, plan.tables.first()) {
        let pipeline = (plan.pipeline.as_str(), session.epoch());
        explain(database, &table.name, pipeline, &segments).await;
    }
    session.commit(segments.into_iter().collect()).await;
    let committed = Instant::now();
    drop(flushed);
    Ended {
        set_up,
        staged,
        committed,
    }
}

/// Prints Postgres's plans of the publish of the rows `pipeline` staged at its epoch in `segments`
/// of `table` in `database`, the destination's `INSERT … SELECT` in its form: with index scans on,
/// as a commit that finds a later segment staged plans it, then with them off, as a commit alone
/// in a staging of `EMPTIES_FROM` rows or more plans it, beside its `SELECT` alone; fails where
/// the publish plans a `Gather` either way.
///
/// A commit's publish then runs on its session's one backend, as Postgres plans no statement that
/// writes in parallel. With index scans off, the `SELECT` alone may plan a `Gather` where the
/// publish does not, which shows the publish is not parallel for want of a parallel scan. The
/// plans are read once, in a run as a test, and are not timed apart.
#[expect(
    clippy::print_stdout,
    reason = "the plan is what a reader of the bench's figures rests one of its rules on"
)]
async fn explain(
    database: &Database,
    table: &str,
    (pipeline, epoch): (&str, Epoch),
    segments: &[SegmentId],
) {
    let (Some(low), Some(high)) = (segments.iter().min(), segments.iter().max()) else {
        return;
    };
    let names: Vec<String> = stored(Written::Appended)
        .iter()
        .map(|(name, _)| format!("\"{name}\""))
        .collect();
    let names = names.join(", ");
    let rows = format!(
        "\"_nurt_pipeline\" = '{pipeline}' AND \"_nurt_epoch\" = {epoch} AND (\"_nurt_segment\" \
         BETWEEN {} AND {}) AND \"_nurt_generation\" IS NULL",
        low.0, high.0
    );
    let select = format!("SELECT {names} FROM \"_nurt_staging__{table}\" WHERE {rows}");
    let publish = format!("INSERT INTO \"{table}\" ({names}) {select}");
    let mut admin = database.admin().await;
    let tx = admin.transaction().await.expect("a transaction starts");
    let off = "SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off";
    let plans = [
        (
            "publish with index scans on, as a commit beside a later segment plans it,",
            &publish,
            None,
        ),
        (
            "publish with index scans off, as a commit alone in its staging plans it,",
            &publish,
            Some(off),
        ),
        ("SELECT alone with index scans off", &select, Some(off)),
    ];
    let mut planned = Vec::with_capacity(plans.len());
    for (what, statement, settings) in plans {
        if let Some(settings) = settings {
            tx.batch_execute(settings).await.expect("the settings take");
        }
        let lines = tx
            .query(&format!("EXPLAIN (COSTS OFF) {statement}"), &[])
            .await
            .expect("the server plans the statement");
        let lines: Vec<String> = lines.iter().map(|line| line.get(0)).collect();
        println!(
            "destination: Postgres plans the {what} as: {}",
            lines.join(" / ")
        );
        planned.push(lines.join("\n"));
    }
    tx.rollback().await.expect("the transaction ends");
    for plan in &planned[..2] {
        assert!(
            !plan.contains("Gather"),
            "the publish of a commit is planned in parallel, which the bench's rule of one \
             backend a commit rests on its not being: {plan}"
        );
    }
}

/// Writes `batches`, each of its segment, with `writer`, then flushes it; the writer, which stays
/// open.
async fn staged(
    mut writer: Box<dyn DestinationWriter>,
    batches: Vec<(SegmentId, RecordBatch)>,
) -> Box<dyn DestinationWriter> {
    for (segment, batch) in batches {
        writer
            .write(segment, batch)
            .await
            .expect("the table writer takes the batch");
    }
    writer.flush().await.expect("the share is staged");
    writer
}

/// The bare `COPY`s' baseline: `data`, each share's rows of `columns` as one binary `COPY`, copied
/// into `database` at once, each in one transaction of a client of its own, as `bare` says; how
/// long it took from when the first transaction began to the last commit's answer.
///
/// The clients connect, and the tables are made, before the time starts.
pub(crate) async fn bare(
    database: &Database,
    bare: Bare,
    data: &[Bytes],
    columns: &[(String, LogicalType)],
) -> Duration {
    let mut copies = Vec::with_capacity(data.len());
    for (index, data) in data.iter().enumerate() {
        let table = match bare {
            Bare::Tables => table_of(index),
            Bare::OneTable => TABLE.to_owned(),
        };
        let client = client(database).await;
        copies.push((client, table, Bytes::clone(data), columns.to_vec()));
    }
    let started = Instant::now();
    let mut copying = JoinSet::new();
    for (client, table, data, columns) in copies {
        copying.spawn(copied(client, table, data, columns));
    }
    while let Some(copy) = copying.join_next().await {
        copy.expect("a bare copy commits");
    }
    started.elapsed()
}

/// Copies `data`, one binary `COPY` of `columns`, into `table`, in one transaction of `client`.
async fn copied(
    mut client: Client,
    table: String,
    data: Bytes,
    columns: Vec<(String, LogicalType)>,
) {
    let tx = client.transaction().await.expect("a transaction starts");
    copy_in(&tx, &table, &columns, &data).await;
    tx.commit().await.expect("the copy commits");
}

/// Reads back what a run of `at_once` in `shares` shares left in `database`: each table's rows,
/// each id once and, where a table is a share's, only that share's ids; its staging empty where
/// the destination loaded it; and the fence row of each pipeline, whose one commit published
/// every row it staged.
pub(crate) async fn check(database: &Database, at_once: AtOnce, shares: usize) {
    let admin = database.admin().await;
    let tables: Vec<(String, i64, Option<usize>)> = match at_once {
        AtOnce::Destination(Parallel::Writers) | AtOnce::Bare(Bare::OneTable) => {
            vec![(TABLE.to_owned(), ROWS, None)]
        }
        AtOnce::Destination(Parallel::Tables | Parallel::Pipelines)
        | AtOnce::Bare(Bare::Tables) => (0..shares)
            .map(|index| (table_of(index), rows_of(shares, index), Some(index)))
            .collect(),
    };
    let after = format!("{at_once:?}/{shares}");
    for (table, rows, share) in &tables {
        let share = share.map(|share| (share, shares));
        held(&admin, table, *rows, share, &after).await;
        if let AtOnce::Destination(_) = at_once {
            let staging = format!("_nurt_staging__{table}");
            let staged = count(&admin, &staging, "true").await;
            assert_eq!(staged, 0, "{staging} after {after}");
        }
    }
    let rows = |rows: i64| usize::try_from(rows).expect("rows are positive");
    let fences: Vec<(String, usize)> = match at_once {
        AtOnce::Destination(Parallel::Tables | Parallel::Writers) => {
            vec![(PIPELINE.to_owned(), rows(ROWS))]
        }
        AtOnce::Destination(Parallel::Pipelines) => (0..shares)
            .map(|index| (pipeline_of(index), rows(rows_of(shares, index))))
            .collect(),
        AtOnce::Bare(_) => Vec::new(),
    };
    for (pipeline, rows) in fences {
        let fence = landed(database, &pipeline).await;
        assert_eq!(fence, (1, rows), "the commit of {pipeline} after {after}");
    }
}

/// Reads back `table` as `admin`: it holds `rows` rows, each id once, and where it is the table of
/// share `share` of `shares`, only that share's ids.
async fn held(admin: &Client, table: &str, rows: i64, share: Option<(usize, usize)>, after: &str) {
    assert_eq!(
        count(admin, table, "true").await,
        rows,
        "the rows {table} holds after {after}"
    );
    // A row's batch is its id over the batch's rows, and its share that batch's place.
    let strays = share.map_or_else(
        || "0::bigint".to_owned(),
        |(share, shares)| {
            format!("count(*) FILTER (WHERE (id / {APPEND_BATCH}) % {shares} <> {share})")
        },
    );
    let sql = format!("SELECT count(DISTINCT id), {strays} FROM \"{table}\"");
    let read = admin.query_one(&sql, &[]).await.expect("the table reads");
    let (distinct, strays): (i64, i64) = (read.get(0), read.get(1));
    assert_eq!(distinct, rows, "each id once in {table} after {after}");
    assert_eq!(strays, 0, "only its share's ids in {table} after {after}");
}
