//! The source's calls dropped at each point they wait, as a `select!` or a timeout drops them: a
//! read of a range resumed past a key, a read by a cursor column resumed past a value, a plan from
//! empty state and one from state, `connect` and `check`.
//!
//! Each leaves no session of the source's in a transaction, no lock its sessions took and no
//! connection beyond its pool's, once its connection has ended, and the next call reads every row
//! once.
//!
//! Each is cut by the engine's `nurt_testkit::cancel::at_every_wait`, which runs every cut on a
//! runtime of its own whose clock is real, since each wait is for the server, off that runtime.
//! So the tests that use it are plain tests, each table made before on a runtime that has ended,
//! as the testkit's `before_runs` runs it, and each run's source and clients made in the run.
//!
//! A read runs through the SDK's `Drain`, which takes each event as the read sends it. A read of
//! one row a batch, of more events than the drain's channel holds, waits for the drain to take one
//! too, and is cut there as far as it outpaces the drain within one wait: no knob of the drain's
//! holds a read at that wait.
//!
//! The source reads with one connection, so a place of its pool a dropped call kept would leave
//! the next call waiting, which its run's bound fails.

use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres, before_runs};
use nurt_connector::testing::{Drain, Drained, PartitionEnd};
use nurt_connector::{
    ConnectorError, Cursor, Exclusion, Partition, PartitionId, PartitionPlan, PartitionState,
    ReadRequest, Source, StreamState,
};
use nurt_testkit::cancel::{Ended, at_every_wait};
use serde_json::{Value, json};
use tokio::time;
use tokio_postgres::Client;

use super::{
    arrow_and_checkpoints, configured, connect, connected, given, keyed, numbers, planned_ids,
    range, stream, tagged, whole,
};

/// How long one run of a call cut, from making its source to the end of its check, may take.
const RUN: Duration = Duration::from_mins(1);

/// The name the server shows for the source's connections.
const APPLICATION: &str = "nurt-postgres-source";

/// How long what a dropped call left on the server may take to go: its connection's driver, a task
/// of the run's, sends what the call queued, a rollback among it, and ends the connection, and the
/// server ends its session.
const SETTLED_WITHIN: Duration = Duration::from_secs(10);

/// What makes `t`, keyed by `k`, a `bigint`, of the rows 1 to 100, each row's `n` its key.
const HUNDRED: &str = "CREATE TABLE t (k bigint PRIMARY KEY, n bigint NOT NULL); \
     INSERT INTO t SELECT i, i FROM generate_series(1, 100) AS i";

/// What makes `events`, keyed by `n`, of the rows 1 to 60, each `at` as many seconds past the
/// midnight of 2026-12-08 as half its key, rounded down: two rows of each second but the first
/// and the last.
const EVENTS: &str = "CREATE TABLE events (n bigint PRIMARY KEY, at timestamptz NOT NULL, \
         note text); \
     INSERT INTO events SELECT i, '2026-12-08 00:00:00+00'::timestamptz \
         + (i / 2) * interval '1 second', 'event ' || i FROM generate_series(1, 60) AS i";

/// What makes `t`, keyed by `k`, a `bigint`, of the rows 1 to 100, each row's `n` its key and its
/// `pad` 700,000 bytes kept out of line uncompressed: some 70 MB, as `pg_table_size` counts them,
/// which a plan from empty state splits by the key's histogram into three ranges of about 32 MiB
/// each; analysed, and never again by autovacuum.
const SPLIT: &str = "CREATE TABLE t (k bigint PRIMARY KEY, n bigint NOT NULL, pad text) \
         WITH (autovacuum_enabled = false); \
     ALTER TABLE t ALTER COLUMN pad SET STORAGE EXTERNAL; \
     INSERT INTO t SELECT i, i, repeat('x', 700000) FROM generate_series(1, 100) AS i; \
     ANALYZE t";

/// The fewest waits a read of a range resumed past a key makes, one for each of its round trips:
/// the pool's probe of its idle connection, `BEGIN`, the lock, the prepare and run of each of the
/// reads of the table and of its columns as they stand, the timeouts lifted, the prepare and run
/// of the check of the key and of the setting of the bounds, the `COPY`'s prepare and its start,
/// and `COMMIT`.
const READ_WAITS: usize = 15;

/// The fewest waits a read by a cursor column resumed past a value makes, one for each of its
/// round trips: as [`READ_WAITS`] counts them, but the check of a key, and with the check of the
/// value.
const CURSOR_WAITS: usize = 14;

/// The fewest waits a plan from empty state of a table its histogram splits makes, one for each
/// of its round trips: the pool's probe, `BEGIN`, the lock, the prepare and run of each of the
/// reads of the table and of its columns as they stand, of its statistics and of the ranking of
/// its histogram's bounds, and `COMMIT`.
const PLAN_WAITS: usize = 12;

/// The fewest waits a plan from state of a table read in ranges makes, one for each of its round
/// trips: as [`PLAN_WAITS`] counts them, but the read of the statistics.
const PLAN_FROM_STATE_WAITS: usize = 10;

/// The fewest waits a `check` makes, well under its round trips: three answers of its login at
/// least, to its request for TLS, to its handshake and to its password; `BEGIN`, the prepare and
/// run of each of the reads of the tables and of their columns as they stand, and `ROLLBACK`.
const CHECK_WAITS: usize = 9;

/// The fewest waits `connect` makes, well under its round trips: three answers of its login at
/// least, as [`CHECK_WAITS`] counts them; `BEGIN`, the prepare and run of each of discovery's reads
/// of the relations and of their columns, and `COMMIT`.
const CONNECT_WAITS: usize = 9;

/// A database of the testkit's shared server holding what `sql` makes, the table `table`, its
/// role's; none where no server can run.
async fn made(sql: &str, table: &str) -> Option<Database> {
    let database = Postgres::shared().await?.database().await;
    given(&database, sql, &[table]).await;
    Some(database)
}

/// The connections a run's source reads with: so the most sessions it holds once a call it made
/// ended or was dropped, a `check`'s own connection ended.
const READERS: i64 = 1;

/// The settings a run's source connects with: [`READERS`] connections to read with, and one row a
/// batch.
fn settings() -> Value {
    json!({"readers": READERS, "batch_rows": 1})
}

/// The settings of [`settings`], `events` read by its cursor column `at`.
fn by_at() -> Value {
    let tables = json!({"public": {"events": {"cursor": "at"}}});
    json!({"readers": READERS, "batch_rows": 1, "tables": tables})
}

/// A read of the partition `id` of `public`.`name` from `cursor`, or from its start.
fn request(name: &str, id: &str, cursor: Option<&Value>) -> ReadRequest {
    ReadRequest::new(
        stream("public", name),
        Partition::new(PartitionId::parse(id).expect("a partition id")),
        cursor.map(|cursor| Cursor::encode(1, cursor).expect("a cursor")),
    )
}

/// State that names each of `ids`, done.
fn done(ids: &[&str]) -> StreamState {
    let partitions = ids
        .iter()
        .map(|id| (PartitionId::parse(id).expect("an id"), PartitionState::Done))
        .collect();
    StreamState {
        partitions,
        ..StreamState::default()
    }
}

/// A run's source, and a superuser's client of its database, which watches what the source leaves
/// on the server.
struct Run {
    /// The source, whose call is cut.
    source: Box<dyn Source>,
    /// A superuser's client of the source's database.
    watcher: Client,
}

impl Run {
    /// A source of `database` connected with `settings`, and a watcher of it.
    async fn of(database: &Database, settings: Value) -> Self {
        Self {
            source: connected(database, settings).await,
            watcher: database.admin().await,
        }
    }
}

/// What a dropped call can leave of the source's on its database's server: the sessions of the
/// source's in a transaction, idle in it or at work; those of them idle in one; the locks its
/// sessions hold; and its sessions.
const LEFT: &str = "WITH sessions AS (SELECT pid, state, xact_start \
         FROM pg_catalog.pg_stat_activity \
         WHERE datname = pg_catalog.current_database() AND application_name = $1) \
     SELECT (SELECT count(*) FROM sessions WHERE xact_start IS NOT NULL), \
         (SELECT count(*) FROM sessions WHERE state LIKE 'idle in transaction%'), \
         (SELECT count(*) FROM pg_catalog.pg_locks AS l JOIN sessions AS s ON s.pid = l.pid), \
         (SELECT count(*) FROM sessions)";

/// Waits until no session of the source's in `database`, as `watcher` sees it, is in a
/// transaction, idle in it or at work, none holds a lock, and they are no more than its
/// [`READERS`], as what a dropped call left goes once its connection ends; fails where any is
/// left after [`SETTLED_WITHIN`].
async fn settled(watcher: &Client, database: &Database) {
    let until = Instant::now() + SETTLED_WITHIN;
    loop {
        let left = watcher.query_one(LEFT, &[&APPLICATION]).await;
        let left =
            left.unwrap_or_else(|error| panic!("the source's sessions: {}", database.said(&error)));
        let (busy, idle): (i64, i64) = (left.get(0), left.get(1));
        let (locks, held): (i64, i64) = (left.get(2), left.get(3));
        if busy == 0 && locks == 0 && held <= READERS {
            return;
        }
        assert!(
            Instant::now() < until,
            "{held} sessions of the source's, of {READERS} it reads with, {busy} of them in a \
             transaction, {idle} idle in it, and {locks} locks they hold, after {SETTLED_WITHIN:?}"
        );
        time::sleep(Duration::from_millis(10)).await;
    }
}

/// The `n` of each row a read of a table by its key pushed, which ended well, in order.
fn keyed_rows(drained: &Drained) -> Vec<i64> {
    numbers(keyed(drained).batches())
}

/// The `n` of each row a read by a cursor column pushed, which ended well, in order: it ended at a
/// checkpoint, as every such read that reads a row does.
fn rows_by_cursor(drained: &Drained) -> Vec<i64> {
    arrow_and_checkpoints(drained);
    let emitted = drained.emitted::<Value>(1);
    assert_eq!(
        emitted.end(),
        PartitionEnd::AtCheckpoint,
        "a read by a cursor column ends at a checkpoint"
    );
    numbers(emitted.batches())
}

/// Asserts that `source`, its call dropped or ended, left nothing on the server of `database`, as
/// `watcher` sees it, that its next read of `request` pushes `expected`, its rows as `rows` takes
/// them, each once and in order, and that the read leaves nothing either.
async fn reads_again(
    (source, watcher): (&dyn Source, &Client),
    database: &Database,
    request: &ReadRequest,
    rows: fn(&Drained) -> Vec<i64>,
    expected: &[i64],
) {
    settled(watcher, database).await;
    let again = Drain::new(request.clone()).run(source).await;
    assert_eq!(rows(&again), expected, "the next read");
    settled(watcher, database).await;
}

/// A read of the range of `t`'s key from 20 to 60, resumed past the key 30, dropped at each wait,
/// leaves nothing of the source's on the server, and the next read pushes the range's rows past
/// 30, each once, in the key's order.
#[test]
fn a_range_read_resumed_from_a_key_dropped_at_any_wait_leaves_nothing_behind() {
    let Some((database, resumed)) = before_runs(async {
        let database = made(HUNDRED, "t").await?;
        let source = connected(&database, settings()).await;
        let id = tagged(&*source, "public", "t", &range(Some("20"), Some("60"))).await;
        let resumed = request("t", &id, Some(&json!({"key": ["30"]})));
        Some((database, resumed))
    }) else {
        return;
    };
    let past: Vec<i64> = (31..60).collect();
    let points = at_every_wait(
        RUN,
        async || Run::of(&database, settings()).await,
        async |run| Drain::new(resumed.clone()).run(&*run.source).await,
        async |run, ended| {
            if let Ended::Returned(drained) = ended {
                assert_eq!(keyed_rows(&drained), past, "a read to its end");
            }
            let run = (&*run.source, &run.watcher);
            reads_again(run, &database, &resumed, keyed_rows, &past).await;
        },
    );
    println!("a resumed read was cut at each of {points} waits");
    assert!(
        points >= READ_WAITS,
        "a resumed read was cut at {points} waits"
    );
}

/// A read of `events` by its cursor column, resumed past its ninth second, dropped at each wait,
/// leaves nothing of the source's on the server, and the next read pushes the rows past that
/// second, each once, in the column's order, and ends at a checkpoint.
#[test]
fn a_cursor_read_dropped_at_any_wait_leaves_nothing_behind() {
    let Some((database, resumed)) = before_runs(async {
        let database = made(EVENTS, "events").await?;
        let source = connected(&database, by_at()).await;
        let id = planned_ids(&*source, "public", "events").await.remove(0);
        let past = json!({"value": "2026-12-08 00:00:09+00"});
        Some((database, request("events", &id, Some(&past))))
    }) else {
        return;
    };
    let past: Vec<i64> = (20..=60).collect();
    let points = at_every_wait(
        RUN,
        async || Run::of(&database, by_at()).await,
        async |run| Drain::new(resumed.clone()).run(&*run.source).await,
        async |run, ended| {
            if let Ended::Returned(drained) = ended {
                assert_eq!(rows_by_cursor(&drained), past, "a read to its end");
            }
            let run = (&*run.source, &run.watcher);
            reads_again(run, &database, &resumed, rows_by_cursor, &past).await;
        },
    );
    println!("a read by a cursor column was cut at each of {points} waits");
    assert!(
        points >= CURSOR_WAITS,
        "a read by a cursor column was cut at {points} waits"
    );
}

/// What a plan of `t` from a state is held to once it is dropped or ends.
struct Planned<'a> {
    /// The state it plans from.
    state: &'a StreamState,
    /// The ids of the partitions it names, in order.
    ids: &'a [String],
    /// The columns its partitions' reads leave out.
    excluded: &'a [&'a str],
}

/// Asserts that a plan of `t` from `planned`'s state, dropped or run to its end as `ended` says,
/// left nothing of the source's on the server of `database`, that the plan, or the next where it
/// was dropped, names `planned`'s ids, and that their reads push the rows 1 to 100 between them,
/// each once, and leave nothing either.
async fn planned_again(
    run: &Run,
    database: &Database,
    planned: &Planned<'_>,
    ended: Ended<Result<PartitionPlan, ConnectorError>>,
) {
    settled(&run.watcher, database).await;
    let plan = match ended {
        Ended::Returned(plan) => plan,
        Ended::Cancelled { .. } => run.source.plan(&stream("public", "t"), planned.state).await,
    };
    let partitions = plan.expect("a plan").partitions;
    let ids: Vec<&str> = partitions
        .iter()
        .map(|partition| partition.id().as_str())
        .collect();
    assert_eq!(ids, planned.ids, "the partitions the plan names");
    let mut read = Vec::new();
    for id in planned.ids {
        let request = request("t", id, None).excluding(Exclusion::new(planned.excluded.to_vec()));
        read.extend(keyed_rows(&Drain::new(request).run(&*run.source).await));
    }
    read.sort_unstable();
    let every: Vec<i64> = (1..=100).collect();
    assert_eq!(read, every, "each row once between the plan's partitions");
    settled(&run.watcher, database).await;
}

/// A plan from empty state of `t`, which its histogram splits into three ranges, dropped at each
/// wait, leaves nothing of the source's on the server, and the next plan names the same ranges,
/// which read every row once between them.
#[test]
fn a_plan_from_empty_state_dropped_at_any_wait_leaves_nothing_behind() {
    let Some((database, ids)) = before_runs(async {
        let database = made(SPLIT, "t").await?;
        let source = connected(&database, settings()).await;
        let ids = planned_ids(&*source, "public", "t").await;
        assert_eq!(ids.len(), 3, "a plan of t names three ranges: {ids:?}");
        Some((database, ids))
    }) else {
        return;
    };
    let fresh = StreamState::default();
    let planned = Planned {
        state: &fresh,
        ids: &ids,
        excluded: &["pad"],
    };
    let points = at_every_wait(
        RUN,
        async || Run::of(&database, settings()).await,
        async |run| run.source.plan(&stream("public", "t"), &fresh).await,
        async |run, ended| planned_again(run, &database, &planned, ended).await,
    );
    println!("a plan from empty state was cut at each of {points} waits");
    assert!(
        points >= PLAN_WAITS,
        "a plan from empty state was cut at {points} waits"
    );
}

/// A plan from a state of `t` that names its ranges below 30 and from 60 done, dropped at each
/// wait, leaves nothing of the source's on the server, and the next plan names them again and the
/// range between them, which read every row once between them.
#[test]
fn a_plan_from_state_dropped_at_any_wait_leaves_nothing_behind() {
    let Some((database, ids)) = before_runs(async {
        let database = made(HUNDRED, "t").await?;
        let source = connected(&database, settings()).await;
        let mut ids = Vec::new();
        for (low, high) in [
            (None, Some("30")),
            (Some("30"), Some("60")),
            (Some("60"), None),
        ] {
            ids.push(tagged(&*source, "public", "t", &range(low, high)).await);
        }
        Some((database, ids))
    }) else {
        return;
    };
    let state = done(&[ids[0].as_str(), ids[2].as_str()]);
    let planned = Planned {
        state: &state,
        ids: &ids,
        excluded: &[],
    };
    let points = at_every_wait(
        RUN,
        async || Run::of(&database, settings()).await,
        async |run| run.source.plan(&stream("public", "t"), &state).await,
        async |run, ended| planned_again(run, &database, &planned, ended).await,
    );
    println!("a plan from state was cut at each of {points} waits");
    assert!(
        points >= PLAN_FROM_STATE_WAITS,
        "a plan from state was cut at {points} waits"
    );
}

/// A database holding [`HUNDRED`]'s `t`, and a read of the whole of it, as a plan of it names it;
/// none where no server can run.
fn hundred() -> Option<(Database, ReadRequest)> {
    before_runs(async {
        let database = made(HUNDRED, "t").await?;
        let source = connected(&database, settings()).await;
        let read = whole(&*source, "public", "t").await;
        Some((database, read))
    })
}

/// `connect`, discovery's transaction among it, dropped at each wait, leaves nothing of the
/// source's on the server, and the source connected again reads every row of `t` once.
#[test]
fn a_connect_dropped_at_any_wait_leaves_nothing_behind() {
    let Some((database, read)) = hundred() else {
        return;
    };
    let config = configured(&database, settings());
    let every: Vec<i64> = (1..=100).collect();
    let points = at_every_wait(
        RUN,
        async || database.admin().await,
        async |_| connect(config.clone()).await,
        async |watcher, ended| {
            settled(watcher, &database).await;
            let source = match ended {
                Ended::Returned(connected) => connected.expect("a source"),
                Ended::Cancelled { .. } => connect(config.clone()).await.expect("a source again"),
            };
            let run = (&*source, &*watcher);
            reads_again(run, &database, &read, keyed_rows, &every).await;
        },
    );
    println!("a connect was cut at each of {points} waits");
    assert!(
        points >= CONNECT_WAITS,
        "a connect was cut at {points} waits"
    );
}

/// `check`, its own connection's login and its transaction, dropped at each wait, leaves nothing
/// of the source's on the server, and the next `check` passes, and the next read reads every row
/// of `t` once.
#[test]
fn a_check_dropped_at_any_wait_leaves_nothing_behind() {
    let Some((database, read)) = hundred() else {
        return;
    };
    let every: Vec<i64> = (1..=100).collect();
    let points = at_every_wait(
        RUN,
        async || Run::of(&database, settings()).await,
        async |run| run.source.check().await,
        async |run, ended| {
            settled(&run.watcher, &database).await;
            match ended {
                Ended::Returned(checked) => checked.expect("a check"),
                Ended::Cancelled { .. } => run.source.check().await.expect("a check again"),
            }
            let run = (&*run.source, &run.watcher);
            reads_again(run, &database, &read, keyed_rows, &every).await;
        },
    );
    println!("a check was cut at each of {points} waits");
    assert!(points >= CHECK_WAITS, "a check was cut at {points} waits");
}
