//! Reads of the source that converge through faults: the backend of a read ended by
//! `pg_terminate_backend`, the shipped binary that serves the source killed, and the source's
//! server restarted, each while a read is held unfinished at its `COPY`, from its prepare to its
//! `COMMIT`, after a commit of rows the run read landed; then the engine's next attempt, or the
//! next run, resumes from what landed.
//!
//! These are `faults::source::`, not `source::faults::`: the package's `faults` CI metadata and
//! the `mutants` profile of `.config/nextest.toml` select the fault tests by `^faults::`, which is
//! anchored, so a fault of the source's under `source::` would run with each mutant's tests and
//! not in the fault jobs that repeat them.
//!
//! Each run reads `shop.items`, [`ROWS`] rows that take 46 MiB, as [`filled`] makes them, which a
//! plan reads in two ranges by the bytes of its rows, through a [`Proxy`], in batches of 1,000
//! rows, and appends them, a commit due every 100 ms, to a table of another database, which no
//! fault reaches: a row read twice is a row landed twice.
//!
//! A fault is aimed at what every run reaches, however fast it reads and however much its path
//! to the server holds: a read whose backend, once the stalled proxy holds every byte, shows its
//! `COPY` as its statement, preparing it, running it, or idle in its transaction after either,
//! once a commit of rows the run read has landed, of either range. While the proxy holds, such a
//! read cannot end: its client waits for the answer to its prepare, the rest of the `COPY`, or the
//! answer to its `COMMIT`, all behind the proxy, whatever the server has sent into the sockets on
//! the way ([`Watching::unfinished_read`]). A `COMMIT` that passed the proxy just before it held
//! is ruled out by a second look at the held read, which by then shows it ([`BEGUN`]). The aim
//! never waits for the server to block in its `COPY`, which happens only once the sockets on the
//! way are full, as late as a loaded machine's server fills them, and never where they hold all
//! that is left of a range.
//!
//! The commits, which reach the destination's own server, go on landing what was read before the
//! hold. Where none lands within [`COMMIT_WAIT`], as where the hold caught the reads before their
//! first checkpoint, the proxy lets the reads on for a few milliseconds and holds them again
//! further on; a read of 38 MB of `COPY` and more that ended within those milliseconds would read
//! faster than any machine these tests run on. A commit of either range's rows will do, not only
//! of the held read's own: the fault then falls on a run whose state is not empty, which the next
//! attempt or run resumes every range from, and each row must land once. The aim's clients are
//! connected before the run starts, so it looks as the reads begin. A run that ends anyway fails
//! the test with how it ended and what the aim saw.
//!
//! Each test holds the landed table to the source's exactly: every row once, none missing, none
//! twice.
//!
//! Beside them, a read's `COPY` the server cancels (`cancelled`), a read's connections cut by the
//! client's side mid-`COPY`, in the clear and over TLS through a proxy that ends it (`cut`), a
//! plan's and discovery's cut as they read the catalog (`planned`), a read through a network that
//! delays each message (`delayed`), a writer committing beside a read, held to what the guide says
//! of each read (`written`), the server crashed mid-read (`crashed`), a read whose network goes
//! silent (`silent`), a read across a standby's promotion (`promoted`), and a read of a standby
//! that its replay cancels (`standby`).

mod cancelled;
mod crashed;
mod cut;
mod delayed;
mod planned;
mod promoted;
mod silent;
mod standby;
mod written;

use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres, Proxy};
use nurt::{
    Commit, Connector, ErrorKind, Host, Kills, Outcome, Pipeline, PipelineBuilder, Retry,
    RunStatus, Side, Stream, WriteMode,
};
use nurt_connector::codes::{CONNECTION_LOST, CONNECTOR_LOST, TRANSPORT};
use nurt_connector::{ConnectContext, StreamName, StreamState, source_factory};
use nurt_connector_postgres::{PostgresDestination, PostgresSource};
use serde_json::{Value, json};
use tokio_postgres::Client;

use super::{Ending, Spawned, committed_in, failures, faulted, kill_every_spawned, spawning};
use crate::destination::loads::destination;
use crate::{FILLED_ROWS, ID, config, filled, found, plain, run, succeeded};

/// How many rows the source's table holds.
const ROWS: u64 = FILLED_ROWS;

/// The name the server shows for the source's connections.
const APPLICATION: &str = "nurt-postgres-source";

/// The table the destination appends the rows of `shop.items` to: its namespace and name joined
/// by `__`.
const LANDED: &str = "public.shop__items";

/// How long the aim, holding a read unfinished, waits for a commit of rows the run read before
/// the hold, of either range, before the proxy lets the reads on and holds them again further
/// on: twenty times the commit interval.
///
/// A hold that catches the reads before their first checkpoint, as the aim often does, which
/// looks as the reads begin, waits it out for nothing, so it is short. Too short a wait for a
/// busy machine's commit costs a cycle and never the aim: the commit lands while the reads are
/// let on, and the next hold finds it landed at once.
const COMMIT_WAIT: Duration = Duration::from_secs(2);

/// How long the proxy lets the reads on, where the aim finds no unfinished read, where no commit
/// lands while it holds one, or where the read it holds has left its `COPY` by its second look.
const LET_ON: Duration = Duration::from_millis(5);

/// How long after the proxy begins to hold every byte the aim first looks for an unfinished read:
/// on a quiet machine, long enough for a statement that passed the proxy just before it held to
/// show at its backend.
///
/// [`BEGUN`] allows for a loaded one.
const SETTLE: Duration = Duration::from_millis(10);

/// How long after the proxy begins to hold every byte the aim looks at a read it holds again,
/// before it faults it: long enough for a `COMMIT` that passed the proxy just before it held to
/// begin at the read's backend, on any machine these tests run on.
///
/// The first look can catch such a backend idle in its transaction after its `COPY`, its
/// `COMMIT` unread yet, a statement that succeeds once the proxy lets go; by the second, the
/// backend shows the `COMMIT`, and the aim lets the reads on. Only a backend left unscheduled for
/// all this while could pass both. Shorter than [`COMMIT_WAIT`], which the aim waits out first
/// where no commit has landed, it leaves the longest hold as it was.
const BEGUN: Duration = Duration::from_secs(1);

/// How long a backend told to end may take to be gone: it flushes its last message into the
/// sockets on the way, which may be full until the proxy lets go.
const ENDED_WAIT: Duration = Duration::from_secs(30);

/// Makes `shop.items` in `database`, the role's, and asserts that a plan of it from empty state
/// reads it in two ranges at least.
async fn items(database: &Database) {
    database.schema("shop").await;
    database.execute(&filled("shop.items")).await;
    let owned = format!("ALTER TABLE shop.items OWNER TO \"{}\"", database.user);
    database.execute(&owned).await;
    let mut settings = config(database);
    settings["schemas"] = json!(["shop"]);
    let source = source_factory::<PostgresSource>()
        .connect(settings, ConnectContext::new())
        .await
        .expect("the source connects");
    let items = StreamName::with_namespace("shop", "items").expect("a stream name");
    let plan = source.plan(&items, &StreamState::default()).await;
    let ranges = plan.expect("items is planned").partitions.len();
    assert!(ranges >= 2, "items is planned as {ranges} partitions");
}

/// The source's configuration as it reaches `database` in the clear, as a proxy does: it reads
/// `shop` with two readers, in batches of 1,000 rows.
fn settings(database: &Database) -> Value {
    shop_read(plain(database))
}

/// `connection`, the configuration of a connection alone, reading `shop` with two readers, in
/// batches of 1,000 rows.
fn shop_read(mut connection: Value) -> Value {
    connection["schemas"] = json!(["shop"]);
    connection["readers"] = json!(2);
    connection["batch_rows"] = json!(1000);
    connection
}

/// The source, reaching `database` as [`settings`] say.
fn source(database: &Database) -> Side {
    Side::new(Connector::new(ID)).config(settings(database))
}

/// A host running the source and the destination in its own process.
fn host() -> Host {
    Host::new()
        .source::<PostgresSource>()
        .destination::<PostgresDestination>()
}

/// A run of `source`'s `shop.items` appended to `landing`, a commit due every 100 ms; a failed
/// attempt tried again within a quarter of a second.
fn appending(source: Side, landing: &Database) -> PipelineBuilder {
    appending_of(source, landing, "shop.items")
}

/// A run of `source`'s `stream` appended to `landing`, as [`appending`] runs `shop.items`.
fn appending_of(source: Side, landing: &Database, stream: &str) -> PipelineBuilder {
    let retry = Retry::new()
        .initial(Duration::from_millis(50))
        .max_delay(Duration::from_millis(250));
    Pipeline::builder("read", source, destination(landing))
        .stream(Stream::new(stream).write(WriteMode::Append))
        .commit(Commit::new().every(Duration::from_millis(100)))
        .retry(retry)
}

/// A failure of the source that a new attempt may mend, coded `code`.
fn lost(code: &str) -> (ErrorKind, bool, Option<String>) {
    (ErrorKind::Source, true, Some(code.to_owned()))
}

/// The databases a fault's aim watches, with a superuser's client of each, connected before the
/// run starts, so that the aim looks as the run's reads begin, not once a client connects.
struct Watching<'a> {
    source: &'a Database,
    landing: &'a Database,
    source_admin: Client,
    landing_admin: Client,
}

impl<'a> Watching<'a> {
    /// The aim's view of `source`, which the run reads, and `landing`, which it appends to.
    async fn of(source: &'a Database, landing: &'a Database) -> Self {
        Self {
            source,
            landing,
            source_admin: source.admin().await,
            landing_admin: landing.admin().await,
        }
    }

    /// The backend of a read of the source's held unfinished by the proxy, which has held every
    /// byte since before this is called, where one is: one that its server shows with its `COPY`
    /// as its statement, preparing it, as the client's driver does first, running it, or idle in
    /// its transaction after either.
    ///
    /// While the proxy holds, such a read cannot end, whatever its backend has sent: its client
    /// waits for the answer to its prepare, the rest of the `COPY`, or the answer to its
    /// `COMMIT`, which it sends only once it has the whole `COPY`, and that `COMMIT` is behind the
    /// proxy; but where it passed just before the proxy held, unread yet by a backend a loaded
    /// machine has not run, which [`still_unfinished`](Self::still_unfinished) rules out.
    async fn unfinished_read(&self) -> Option<i32> {
        let row = self
            .source_admin
            .query_opt(
                "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
                 AND pid <> pg_backend_pid() AND application_name = $1 \
                 AND state IN ('active', 'idle in transaction') AND query LIKE 'COPY %' LIMIT 1",
                &[&APPLICATION],
            )
            .await;
        let row =
            row.unwrap_or_else(|error| panic!("the server's activity: {}", self.said(&error)));
        row.map(|row| row.get(0))
    }

    /// Whether `backend`, as [`unfinished_read`](Self::unfinished_read) found it, still shows its
    /// `COPY` as its statement, at work on it or idle in its transaction after it: whether no
    /// `COMMIT` that passed the proxy before it held has begun there.
    async fn still_unfinished(&self, backend: i32) -> bool {
        let row = self
            .source_admin
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 \
                 AND state IN ('active', 'idle in transaction') AND query LIKE 'COPY %')",
                &[&backend],
            )
            .await;
        let row =
            row.unwrap_or_else(|error| panic!("the server's activity: {}", self.said(&error)));
        row.get(0)
    }

    /// Whether `backend`, of the source's server, is gone within `wait`, looked for every 20 ms.
    async fn gone_within(&self, backend: i32, wait: Duration) -> bool {
        let until = Instant::now() + wait;
        loop {
            let row = self
                .source_admin
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)",
                    &[&backend],
                )
                .await;
            let row =
                row.unwrap_or_else(|error| panic!("the server's activity: {}", self.said(&error)));
            if !row.get::<_, bool>(0) {
                return true;
            }
            if Instant::now() >= until {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Once the aim's client of the source's server has ended, as the server ends it with every
    /// other backend as it stops; looked at every 20 ms.
    async fn source_ended(&self) {
        while !self.source_admin.is_closed() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Whether the landed table holds a row within `wait`, looked at every 20 ms: whether a
    /// commit of rows the run read landed, of whichever range.
    async fn landed_within(&self, wait: Duration) -> bool {
        let until = Instant::now() + wait;
        let sql = format!("SELECT EXISTS (SELECT 1 FROM {LANDED})");
        loop {
            let row = self.landing_admin.query_one(&sql, &[]).await;
            let row = row.unwrap_or_else(|error| panic!("{sql}: {}", self.landing.said(&error)));
            if row.get(0) {
                return true;
            }
            if Instant::now() >= until {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// What the source's server said of `error`, its secrets left out.
    fn said(&self, error: &tokio_postgres::Error) -> String {
        self.source.said(error)
    }
}

/// What a fault's aim saw of a run that ended before the fault fell: how many times it held every
/// byte and looked for an unfinished read; how many of those it found none; how many it held one
/// that no commit of rows the run read before the hold followed within [`COMMIT_WAIT`]; and how
/// many it let go as the read had left its `COPY` by its second look, as one whose `COMMIT`
/// passed the proxy just before it held.
#[derive(Debug, Default)]
struct Missed {
    looked: u32,
    unseen: u32,
    held: u32,
    left: u32,
}

/// Holds every byte through `proxy` back, and returns, still holding them, once a read of the
/// source's is held unfinished behind the proxy, as [`Watching::unfinished_read`] finds it, and
/// the landed table holds rows a commit landed: the backend of the read, or, where the run ends
/// first, what it saw.
///
/// It holds the bytes, and looks for an unfinished read once [`SETTLE`] has passed; holding one,
/// it waits up to [`COMMIT_WAIT`] for a commit to land, then looks at the read again, no sooner
/// than [`BEGUN`] after it began to hold. It lets the reads on for [`LET_ON`] where it finds none,
/// as while the run plans its reads, where none lands, or where the read has left its `COPY`, and
/// holds them again.
async fn held_mid_read(
    proxy: &Proxy,
    watching: &Watching<'_>,
    ending: &Ending,
) -> Result<i32, Missed> {
    let mut missed = Missed::default();
    loop {
        if ending.ended() {
            return Err(missed);
        }
        proxy.stall(true);
        let holding = tokio::time::Instant::now();
        tokio::time::sleep(SETTLE).await;
        missed.looked += 1;
        if let Some(backend) = watching.unfinished_read().await {
            if watching.landed_within(COMMIT_WAIT).await {
                tokio::time::sleep_until(holding + BEGUN).await;
                if !watching.still_unfinished(backend).await {
                    missed.left += 1;
                } else if !ending.ended() {
                    return Ok(backend);
                }
                // A run that ended while the aim held, as where an attempt failed of itself, is
                // let go and not faulted: the next turn returns what the aim saw, for `fell`.
            } else {
                missed.held += 1;
            }
        } else {
            missed.unseen += 1;
        }
        proxy.stall(false);
        tokio::time::sleep(LET_ON).await;
    }
}

/// `fault`, which fell, or a panic that says how the run ended, `outcome`, and what the aim saw,
/// where the run ended first.
fn fell<T>(fault: Result<T, Missed>, outcome: &Outcome) -> T {
    fault.unwrap_or_else(|missed| {
        let Missed {
            looked,
            unseen,
            held,
            left,
        } = missed;
        panic!(
            "the run ended, {:?}, before the fault fell on an unfinished read once a commit of \
             rows the run read landed: of the aim's {looked} looks, {unseen} found no unfinished \
             read, {held} held one that no commit followed, and {left} one that had left its \
             `COPY` by the second look: {:?}",
            outcome.status(),
            outcome.error
        )
    })
}

/// Asserts that the table `landing` holds, appended, holds each row of `source`'s `shop.items`
/// once, as the table holds it: none twice, none missing, none other.
async fn every_row_once(source: &Database, landing: &Database) {
    every_row_once_in(source, landing, LANDED).await;
}

/// Asserts that `landed`, a table of `landing` appended to, holds each row of `source`'s
/// `shop.items` once, as [`every_row_once`] asserts of the table `shop.items` lands in.
async fn every_row_once_in(source: &Database, landing: &Database, landed: &str) {
    let read = |database: &Database, table: &str| {
        let sql = format!("SELECT id, md5(body) FROM {table} ORDER BY id, 2");
        let database = database.clone();
        async move {
            let rows = database.admin().await.query(&sql, &[]).await;
            let rows = rows.unwrap_or_else(|error| panic!("{sql}: {}", database.said(&error)));
            rows.iter()
                .map(|row| (row.get(0), row.get(1)))
                .collect::<Vec<(i64, String)>>()
        }
    };
    let held = read(landing, landed).await;
    let table = read(source, "shop.items").await;
    let twice: Vec<i64> = held
        .windows(2)
        .filter(|pair| pair[0].0 == pair[1].0)
        .map(|pair| pair[0].0)
        .take(5)
        .collect();
    assert_eq!(
        twice,
        [] as [i64; 0],
        "keys landed twice, the first of them"
    );
    assert_eq!(
        held.len(),
        table.len(),
        "the rows landed, against the table's"
    );
    let differing = held.iter().zip(&table).find(|(held, row)| held != row);
    assert_eq!(
        differing, None,
        "the first row landed that differs from the table"
    );
}

/// Ends, by `pg_terminate_backend`, the backend of a read of the source's held unfinished
/// through `proxy` once rows landed, then lets the proxy go on: whether it was told to end and
/// was gone within [`ENDED_WAIT`]; where the run ended first, what the aim saw.
///
/// It does not wait for the backend to be gone while the proxy holds: a backend not blocked
/// writing to its client as the signal comes, as one idle in its transaction or still filling the
/// sockets on the way, flushes its last message into them, and they may be full until the proxy
/// lets go.
async fn terminated_mid_read(
    proxy: &Proxy,
    watching: &Watching<'_>,
    ending: Ending,
) -> Result<bool, Missed> {
    let backend = held_mid_read(proxy, watching, &ending).await?;
    let told = watching
        .source_admin
        .query_one("SELECT pg_terminate_backend($1)", &[&backend])
        .await;
    proxy.stall(false);
    let told = told.unwrap_or_else(|error| panic!("ending the backend: {}", watching.said(&error)));
    let gone = watching.gone_within(backend, ENDED_WAIT).await;
    Ok(told.get::<_, bool>(0) && gone)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_ended_by_pg_terminate_backend_resumes_to_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, postgres.database().await);
    items(&database).await;
    let proxy = Proxy::before(&database).await;
    let watching = Watching::of(&database, &landing).await;
    let fault = |ending| terminated_mid_read(&proxy, &watching, ending);
    let read = appending(source(&proxy.database()), &landing);
    let injected = Box::pin(faulted(&host(), read, fault)).await;
    let ended = fell(injected.fault, &injected.outcome);
    assert!(ended, "the read's backend did not end");
    // The attempt the fault ended landed some rows, and a later one the rest.
    let first: u64 = committed_in(&injected.told, 1).iter().sum();
    assert!(
        0 < first && first < ROWS,
        "the first attempt landed {first} rows"
    );
    let outcome = succeeded(injected.outcome);
    assert_eq!(failures(&outcome), [lost(CONNECTION_LOST)]);
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    every_row_once(&database, &landing).await;
}

/// Kills the source the run's host spawned while a read of the source's is held unfinished
/// through `proxy` once rows landed, then lets the proxy go on once it is seen to end: how many
/// connectors it killed; where the run ended first, what the aim saw.
async fn killed_mid_read(
    proxy: &Proxy,
    watching: &Watching<'_>,
    (kills, spawned): (&Kills, &Spawned),
    ending: Ending,
) -> Result<usize, Missed> {
    held_mid_read(proxy, watching, &ending).await?;
    let killed = kill_every_spawned(kills, spawned).await;
    proxy.stall(false);
    Ok(killed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_spawned_source_killed_mid_read_resumes_to_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, postgres.database().await);
    items(&database).await;
    let proxy = Proxy::before(&database).await;
    let found = found();
    let (kills, spawned) = (Kills::new(), Spawned::default());
    let in_process = Host::new().destination::<PostgresDestination>();
    let spawned_source = source(&proxy.database());
    let (killing, side) = spawning(in_process, spawned_source, (found.path(), &kills, &spawned));
    // One attempt: the kill ends the run, and the next run is the next attempt.
    let once = appending(side, &landing).retry(Retry::new().max_attempts(1));
    let watching = Watching::of(&database, &landing).await;
    let fault = |ending| killed_mid_read(&proxy, &watching, (&kills, &spawned), ending);
    let killed = Box::pin(faulted(&killing, once, fault)).await;
    // A single connector spawned, the source, killed; and the run failed as a lost connector fails
    // it, by the code of whichever end noticed first.
    let count = fell(killed.fault, &killed.outcome);
    assert_eq!(count, 1, "the connectors spawned and killed");
    assert!(
        kills.landed() >= 1,
        "the host saw no connection the kill was to end"
    );
    let outcome = killed.outcome;
    assert_eq!(outcome.status(), RunStatus::Failed, "{:?}", outcome.error);
    let failed = failures(&outcome);
    let expected = [[lost(TRANSPORT)], [lost(CONNECTOR_LOST)]];
    assert!(
        expected.iter().any(|lost| failed == *lost),
        "{failed:?}, not one of {expected:?}"
    );
    let landed = outcome.report.rows;
    assert!(landed > 0, "no commit landed before the kill");
    let next = succeeded(run(&host(), appending(source(&proxy.database()), &landing)).await);
    assert_eq!(landed + next.report.rows, ROWS, "each row is counted once");
    every_row_once(&database, &landing).await;
}

/// Restarts `postgres`, the source's server, while a read of the source's is held unfinished
/// through `proxy` once rows landed, and lets the proxy go on once the server has told its
/// backends to end, as the aim's own client of it, ended with them, shows, or once the server is
/// back; where the run ended first, what the aim saw.
///
/// The proxy does not hold until the server is back: a backend told to end while its client is
/// held flushes its last message into the sockets on the way, which may be full while the proxy
/// holds, and would keep the server from stopping until its runtime kills it. Let go once every
/// backend was told, the held read cannot end: its backend ends before it reads a command again.
async fn restarted_mid_read(
    postgres: &Postgres,
    proxy: &Proxy,
    watching: &Watching<'_>,
    ending: Ending,
) -> Result<(), Missed> {
    held_mid_read(proxy, watching, &ending).await?;
    let mut restart = Box::pin(postgres.restart());
    tokio::select! {
        biased;
        () = &mut restart => {}
        () = watching.source_ended() => {
            proxy.stall(false);
            restart.await;
        }
    }
    proxy.stall(false);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_restarted_mid_read_resumes() {
    let Some(shared) = Postgres::shared().await else {
        return;
    };
    let Some(postgres) = Postgres::dedicated().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, shared.database().await);
    items(&database).await;
    let proxy = Proxy::before(&database).await;
    let host = host();
    // One attempt a run: the restart ends the run whatever the engine's backoff would draw
    // against how long the server takes to come back, and the next run is the next attempt.
    let once =
        || appending(source(&proxy.database()), &landing).retry(Retry::new().max_attempts(1));
    let watching = Watching::of(&database, &landing).await;
    let fault = |ending| restarted_mid_read(&postgres, &proxy, &watching, ending);
    let restarted = Box::pin(faulted(&host, once(), fault)).await;
    fell(restarted.fault, &restarted.outcome);
    let cut_short = restarted.outcome;
    assert_eq!(
        cut_short.status(),
        RunStatus::Failed,
        "{:?}",
        cut_short.error
    );
    assert_eq!(failures(&cut_short), [lost(CONNECTION_LOST)]);
    let landed = cut_short.report.rows;
    assert!(landed > 0, "no commit landed before the restart");
    let next = succeeded(run(&host, once()).await);
    assert_eq!(landed + next.report.rows, ROWS, "each row is counted once");
    every_row_once(&database, &landing).await;
    postgres.remove().await;
}
