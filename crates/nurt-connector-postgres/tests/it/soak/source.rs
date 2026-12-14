//! The source's soak: a table followed as a writer grows it, read incrementally by its cursor
//! column, a key that only grows, into an append table.
//!
//! Throughout, the source holds no more connections than its readers. Its end is a condition, not
//! the moment it stops: once the soak's time is up the writer stops, and the run goes on until the
//! table it lands holds the writer's last key, within [`CATCH_UP`]; then it stops after a commit,
//! and the table holds every key from the first to the writer's last once, each with its body, and
//! nothing else.

use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres};
use nurt::{
    Commit, Connector, Host, Pipeline, PipelineBuilder, ReadMode, RunStatus, Side, Stream, Until,
    WriteMode,
};
use nurt_connector_postgres::{PostgresDestination, PostgresSource};
use serde_json::json;
use tokio::sync::{oneshot, watch};

use super::{COMMITTED_EVERY, Counted, READ_BACK, Soaked, soaked, soaking};
use crate::destination::loads::destination;
use crate::{ID, config};

/// The connections the source reads with: its pool holds at most this many.
const READERS: i64 = 2;

/// The name the server shows for the source's connections.
const APPLICATION: &str = "nurt-postgres-source";

/// The rows the table the source follows holds as its soak begins.
const INITIAL: i64 = 10_000;

/// How many rows the writer adds to the table at a time.
const GROWN_EACH: i64 = 25;

/// How often the writer adds them: 250 rows a second, some 900,000 an hour.
const GROWN_EVERY: Duration = Duration::from_millis(100);

/// How long the run has, once the writer stopped, to land the writer's last key: four minutes.
///
/// A following run reads a table by its cursor column again only as the engine plans its streams
/// again, every 60 s, an interval the facade does not let a test set: so the writer's last rows
/// land with the first plan after they commit, at most a minute on, read in under a second and
/// committed within the half second after. Four minutes leave three plans more beside that
/// first one, for a runner the other soak and its server load.
const CATCH_UP: Duration = Duration::from_mins(4);

/// How often the table the source lands is looked at for the writer's last key.
const LOOKED_EVERY: Duration = Duration::from_secs(1);

/// The pipeline: `shop.growing` of `source`, read by its cursor column `id` with [`READERS`]
/// connections and followed until it is stopped, appended to `landing`.
fn following(source: &Database, landing: &Database) -> PipelineBuilder {
    let mut config = config(source);
    config["schemas"] = json!(["shop"]);
    config["tables"] = json!({ "shop": { "growing": { "cursor": "id" } } });
    config["readers"] = json!(READERS);
    config["batch_rows"] = json!(1000);
    let read = Side::new(Connector::new(ID)).config(config);
    Pipeline::builder("soak-source", read, destination(landing))
        .stream(
            Stream::new("shop.growing")
                .read(ReadMode::Incremental)
                .write(WriteMode::Append),
        )
        .commit(Commit::new().every(COMMITTED_EVERY))
        .until(Until::Forever)
}

/// Makes `shop.growing` in `database`, the role's, keyed and read by `id`, of [`INITIAL`] rows,
/// each with its body, its key's `md5`.
async fn growable(database: &Database) {
    database.schema("shop").await;
    database
        .execute(&format!(
            "CREATE TABLE shop.growing (id bigint PRIMARY KEY, body text NOT NULL); \
             INSERT INTO shop.growing SELECT i, md5(i::text) \
                 FROM generate_series(1, {INITIAL}) AS i; \
             ALTER TABLE shop.growing OWNER TO \"{}\"",
            database.user
        ))
        .await;
}

/// Adds [`GROWN_EACH`] rows to `shop.growing` of `database` every [`GROWN_EVERY`] until `stopping`
/// says the soak's time is up: the table's last key then, which is how many rows it holds.
///
/// One session commits each insert as one transaction, so the keys only grow as they commit, as a
/// cursor column's values must.
async fn growing(database: &Database, mut stopping: watch::Receiver<bool>) -> i64 {
    let admin = database.admin().await;
    let mut held = INITIAL;
    let mut every = tokio::time::interval(GROWN_EVERY);
    loop {
        tokio::select! {
            biased;
            _ = stopping.wait_for(|stopping| *stopping) => return held,
            _ = every.tick() => {}
        }
        let next = held + GROWN_EACH;
        admin
            .execute(
                "INSERT INTO shop.growing SELECT i, md5(i::text) \
                 FROM generate_series($1::bigint, $2::bigint) AS i",
                &[&(held + 1), &next],
            )
            .await
            .expect("the table grows");
        held = next;
    }
}

/// How many rows `public.shop__growing` of `landing` holds, read back [`READ_BACK`] rows at a time
/// and held to the source's: the keys from 1 up, each once, each with its body, and nothing else.
async fn landed_rows(landing: &Database) -> i64 {
    let mut admin = landing.admin().await;
    let reading = admin.transaction().await.expect("a transaction begins");
    let sql = "SELECT id, body = md5(id::text) FROM public.shop__growing ORDER BY id";
    let statement = reading.prepare(sql).await.expect("the read prepares");
    let portal = reading.bind(&statement, &[]).await.expect("the read binds");
    let mut next = 1;
    loop {
        let rows = reading
            .query_portal(&portal, READ_BACK)
            .await
            .expect("the table reads");
        if rows.is_empty() {
            return next - 1;
        }
        for row in rows {
            let (id, same): (i64, bool) = (row.get(0), row.get(1));
            assert_eq!(id, next, "the keys landed run from 1 up, each once");
            assert!(same, "the row {id} landed with another body");
            next += 1;
        }
    }
}

/// Waits until `public.shop__growing` of `landing` holds the key `last`, the writer's last, looked
/// for every [`LOOKED_EVERY`]: how long it took; a panic, saying the last key it holds, where it
/// does not within [`CATCH_UP`].
async fn caught_up(landing: &Database, last: i64) -> Duration {
    let admin = landing.admin().await;
    let began = Instant::now();
    loop {
        let row = admin
            .query_one("SELECT max(id) FROM public.shop__growing", &[])
            .await
            .expect("the table landed reads");
        let held: Option<i64> = row.get(0);
        if held.is_some_and(|held| held >= last) {
            return began.elapsed();
        }
        assert!(
            began.elapsed() < CATCH_UP,
            "the table landed holds keys up to {held:?} of the writer's last, {last}, {CATCH_UP:?} \
             after the writer stopped"
        );
        tokio::time::sleep(LOOKED_EVERY).await;
    }
}

// The real clock: the writer grows the table as time passes, the engine plans the run's streams
// again on it, and commits fall due on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "loads for as long as NURT_SOAK_SECONDS says; run it with `just soak`"]
async fn a_followed_table_lands_every_row_once_on_its_readers() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, postgres.database().await);
    growable(&database).await;
    let soaking = soaking();
    let host = Host::new()
        .source::<PostgresSource>()
        .destination::<PostgresDestination>();
    let watched = (&database, Counted::Application(APPLICATION));
    let (stopping, stopped) = watch::channel(false);
    let (told, last) = oneshot::channel();
    // The run stops once the soak's time is up, the writer has stopped, and the table landed holds
    // the writer's last key.
    let stop = async {
        tokio::time::sleep(soaking).await;
        stopping.send_replace(true);
        let last = last.await.expect("the writer tells its last key");
        (last, caught_up(&landing, last).await)
    };
    let writing = async {
        let last = growing(&database, stopped).await;
        told.send(last)
            .expect("the run waits for the writer's last key");
    };
    let soak = (&host, following(&database, &landing));
    let (soaked, ()) = tokio::join!(soaked(soak, watched, stop), writing);
    let Soaked {
        outcome,
        sampled,
        commits,
        missed,
        stopped_on: (written, catching_up),
    } = soaked;
    assert_eq!(outcome.status(), RunStatus::Stopped, "{:?}", outcome.error);
    let landed = landed_rows(&landing).await;
    eprintln!(
        "soak of the source: {soaking:?}, {} commits ({commits} told, {missed} events missed), \
         {landed} rows landed of {written} written, the writer's last landed {catching_up:?} \
         after it stopped; at most {} connections of {READERS}, {:?} after the first commit, in \
         {} samples",
        outcome.report.commits, sampled.most, sampled.at, sampled.samples,
    );
    assert!(
        sampled.most <= READERS,
        "the source held {} connections {:?} after the first commit, more than its {READERS} \
         readers",
        sampled.most,
        sampled.at
    );
    // Not passed for want of looking: the connections were counted, and found.
    assert!(
        sampled.samples > 0 && sampled.most > 0,
        "the sampling saw {sampled:?}"
    );
    // Every key from the first to the writer's last, each once, as `landed_rows` holds them.
    assert_eq!(landed, written, "the rows landed, of the rows written");
    assert_eq!(
        outcome.report.rows,
        u64::try_from(landed).expect("a count"),
        "each row committed is counted once"
    );
}
