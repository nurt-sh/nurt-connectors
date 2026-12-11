//! A continuous run of the source: it follows `ticks` past the engine's next plan of its streams,
//! which a following run makes every 60 s, and reads the rows added while it runs, in a commit
//! that lands after that plan.
//!
//! The facade cannot set the interval of the engine's plans, so the run takes 90 s, which the
//! `mutants` profile of `.config/nextest.toml` spares each mutant, as it spares the faults: what
//! it reads again, from the checkpoint its first read ended at, the incremental loads beside it
//! read in runs of their own.

use std::time::{Duration, Instant, SystemTime};

use connectors_testkit::{Database, Postgres};
use nurt::{Commit, Event, EventKind, Events, ReadMode, RunStatus, Until};
use tokio::sync::oneshot;

use super::{
    ADDED, Keyed, Landing, Mode, TICKS, host, keyed, last_change, pipeline, row_count, same, shop,
    shown,
};
use crate::loads::within;

/// How long the continuous run reads: past the engine's first plan again, [`REPLAN`] after the
/// run starts, by half a minute.
const FOLLOWED_FOR: Duration = Duration::from_secs(90);

/// How often the engine plans a following run's streams again, as `EngineConfig::replan` has it
/// unless set, which the facade does not set.
const REPLAN: Duration = Duration::from_secs(60);

/// The latest the rows the continuous run reads again are added, after it starts: well before
/// the engine plans its streams again, so the plan finds them.
const ADDED_BY: Duration = Duration::from_secs(45);

/// Each commit of a run that landed rows: how long after the run was started it landed, by the
/// engine's clock, and how many rows it landed.
type Landed = Vec<(Duration, u64)>;

/// Each commit that landed rows that `events`, those of a run started at `started`, tell until
/// the run ends; `first` is told once the first lands.
async fn landed(mut events: Events, started: SystemTime, first: oneshot::Sender<()>) -> Landed {
    let mut first = Some(first);
    let mut landed = Vec::new();
    while let Some(event) = events.next().await {
        if let Ok(Event {
            at,
            kind: EventKind::Committed { rows, .. },
            ..
        }) = event
            && rows > 0
        {
            landed.push((at.duration_since(started).unwrap_or_default(), rows));
            if let Some(first) = first.take() {
                first.send(()).ok();
            }
        }
    }
    landed
}

/// Adds [`ADDED`] to `ticks` once each run has landed its first read, as `firsts` tell, which it
/// asserts each did by [`ADDED_BY`] after `started`; the rows past the cursor value `past`, the
/// last the first reads read, which are those added. None where a run ended before it landed
/// its first read, as its outcome says.
async fn added_once_landed(
    database: &Database,
    firsts: [oneshot::Receiver<()>; 2],
    (started, past): (Instant, i64),
) -> Option<Keyed> {
    let [into_postgres, into_sqlite] = firsts;
    let (into_postgres, into_sqlite) = tokio::join!(into_postgres, into_sqlite);
    if into_postgres.is_err() || into_sqlite.is_err() {
        return None;
    }
    let since = started.elapsed();
    assert!(
        since < ADDED_BY,
        "the first reads landed {since:?} after the runs started"
    );
    database.execute(ADDED).await;
    Some(keyed(database, TICKS, Some(past)).await)
}

/// Asserts that `landed`, a run's commits that landed rows, landed the `first` rows of its first
/// read, and then the `added` rows added while it ran, each in a commit that landed [`REPLAN`] or
/// more after the run was started: the rows the engine's plan again read.
fn landed_after_the_plan(landed: &Landed, (first, added): (u64, u64), named: &str) {
    // The commits from the one the first read's rows end before on, and the rows before them.
    let (mut before, mut again) = (0, Vec::new());
    for (at, rows) in landed {
        if before >= first {
            again.push((*at, *rows));
        } else {
            before += rows;
        }
    }
    assert_eq!(
        before, first,
        "{named}: the first read's commits, of {landed:?}"
    );
    let read_again: u64 = again.iter().map(|(_, rows)| rows).sum();
    assert_eq!(
        read_again, added,
        "{named}: the rows read again, of {landed:?}"
    );
    let early = again.iter().any(|(at, _)| *at < REPLAN);
    assert!(
        !early,
        "{named}: rows added landed before the plan again: {landed:?}"
    );
}

/// A run that follows `ticks` for [`FOLLOWED_FOR`] reads the rows added while it runs: the
/// engine plans a following run's streams again every [`REPLAN`], and the partition of `ticks`,
/// which its first read ended at a checkpoint, is read again from there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_continuous_run_reads_rows_inserted_while_it_runs() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    shop(&database).await;
    let files = tempfile::tempdir().expect("a temporary directory");
    let host = host();
    let landings = Landing::both(&database, Mode::Append.word(), files.path()).await;
    let followed = |landing| {
        let read = (ReadMode::Incremental, Mode::Append);
        pipeline("followed", (&database, landing), &[TICKS], read)
            .commit(Commit::new().every(Duration::from_secs(1)))
            .until(Until::For(FOLLOWED_FOR))
    };
    let built = async {
        let into_postgres = followed(&landings[0]).build(&host).await;
        (into_postgres, followed(&landings[1]).build(&host).await)
    };
    let (into_postgres, into_sqlite) = within(built).await;
    let first = keyed(&database, TICKS, None).await;
    let (started, wall) = (Instant::now(), SystemTime::now());
    let at = (started, last_change(&database).await);
    let into_postgres = into_postgres.expect("the pipeline builds").start();
    let into_sqlite = into_sqlite.expect("the pipeline builds").start();
    let (postgres_first, postgres_landed) = oneshot::channel();
    let (sqlite_first, sqlite_landed) = oneshot::channel();
    let events = (into_postgres.events(), into_sqlite.events());
    let telling = async {
        tokio::join!(
            landed(events.0, wall, postgres_first),
            landed(events.1, wall, sqlite_first),
        )
    };
    let adding = added_once_landed(&database, [postgres_landed, sqlite_landed], at);
    let running = async { tokio::join!(into_postgres, into_sqlite) };
    let bounded = FOLLOWED_FOR + Duration::from_secs(60);
    let ((into_postgres, into_sqlite), told, added) =
        tokio::time::timeout(bounded, async { tokio::join!(running, telling, adding) })
            .await
            .expect("the runs end within a minute of their end");
    let outcomes = [(into_postgres, &landings[0]), (into_sqlite, &landings[1])];
    for (outcome, landing) in &outcomes {
        let named = landing.named();
        let status = outcome.status();
        assert_eq!(status, RunStatus::Succeeded, "{named}: {:?}", outcome.error);
    }
    let added = added.expect("each run landed its first read, so the rows were added");
    assert_eq!(row_count(&added), 200, "the rows added");
    let expected = shown(&[&first, &added]);
    let rows = (row_count(&first), row_count(&added));
    for ((outcome, landing), landed) in outcomes.iter().zip([&told.0, &told.1]) {
        let named = landing.named();
        assert_eq!(outcome.report.rows, rows.0 + rows.1, "{named}");
        landed_after_the_plan(landed, rows, &named);
        let what = format!("ticks followed into {named}");
        same(&landing.rows(TICKS, false).await, &expected, &what);
    }
}
