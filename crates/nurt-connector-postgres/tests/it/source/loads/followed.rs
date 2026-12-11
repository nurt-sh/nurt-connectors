//! A continuous run of the source: it follows `ticks` past the engine's next plan of its streams,
//! which a following run makes every 60 s, and reads the rows added while it runs.
//!
//! The facade sets no other interval of the engine's plans, so the run takes 90 s, which the
//! `mutants` profile of `.config/nextest.toml` spares each mutant, as it spares the faults: what
//! it reads again, from the checkpoint its first read ended at, the incremental loads beside it
//! read in runs of their own.

use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres};
use nurt::{Commit, Event, EventKind, Events, ReadMode, RunStatus, Until};

use super::{
    ADDED, Keyed, Landing, Mode, TICKS, host, keyed, last_change, pipeline, row_count, same, shop,
    shown,
};
use crate::loads::within;

/// How long the continuous run reads: past the engine's first plan again, 60 s after the run
/// starts, by half a minute.
const FOLLOWED_FOR: Duration = Duration::from_secs(90);

/// The latest the rows the continuous run reads again are added, after it starts: well before
/// the engine plans its streams again, so the plan finds them.
const ADDED_BY: Duration = Duration::from_secs(45);

/// Waits for a commit of `events`, a run's, that lands rows: whether one came before the run
/// ended.
async fn landed_rows(mut events: Events) -> bool {
    while let Some(event) = events.next().await {
        if let Ok(Event {
            kind: EventKind::Committed { rows, .. },
            ..
        }) = event
            && rows > 0
        {
            return true;
        }
    }
    false
}

/// Adds [`ADDED`] to `ticks` once each run of `watched`, started at `started`, has landed its
/// first read, which it asserts each did by [`ADDED_BY`]; the rows past the cursor value `past`,
/// the last the first reads read, which are those added.
async fn added_once_landed(
    database: &Database,
    watched: [Events; 2],
    (started, past): (Instant, i64),
) -> Keyed {
    let [first, second] = watched;
    let landed = tokio::join!(landed_rows(first), landed_rows(second));
    assert_eq!(landed, (true, true), "each run lands its first read");
    let since = started.elapsed();
    assert!(
        since < ADDED_BY,
        "the first reads landed {since:?} after the runs started"
    );
    database.execute(ADDED).await;
    keyed(database, TICKS, Some(past)).await
}

/// A run that follows `ticks` for [`FOLLOWED_FOR`] reads the rows added while it runs: the
/// engine plans a following run's streams again every 60 s, and the partition of `ticks`, which
/// its first read ended at a checkpoint, is read again from there.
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
    let at = (Instant::now(), last_change(&database).await);
    let into_postgres = into_postgres.expect("the pipeline builds").start();
    let into_sqlite = into_sqlite.expect("the pipeline builds").start();
    let watched = [into_postgres.events(), into_sqlite.events()];
    let adding = added_once_landed(&database, watched, at);
    let running = async { tokio::join!(into_postgres, into_sqlite) };
    let bounded = FOLLOWED_FOR + Duration::from_secs(60);
    let ((into_postgres, into_sqlite), added) =
        tokio::time::timeout(bounded, async { tokio::join!(running, adding) })
            .await
            .expect("the runs end within a minute of their end");
    assert_eq!(row_count(&added), 200, "the rows added");
    let expected = shown(&[&first, &added]);
    for (outcome, landing) in [(into_postgres, &landings[0]), (into_sqlite, &landings[1])] {
        let named = landing.named();
        let status = outcome.status();
        assert_eq!(status, RunStatus::Succeeded, "{named}: {:?}", outcome.error);
        let rows = row_count(&first) + row_count(&added);
        assert_eq!(outcome.report.rows, rows, "{named}");
        let what = format!("ticks followed into {named}");
        same(&landing.rows(TICKS, false).await, &expected, &what);
    }
}
