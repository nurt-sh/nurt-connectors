//! A load into tables on a small tmpfs, which it fills: the run fails as a full disk fails it,
//! with only whole commits published, and a run with room converges.

use connectors_testkit::Postgres;
use nurt::{Retry, RunStatus};

use super::{SEED, TABLE, converged, merging, transient};
use crate::destination::loads::{destination, generated, generated_rows, host};
use crate::faults::{Ending, committed_in, failures, faulted};
use crate::{run, succeeded};

/// The code of an error of a server whose disk is full.
const DISK_FULL: &str = "disk_full";

/// Bytes: the tmpfs the tables sit on, 40 MiB, where a first commit of up to about 140,000 rows
/// lands whole before the disk fills.
const TMPFS: u64 = 40 << 20;

/// Bytes: what a published row's tuple takes, as `pg_column_size` measures it, on average,
/// rounded down.
///
/// A generated row's tuple takes 89 bytes on average, and the row on disk takes more: 101 of
/// heap, with its line pointer and its share of the page, and 24 of its key's index.
const ROW_BYTES: u64 = 88;

/// How many rows the load merges: so many that their published tuples alone take one and a half
/// times the tmpfs.
///
/// A commit empties a staging that holds only its rows, which gives the staging's space back,
/// and deletes from one that holds more, which keeps it; which it does follows the pace of the
/// generator against the server's. The load is sized by what no commit gives back, so no load of
/// these rows fits the tmpfs, however its commits clear their staging.
const FILLING: u64 = TMPFS * 3 / 2 / ROW_BYTES;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_disk_fills() {
    let Some(postgres) = Postgres::on_tmpfs(TMPFS).await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    // One attempt a run: a full disk fails each attempt alike, and the next run, given room, is
    // the next attempt.
    let once = || merging(destination(&database), FILLING).retry(Retry::new().max_attempts(1));
    // Nothing is injected: the load fills the disk by itself.
    let filling = |_: Ending| async {};
    let filled = Box::pin(faulted(&host, once(), filling)).await;
    let outcome = filled.outcome;
    assert_eq!(outcome.status(), RunStatus::Failed, "{:?}", outcome.error);
    assert_eq!(failures(&outcome), [transient(DISK_FULL)]);
    let landed = committed_in(&filled.told, 1);
    let rows: u64 = landed.iter().sum();
    assert_eq!(outcome.report.rows, rows, "{landed:?}");
    // Read once the tables are off the tmpfs: on a full disk even a read can fail, where it prunes
    // a page and the server extends the table's visibility map to mark it.
    postgres.off_tmpfs(&database).await;
    // Each commit that landed is published whole, and nothing of a commit the disk failed.
    let published = generated_rows(&database, TABLE).await;
    let held = u64::try_from(published.len()).expect("a count of rows fits 64 bits");
    assert_eq!(
        held, rows,
        "the rows of the commits that landed, {landed:?}"
    );
    let model = generated(SEED, 0..FILLING);
    let unlike = published.iter().find(|row| {
        let id = usize::try_from(row.0).expect("a generated id is not negative");
        model.get(id) != Some(*row)
    });
    assert_eq!(unlike, None, "a published row the model does not hold");
    let twice = published.windows(2).find(|pair| pair[0].0 == pair[1].0);
    assert_eq!(twice, None, "a key published twice");
    succeeded(run(&host, once()).await);
    converged(&database, FILLING).await;
    // The load's premise, held to the rows it published: their tuples alone take one and a half
    // times the tmpfs. Were they narrower, a load of them could fit it, and the run fill it or not
    // as its commits fell.
    let admin = database.admin().await;
    let sizes = format!("SELECT sum(pg_column_size(t.*))::bigint FROM \"{TABLE}\" t");
    let tuples: i64 = admin
        .query_one(&sizes, &[])
        .await
        .unwrap_or_else(|error| panic!("reading the size of the published tuples failed: {error}"))
        .get(0);
    let tuples = u64::try_from(tuples).expect("a sum of sizes is not negative");
    assert!(
        tuples * 2 >= TMPFS * 3,
        "{FILLING} published rows take {tuples} bytes of tuples, under one and a half times the \
         tmpfs of {TMPFS} bytes: a load of them may fit it"
    );
    postgres.remove().await;
}
