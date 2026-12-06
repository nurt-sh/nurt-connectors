//! A load into tables on a small tmpfs, which it fills: the run fails as a full disk fails it,
//! with only whole commits published, and a run with room converges.

use connectors_testkit::Postgres;
use nurt::{Retry, RunStatus};

use super::{
    Ending, ROWS, SEED, TABLE, committed_in, converged, failures, faulted, merging, transient,
};
use crate::loads::{destination, generated, generated_rows, host, run, succeeded};

/// The code of an error of a server whose disk is full.
const DISK_FULL: &str = "disk_full";

/// Bytes: the tmpfs the tables sit on, 40 MiB.
///
/// A load of every row takes 57 MiB: about 165 bytes a row staged and 135 published, keys
/// included, as the staging table keeps the space of the rows it deleted on a server whose
/// autovacuum is off. No load fits, however its rows fall into commits; a first commit of up to
/// about 140 thousand rows does, and lands whole before the disk fills.
const TMPFS: u64 = 40 << 20;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_disk_fills() {
    let Some(postgres) = Postgres::on_tmpfs(TMPFS).await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    // One attempt a run: a full disk fails each attempt alike, and the next run, given room, is
    // the next attempt.
    let once = || merging(destination(&database)).retry(Retry::new().max_attempts(1));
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
    let model = generated(SEED, 0..ROWS);
    let unlike = published.iter().find(|row| {
        let id = usize::try_from(row.0).expect("a generated id is not negative");
        model.get(id) != Some(*row)
    });
    assert_eq!(unlike, None, "a published row the model does not hold");
    let twice = published.windows(2).find(|pair| pair[0].0 == pair[1].0);
    assert_eq!(twice, None, "a key published twice");
    succeeded(run(&host, once()).await);
    converged(&database).await;
    postgres.remove().await;
}
