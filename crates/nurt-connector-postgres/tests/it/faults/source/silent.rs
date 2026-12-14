//! A read whose network goes silent mid-`COPY`: neither end hears a word of the other's, nor that
//! the other is gone, and each notices by its own probes and timeouts alone.
//!
//! The source dials its server at the address the server has on a network of its own, and reads
//! the view `shop.held`, whose query waits, at one row of `shop.items`, for an advisory lock the
//! test holds, as the server's cancel's fault reads it (`cancelled`): so the read waits inside
//! its `COPY`, after the rows before that one. The test cuts the server from its network there.
//! In one test it then lets the lock go, and the backend sends the rest of its rows into the
//! silence; in the other it keeps the lock, and the backend waits on, its snapshot and its lock
//! on `shop.items` held. Either way the run fails as a lost connection within the connector's
//! bound of a silent network, `timeouts.silence`, ten seconds here, and the backend is gone within
//! it and the client check's interval, its snapshot and its lock with it; then the server joins
//! its network again, and the next run lands every row once.
//!
//! The read's `timeouts.lock` is ten minutes, so that no lock's timeout ends the wait before the
//! silence does.

use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres};
use nurt::{Connector, Retry, RunStatus, Side};
use nurt_connector::codes::CONNECTION_LOST;
use serde_json::json;
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;

use super::cancelled::{LANDED, LOCK, ROWS, held, waiting_in_its_copy};
use super::{Watching, appending_of, every_row_once_in, host, lost, shop_read};
use crate::faults::{AIM_WITHIN, Ending, GONE_WITHIN, NOTICED_WITHIN, SILENCE, failures, faulted};
use crate::{ID, plain, run, succeeded};

/// What the test does with the lock the read waits for once the network is silent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Lock {
    /// Lets it go: the backend sends the rest of its rows into the silence.
    LetGo,
    /// Keeps it until the backend is gone: the backend waits on, its snapshot held.
    Kept,
}

/// What the fault saw: how long after the silence the run ended, and the backend was gone.
#[derive(Debug)]
struct Noticed {
    run: Duration,
    backend: Duration,
}

/// The source reading `database`, at the address its server has on its network of its own, as
/// the faults of the source read it, waiting up to ten minutes for a lock, and bearing a silent
/// network for [`SILENCE`].
fn silenced_source(database: &Database) -> Side {
    let mut config = shop_read(plain(database));
    config["timeouts"] = json!({ "lock": "10m", "silence": SILENCE });
    Side::new(Connector::new(ID)).config(config)
}

/// Whether `shop.items` takes a lock no reader may hold beside it at once, as `admin`'s: whether
/// no read holds its lock on the table.
async fn unread(admin: &Client, database: &Database) -> bool {
    let taken = admin
        .batch_execute("BEGIN; LOCK TABLE shop.items IN ACCESS EXCLUSIVE MODE NOWAIT; ROLLBACK")
        .await;
    match taken {
        Ok(()) => true,
        Err(error) if error.code() == Some(&SqlState::LOCK_NOT_AVAILABLE) => {
            admin.batch_execute("ROLLBACK").await.ok();
            false
        }
        Err(error) => panic!("locking the table: {}", database.said(&error)),
    }
}

/// Waits for the read to wait inside its `COPY` for the lock `holder` holds, silences `postgres`,
/// does with the lock as `lock` says, and waits for the run to end and the read's backend to go,
/// its lock on the table with it; then lets the lock go and has the server speak again.
async fn silenced_mid_copy(
    postgres: &Postgres,
    (holder, lock): (&Client, Lock),
    watching: &Watching<'_>,
    ending: Ending,
) -> Noticed {
    let aimed = Instant::now() + AIM_WITHIN;
    let backend = loop {
        ending.before("the read waited inside its COPY");
        assert!(Instant::now() < aimed, "no read waited in {AIM_WITHIN:?}");
        if let Some(backend) = waiting_in_its_copy(watching).await {
            break backend;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    postgres.silence().await;
    let silenced = Instant::now();
    let unlock = async || {
        let unlocking = format!("SELECT pg_advisory_unlock({LOCK})");
        holder
            .batch_execute(&unlocking)
            .await
            .unwrap_or_else(|error| panic!("letting go of the lock: {}", watching.said(&error)));
    };
    if lock == Lock::LetGo {
        unlock().await;
    }
    ending.end().await;
    let run = silenced.elapsed();
    let gone = watching
        .gone_within(backend, GONE_WITHIN.saturating_sub(run))
        .await;
    let outlived = silenced.elapsed();
    assert!(
        gone,
        "the read's backend {backend} still there {outlived:?} after the silence"
    );
    assert!(
        unread(&watching.source_admin, watching.source).await,
        "the read's lock on the table outlived its backend"
    );
    if lock == Lock::Kept {
        unlock().await;
    }
    postgres.speak().await;
    Noticed {
        run,
        backend: outlived,
    }
}

/// Reads `shop.held` of a server cut from its network mid-`COPY`, doing with the lock the read
/// waits for as `lock` says, and holds the run to failing within the bound, the backend to going
/// within its own, and the next run to landing every row once.
async fn a_silenced_read(lock: Lock) {
    let Some(shared) = Postgres::shared().await else {
        return;
    };
    let Some(postgres) = Postgres::silenceable().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, shared.database().await);
    held(&database).await;
    let holder = database.admin().await;
    holder
        .batch_execute(&format!("SELECT pg_advisory_lock({LOCK})"))
        .await
        .expect("the lock is taken");
    let watching = Watching::of(&database, &landing).await;
    // One attempt a run: the silence ends the run, and the next run, at the server's address once
    // it speaks again, is the next attempt.
    let reached = postgres.on_its_network(&database).await;
    let once = appending_of(silenced_source(&reached), &landing, "shop.held")
        .retry(Retry::new().max_attempts(1));
    let fault = |ending| silenced_mid_copy(&postgres, (&holder, lock), &watching, ending);
    let injected = Box::pin(faulted(&host(), once, fault)).await;
    let (cut_short, noticed) = (injected.outcome, injected.fault);
    assert_eq!(
        cut_short.status(),
        RunStatus::Failed,
        "{:?}",
        cut_short.error
    );
    assert_eq!(failures(&cut_short), [lost(CONNECTION_LOST)]);
    assert!(
        noticed.run <= NOTICED_WITHIN,
        "{lock:?}: the run noticed the silence after {:?}",
        noticed.run
    );
    assert!(
        noticed.backend <= GONE_WITHIN,
        "{lock:?}: the backend outlived the silence by {:?}",
        noticed.backend
    );
    let reached = postgres.on_its_network(&database).await;
    let again = appending_of(silenced_source(&reached), &landing, "shop.held")
        .retry(Retry::new().max_attempts(1));
    let next = succeeded(run(&host(), again).await);
    assert_eq!(
        cut_short.report.rows + next.report.rows,
        ROWS,
        "each row is counted once"
    );
    every_row_once_in(&database, &landing, LANDED).await;
    postgres.remove().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_silenced_mid_copy_is_lost_within_its_bound_and_lands_every_row_once() {
    a_silenced_read(Lock::LetGo).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_silenced_while_it_waits_on_a_lock_leaves_its_snapshot_and_lock_within_its_bound() {
    a_silenced_read(Lock::Kept).await;
}
