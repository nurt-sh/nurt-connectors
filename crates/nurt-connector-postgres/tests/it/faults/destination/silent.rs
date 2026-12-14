//! A load whose network goes silent while it stages: neither end hears a word of the other's,
//! nor that the other is gone, and each notices by its own probes and timeouts alone.
//!
//! The destination dials its server at the address the server has on a network of its own, which
//! the test cuts the server from once a statement of the load's waits, inside its transaction,
//! for the staging table's lock the test holds, as a flush's does before its `COPY`: its client
//! waits for the server's answer, and its backend for the lock. The run fails as a lost
//! connection within the connector's bound of a silent network, `timeouts.silence`, ten seconds
//! here, and the backend is gone within it and the client check's interval, its transaction and
//! its locks with it; then the server joins its network again, the lock is let go, and the next
//! run lands every row once, its staging empty.
//!
//! A proxy cannot be the silent network: its system answers for it, and only a client that writes
//! into a window the proxy stopped reading would notice. Nor can a proxy aim here: the
//! destination reaches the server directly, so the aim is a lock the server holds it at.

use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres};
use nurt::{Connector, Retry, RunStatus, Side};
use nurt_connector::codes::CONNECTION_LOST;
use serde_json::json;
use tokio_postgres::Client;

use super::{ROWS, STAGING, converged, merging, transient};
use crate::destination::loads::host;
use crate::faults::{AIM_WITHIN, Ending, GONE_WITHIN, NOTICED_WITHIN, SILENCE, failures, faulted};
use crate::{ID, plain, run, succeeded};

/// The destination, reaching `database` in the clear at the address its server has on its
/// network of its own, bearing a silent network for [`SILENCE`].
fn reached(database: &Database) -> Side {
    let mut config = plain(database);
    config["timeouts"] = json!({ "silence": SILENCE });
    Side::new(Connector::new(ID)).config(config)
}

/// What the fault saw: how long after the silence the run ended, and the backend was gone.
#[derive(Debug)]
struct Noticed {
    run: Duration,
    backend: Duration,
}

/// The backend of `database` that waits for a lock on the staging table, where one does, as
/// `admin` sees it.
async fn staging_waiter(admin: &Client, database: &Database) -> Option<i32> {
    let row = admin
        .query_opt(
            "SELECT pid FROM pg_locks WHERE relation = to_regclass($1) AND NOT granted LIMIT 1",
            &[&format!("\"{STAGING}\"")],
        )
        .await
        .unwrap_or_else(|error| panic!("the server's locks: {}", database.said(&error)));
    row.map(|row| row.get(0))
}

/// Whether `backend` of `database`'s server is there, as `admin` sees it.
async fn there(admin: &Client, database: &Database, backend: i32) -> bool {
    admin
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)",
            &[&backend],
        )
        .await
        .unwrap_or_else(|error| panic!("the server's activity: {}", database.said(&error)))
        .get(0)
}

/// Locks the staging table once it is there, waits for a statement of the load's to wait for the
/// lock, silences `postgres`, and waits for the run to end and the statement's backend to go;
/// then lets the lock go and has the server speak again.
async fn silenced_while_staging(
    postgres: &Postgres,
    database: &Database,
    ending: Ending,
) -> Noticed {
    let mut holder = database.admin().await;
    let admin = database.admin().await;
    let aimed = Instant::now() + AIM_WITHIN;
    let exists = format!("SELECT to_regclass('\"{STAGING}\"') IS NOT NULL");
    while !admin
        .query_one(&exists, &[])
        .await
        .unwrap()
        .get::<_, bool>(0)
    {
        ending.before("the staging table was made");
        assert!(Instant::now() < aimed, "no staging table in {AIM_WITHIN:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let holding = holder.transaction().await.expect("a transaction");
    let lock = format!("LOCK TABLE \"{STAGING}\" IN SHARE MODE");
    holding
        .batch_execute(&lock)
        .await
        .expect("the staging locks");
    let backend = loop {
        ending.before("a statement waited for the staging table");
        assert!(
            Instant::now() < aimed,
            "no statement waited in {AIM_WITHIN:?}"
        );
        if let Some(backend) = staging_waiter(&admin, database).await {
            break backend;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    postgres.silence().await;
    let silenced = Instant::now();
    ending.end().await;
    let run = silenced.elapsed();
    while there(&admin, database, backend).await {
        assert!(
            silenced.elapsed() < GONE_WITHIN + AIM_WITHIN,
            "the waiting backend {backend} outlived the silence by {:?}",
            silenced.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let backend = silenced.elapsed();
    holding.rollback().await.expect("the lock is let go");
    postgres.speak().await;
    Noticed { run, backend }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_load_silenced_while_it_stages_is_lost_within_its_bound_and_lands_every_row_once() {
    let Some(postgres) = Postgres::silenceable().await else {
        return;
    };
    let database = postgres.database().await;
    // One attempt a run: the silence ends the run, and the next run, at the server's address
    // once it speaks again, is the next attempt.
    let silenced = reached(&postgres.on_its_network(&database).await);
    let once = merging(silenced, ROWS).retry(Retry::new().max_attempts(1));
    let fault = |ending| silenced_while_staging(&postgres, &database, ending);
    let injected = Box::pin(faulted(&host(), once, fault)).await;
    let (cut_short, noticed) = (injected.outcome, injected.fault);
    assert_eq!(
        cut_short.status(),
        RunStatus::Failed,
        "{:?}",
        cut_short.error
    );
    assert_eq!(failures(&cut_short), [transient(CONNECTION_LOST)]);
    assert!(
        noticed.run <= NOTICED_WITHIN,
        "the run noticed the silence after {:?}",
        noticed.run
    );
    assert!(
        noticed.backend <= GONE_WITHIN,
        "the backend outlived the silence by {:?}",
        noticed.backend
    );
    let speaking = reached(&postgres.on_its_network(&database).await);
    let again = merging(speaking, ROWS).retry(Retry::new().max_attempts(1));
    let next = succeeded(run(&host(), again).await);
    assert_eq!(
        cut_short.report.rows + next.report.rows,
        ROWS,
        "each row is counted once"
    );
    converged(&database, ROWS).await;
    postgres.remove().await;
}
