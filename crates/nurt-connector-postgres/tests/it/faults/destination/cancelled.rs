//! A load whose statements the server cancels, as `pg_cancel_backend` cancels a statement: a
//! `COPY` into staging, and the run's first commit.
//!
//! Each fails as the guide gives it, `Transient` coded `statement_timeout`, which the engine tries
//! again, and the table converges to every row once, its staging to none.
//!
//! Each cancel falls inside its statement, at a point the server holds, never at a time:
//!
//! - the `COPY`'s rows are held back by the proxy, the server waiting for them inside the
//!   statement, where it heeds a cancel as the rows come, once they are let go;
//! - the commit waits for a lock of its table a transaction of the test's holds, where the server
//!   heeds a cancel at once, and the lock is let go once the cancelled transaction has left the
//!   wait.

use std::time::Duration;

use connectors_testkit::{Database, Postgres, Proxy};
use nurt_connector::codes::STATEMENT_TIMEOUT;
use tokio_postgres::Client;

use super::{ROWS, TABLE, converged, holding_the_first_commit, merging, met, through, transient};
use crate::destination::loads::{destination, host};
use crate::faults::{Ending, faulted};
use crate::succeeded;

/// Cancels the statement of `backend` by `pg_cancel_backend`, through `admin`, and asserts that
/// the server told it.
async fn cancel(admin: &Client, backend: i32) {
    let told = admin
        .query_one("SELECT pg_cancel_backend($1)", &[&backend])
        .await
        .expect("the backend is told to cancel");
    assert!(told.get::<_, bool>(0), "the backend {backend} was not told");
}

/// The backend, other than `admin`'s, in a `COPY` of the database `admin` is connected to that
/// waits for its client's rows, where one does.
async fn copying(admin: &Client) -> Option<i32> {
    admin
        .query_opt(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND state = 'active' AND query LIKE 'COPY %' \
             AND wait_event = 'ClientRead' LIMIT 1",
            &[],
        )
        .await
        .expect("the server's activity reads")
        .map(|row| row.get(0))
}

/// Holds the rows of the next `COPY` into staging through `proxy` back, cancels the `COPY` while
/// the server waits for them inside it, and lets them go.
async fn cancel_a_copy(proxy: &Proxy, database: &Database, ending: Ending) {
    let held = proxy.hold_copy();
    ending
        .awaiting("a COPY's rows were held", held.taken())
        .await;
    let admin = database.admin().await;
    let backend = loop {
        ending.before("the server waited inside the held COPY");
        if let Some(backend) = copying(&admin).await {
            break backend;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    cancel(&admin, backend).await;
    held.release();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_the_server_cancels_is_a_statement_timeout_and_converges() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let fault = |ending| cancel_a_copy(&proxy, &database, ending);
    let injected = Box::pin(faulted(&host(), merging(through(&proxy), ROWS), fault)).await;
    let outcome = succeeded(injected.outcome);
    let met = met(&outcome, &injected.told);
    assert!(met.contains(&transient(STATEMENT_TIMEOUT)), "{met:?}");
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    converged(&database, ROWS).await;
}

/// The transaction the backend `backend` is in, as the server shows when it began: none where it
/// is in none.
async fn begun(admin: &Client, backend: i32) -> Option<String> {
    admin
        .query_opt(
            "SELECT xact_start::text FROM pg_stat_activity \
             WHERE pid = $1 AND xact_start IS NOT NULL",
            &[&backend],
        )
        .await
        .expect("the server's activity reads")
        .map(|row| row.get(0))
}

/// Holds the run's first commit at a lock of its table, cancels it there, waits for the
/// transaction it cancelled to leave the wait, and lets go of the lock.
///
/// The engine may send the commit again on the same session, which waits for the lock again: the
/// wait it left is told apart by the transaction it was in.
async fn cancel_the_first_commit(database: &Database, ending: Ending) {
    let mut admin = database.admin().await;
    let watching = database.admin().await;
    let holding = holding_the_first_commit(&mut admin, &watching, &ending).await;
    let waiting = format!(
        "SELECT pid FROM pg_locks WHERE relation = '\"{TABLE}\"'::regclass AND NOT granted"
    );
    let row = watching.query_one(&waiting, &[]).await;
    let backend: i32 = row.expect("the commit waits for the lock").get(0);
    let cancelled = begun(&watching, backend).await;
    assert!(
        cancelled.is_some(),
        "the waiting commit is in no transaction"
    );
    cancel(&watching, backend).await;
    loop {
        ending.before("the cancelled commit left its wait");
        let now = begun(&watching, backend).await;
        if now != cancelled {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    holding.rollback().await.expect("the lock is released");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_the_server_cancels_is_a_statement_timeout_and_converges() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let fault = |ending| cancel_the_first_commit(&database, ending);
    let merge = merging(destination(&database), ROWS);
    let injected = Box::pin(faulted(&host(), merge, fault)).await;
    let outcome = succeeded(injected.outcome);
    let met = met(&outcome, &injected.told);
    assert!(met.contains(&transient(STATEMENT_TIMEOUT)), "{met:?}");
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    converged(&database, ROWS).await;
}
