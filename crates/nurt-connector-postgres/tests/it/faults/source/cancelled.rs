//! A read's `COPY` cancelled by the server, as `pg_cancel_backend` cancels a statement: the read
//! fails as the guide gives it, `Transient` coded `statement_timeout`, and the engine's next
//! attempt lands every row once.
//!
//! The read is of a view, `shop.held`, whose query reads `shop.items` through a function that, at
//! one row, [`HELD_AT`], waits for an advisory lock the test holds: so the read waits inside its
//! `COPY`, after the rows before that one, until the server cancels it there, which a wait for a
//! lock heeds at once. Once the cancelled statement has left the wait, the lock is let go, and the
//! next attempt reads the view whole. The aim waits for the server to show the wait, a condition,
//! never a time.

use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres, Proxy};
use nurt_connector::codes::STATEMENT_TIMEOUT;
use tokio_postgres::Client;

use super::{
    APPLICATION, ENDED_WAIT, Watching, appending_of, every_row_once_in, host, lost, source,
};
use crate::faults::{Ending, failures, faulted};
use crate::succeeded;

/// How many rows `shop.items` holds.
pub(super) const ROWS: u64 = 10_000;

/// The row of `shop.items` at which the view's query waits for the lock.
const HELD_AT: u64 = 5_000;

/// The advisory lock the test holds, and the view's query waits for at [`HELD_AT`].
pub(super) const LOCK: i64 = 7_102_026;

/// The table `shop.held` lands in, appended to.
pub(super) const LANDED: &str = "public.shop__held";

/// Makes, in `database`, `shop.items` of [`ROWS`] rows, and the view `shop.held` of its rows,
/// whose query waits at [`HELD_AT`] for a share of the advisory lock [`LOCK`]; each the role's.
pub(super) async fn held(database: &Database) {
    database.schema("shop").await;
    let user = &database.user;
    database
        .execute(&format!(
            "CREATE TABLE shop.items (id bigint PRIMARY KEY, body text NOT NULL); \
             INSERT INTO shop.items SELECT i, repeat(md5(i::text), 6) \
                 FROM generate_series(1, {ROWS}) AS i; \
             CREATE FUNCTION shop.passes(id bigint) RETURNS boolean \
                 LANGUAGE plpgsql VOLATILE AS $$ \
             BEGIN \
                 IF id = {HELD_AT} THEN \
                     PERFORM pg_catalog.pg_advisory_xact_lock_shared({LOCK}); \
                 END IF; \
                 RETURN true; \
             END $$; \
             CREATE VIEW shop.held AS SELECT id, body FROM shop.items WHERE shop.passes(id); \
             ALTER TABLE shop.items OWNER TO \"{user}\"; \
             ALTER FUNCTION shop.passes(bigint) OWNER TO \"{user}\"; \
             ALTER VIEW shop.held OWNER TO \"{user}\""
        ))
        .await;
}

/// The backend of a read of the source's that waits for an advisory lock inside its `COPY`, where
/// one does, as `watching` sees it.
pub(super) async fn waiting_in_its_copy(watching: &Watching<'_>) -> Option<i32> {
    let row = watching
        .source_admin
        .query_opt(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
             AND application_name = $1 AND state = 'active' AND query LIKE 'COPY %' \
             AND wait_event_type = 'Lock' AND wait_event = 'advisory' LIMIT 1",
            &[&APPLICATION],
        )
        .await;
    let row =
        row.unwrap_or_else(|error| panic!("the server's activity: {}", watching.said(&error)));
    row.map(|row| row.get(0))
}

/// Whether `backend` still waits for a lock, as `watching` sees it.
pub(super) async fn still_waiting(watching: &Watching<'_>, backend: i32) -> bool {
    let row = watching
        .source_admin
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted)",
            &[&backend],
        )
        .await;
    let row = row.unwrap_or_else(|error| panic!("the server's locks: {}", watching.said(&error)));
    row.get(0)
}

/// Waits for the source's read of `shop.held` to wait inside its `COPY` for the lock `holder`
/// holds, cancels its statement by `pg_cancel_backend`, waits for it to leave the wait, and lets
/// go of the lock: the backend cancelled.
async fn cancelled_mid_copy(holder: &Client, watching: &Watching<'_>, ending: Ending) -> i32 {
    let backend = loop {
        ending.before("the read waited inside its COPY");
        if let Some(backend) = waiting_in_its_copy(watching).await {
            break backend;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let told = watching
        .source_admin
        .query_one("SELECT pg_cancel_backend($1)", &[&backend])
        .await;
    let told = told.unwrap_or_else(|error| panic!("cancelling: {}", watching.said(&error)));
    assert!(told.get::<_, bool>(0), "the backend {backend} was not told");
    // The cancel ends the wait, never the lock let go: a wait for a lock heeds a cancel at once.
    let until = Instant::now() + ENDED_WAIT;
    while still_waiting(watching, backend).await {
        assert!(
            Instant::now() < until,
            "the backend {backend}, cancelled, still waits after {ENDED_WAIT:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    holder
        .batch_execute(&format!("SELECT pg_advisory_unlock({LOCK})"))
        .await
        .unwrap_or_else(|error| panic!("letting go of the lock: {}", watching.said(&error)));
    backend
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_cancelled_by_the_server_is_a_statement_timeout_and_lands_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, postgres.database().await);
    held(&database).await;
    let holder = database.admin().await;
    holder
        .batch_execute(&format!("SELECT pg_advisory_lock({LOCK})"))
        .await
        .expect("the lock is taken");
    // Through a proxy that injects nothing, as the source's other faults reach the server.
    let proxy = Proxy::before(&database).await;
    let watching = Watching::of(&database, &landing).await;
    let fault = |ending| cancelled_mid_copy(&holder, &watching, ending);
    let read = appending_of(source(&proxy.database()), &landing, "shop.held");
    let injected = Box::pin(faulted(&host(), read, fault)).await;
    let outcome = succeeded(injected.outcome);
    assert_eq!(failures(&outcome), [lost(STATEMENT_TIMEOUT)]);
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    every_row_once_in(&database, &landing, LANDED).await;
}
