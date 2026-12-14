//! A read's connection cut on the client's side mid-`COPY`, as a network between them fails: the
//! proxy lets a read's `COPY` through to its first [`LET_THROUGH`] bytes and holds the rest, so
//! its client waits inside the `COPY` whatever the server has sent; once a commit of rows the run
//! read has landed, every connection through the proxy is cut.
//!
//! Each backend the cut left in its transaction, the held read's among them, is gone soon after,
//! and with it its snapshot and its lock: the server finds its client gone as it next writes to
//! it or reads from it. The engine's next attempt resumes from what landed, and the table lands
//! every row once; the source then leaves nothing on the server.
//!
//! The read runs in the clear through a proxy before its server, and over TLS through one that
//! ends TLS itself, whose arms fall on the same messages.
//!
//! The aim waits for conditions alone: the hold taken, which falls where the read is past its
//! first batches, and a commit landed, which those batches' checkpoints give the engine.

use connectors_testkit::{Database, Held, Postgres, Proxy};
use nurt::{Connector, Side};
use nurt_connector::codes::CONNECTION_LOST;

use super::{
    APPLICATION, COMMIT_WAIT, ENDED_WAIT, ROWS, Watching, appending, every_row_once, host, items,
    lost, shop_read, source,
};
use crate::faults::{Ending, committed_in, failures, faulted};
use crate::source::settled;
use crate::{ID, succeeded, terminated};

/// The bytes of a read's `COPY` the proxy lets through before it holds the rest: some twenty of
/// its batches of 1,000 rows, each checkpointed as the next is pushed, of a range of 23 MiB.
const LET_THROUGH: usize = 4 << 20;

/// The connections the source reads with, as [`source`](super::source) configures it.
const READERS: i64 = 2;

/// The backends of the source's reads in a transaction now, at work in it or idle in it, as the
/// aim of `watching` sees them.
async fn reading(watching: &Watching<'_>) -> Vec<i32> {
    let rows = watching
        .source_admin
        .query(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND application_name = $1 AND xact_start IS NOT NULL",
            &[&APPLICATION],
        )
        .await;
    let rows =
        rows.unwrap_or_else(|error| panic!("the server's activity: {}", watching.said(&error)));
    rows.iter().map(|row| row.get(0)).collect()
}

/// Waits for `held`, armed on `proxy` before the run began, to hold a read of the source's past
/// its first [`LET_THROUGH`] bytes of `COPY`, and for a commit of rows the run read to land, of
/// either range, then cuts every connection through the proxy; then waits for each backend of the
/// source's the cut left in its transaction to be gone, and returns them.
async fn cut_mid_copy(
    (proxy, held): (&Proxy, &Held),
    watching: &Watching<'_>,
    ending: Ending,
) -> Vec<i32> {
    ending
        .awaiting("a read's COPY was held", held.taken())
        .await;
    while !watching.landed_within(COMMIT_WAIT).await {
        ending.before("a commit of rows the run read landed");
    }
    let left = reading(watching).await;
    proxy.cut_now();
    held.release();
    for backend in &left {
        let gone = watching.gone_within(*backend, ENDED_WAIT).await;
        assert!(
            gone,
            "the backend {backend}, cut mid-read, outlasted {ENDED_WAIT:?}"
        );
    }
    left
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_cut_mid_copy_leaves_nothing_behind_and_resumes_to_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    items(&database).await;
    let proxy = Proxy::before(&database).await;
    let reader = source(&proxy.database());
    cut_mid_copy_converges(postgres, &database, &proxy, reader).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_cut_mid_copy_over_tls_leaves_nothing_behind_and_resumes_to_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    items(&database).await;
    let proxy = Proxy::terminating(&database).await;
    let reader = Side::new(Connector::new(ID)).config(shop_read(terminated(&proxy.database())));
    cut_mid_copy_converges(postgres, &database, &proxy, reader).await;
}

/// Runs `reader`, the source reaching `database`'s `shop.items` through `proxy`, appending to a
/// database of `postgres`'s, while the proxy cuts a read mid-`COPY`; holds the landed table to
/// every row once, and the source's server to nothing left of the read.
async fn cut_mid_copy_converges(
    postgres: &Postgres,
    database: &Database,
    proxy: &Proxy,
    reader: Side,
) {
    let landing = postgres.database().await;
    let watching = Watching::of(database, &landing).await;
    // Armed before any read begins: the first `COPY` past its first bytes takes it.
    let held = proxy.hold_copy_out(LET_THROUGH);
    let fault = |ending| cut_mid_copy((proxy, &held), &watching, ending);
    let read = appending(reader, &landing);
    let injected = Box::pin(faulted(&host(), read, fault)).await;
    // The held read, at least, was in its transaction as the cut fell.
    assert!(!injected.fault.is_empty(), "the cut left no read behind");
    let first: u64 = committed_in(&injected.told, 1).iter().sum();
    assert!(
        0 < first && first < ROWS,
        "the first attempt landed {first} rows"
    );
    let outcome = succeeded(injected.outcome);
    assert_eq!(failures(&outcome), [lost(CONNECTION_LOST)]);
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    every_row_once(database, &landing).await;
    settled(&watching.source_admin, database, READERS).await;
}
