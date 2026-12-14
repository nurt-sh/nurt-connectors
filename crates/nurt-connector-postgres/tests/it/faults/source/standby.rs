//! A read of a hot standby that the standby's replay cancels: the read waits inside its `COPY`,
//! holding its lock on the table, when the primary takes a lock the replay must take too; past
//! `max_standby_streaming_delay` the standby cancels the read for the conflict, as the guide's
//! `serialization_failed` says, and the engine's next attempt reads every row once.
//!
//! The read is of `shop.held`, the view whose query waits, at one row of `shop.items`, for an
//! advisory lock the test holds on the standby, as the server's cancel's fault reads it
//! (`cancelled`). The primary's lock is `ACCESS EXCLUSIVE` on `shop.items`, which the primary
//! logs for its standby to take as it replays; the read holds `ACCESS SHARE` on it. The aim waits
//! for conditions alone: the read waiting inside its `COPY`, then its leaving the wait as the
//! replay cancels it, bounded by the standby's delay of a second.

use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres, StandbyPair};
use nurt::{Connector, Side};
use nurt_connector::codes::SERIALIZATION_FAILED;
use tokio_postgres::Client;

use super::cancelled::{LANDED, LOCK, ROWS, held, still_waiting, waiting_in_its_copy};
use super::{ENDED_WAIT, Watching, appending_of, every_row_once_in, host, lost, shop_read};
use crate::faults::{AIM_WITHIN, Ending, failures, faulted};
use crate::{ID, config, succeeded};

/// How long the standby lets its replay wait for a read that holds what the replay needs, before
/// it cancels the read.
const STREAMING_DELAY: &str = "1s";

/// Has the standby `standby` reaches cancel a read that holds up its replay once
/// [`STREAMING_DELAY`] has passed, and returns once a new session of it shows the setting.
async fn delayed_briefly(standby: &Database) {
    let admin = standby.admin().await;
    let set = format!("ALTER SYSTEM SET max_standby_streaming_delay = '{STREAMING_DELAY}'");
    for statement in [set.as_str(), "SELECT pg_reload_conf()"] {
        admin
            .batch_execute(statement)
            .await
            .unwrap_or_else(|error| panic!("{}", standby.refused(statement, &error)));
    }
    let until = Instant::now() + AIM_WITHIN;
    loop {
        let shown: String = standby
            .admin()
            .await
            .query_one("SHOW max_standby_streaming_delay", &[])
            .await
            .unwrap()
            .get(0);
        if shown == STREAMING_DELAY {
            return;
        }
        assert!(
            Instant::now() < until,
            "the standby's delay is still {shown}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits for the read of the standby to wait inside its `COPY` for the lock `holder` holds there,
/// takes on `primary` the lock the standby's replay conflicts with the read on, waits for the
/// replay to cancel the read, then lets both locks go: the backend cancelled.
async fn cancelled_by_the_replay(
    (primary, holder): (&mut Client, &Client),
    watching: &Watching<'_>,
    ending: Ending,
) -> i32 {
    let aimed = Instant::now() + AIM_WITHIN;
    let backend = loop {
        ending.before("the read waited inside its COPY");
        assert!(Instant::now() < aimed, "no read waited in {AIM_WITHIN:?}");
        if let Some(backend) = waiting_in_its_copy(watching).await {
            break backend;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let replayed = primary.transaction().await.expect("a transaction");
    replayed
        .batch_execute("LOCK TABLE shop.items IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("the primary locks the table");
    let until = Instant::now() + ENDED_WAIT;
    while still_waiting(watching, backend).await {
        assert!(
            Instant::now() < until,
            "the read {backend} still waits {ENDED_WAIT:?} after the replay's conflict"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    replayed
        .rollback()
        .await
        .expect("the primary lets the table go");
    holder
        .batch_execute(&format!("SELECT pg_advisory_unlock({LOCK})"))
        .await
        .unwrap_or_else(|error| panic!("letting go of the lock: {}", watching.said(&error)));
    backend
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_of_a_standby_its_replay_cancels_is_retried_to_every_row_once() {
    let Some(shared) = Postgres::shared().await else {
        return;
    };
    let Some(pair) = StandbyPair::started().await else {
        return;
    };
    let (database, landing) = (pair.primary().database().await, shared.database().await);
    held(&database).await;
    pair.caught_up().await;
    let standby = pair.on_standby(&database);
    delayed_briefly(&standby).await;
    let holder = standby.admin().await;
    holder
        .batch_execute(&format!("SELECT pg_advisory_lock({LOCK})"))
        .await
        .expect("the lock is taken on the standby");
    let mut primary = database.admin().await;
    let watching = Watching::of(&standby, &landing).await;
    let reader = Side::new(Connector::new(ID)).config(shop_read(config(&standby)));
    let read = appending_of(reader, &landing, "shop.held");
    let (primary, holder, watching) = (&mut primary, &holder, &watching);
    let fault = move |ending| {
        // Moved out of the closure, so the fault's future holds the client, not a borrow of it.
        let primary = primary;
        cancelled_by_the_replay((primary, holder), watching, ending)
    };
    let injected = Box::pin(faulted(&host(), read, fault)).await;
    let outcome = succeeded(injected.outcome);
    assert_eq!(failures(&outcome), [lost(SERIALIZATION_FAILED)]);
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    every_row_once_in(&standby, &landing, LANDED).await;
    pair.remove().await;
}
