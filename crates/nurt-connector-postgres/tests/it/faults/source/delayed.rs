//! A read through a network that delays each message ten milliseconds each way, as a link between
//! two regions does: it lands every row once in one attempt, and no timeout fires that the
//! configuration leaves at its default.

use std::time::Duration;

use connectors_testkit::{Postgres, Proxy};

use super::{ROWS, appending, every_row_once, host, items, source};
use crate::faults::{delayed, ran, untroubled};
use crate::succeeded;

/// How long the proxy holds each message, each way: a round trip takes twice this and more.
const DELAY: Duration = Duration::from_millis(10);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_through_a_delayed_network_lands_every_row_once_in_one_attempt() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, landing) = (postgres.database().await, postgres.database().await);
    items(&database).await;
    let proxy = Proxy::before(&database).await;
    delayed(&proxy, DELAY).await;
    let read = appending(source(&proxy.database()), &landing);
    let (outcome, told) = Box::pin(ran(&host(), read)).await;
    let outcome = succeeded(outcome);
    untroubled(&outcome, &told);
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    every_row_once(&database, &landing).await;
}
