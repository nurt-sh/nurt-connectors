//! A load through a network that delays each message ten milliseconds each way, as a link between
//! two regions does: it lands every row once in one attempt, and no timeout fires that the
//! configuration leaves at its default.

use std::time::Duration;

use connectors_testkit::{Postgres, Proxy};

use super::{ROWS, converged, merging, through};
use crate::destination::loads::host;
use crate::faults::{delayed, ran, untroubled};
use crate::succeeded;

/// How long the proxy holds each message, each way: a round trip takes twice this and more.
const DELAY: Duration = Duration::from_millis(10);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_load_through_a_delayed_network_lands_every_row_once_in_one_attempt() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    delayed(&proxy, DELAY).await;
    let (outcome, told) = Box::pin(ran(&host(), merging(through(&proxy), ROWS))).await;
    let outcome = succeeded(outcome);
    untroubled(&outcome, &told);
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    converged(&database, ROWS).await;
}
