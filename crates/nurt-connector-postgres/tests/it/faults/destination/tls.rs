//! A load over TLS whose connections are cut while a `COPY` into staging waits for its rows,
//! through a proxy that ends TLS itself: as in the clear, the next attempt lands every row once,
//! and no backend the cut left stays in its transaction.

use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres, Proxy};
use nurt::{Connector, Side};
use nurt_connector::codes::CONNECTION_LOST;

use super::{ROWS, converged, cut_while_copying, merging, transient};
use crate::destination::loads::host;
use crate::faults::{failures, faulted};
use crate::{ID, succeeded, terminated};

/// How long a backend whose client the cut ended may take to leave its transaction.
const LEFT_WITHIN: Duration = Duration::from_secs(30);

/// Returns once no backend of `database` but the caller's own is in a transaction, looked for
/// every 20 ms; panics where one is still after [`LEFT_WITHIN`].
async fn no_transaction_left(database: &Database) {
    let admin = database.admin().await;
    let until = Instant::now() + LEFT_WITHIN;
    loop {
        let left: i64 = admin
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                 AND pid <> pg_backend_pid() AND xact_start IS NOT NULL",
                &[],
            )
            .await
            .unwrap_or_else(|error| panic!("the server's activity: {}", database.said(&error)))
            .get(0);
        if left == 0 {
            return;
        }
        assert!(
            Instant::now() < until,
            "{left} backends still in a transaction after {LEFT_WITHIN:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connections_cut_over_tls_during_staging() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::terminating(&database).await;
    let destination = Side::new(Connector::new(ID)).config(terminated(&proxy.database()));
    let fault = |ending| cut_while_copying(&proxy, &database, ending);
    let injected = Box::pin(faulted(&host(), merging(destination, ROWS), fault)).await;
    let outcome = succeeded(injected.outcome);
    assert!(
        failures(&outcome).contains(&transient(CONNECTION_LOST)),
        "{:?}",
        failures(&outcome)
    );
    assert_eq!(outcome.report.rows, ROWS, "each row is counted once");
    converged(&database, ROWS).await;
    no_transaction_left(&database).await;
}
