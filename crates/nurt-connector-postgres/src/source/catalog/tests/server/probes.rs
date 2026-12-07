//! What discovery and `check` leave behind on the server, and what they say of a relation that
//! changes as they read: a view's probe holds no lock once it has run.

use connectors_testkit::Database;
use nurt_connector::ConnectorErrorKind;
use nurt_connector::limits::MAX_CATALOG_STREAMS;
use serde_json::json;
use tokio_postgres::{Client, Transaction};

use super::super::super::{Table, discover, holds, snapshot};
use super::{config, database, discovered, owned};
use crate::connect::Dialer;
use crate::source::purpose;

/// A session of the source's to `database`, as discovery and `check` dial it.
async fn session(database: &Database) -> Client {
    let config = config(database, json!({}));
    let dialer = Dialer::new(&config.connection).expect("a dialer");
    dialer.dial(&purpose()).await.expect("a session")
}

/// How many locks `tx`'s session holds on relations of `public`: its tables, views and indexes.
async fn locked(tx: &Transaction<'_>) -> i64 {
    let row = tx
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_locks l \
             JOIN pg_catalog.pg_class c ON c.oid = l.relation \
             WHERE l.pid = pg_catalog.pg_backend_pid() AND l.locktype = 'relation' \
                 AND c.relnamespace = 'public'::pg_catalog.regnamespace",
            &[],
        )
        .await
        .expect("the session's locks");
    row.get(0)
}

/// Discovery and `check` probe a view over three indexed tables, and hold no lock on any of them,
/// nor on the view, once the probe has run: a catalog of many views would hold a lock of each
/// relation each view reads, and run the server out of the memory it keeps locks in.
#[tokio::test]
async fn a_view_probe_leaves_no_lock_behind() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(
        &database,
        "CREATE TABLE a (i integer PRIMARY KEY, j integer UNIQUE); \
         CREATE TABLE b (i integer PRIMARY KEY, j integer UNIQUE); \
         CREATE TABLE c (i integer PRIMARY KEY); \
         CREATE VIEW joined AS SELECT a.i, b.j FROM a JOIN b USING (i) JOIN c USING (i)",
    )
    .await;
    let config = config(&database, json!({}));
    let mut client = session(&database).await;
    let tx = snapshot(&mut client).await.expect("a snapshot");
    let tables = discover(&tx, &config, MAX_CATALOG_STREAMS)
        .await
        .expect("discovery");
    assert_eq!(tables.len(), 4, "{tables:?}");
    assert_eq!(locked(&tx).await, 0, "locks held after discovery");
    tx.rollback().await.expect("the snapshot ends");
    let held: Vec<&Table> = tables.iter().collect();
    let tx = snapshot(&mut client).await.expect("a snapshot");
    holds(&tx, &held).await.expect("the tables stand");
    assert_eq!(locked(&tx).await, 0, "locks held after check");
}

/// A view's probe refused for a reason a retry mends, as a lock not had in time on a table the
/// view reads, which another session holds, fails discovery as transient, naming the view: the
/// view is the source's, and connecting again runs it.
#[tokio::test]
async fn a_view_probe_a_retry_mends_fails_as_transient() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(
        &database,
        "CREATE TABLE held (i integer); CREATE VIEW waiting AS SELECT i FROM held",
    )
    .await;
    let mut admin = database.admin().await;
    let holding = admin.transaction().await.expect("a transaction");
    holding
        .batch_execute("LOCK TABLE held IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("the table is held");
    let error = discovered(&database, json!({ "timeouts": { "lock": "200ms" } }))
        .await
        .expect_err("a lock not had in time");
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Transient, Some("lock_timeout")),
        "{error}"
    );
    assert!(
        error.to_string().contains("\"public\".\"waiting\""),
        "{error}"
    );
    holding.rollback().await.expect("the table is let go");
}
