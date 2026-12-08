//! What discovery and `check` leave behind on the server, and what they say of a relation that
//! changes as they read: a view's probe holds no lock once it has run, and a relation dropped
//! after the snapshot began, which the snapshot still holds, is gone.

use connectors_testkit::Database;
use nurt_connector::ConnectorErrorKind;
use nurt_connector::limits::MAX_CATALOG_STREAMS;
use serde_json::json;
use tokio_postgres::{Client, Transaction};

use super::super::super::{STREAM_CHANGED, Table, discover, holds, snapshot};
use super::{config, database, discovered, names, owned};
use crate::connect::Dialer;
use crate::source::purpose;

/// A session of the source's to `database`, as discovery and `check` dial it.
async fn session(database: &Database) -> Client {
    let config = config(database, json!({}));
    let dialer = Dialer::new(&config.connection).expect("a dialer");
    dialer.dial(&purpose()).await.expect("a session")
}

/// A snapshot of `client`'s, begun by a first statement, after which `dropping` runs in
/// `database` as the superuser: what it drops the snapshot holds, and the server's lookups do not
/// find.
async fn begun_before<'a>(
    client: &'a mut Client,
    database: &Database,
    dropping: &str,
) -> Transaction<'a> {
    let tx = snapshot(client).await.expect("a snapshot");
    tx.query_one("SELECT 1", &[])
        .await
        .expect("the snapshot begins");
    database.execute(dropping).await;
    tx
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

/// Discovery and `check` probe a view over three indexed tables, and discovery orders one of them
/// by its cursor, and they hold no lock on any of them, nor on the view, once each probe has run:
/// a catalog of many views would hold a lock of each relation each view reads, and run the server
/// out of the memory it keeps locks in, and a lock held of a cursor's table would block an `ALTER
/// TABLE` of it until discovery ends.
#[tokio::test]
async fn a_probe_leaves_no_lock_behind() {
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
    let config = config(
        &database,
        json!({ "tables": { "public": { "c": { "cursor": "i" } } } }),
    );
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

/// What the scan of drops past the snapshot drops, and the relation it names: a table, and a
/// schema with its table.
const DROPS: [(&str, &str); 2] = [
    ("DROP TABLE public.gone", "\"public\".\"gone\""),
    ("DROP SCHEMA doomed CASCADE", "\"doomed\".\"t\""),
];

/// A table, or a schema and its table, dropped after the snapshot began, fails discovery as
/// `stream_changed`, transient, naming it: connecting again reads the catalog without it.
#[tokio::test]
async fn a_relation_dropped_past_the_snapshot_fails_discovery_as_transient() {
    let Some((_, database)) = database().await else {
        return;
    };
    database.schema("doomed").await;
    owned(
        &database,
        "CREATE TABLE kept (i integer); CREATE TABLE gone (i integer); \
         CREATE TABLE doomed.t (i integer)",
    )
    .await;
    let config = config(&database, json!({}));
    for (dropping, named) in DROPS {
        let mut client = session(&database).await;
        let tx = begun_before(&mut client, &database, dropping).await;
        let error = discover(&tx, &config, MAX_CATALOG_STREAMS)
            .await
            .expect_err(dropping);
        assert_eq!(
            (error.kind(), error.code()),
            (ConnectorErrorKind::Transient, Some(STREAM_CHANGED)),
            "{dropping}: {error}"
        );
        assert!(error.to_string().contains(named), "{dropping}: {error}");
    }
    let tables = discovered(&database, json!({})).await.expect("discovery");
    assert_eq!(names(&tables), [("public", "kept")]);
}

/// A schema `schemas` lists, dropped after the snapshot began, is `schema_missing`, as connecting
/// again would find it: the snapshot still holds it, and the server answers no privilege of it.
#[tokio::test]
async fn a_listed_schema_dropped_past_the_snapshot_is_missing() {
    let Some((_, database)) = database().await else {
        return;
    };
    database.schema("doomed").await;
    let config = config(&database, json!({ "schemas": ["doomed"] }));
    let mut client = session(&database).await;
    let tx = begun_before(&mut client, &database, "DROP SCHEMA doomed").await;
    let error = discover(&tx, &config, MAX_CATALOG_STREAMS)
        .await
        .expect_err("a schema gone");
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Config, Some("schema_missing")),
        "{error}"
    );
    assert!(error.to_string().contains("\"doomed\""), "{error}");
}

/// A relation dropped after the snapshot began that discovery leaves out whatever the role may do
/// with it, a partition or a name the engine keeps, is left out as before: a partition dropped
/// as old data is, or a destination's staging table, fails no connection.
#[tokio::test]
async fn a_relation_left_out_anyway_dropped_past_the_snapshot_stays_left_out() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(
        &database,
        "CREATE TABLE plain (i integer); \
         CREATE TABLE ranged (i integer) PARTITION BY RANGE (i); \
         CREATE TABLE ranged_old PARTITION OF ranged FOR VALUES FROM (0) TO (10); \
         CREATE TABLE \"_nurt_staged\" (i integer)",
    )
    .await;
    let config = config(&database, json!({}));
    let mut client = session(&database).await;
    let dropping = "DROP TABLE ranged_old; DROP TABLE \"_nurt_staged\"";
    let tx = begun_before(&mut client, &database, dropping).await;
    let tables = discover(&tx, &config, MAX_CATALOG_STREAMS)
        .await
        .expect("discovery");
    assert_eq!(names(&tables), [("public", "plain"), ("public", "ranged")]);
}

/// A held table dropped after `check`'s snapshot began, or whose schema was, is `stream_changed`,
/// a `Config` error, as one the snapshot no longer holds is: it is gone.
#[tokio::test]
async fn a_table_dropped_past_the_snapshot_fails_check_as_gone() {
    let Some((_, database)) = database().await else {
        return;
    };
    database.schema("doomed").await;
    owned(
        &database,
        "CREATE TABLE gone (i integer); CREATE TABLE doomed.t (i integer)",
    )
    .await;
    let tables = discovered(&database, json!({})).await.expect("discovery");
    let held: Vec<&Table> = tables.iter().collect();
    for (dropping, named) in DROPS {
        let mut client = session(&database).await;
        let tx = begun_before(&mut client, &database, dropping).await;
        let error = holds(&tx, &held).await.expect_err(dropping);
        assert_eq!(
            (error.kind(), error.code()),
            (ConnectorErrorKind::Config, Some(STREAM_CHANGED)),
            "{dropping}: {error}"
        );
        let message = error.to_string();
        let said = message.contains(named) && message.contains("it is gone");
        assert!(said, "{dropping}: {message}");
    }
}
