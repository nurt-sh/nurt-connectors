//! A commit whose connection is lost around its `COMMIT`, before it reaches the server and after
//! the server ran it but before its answer came back, or inside its first flight; and one whose
//! flight waits for a lock past the session's lock timeout.

use connectors_testkit::{Cut, Postgres, Proxy};
use nurt_connector::ConnectorErrorKind;
use serde_json::json;

use super::{Committing, NAMED, PIPELINE, named, put, refused, state, table};
use crate::plain;

/// A destination of a new database, reached through a proxy, with a session that staged `t`.
async fn proxied(postgres: &Postgres) -> (Proxy, Committing) {
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let configured = plain(&proxy.database());
    let mut committing = Committing::with(database, configured).await;
    committing.create(&table("t"), &NAMED).await;
    (proxy, committing)
}

#[tokio::test]
async fn a_commit_whose_answer_was_lost_is_answered_by_the_next_session() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (proxy, mut committing) = proxied(postgres).await;
    committing.stage(&table("t"), 1, named(&[1, 2])).await;
    let mut meta = committing.meta(&[1]);
    meta.state_delta = vec![put("cursor", "1")];
    proxy.cut_when(Cut::AfterSent("COMMIT"));
    let error = refused(committing.commit(&meta).await);
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("connection_lost"));
    let again = refused(committing.commit(&meta).await);
    assert_eq!(again.kind(), ConnectorErrorKind::Transient, "{again}");
    // The engine's next attempt opens a session, which learns the commit landed, and sends it
    // the commit again.
    let mut next = committing.reopen().await;
    let landed = next.landed.clone().expect("the commit landed");
    assert_eq!((landed.key, landed.rows), (meta.key, 2));
    let answered = next
        .session
        .commit(&meta)
        .await
        .expect("the commit is answered");
    assert_eq!(answered, landed);
    assert_eq!(
        committing.table("t", "id, name", "id").await,
        ["(1,n1)", "(2,n2)"]
    );
    assert_eq!(committing.staged("t").await, 0);
    assert_eq!(state(&next).len(), 1);
}

#[tokio::test]
async fn a_commit_cut_before_commit_publishes_nothing() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (proxy, mut committing) = proxied(postgres).await;
    let t = table("t");
    committing.stage(&t, 1, named(&[1])).await;
    let first = committing.publish(&[1]).await;
    committing.stage(&t, 2, named(&[2])).await;
    let mut meta = committing.meta(&[2]);
    meta.state_delta = vec![put("cursor", "2")];
    proxy.cut_when(Cut::Before("COMMIT"));
    let error = refused(committing.commit(&meta).await);
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("connection_lost"));
    let mut next = committing.reopen().await;
    assert_eq!(next.landed, Some(first));
    assert!(next.state.is_empty());
    assert_eq!(committing.table("t", "id", "id").await, ["(1)"]);
    // The commit never landed, so the session of the next epoch fences it.
    let fenced = refused(next.session.commit(&meta).await);
    assert_eq!(fenced.kind(), ConnectorErrorKind::Fenced);
}

/// The rows a load stages where its commit empties its staging: as many as a staging alone in a
/// commit must hold to be emptied.
const ALONE: i64 = 10_000;

/// A commit cut once its emptying of the staging ran rolls back with it: nothing lands and the
/// staging holds what it held, which the engine's next attempt, a session of the next epoch,
/// discards and stages again, and its commit publishes every row once.
#[tokio::test]
async fn a_commit_cut_after_its_empty_publishes_nothing_and_its_retry_publishes_all() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (proxy, mut committing) = proxied(postgres).await;
    let t = table("t");
    let ids: Vec<i64> = (0..ALONE).collect();
    committing.stage(&t, 1, named(&ids)).await;
    let staging = "SELECT pg_relation_filenode('\"_nurt_staging__t\"')::text";
    let before = committing.rows(staging).await;
    let mut meta = committing.meta(&[1]);
    meta.state_delta = vec![put("cursor", "1")];
    let armed = proxy.cut_when(Cut::AfterSent("TRUNCATE"));
    let error = refused(committing.commit(&meta).await);
    assert!(armed.fired(), "the cut never fell after the emptying");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("connection_lost"));
    assert!(committing.table("t", "id", "id").await.is_empty());
    let staged = usize::try_from(ALONE).expect("a count");
    assert_eq!(committing.staged("t").await, staged);
    assert_eq!(
        committing.rows(staging).await,
        before,
        "the emptying rolled back"
    );
    assert_eq!(committing.recorded().await, ["(1,t)"]);
    let mut next = committing.reopen().await;
    assert_eq!(next.landed, None);
    assert!(next.state.is_empty());
    assert_eq!(committing.staged("t").await, 0, "the next open discards it");
    super::stage(&mut next, &t, 1, named(&ids)).await;
    let mut again = meta.clone();
    again.key.epoch = next.epoch;
    let receipt = next.session.commit(&again).await.expect("the retry lands");
    assert_eq!(receipt.rows, u64::try_from(ALONE).expect("a count"));
    assert_eq!(committing.table("t", "id", "id").await.len(), staged);
    assert_eq!(committing.staged("t").await, 0);
    let last = committing.reopen().await;
    assert_eq!(last.landed, Some(receipt));
    assert_eq!(state(&last).len(), 1, "the retry's state");
}

/// A commit's first statements are sent at once, the commit made durable first among them: a
/// connection cut there loses the commit, which the next session fences.
#[tokio::test]
async fn a_commit_cut_inside_its_first_flight_publishes_nothing() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (proxy, mut committing) = proxied(postgres).await;
    let t = table("t");
    committing.stage(&t, 1, named(&[1])).await;
    let first = committing.publish(&[1]).await;
    committing.stage(&t, 2, named(&[2])).await;
    let mut meta = committing.meta(&[2]);
    meta.state_delta = vec![put("cursor", "2")];
    let armed = proxy.cut_when(Cut::Before("SELECT pg_catalog.set_config"));
    let error = refused(committing.commit(&meta).await);
    assert!(
        armed.fired(),
        "the cut never fell on the commit's first flight"
    );
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("connection_lost"));
    let mut next = committing.reopen().await;
    assert_eq!(next.landed, Some(first));
    assert!(next.state.is_empty());
    assert_eq!(committing.table("t", "id", "id").await, ["(1)"]);
    let fenced = refused(next.session.commit(&meta).await);
    assert_eq!(fenced.kind(), ConnectorErrorKind::Fenced);
}

/// A statement of a flight that waits for a lock past the session's lock timeout fails the commit
/// as that statement's own error, `lock_timeout`, not as the aborted transaction the statements
/// sent after it meet; once the lock is free the commit lands.
#[tokio::test]
async fn a_lock_waited_for_inside_a_flight_times_out_as_itself() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut configured = crate::config(&database);
    configured["timeouts"] = json!({ "lock": "1s" });
    let mut committing = Committing::with(database, configured).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    // An operator holds the pipeline's fence row, which the commit's first flight reads locked.
    let holder = committing.database.admin().await;
    holder
        .batch_execute(&format!(
            "BEGIN; SELECT 1 FROM _nurt_epochs WHERE pipeline = '{PIPELINE}' FOR UPDATE"
        ))
        .await
        .expect("the fence row is locked");
    let meta = committing.meta(&[1]);
    let error = refused(committing.commit(&meta).await);
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("lock_timeout"), "{error}");
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("the fence row is free");
    committing.commit(&meta).await.expect("the commit lands");
    assert_eq!(committing.table("t", "id", "id").await, ["(1)"]);
}
