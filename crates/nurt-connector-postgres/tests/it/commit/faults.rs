//! A commit whose connection is lost around its `COMMIT`: before it reaches the server, and after
//! the server ran it but before its answer came back.

use connectors_testkit::{Cut, Database, Postgres, Proxy};
use nurt_connector::ConnectorErrorKind;
use serde_json::{Value, json};

use super::{Committing, NAMED, named, put, refused, state, table};

/// The configuration of a destination that reaches `database` in the clear, as a proxy reads it.
fn plain(database: &Database) -> Value {
    json!({
        "host": database.host,
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "mode": "disable" },
        "allow_plaintext": true,
    })
}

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
