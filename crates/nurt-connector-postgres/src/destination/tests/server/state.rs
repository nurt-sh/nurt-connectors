//! The pipeline's state records, written in as many statements as their number takes.

use bytes::Bytes;
use nurt_connector::sqlgen::{SqlDialect as _, SqlValue};
use nurt_connector::{StateChange, StateRecord};

use super::fixtures::database;
use super::session::Session;
use super::steps::answers;
use crate::connect::Statements;
use crate::destination::database::Tx;

fn put(key: &str, value: &str) -> StateChange {
    StateChange::Put(StateRecord {
        key: key.to_owned(),
        value: Bytes::copy_from_slice(value.as_bytes()),
    })
}

/// The state records of the session's pipeline as `state` returns them, key and value as text.
async fn state_of(session: &mut Session) -> Vec<(String, String)> {
    let statement = session.planner.state(&session.pipeline);
    let kept = Statements::default();
    let tx = Tx::new(
        session.client.transaction().await.expect("a transaction"),
        &kept,
    );
    let rows = answers(&tx, &statement).await;
    rows.iter()
        .map(|row| match &row[..] {
            [SqlValue::Text(key), SqlValue::Blob(value)] => (
                key.clone(),
                String::from_utf8(value.to_vec()).expect("text"),
            ),
            other => panic!("a state record of {other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn state_is_written_and_read() {
    let Some(database) = database().await else {
        return;
    };
    let mut session = Session::open(&database, "mine").await;
    let mut other = Session::open(&database, "other").await;
    // More records than one statement binds: the deletes of their keys and the inserts of their
    // rows each take several.
    let most = session.planner.dialect().max_params();
    let count = most + 5_000;
    let mut changes: Vec<StateChange> = (0..count)
        .map(|n| put(&format!("k{n:06}"), "first"))
        .collect();
    changes.push(StateChange::Delete("k000003".to_owned()));
    changes.push(put("k000004", "last"));
    let plan = session.planner.state_changes(&session.pipeline, &changes);
    assert!(plan.len() > 3, "{} statements", plan.len());
    assert!(plan.iter().all(|statement| statement.params.len() <= most));
    assert!(
        plan.iter()
            .any(|statement| statement.params.len() > most / 2)
    );
    let mut meta = session.meta(&[]);
    meta.state_delta = changes;
    session.commit(&meta).await;
    let mut others = other.meta(&[]);
    others.state_delta = vec![put("k000000", "theirs")];
    other.commit(&others).await;

    let rows = state_of(&mut session).await;
    assert_eq!(
        rows.len(),
        count - 1,
        "every key a put names but the one a delete removed"
    );
    assert_eq!(rows[0], ("k000000".to_owned(), "first".to_owned()));
    assert_eq!(rows[3], ("k000004".to_owned(), "last".to_owned()));
    assert_eq!(rows[rows.len() - 1].0, format!("k{:06}", count - 1));
    let theirs = state_of(&mut other).await;
    assert_eq!(theirs, [("k000000".to_owned(), "theirs".to_owned())]);
    replaced(&mut session, count).await;
}

/// A later commit replaces a record, deletes one and adds one.
async fn replaced(session: &mut Session, count: usize) {
    let mut meta = session.meta(&[]);
    meta.state_delta = vec![
        put("k000000", "second"),
        StateChange::Delete("k000001".to_owned()),
        put("new", "added"),
    ];
    session.commit(&meta).await;
    let rows = state_of(session).await;
    assert_eq!(rows.len(), count - 1);
    assert_eq!(rows[0], ("k000000".to_owned(), "second".to_owned()));
    assert_eq!(rows[1].0, "k000002");
    assert_eq!(rows[rows.len() - 1], ("new".to_owned(), "added".to_owned()));
}
