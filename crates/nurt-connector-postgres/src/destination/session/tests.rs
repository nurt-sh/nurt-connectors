use std::collections::BTreeSet;
use std::fs;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use bytes::Bytes;
use connectors_testkit::{Database, Postgres as Server};
use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{self, SqlPlanner};
use nurt_connector::{
    CommitKey, Epoch, PipelineId, SchemaVersion, SegmentId, SegmentSet, StateChange, StateRecord,
    TablePath,
};
use serde_json::json;

use super::{Written, quoted};
use crate::connect::server_tests;
use crate::destination::database::run_all;
use crate::destination::dialect::Postgres;
use crate::destination::{PostgresDestination, PostgresDestinationConfig};

fn table(name: &str, generation: Option<u64>) -> TableRef {
    TableRef {
        path: TablePath::new([name]).expect("a table path"),
        name: name.into(),
        version: SchemaVersion(1),
        generation: generation.map(nurt_connector::GenerationId),
        merge: None,
    }
}

fn segments(ids: &[u64]) -> SegmentSet {
    let mut set = SegmentSet::new();
    for id in ids {
        set.insert(SegmentId(*id));
    }
    set
}

fn names(columns: &[&str]) -> BTreeSet<String> {
    columns.iter().map(|&name| name.to_owned()).collect()
}

#[test]
fn what_was_staged_is_noted_by_segment_table_and_generation() {
    let written = Written::default();
    let (plain, generated) = (table("t", None), table("t", Some(3)));
    written.note(&plain, SegmentId(1), ["a".to_owned(), "b".to_owned()]);
    written.note(&plain, SegmentId(1), ["c".to_owned()]);
    written.note(&plain, SegmentId(2), ["z".to_owned()]);
    written.note(&generated, SegmentId(1), ["g".to_owned()]);
    let first = written.of(&segments(&[1]));
    assert_eq!(first.len(), 2);
    assert_eq!(first[&("t".to_owned(), None)], names(&["a", "b", "c"]));
    assert_eq!(
        first[&("t".to_owned(), generated.generation)],
        names(&["g"])
    );
    let both = written.of(&segments(&[1, 2]));
    assert_eq!(both[&("t".to_owned(), None)], names(&["a", "b", "c", "z"]));
    assert_eq!(
        written.of(&segments(&[2]))[&("t".to_owned(), None)],
        names(&["z"])
    );
    assert!(written.of(&segments(&[3])).is_empty());
    assert!(written.of(&SegmentSet::new()).is_empty());
}

#[test]
fn a_forgotten_segment_is_no_longer_noted() {
    let written = Written::default();
    let plain = table("t", None);
    for segment in [1, 2, 3] {
        written.note(&plain, SegmentId(segment), [format!("c{segment}")]);
    }
    written.forget(&segments(&[1, 3]));
    let left = written.of(&segments(&[1, 2, 3]));
    assert_eq!(left[&("t".to_owned(), None)], names(&["c2"]));
    written.forget(&segments(&[2]));
    assert!(written.of(&segments(&[1, 2, 3])).is_empty());
}

#[test]
fn a_noted_set_is_shared_by_its_clones() {
    let written = Written::default();
    let shared = written.clone();
    shared.note(&table("t", None), SegmentId(1), ["a".to_owned()]);
    assert_eq!(written.of(&segments(&[1])).len(), 1);
}

#[test]
fn a_schema_is_quoted_as_one_identifier() {
    assert_eq!(quoted("public"), "\"public\"");
    assert_eq!(quoted("a\"b"), "\"a\"\"b\"");
}

fn configuration(database: &Database) -> PostgresDestinationConfig {
    serde_json::from_value(json!({
        "host": "localhost",
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "ca": fs::read_to_string(&database.ca).expect("the CA file") },
    }))
    .expect("a configuration")
}

async fn destination(database: &Database) -> PostgresDestination {
    PostgresDestination::connect(configuration(database), &ConnectContext::new())
        .await
        .expect("a destination")
}

fn context(pipeline: &str) -> OpenContext {
    OpenContext {
        pipeline: PipelineId::parse(pipeline).expect("a pipeline id"),
    }
}

/// Runs `statements` on a connection of its own, as another writer of the database would.
async fn plant(database: &Database, statements: &[sqlgen::Statement]) {
    let mut client = server_tests::connected(database).await;
    let tx = client.transaction().await.expect("a transaction");
    run_all(&tx, statements).await.expect("the statements run");
    tx.commit().await.expect("the plant commits");
}

#[tokio::test]
async fn an_open_answers_the_commit_that_landed_and_the_state() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let first = destination.open(&context("landed")).await.expect("an open");
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    let pipeline = PipelineId::parse("landed").expect("a pipeline id");
    let receipt = sqlgen::receipt(
        i64::try_from(first.epoch.0).expect("a small epoch"),
        3,
        1_700_000_000_123_456,
        11,
        13,
    );
    let put = |key: &str, value: &str| {
        StateChange::Put(StateRecord {
            key: key.to_owned(),
            value: Bytes::copy_from_slice(value.as_bytes()),
        })
    };
    let mut plan = vec![planner.land(&pipeline, &receipt)];
    plan.extend(planner.state_changes(&pipeline, &[put("cursor", "{\"at\":1}"), put("map", "[]")]));
    plant(&database, &plan).await;

    let second = destination
        .open(&context("landed"))
        .await
        .expect("a second open");
    assert_eq!(second.epoch, Epoch(first.epoch.0 + 1));
    assert_eq!(second.landed.as_ref(), Some(&receipt));
    let landed = second.landed.expect("a receipt");
    assert_eq!(
        landed.key,
        CommitKey {
            epoch: first.epoch,
            seq: 3
        }
    );
    assert_eq!(
        landed.committed_at,
        UNIX_EPOCH + Duration::from_micros(1_700_000_000_123_456)
    );
    assert_eq!((landed.rows, landed.bytes), (11, 13));
    let state: Vec<(String, Bytes)> = second
        .state
        .into_iter()
        .map(|record| (record.key, record.value))
        .collect();
    assert_eq!(
        state,
        [
            ("cursor".to_owned(), Bytes::from_static(b"{\"at\":1}")),
            ("map".to_owned(), Bytes::from_static(b"[]")),
        ]
    );
    let other = destination.open(&context("other")).await.expect("an open");
    assert!(other.landed.is_none() && other.state.is_empty());
}

#[tokio::test]
async fn a_discard_releases_a_table_whose_staging_is_gone() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    destination
        .open(&context("releasing"))
        .await
        .expect("an open");
    // An owner record that no create left a staging table for.
    server_tests::connected(&database)
        .await
        .batch_execute("INSERT INTO _nurt_owners (name, pipeline) VALUES ('ghost', 'releasing')")
        .await
        .expect("the record is planted");
    let mut recorded = destination
        .open(&context("releasing"))
        .await
        .expect("an open");
    assert_eq!(recorded.owned, [Arc::<str>::from("ghost")]);
    recorded
        .session
        .discard_staged()
        .await
        .expect("the discard");
    let released = destination
        .open(&context("releasing"))
        .await
        .expect("an open");
    assert!(released.owned.is_empty(), "{:?}", released.owned);
}
