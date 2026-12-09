//! A checkpoint read under another ordering than it was written under: a key's or a cursor's
//! column whose collation changed since the source connected is refused before any push, and
//! never read past by the old ordering's text.
//!
//! Each test takes the ids it reads from a plan, never from a literal, so it reads the same
//! whatever an id carries beside its part.

use connectors_testkit::Postgres;
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::{
    ConnectorError, Cursor, Partition, PartitionId, Push, ReadRequest, Source, SourceEvent,
    StreamState,
};
use serde_json::{Value, json};

use super::{Read, connected, given, named_once, numbers, range, read, stream};

/// The ids a plan of `public`.`name` from `state` names, or its refusal.
async fn plan(
    source: &dyn Source,
    name: &str,
    state: &StreamState,
) -> Result<Vec<String>, ConnectorError> {
    let plan = source.plan(&stream("public", name), state).await?;
    Ok(plan
        .partitions
        .iter()
        .map(|partition| partition.id().as_str().to_owned())
        .collect())
}

/// The one partition a plan of `public`.`name` from empty state names.
async fn only(source: &dyn Source, name: &str) -> String {
    let ids = plan(source, name, &StreamState::default())
        .await
        .unwrap_or_else(|error| panic!("a plan of {name}: {error}"));
    let [id] = ids.as_slice() else {
        panic!("one partition of {name}: {ids:?}");
    };
    id.clone()
}

/// The id of the range from `low` to `high` of a table whose plan from empty state names `whole`
/// as `planned`, with what that id carries beside `whole`, where it carries anything.
fn ranged(planned: &str, low: Option<&str>, high: Option<&str>) -> String {
    let bare = range(low, high);
    match planned.strip_prefix("whole:") {
        Some(tag) => format!("r:{tag}:{}", &bare["r:".len()..]),
        None => bare,
    }
}

/// A read of the partition `id` of `public`.`name` from `position`, or from its start.
fn request(name: &str, id: &str, position: Option<&Value>) -> ReadRequest {
    ReadRequest::new(
        stream("public", name),
        Partition::new(PartitionId::parse(id).expect("a partition id")),
        position.map(|position| Cursor::encode(1, position).expect("a cursor")),
    )
}

/// The `n` of the rows `read` pushed, its checkpoints left out.
fn pushed(read: &Read) -> Vec<i64> {
    let batches: Vec<RecordBatch> = read
        .events
        .iter()
        .filter_map(|event| match event {
            SourceEvent::Push(Push::Arrow(batch)) => Some(batch.clone()),
            _ => None,
        })
        .collect();
    numbers(&batches)
}

/// The rows `request` reads, by `source`, which reads them all.
async fn rows(source: &dyn Source, request: ReadRequest) -> Vec<i64> {
    let read = read(source, request).await;
    if let Err(error) = &read.ended {
        panic!("the read failed: {error}");
    }
    pushed(&read)
}

/// The refusal of `request`, read by `source` after `what` changed, before any push; where the
/// read reads instead, the test fails naming the rows it read, which the refusal holds off.
async fn refused(source: &dyn Source, request: ReadRequest, what: &str) -> ConnectorError {
    let read = read(source, request).await;
    assert!(
        read.ended.is_err(),
        "{what}, a read resumed and read {:?}",
        pushed(&read)
    );
    read.refused()
}

/// A `text` cursor column whose collation changed since the source connected, as from a
/// linguistic one to `C`, is refused, `stream_changed`, as a retyped one is: past `a`, `C` would
/// read `c` alone and pass `B` over, which the old order put after `a`.
#[tokio::test]
async fn a_cursor_s_collation_changed_since_connect_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE notes (n bigint PRIMARY KEY, c text COLLATE \"en-x-icu\" NOT NULL); \
         INSERT INTO notes VALUES (1, 'a'), (2, 'B'), (3, 'c')",
        &["notes"],
    )
    .await;
    let settings = json!({"batch_rows": 1, "tables": {"public": {"notes": {"cursor": "c"}}}});
    let source = connected(&database, settings).await;
    let id = only(&*source, "notes").await;
    let past = json!({"value": "a"});
    assert_eq!(
        rows(&*source, request("notes", &id, Some(&past))).await,
        [2, 3]
    );
    database
        .execute("ALTER TABLE notes ALTER COLUMN c TYPE text COLLATE \"C\"")
        .await;
    let error = refused(
        &*source,
        request("notes", &id, Some(&past)),
        "past a under C",
    )
    .await;
    assert_eq!(error.code(), Some("stream_changed"), "{error}");
    named_once(&error, "public", "notes");
    assert!(
        error.to_string().contains("\"c\" changed collation"),
        "{error}"
    );
}

/// A `text` key whose collation changed since the source connected is refused, `stream_changed`,
/// for a range resumed past a key: past `a`, `C` would read `c` alone of `a B c D`.
#[tokio::test]
async fn a_key_s_collation_changed_since_connect_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE keys (k text COLLATE \"en-x-icu\" PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO keys VALUES ('a', 1), ('B', 2), ('c', 3), ('D', 4)",
        &["keys"],
    )
    .await;
    let source = connected(&database, json!({"batch_rows": 1})).await;
    let id = ranged(&only(&*source, "keys").await, None, Some("z"));
    let past = json!({"key": ["a"]});
    assert_eq!(
        rows(&*source, request("keys", &id, Some(&past))).await,
        [2, 3, 4]
    );
    database
        .execute("ALTER TABLE keys ALTER COLUMN k TYPE text COLLATE \"C\"")
        .await;
    let error = refused(
        &*source,
        request("keys", &id, Some(&past)),
        "past a under C",
    )
    .await;
    assert_eq!(error.code(), Some("stream_changed"), "{error}");
    named_once(&error, "public", "keys");
    assert!(
        error.to_string().contains("\"k\" changed collation"),
        "{error}"
    );
}
