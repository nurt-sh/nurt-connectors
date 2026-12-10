//! A checkpoint read under another ordering than it was written under: a key's or a cursor's
//! column whose type, typmod or collation changed since, within one connected source and between
//! two, is refused before any push, and never read past by the old ordering's text.
//!
//! Each test takes the ids it reads from a plan, never from a literal, so it reads the same
//! whatever an id carries beside its part.

use std::collections::BTreeMap;

use connectors_testkit::Postgres;
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::{
    ConnectorError, ConnectorErrorKind, Cursor, Partition, PartitionId, PartitionState, Push,
    ReadRequest, Source, SourceEvent, StreamState,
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

/// The partition a plan of `public`.`name` from empty state names, its only one.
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

/// State that names `id`, left at `position`, or done where there is none.
fn carried(id: &str, position: Option<&Value>) -> StreamState {
    let state = match position {
        Some(position) => PartitionState::Cursor(Cursor::encode(1, position).expect("a cursor")),
        None => PartitionState::Done,
    };
    let partitions: BTreeMap<PartitionId, PartitionState> =
        [(PartitionId::parse(id).expect("an id"), state)].into();
    StreamState {
        partitions,
        ..StreamState::default()
    }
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

/// Holds `error` to the refusal of a carried state written under another ordering of `columns`
/// of `public`.`table`, each named, as they now stand, `now`, its hint to reset the stream.
fn written_under_another_ordering(
    error: &ConnectorError,
    table: &str,
    columns: &[&str],
    now: &str,
) {
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some("partition_invalid"), "{error}");
    named_once(error, "public", table);
    let message = error.to_string();
    for column in columns {
        assert!(
            message.contains(&format!("\"{column}\"")),
            "{column} in {message}"
        );
    }
    assert!(message.contains(now), "{now} in {message}");
    assert_eq!(
        error.hint(),
        Some("reset the stream, so a new full read plans it again"),
        "{message}"
    );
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

/// A collation renamed since the source connected is the same collation, and a read past a value
/// of a cursor of it reads on; one renamed away, made again under its old name with another locale
/// and given to the column, is another, refused `stream_changed`, though it bears the name the
/// source found: a collation is compared by what it is, never by its name, and the refusal names
/// each one's provider and locale beside the name they share.
#[tokio::test]
async fn a_renamed_collation_passes_and_one_made_again_under_its_name_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE COLLATION mine (provider = icu, locale = 'en'); \
         CREATE TABLE notes (n bigint PRIMARY KEY, c text COLLATE mine NOT NULL); \
         INSERT INTO notes VALUES (1, 'a'), (2, 'B'), (3, 'c')",
        &["notes"],
    )
    .await;
    let settings = json!({"batch_rows": 1, "tables": {"public": {"notes": {"cursor": "c"}}}});
    let source = connected(&database, settings).await;
    let id = only(&*source, "notes").await;
    let past = json!({"value": "a"});
    database
        .execute("ALTER COLLATION mine RENAME TO theirs")
        .await;
    assert_eq!(
        rows(&*source, request("notes", &id, Some(&past))).await,
        [2, 3],
        "past a, the collation renamed"
    );
    database
        .execute(
            "CREATE COLLATION mine (provider = libc, locale = 'C'); \
             ALTER TABLE notes ALTER COLUMN c TYPE text COLLATE mine",
        )
        .await;
    let error = refused(
        &*source,
        request("notes", &id, Some(&past)),
        "past a under another collation of its name",
    )
    .await;
    assert_eq!(error.code(), Some("stream_changed"), "{error}");
    named_once(&error, "public", "notes");
    assert!(
        error.to_string().contains(
            "\"c\" changed collation, from public.mine (icu \"en\") to public.mine (libc \"C\")"
        ),
        "{error}"
    );
}

/// A composite column's type that gains an attribute since the source connected is no reason to
/// refuse a read that orders by other columns, its key's or its cursor's: the read reads the
/// table as it stands.
///
/// A key's composite type that gains one is refused, `stream_changed`, as a key whose type
/// changed.
#[tokio::test]
async fn a_composite_gaining_an_attribute_refuses_a_read_of_its_key_alone() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TYPE holder AS (a integer, b integer); \
         CREATE TYPE duo AS (a integer, b integer); \
         CREATE TABLE held (n bigint PRIMARY KEY, h holder); \
         CREATE TABLE marked (n bigint PRIMARY KEY, c bigint NOT NULL, h holder); \
         CREATE TABLE keyed (k duo PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO held VALUES (1, ROW(1, 1)), (2, ROW(2, 2)); \
         INSERT INTO marked VALUES (1, 10, ROW(1, 1)), (2, 20, ROW(2, 2)); \
         INSERT INTO keyed VALUES (ROW(1, 1), 1)",
        &["held", "marked", "keyed"],
    )
    .await;
    let settings = json!({"tables": {"public": {"marked": {"cursor": "c"}}}});
    let source = connected(&database, settings).await;
    let held = only(&*source, "held").await;
    let marked = only(&*source, "marked").await;
    let keyed = only(&*source, "keyed").await;
    assert_eq!(rows(&*source, request("held", &held, None)).await, [1, 2]);
    assert_eq!(
        rows(&*source, request("marked", &marked, None)).await,
        [1, 2]
    );
    database
        .execute(
            "ALTER TYPE holder ADD ATTRIBUTE e text; \
             ALTER TYPE duo ADD ATTRIBUTE e text",
        )
        .await;
    assert_eq!(
        rows(&*source, request("held", &held, None)).await,
        [1, 2],
        "the column's type gained an attribute"
    );
    assert_eq!(
        rows(&*source, request("marked", &marked, None)).await,
        [1, 2],
        "beside a cursor, the column's type gained an attribute"
    );
    let error = refused(
        &*source,
        request("keyed", &keyed, None),
        "the key's type gained an attribute",
    )
    .await;
    assert_eq!(error.code(), Some("stream_changed"), "{error}");
    named_once(&error, "public", "keyed");
    assert!(error.to_string().contains("\"k\" changed type"), "{error}");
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

/// A `timestamp` cursor column retyped to `timestamptz` between two connections, as a common
/// migration does, is refused at the plan of the state a read by the old type left: past the old
/// text, now read as UTC, a read would pass over the hour between UTC and the zone the values were
/// written in.
#[tokio::test]
async fn a_cursor_retyped_to_timestamptz_between_connections_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE stamps (n bigint PRIMARY KEY, c timestamp NOT NULL); \
         INSERT INTO stamps VALUES (1, '2024-01-10 11:30'), (2, '2024-01-10 12:00'), \
             (3, '2024-01-10 12:30'), (4, '2024-01-10 13:30')",
        &["stamps"],
    )
    .await;
    let settings = json!({"tables": {"public": {"stamps": {"cursor": "c"}}}});
    let source = connected(&database, settings.clone()).await;
    let id = only(&*source, "stamps").await;
    let past = json!({"value": "2024-01-10 12:00:00"});
    assert_eq!(
        rows(&*source, request("stamps", &id, Some(&past))).await,
        [3, 4]
    );
    database
        .execute(
            "ALTER TABLE stamps ALTER COLUMN c TYPE timestamptz \
             USING c AT TIME ZONE 'Europe/Warsaw'",
        )
        .await;
    let again = connected(&database, settings).await;
    match plan(&*again, "stamps", &carried(&id, Some(&past))).await {
        Ok(ids) => {
            let read = rows(&*again, request("stamps", &ids[0], Some(&past))).await;
            panic!("planned {ids:?} from timestamp's state, and read {read:?} past it");
        }
        Err(error) => {
            written_under_another_ordering(&error, "stamps", &["c"], "timestamp with time zone");
        }
    }
}

/// An `integer` cursor column retyped to `text` between two connections is refused at the plan of
/// the state the old type left: past `9` as text, a read would pass over `10` to `12`.
#[tokio::test]
async fn a_cursor_retyped_to_text_between_connections_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE counts (n bigint PRIMARY KEY, c integer NOT NULL); \
         INSERT INTO counts SELECT i, i FROM generate_series(1, 12) AS i",
        &["counts"],
    )
    .await;
    let settings = json!({"tables": {"public": {"counts": {"cursor": "c"}}}});
    let source = connected(&database, settings.clone()).await;
    let id = only(&*source, "counts").await;
    let past = json!({"value": "9"});
    assert_eq!(
        rows(&*source, request("counts", &id, Some(&past))).await,
        [10, 11, 12]
    );
    database
        .execute("ALTER TABLE counts ALTER COLUMN c TYPE text USING c::text")
        .await;
    let again = connected(&database, settings).await;
    match plan(&*again, "counts", &carried(&id, Some(&past))).await {
        Ok(ids) => {
            let read = rows(&*again, request("counts", &ids[0], Some(&past))).await;
            panic!("planned {ids:?} from integer's state, and read {read:?} past 9");
        }
        Err(error) => written_under_another_ordering(&error, "counts", &["c"], "text"),
    }
}

/// A cursor column whose collation changed between two connections is refused at the plan of the
/// state the old collation left: past `a` under `C`, a read would pass over `B`.
#[tokio::test]
async fn a_cursor_s_collation_changed_between_connections_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE tags (n bigint PRIMARY KEY, c text COLLATE \"en-x-icu\" NOT NULL); \
         INSERT INTO tags VALUES (1, 'a'), (2, 'B'), (3, 'c')",
        &["tags"],
    )
    .await;
    let settings = json!({"tables": {"public": {"tags": {"cursor": "c"}}}});
    let source = connected(&database, settings.clone()).await;
    let id = only(&*source, "tags").await;
    let past = json!({"value": "a"});
    assert_eq!(
        rows(&*source, request("tags", &id, Some(&past))).await,
        [2, 3]
    );
    database
        .execute("ALTER TABLE tags ALTER COLUMN c TYPE text COLLATE \"C\"")
        .await;
    let again = connected(&database, settings).await;
    match plan(&*again, "tags", &carried(&id, Some(&past))).await {
        Ok(ids) => {
            let read = rows(&*again, request("tags", &ids[0], Some(&past))).await;
            panic!("planned {ids:?} from en-x-icu's state, and read {read:?} past a");
        }
        Err(error) => written_under_another_ordering(&error, "tags", &["c"], "\"C\""),
    }
}

/// A range of a key resumed past a key, whose leading column was retyped from `integer` to `text`
/// between two connections, is refused at the plan of its state: past `9` as text, within the
/// range from `1`, a read would pass over `10` to `12`.
#[tokio::test]
async fn a_range_whose_lead_is_retyped_between_connections_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE ranked (k integer PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO ranked SELECT i, i FROM generate_series(1, 12) AS i",
        &["ranked"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let id = ranged(&only(&*source, "ranked").await, Some("1"), None);
    let past = json!({"key": ["9"]});
    assert_eq!(
        rows(&*source, request("ranked", &id, Some(&past))).await,
        [10, 11, 12]
    );
    database
        .execute("ALTER TABLE ranked ALTER COLUMN k TYPE text USING k::text")
        .await;
    let again = connected(&database, json!({})).await;
    match plan(&*again, "ranked", &carried(&id, Some(&past))).await {
        Ok(ids) => {
            let read = rows(&*again, request("ranked", &id, Some(&past))).await;
            panic!("planned {ids:?} from integer's state, and read {read:?} past 9");
        }
        Err(error) => written_under_another_ordering(&error, "ranked", &["k"], "text"),
    }
}

/// A range a full read finished, whose leading column's collation changed between two
/// connections, is refused at the plan of its state: the stretch of the key it leaves out under
/// `C` is not the stretch it read, and `D`, which it did not read, lies in it.
#[tokio::test]
async fn a_done_range_whose_lead_s_collation_changed_between_connections_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE words (k text COLLATE \"en-x-icu\" PRIMARY KEY, n bigint NOT NULL); \
         INSERT INTO words VALUES ('a', 1), ('B', 2), ('c', 3), ('D', 4)",
        &["words"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let done = ranged(&only(&*source, "words").await, None, Some("c"));
    assert_eq!(rows(&*source, request("words", &done, None)).await, [1, 2]);
    database
        .execute("ALTER TABLE words ALTER COLUMN k TYPE text COLLATE \"C\"")
        .await;
    let again = connected(&database, json!({})).await;
    match plan(&*again, "words", &carried(&done, None)).await {
        Ok(ids) => {
            let mut read = Vec::new();
            for id in ids.iter().filter(|id| **id != done) {
                read.extend(rows(&*again, request("words", id, None)).await);
            }
            panic!("planned {ids:?} beside the done {done}, and read {read:?} of the rest");
        }
        Err(error) => written_under_another_ordering(&error, "words", &["k"], "\"C\""),
    }
}
