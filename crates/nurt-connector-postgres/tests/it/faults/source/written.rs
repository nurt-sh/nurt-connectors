//! A writer beside the source's reads: rows inserted, updated and deleted, and keys moved from one
//! range to another, committed while a read of a range and a read by a cursor column run, and
//! between a read and its resumption. Each read is held to what the guide says of it, and no more
//! (`docs/connectors/postgres/source.md`, Reading a table):
//!
//! - each range is read in a transaction of its own, so its rows are as of its own snapshot, not
//!   one the table's ranges share: a row that stands, its key unchanged, is read once, as its
//!   range's snapshot holds it; one whose key changes meanwhile may be read in both its ranges, or
//!   in neither; one inserted meanwhile is read where its range is read after the insert, and one
//!   deleted meanwhile where its range was read before the delete;
//! - a read resumed past a key reads the rows whose key is greater, as the table stands;
//! - a read by a cursor column reads past the last value read: a row committed at or below it is
//!   never read, and one whose value grows past it is read again, as its new version.
//!
//! Each read is driven through a channel of one event, as the engine's reads are through theirs,
//! and held at a point, not for a time: once its first batch is taken, the read has its snapshot
//! and waits inside its `COPY` for the next to be taken, while the writer commits. Each table's
//! model is changed by the same writes as the table, so what each read must send is the model as
//! the read's snapshot saw it.

use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::RangeBounds;

use connectors_testkit::{Database, Postgres};
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::Int64Type;
use nurt_connector::{
    ConnectContext, ConnectorError, Cursor, Partition, PartitionId, Push, ReadRequest, Source,
    SourceEvent, StreamName, StreamState, partition_channel, source_factory,
};
use nurt_connector_postgres::PostgresSource;
use serde_json::{Value, json};
use tokio_postgres::Client;

use crate::config;

/// The key a plan's ranges of `t` meet at: the first range holds the keys below it, the second
/// the rest.
const SPLIT: i64 = 1_000;

/// A write of a table of a key and a number, `t`'s `k` and `n` or `events`' `n` and `v`, which
/// the table and its model take alike.
#[derive(Clone, Copy, Debug)]
enum Written {
    /// The row of this key inserted, its number the key.
    Inserted(i64),
    /// The number of the row of this key negated, its key unchanged.
    Negated(i64),
    /// The row of this key deleted.
    Deleted(i64),
    /// The row of the first key given the second, its number unchanged.
    Moved(i64, i64),
}

/// A table of a key and a number, its rows by key: `t`'s, `k` and `n`, or `events`', `n` and `v`.
type Model = BTreeMap<i64, i64>;

/// The rows `t` is made with: the keys 10 to 2,000 by tens, each its key as its number, half of
/// them below [`SPLIT`].
fn tens() -> Model {
    (1..=200).map(|row| (10 * row, 10 * row)).collect()
}

/// `model` with `writes` applied, in order.
fn applied(model: &Model, writes: &[Written]) -> Model {
    let mut model = model.clone();
    for write in writes {
        match *write {
            Written::Inserted(key) => {
                model.insert(key, key);
            }
            Written::Negated(key) => {
                let number = model.get_mut(&key).expect("a row the write negates");
                *number = -*number;
            }
            Written::Deleted(key) => {
                model.remove(&key).expect("a row the write deletes");
            }
            Written::Moved(from, to) => {
                let number = model.remove(&from).expect("a row the write moves");
                model.insert(to, number);
            }
        }
    }
    model
}

/// Commits `writes` to `table`, of the key `key` and the number `number`, in one transaction,
/// through `admin`.
async fn write(admin: &Client, (table, key, number): (&str, &str, &str), writes: &[Written]) {
    let mut sql = String::from("BEGIN;");
    for write in writes {
        let statement = match *write {
            Written::Inserted(row) => {
                format!(" INSERT INTO {table} ({key}, {number}) VALUES ({row}, {row});")
            }
            Written::Negated(row) => {
                format!(" UPDATE {table} SET {number} = -{number} WHERE {key} = {row};")
            }
            Written::Deleted(row) => format!(" DELETE FROM {table} WHERE {key} = {row};"),
            Written::Moved(from, to) => {
                format!(" UPDATE {table} SET {key} = {to} WHERE {key} = {from};")
            }
        };
        sql.push_str(&statement);
    }
    sql.push_str(" COMMIT");
    admin
        .batch_execute(&sql)
        .await
        .unwrap_or_else(|error| panic!("the writes are committed: {error}"));
}

/// The rows of `model` whose keys lie in `range`, in the key's order.
fn within(model: &Model, range: impl RangeBounds<i64>) -> Vec<(i64, i64)> {
    model
        .range(range)
        .map(|(key, number)| (*key, *number))
        .collect()
}

/// What a read came to, and every event it sent, in order.
struct Read {
    ended: Result<(), ConnectorError>,
    events: Vec<SourceEvent>,
}

impl Read {
    /// The values of the `bigint` columns `key` and `number` of each row the read pushed, in
    /// order; a panic where the read failed.
    #[track_caller]
    fn rows(&self, key: &str, number: &str) -> Vec<(i64, i64)> {
        if let Err(error) = &self.ended {
            panic!("the read failed: {error}");
        }
        let mut rows = Vec::new();
        for event in &self.events {
            let SourceEvent::Push(Push::Arrow(batch)) = event else {
                continue;
            };
            let column = |name: &str| {
                let column = batch.column_by_name(name);
                column
                    .unwrap_or_else(|| panic!("a column {name}"))
                    .as_primitive::<Int64Type>()
                    .clone()
            };
            let (keys, numbers) = (column(key), column(number));
            rows.extend(
                keys.values()
                    .iter()
                    .copied()
                    .zip(numbers.values().iter().copied()),
            );
        }
        rows
    }

    /// The cursor of the read's last event, a checkpoint, decoded as JSON; a panic where its last
    /// event is no checkpoint.
    #[track_caller]
    fn ended_at(&self) -> Value {
        match self.events.last() {
            Some(SourceEvent::Checkpoint { cursor, .. }) => {
                cursor.decode(1).expect("a cursor of the source's")
            }
            last => panic!("the read ended at no checkpoint: {last:?}"),
        }
    }
}

/// Reads `request` through `source` into a channel of one event, takes its first event, then
/// runs `meanwhile`, and only then takes the rest: what the read came to, and what `meanwhile`
/// did.
///
/// Once its first batch is taken, the read has its snapshot, and waits inside its `COPY` for the
/// channel while `meanwhile` runs.
async fn held_while<T>(
    source: &dyn Source,
    request: ReadRequest,
    meanwhile: impl Future<Output = T>,
) -> (Read, T) {
    let (sink, mut feed) = partition_channel(NonZeroUsize::MIN);
    let taking = async {
        let first = feed.recv().await.expect("a first event");
        assert!(
            matches!(first, SourceEvent::Push(Push::Arrow(_))),
            "a read's first event is a batch: {first:?}"
        );
        let done = meanwhile.await;
        let mut events = vec![first];
        while let Some(event) = feed.recv().await {
            events.push(event);
        }
        (events, done)
    };
    let (ended, (events, done)) = tokio::join!(source.read(request, sink), taking);
    (Read { ended, events }, done)
}

/// Reads `request` through `source` to its end, taking each event as it comes.
async fn read(source: &dyn Source, request: ReadRequest) -> Read {
    let (read, ()) = held_while(source, request, async {}).await;
    read
}

/// The source of `database` with `settings` merged into the connection's: two readers, as two
/// reads held at once need, in batches of ten rows.
async fn connected(database: &Database, settings: Value) -> Box<dyn Source> {
    let mut configured = config(database);
    configured["readers"] = json!(2);
    configured["batch_rows"] = json!(10);
    let (Value::Object(configured), Value::Object(settings)) = (&mut configured, settings) else {
        panic!("settings are an object");
    };
    configured.extend(settings);
    source_factory::<PostgresSource>()
        .connect(Value::Object(configured.clone()), ConnectContext::new())
        .await
        .expect("a source")
}

/// The stream of `public`.`name`.
fn stream(name: &str) -> StreamName {
    StreamName::with_namespace("public", name).expect("a stream name")
}

/// The id of the only partition a plan of `public`.`name` from empty state names.
async fn planned(source: &dyn Source, name: &str) -> String {
    let plan = source.plan(&stream(name), &StreamState::default()).await;
    let partitions = plan.expect("a plan").partitions;
    assert_eq!(partitions.len(), 1, "a plan of {name}: {partitions:?}");
    partitions[0].id().as_str().to_owned()
}

/// A read of the partition `id` of `public`.`name`, from `cursor`, or from its start.
fn request(name: &str, id: &str, cursor: Option<&Value>) -> ReadRequest {
    ReadRequest::new(
        stream(name),
        Partition::new(PartitionId::parse(id).expect("a partition id")),
        cursor.map(|cursor| Cursor::encode(1, cursor).expect("a cursor")),
    )
}

/// Makes `t`, keyed by `k`, of the rows [`tens`] gives, the role's; and the source of it: the ids
/// of the ranges of `t`'s key below [`SPLIT`] and from it, as the source writes them.
async fn ranged(database: &Database) -> (Box<dyn Source>, [String; 2]) {
    database
        .execute(&format!(
            "CREATE TABLE t (k bigint PRIMARY KEY, n bigint NOT NULL); \
             INSERT INTO t SELECT 10 * i, 10 * i FROM generate_series(1, 200) AS i; \
             ALTER TABLE t OWNER TO \"{}\"",
            database.user
        ))
        .await;
    let source = connected(database, json!({})).await;
    // A table this small is planned whole, under the tag every range of its key carries.
    let whole = planned(&*source, "t").await;
    let tag = whole
        .strip_prefix("whole:")
        .unwrap_or_else(|| panic!("a table read by its key is planned whole:<tag>: {whole}"));
    let ranges = [format!("r:{tag}::{SPLIT}"), format!("r:{tag}:{SPLIT}:")];
    (source, ranges)
}

/// The table `t`, of a key `k` and a number `n`.
const KEYED: (&str, &str, &str) = ("t", "k", "n");

/// The first writes, committed while the read of the range below [`SPLIT`] runs and before that
/// of the range from it begins: in each range a number changed, a row deleted and a row inserted,
/// and a key moved out of each into the other.
const FIRST: [Written; 8] = [
    Written::Negated(100),
    Written::Negated(1_500),
    Written::Deleted(200),
    Written::Deleted(1_600),
    Written::Inserted(5),
    Written::Inserted(2_005),
    Written::Moved(300, 1_305),
    Written::Moved(1_700, 705),
];

/// The second writes, committed while both reads run: as [`FIRST`], of other rows.
const SECOND: [Written; 8] = [
    Written::Negated(400),
    Written::Negated(1_400),
    Written::Deleted(500),
    Written::Deleted(1_800),
    Written::Inserted(15),
    Written::Inserted(2_015),
    Written::Moved(600, 1_605),
    Written::Moved(1_900, 805),
];

/// Two ranges of `t`, read each in a transaction of its own while a writer commits beside them:
/// the first read holds the table as it stood before every write, and the second as it stood
/// after the writes committed before it began, and before the rest.
///
/// So a row that stands, its key unchanged, is read once, its number as its range's snapshot holds
/// it; a key moved from the first range into the second before the second began is read in both,
/// and one moved the other way in neither; a row inserted meanwhile is read where its range is
/// read after the insert; and a row deleted meanwhile is read where its range was read before the
/// delete, and not where after.
#[tokio::test]
async fn each_range_reads_the_table_as_of_its_own_snapshot() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let (source, [below, above]) = ranged(&database).await;
    let admin = database.admin().await;
    let reading_above = async {
        write(&admin, KEYED, &FIRST).await;
        held_while(
            &*source,
            request("t", &above, None),
            write(&admin, KEYED, &SECOND),
        )
        .await
    };
    let (first, (second, ())) =
        held_while(&*source, request("t", &below, None), reading_above).await;
    let (first, second) = (first.rows("k", "n"), second.rows("k", "n"));
    let before = tens();
    let between = applied(&before, &FIRST);
    assert_eq!(
        first,
        within(&before, ..SPLIT),
        "the first range, as before every write"
    );
    assert_eq!(
        second,
        within(&between, SPLIT..),
        "the second range, as after the first writes"
    );
    // What the guide says of them, which the snapshots give.
    let read = |key: i64| {
        first
            .iter()
            .chain(&second)
            .filter(|(k, _)| *k == key)
            .count()
    };
    let fallen: Vec<i64> = FIRST.iter().chain(&SECOND).flat_map(unstood).collect();
    for key in before.keys() {
        if !fallen.contains(key) {
            assert_eq!(
                read(*key),
                1,
                "the row {key}, which stood, its key unchanged"
            );
        }
    }
    let moved = (read(300), read(1_305));
    assert_eq!(
        moved,
        (1, 1),
        "a key moved into the range read after: in both"
    );
    let moved = (read(1_700), read(705));
    assert_eq!(
        moved,
        (0, 0),
        "a key moved into the range read before: in neither"
    );
}

/// The keys of the rows `write` leaves no longer standing, as a delete does, or standing under
/// another key, as a move does, or inserts: the rows that do not stand, their keys unchanged.
fn unstood(write: &Written) -> Vec<i64> {
    match *write {
        Written::Negated(_) => Vec::new(),
        Written::Inserted(key) | Written::Deleted(key) => vec![key],
        Written::Moved(from, to) => vec![from, to],
    }
}

/// The key a read of the range below [`SPLIT`] resumes past.
const RESUMED_PAST: i64 = 500;

/// The writes committed between a read of the range below [`SPLIT`] and its resumption past
/// [`RESUMED_PAST`]: a number changed and a row inserted on each side of that key, a row deleted
/// past it, a key moved past it from before it, and one moved before it from past it.
const BETWEEN: [Written; 7] = [
    Written::Negated(400),
    Written::Negated(700),
    Written::Inserted(405),
    Written::Inserted(505),
    Written::Deleted(800),
    Written::Moved(450, 905),
    Written::Moved(950, 455),
];

/// A read of a range resumed past a key, after a writer committed beside it, reads the rows of
/// the range whose key is greater, as the table stands: a row written before the key is never
/// read, one written past it is read as it is now, and a key moved past it is read again.
#[tokio::test]
async fn a_resumed_range_reads_past_its_key_as_the_table_stands() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let (source, [below, _]) = ranged(&database).await;
    let admin = database.admin().await;
    write(&admin, KEYED, &BETWEEN).await;
    let past = json!({"key": [RESUMED_PAST.to_string()]});
    let resumed = read(&*source, request("t", &below, Some(&past))).await;
    let now = applied(&tens(), &BETWEEN);
    assert_eq!(
        resumed.rows("k", "n"),
        within(&now, RESUMED_PAST + 1..SPLIT),
        "the rows past the key, as the table stands"
    );
}

/// The table `events`, of a key `n` and a cursor column `v`.
const EVENTS: (&str, &str, &str) = ("events", "n", "v");

/// The writes committed while a read of `events` by its cursor column `v` runs, each named by the
/// row's value: a row inserted below every value and one above, a value grown past the last the
/// read reads, a row's key changed, its value not, and a row deleted.
const BESIDE: [Written; 5] = [
    Written::Inserted(-5),
    Written::Inserted(2_000),
    Written::Moved(500, 3_000),
    Written::Negated(600),
    Written::Deleted(700),
];

/// A read by a cursor column holds the table as its snapshot does, whatever a writer commits
/// beside it, and ends at the last value it read; the next read, past that value, reads the rows
/// whose value is greater as the table stands: a row committed at or below the value is never
/// read, one whose value grew past it is read again as its new version, and one deleted is not.
///
/// `events` is keyed by `n` and read by `v`: the model's key is `v`, the cursor's value, and its
/// number `n`, so a write moves a value, never a key.
#[tokio::test]
async fn a_cursor_read_reads_past_its_value_as_the_table_stands() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute(&format!(
            "CREATE TABLE events (n bigint PRIMARY KEY, v bigint NOT NULL); \
             INSERT INTO events SELECT i, 10 * i FROM generate_series(1, 100) AS i; \
             ALTER TABLE events OWNER TO \"{}\"",
            database.user
        ))
        .await;
    let settings = json!({"tables": {"public": {"events": {"cursor": "v"}}}});
    let source = connected(&database, settings).await;
    let id = planned(&*source, "events").await;
    let admin = database.admin().await;
    // By value, each row's `v` and `n`.
    let before: Model = (1..=100).map(|row| (10 * row, row)).collect();
    let by_value = (EVENTS.0, EVENTS.2, EVENTS.1);
    let (first, ()) = held_while(
        &*source,
        request("events", &id, None),
        write(&admin, by_value, &BESIDE),
    )
    .await;
    assert_eq!(
        first.rows("v", "n"),
        within(&before, ..),
        "the read, as before every write"
    );
    assert_eq!(
        first.ended_at(),
        json!({"value": "1000"}),
        "where the read ends"
    );
    let past = first.ended_at();
    let next = read(&*source, request("events", &id, Some(&past))).await;
    let now = applied(&before, &BESIDE);
    assert_eq!(
        next.rows("v", "n"),
        within(&now, 1_001..),
        "the rows past the last value read, as the table stands"
    );
    assert_eq!(
        next.ended_at(),
        json!({"value": "3000"}),
        "where the next read ends"
    );
}
