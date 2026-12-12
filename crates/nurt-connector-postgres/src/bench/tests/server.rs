//! The source's statements and its split by a range size a bench names, against a server, the
//! testkit's, which these skip where none can run: what a bench's bare baseline sends, read back
//! as the server answers it, one message a row, and the plans the bench's factory makes.

use std::num::NonZeroU64;
use std::pin::pin;
use std::slice;

use bytes::Bytes;
use connectors_testkit::{Database, Postgres};
use futures_util::StreamExt as _;
use nurt_connector::{ConnectContext, PartitionId, SourceFactory, StreamName, StreamState};
use serde_json::{Value, json};
use tokio_postgres::{Client, NoTls};

use super::super::{RANGE_BYTES, Read, SET_BOUNDS, Statements, source_factory, statements};
use crate::connect::Dialer;
use crate::source::purpose;
use crate::types::{COPY_HEADER, COPY_TRAILER};
use crate::{PostgresSource, PostgresSourceConfig};

/// The rows of the table the tests read, keyed from 1.
const ROWS: i64 = 30_000;

/// The source's configuration of `database`, in the clear as its role, as a bench reaches it,
/// reading `public` alone.
fn config(database: &Database) -> Value {
    json!({
        "host": database.host,
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "mode": "disable" },
        "allow_plaintext": true,
        "schemas": ["public"],
    })
}

/// A client of `database` as its role, in the clear, which sets nothing of its session.
async fn bare(database: &Database) -> Client {
    let (client, connection) = tokio_postgres::Config::new()
        .host(&database.host)
        .port(database.port)
        .dbname(&database.name)
        .user(&database.user)
        .password(&database.password)
        .connect(NoTls)
        .await
        .unwrap_or_else(|error| panic!("the role connects: {}", database.said(&error)));
    tokio::spawn(connection);
    client
}

/// Makes `t` in `database` through `client`, its [`ROWS`] rows keyed by `k` from 1, vacuumed,
/// frozen and analysed before any read, autovacuum off for it: its bytes, as `pg_table_size`
/// counts them, which a split divides, and which no read of it changes after.
///
/// A table no vacuum has visited has no visibility map, and Postgres 19 makes one as a read
/// passes its pages, as 15 to 18 do not: its bytes would grow between two plans with a read
/// between them, and split it otherwise.
async fn table(client: &Client) -> u64 {
    client
        .batch_execute(
            "CREATE TABLE t (k bigint PRIMARY KEY, pad text) WITH (autovacuum_enabled = false); \
             INSERT INTO t SELECT i, repeat('x', 100) FROM generate_series(1, 30000) AS i",
        )
        .await
        .expect("the table");
    client
        .batch_execute("VACUUM (FREEZE, ANALYZE) t")
        .await
        .expect("the table settles");
    sized(client).await
}

/// The bytes of `t`, as `pg_table_size` counts them, its forks among them.
async fn sized(client: &Client) -> u64 {
    let size: i64 = client
        .query_one("SELECT pg_catalog.pg_table_size('public.t')", &[])
        .await
        .expect("its size")
        .get(0);
    u64::try_from(size).expect("a size")
}

/// The ids of the partitions a plan of `stream` from empty state names, of the source `factory`
/// connects to `database`.
async fn planned(
    factory: Box<dyn SourceFactory>,
    database: &Database,
    stream: &StreamName,
) -> Vec<PartitionId> {
    let source = factory
        .connect(config(database), ConnectContext::new())
        .await
        .expect("the source connects");
    let plan = source
        .plan(stream, &StreamState::default())
        .await
        .expect("a plan");
    plan.partitions
        .iter()
        .map(|partition| partition.id().clone())
        .collect()
}

/// The messages of `read`'s `COPY`, run bare through `client`: its bounds set, where it has some,
/// in a transaction of its own.
async fn copied(client: &mut Client, read: &Read) -> Vec<Bytes> {
    let tx = client.transaction().await.expect("a transaction");
    if let Some(bounds) = &read.bounds {
        tx.execute(SET_BOUNDS, &[bounds]).await.expect("the bounds");
    }
    let messages = tx.copy_out(read.copy.as_str()).await.expect("the copy");
    let mut messages = pin!(messages);
    let mut taken = Vec::new();
    while let Some(message) = messages.next().await {
        taken.push(message.expect("a message"));
    }
    tx.commit().await.expect("the read ends");
    taken
}

/// What `messages`, one binary `COPY`'s, hold: the first field of each tuple, which the source
/// selects as its key's text, and how many tuples each message holds; the first opens with the
/// header, which must be there, and a message that holds the trailer holds nothing after it.
fn held(messages: &[Bytes]) -> (Vec<String>, Vec<usize>) {
    let mut keys = Vec::new();
    let mut tuples = Vec::with_capacity(messages.len());
    for (place, message) in messages.iter().enumerate() {
        let mut rest: &[u8] = message;
        if place == 0 {
            rest = rest
                .strip_prefix(COPY_HEADER)
                .expect("the first message opens with the header");
        }
        let mut counted = 0;
        while let Some((fields, after)) = rest.split_first_chunk::<2>() {
            rest = after;
            let fields = i16::from_be_bytes(*fields);
            if fields == -1 {
                assert!(rest.is_empty(), "nothing follows the trailer");
                break;
            }
            for field in 0..fields {
                let (length, after) = rest.split_first_chunk::<4>().expect("a field's length");
                let length = usize::try_from(i32::from_be_bytes(*length)).expect("no null");
                let (value, after) = after.split_at(length);
                if field == 0 {
                    keys.push(String::from_utf8(value.to_vec()).expect("a key's text"));
                }
                rest = after;
            }
            counted += 1;
        }
        tuples.push(counted);
    }
    (keys, tuples)
}

/// Each setting a session of `client` set itself, by name, as the server shows it.
async fn set(client: &Client) -> Vec<(String, String)> {
    let rows = client
        .query(
            "SELECT name, setting FROM pg_catalog.pg_settings WHERE source = 'session' \
             ORDER BY name",
            &[],
        )
        .await
        .expect("the session's settings");
    rows.iter().map(|row| (row.get(0), row.get(1))).collect()
}

/// Runs each of `sent`'s reads bare through `client`, after its session's settings, which must
/// set what a session the source dials to `database` sets, holding the server to one message a
/// row, the header in the first and the trailer alone in the last: the keys they read, in order.
async fn read_bare(client: &mut Client, sent: &Statements, database: &Database) -> Vec<String> {
    client
        .batch_execute(&sent.session)
        .await
        .expect("the source's session");
    let configured: PostgresSourceConfig =
        serde_json::from_value(config(database)).expect("a configuration");
    let dialed = Dialer::new(&configured.connection)
        .expect("a dialer")
        .dial(&purpose())
        .await
        .expect("a session of the source's");
    let source = set(&dialed).await;
    assert_eq!(set(client).await, source, "the session is the source's");
    let checked = source
        .iter()
        .find(|(name, _)| name == "client_connection_check_interval");
    assert_eq!(
        checked.map(|(_, setting)| setting.as_str()),
        Some("5000"),
        "the source's session checks its client"
    );
    let mut keys = Vec::new();
    for read in &sent.reads {
        let messages = copied(client, read).await;
        let (read_keys, tuples) = held(&messages);
        assert_eq!(
            messages.last().map(AsRef::as_ref),
            Some(COPY_TRAILER),
            "the last message is the trailer alone"
        );
        let (last, rows) = tuples.split_last().expect("a message");
        assert_eq!(*last, 0, "the trailer's message holds no row");
        assert!(rows.iter().all(|held| *held == 1), "a message a row");
        assert_eq!(messages.len(), read_keys.len() + 1, "{}", read.partition);
        keys.extend(read_keys);
    }
    keys
}

/// Every key of `t`, in order, as the source reads its text.
fn every_key() -> Vec<String> {
    (1..=ROWS).map(|key| key.to_string()).collect()
}

#[tokio::test]
async fn a_plan_s_statements_run_bare_read_every_row_once_a_message_a_row() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut client = bare(&database).await;
    let size = table(&client).await;
    // Two and a half ranges' bytes, which a split reads in three, a fifth of the table from where
    // it would read two or four.
    let range_bytes = NonZeroU64::new(size * 2 / 5).expect("a table of some bytes");
    let sent = statements(&config(&database), range_bytes)
        .await
        .expect("the statements");
    assert_eq!(sent.reads.len(), 3, "{:?}", sent.reads);
    for read in &sent.reads {
        assert!(read.partition.as_str().starts_with("r:"), "{read:?}");
        assert!(read.bounds.is_some(), "{read:?}");
    }
    assert_eq!(read_bare(&mut client, &sent, &database).await, every_key());
    let named: Vec<PartitionId> = sent
        .reads
        .iter()
        .map(|read| read.partition.clone())
        .collect();
    let stream = &sent.reads[0].stream;
    assert_eq!(
        planned(source_factory(range_bytes), &database, stream).await,
        named,
        "the factory's source reads the ranges the statements read"
    );
    assert_eq!(sized(&client).await, size, "both plans split one table");
}

#[tokio::test]
async fn a_range_of_a_table_s_bytes_or_more_reads_it_whole_as_the_default_reads_a_small_one() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut client = bare(&database).await;
    let size = table(&client).await;
    assert!(size < RANGE_BYTES.get(), "a table the default reads whole");
    // Twice the table's bytes, which a split reads whole whatever the table's bytes do up to it.
    let whole = statements(
        &config(&database),
        NonZeroU64::new(2 * size).expect("some bytes"),
    )
    .await
    .expect("the statements");
    let [read] = whole.reads.as_slice() else {
        panic!("one read: {:?}", whole.reads);
    };
    assert!(read.partition.as_str().starts_with("whole:"), "{read:?}");
    assert_eq!(read.bounds, None);
    assert!(!read.copy.contains("nurt_bounds"), "{}", read.copy);
    let default = statements(&config(&database), RANGE_BYTES)
        .await
        .expect("the statements");
    assert_eq!(default, whole);
    assert_eq!(read_bare(&mut client, &whole, &database).await, every_key());
    let factories = [
        source_factory(NonZeroU64::MAX),
        nurt_connector::source_factory::<PostgresSource>(),
    ];
    for factory in factories {
        let plan = planned(factory, &database, &read.stream).await;
        assert_eq!(plan, slice::from_ref(&read.partition));
    }
    assert_eq!(sized(&client).await, size, "every plan reads one table");
}
