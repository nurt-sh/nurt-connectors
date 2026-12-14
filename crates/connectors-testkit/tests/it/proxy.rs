//! The proxy: what it forwards, where it cuts a connection or holds its bytes back, how it delays
//! them, and what it counts.

use std::pin::pin;
use std::time::{Duration, Instant};

use connectors_testkit::{Counts, Cut, Database, Held, Postgres, Proxy};
use futures_util::{SinkExt as _, StreamExt as _};
use rustls::{ClientConfig, RootCertStore};
use tokio::task::JoinHandle;
use tokio::time;
use tokio_postgres::config::SslMode;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Config, Error, NoTls, SimpleQueryMessage};
use tokio_postgres_rustls::MakeRustlsConnect;

/// The longest a test waits for the server to reach a state it sets up.
const PATIENCE: Duration = Duration::from_secs(60);

/// The name the server shows for the connections a test makes through a proxy.
const PROXIED: &str = "proxied";

fn config(database: &Database) -> Config {
    let mut config = Config::new();
    config
        .host(&database.host)
        .port(database.port)
        .dbname(&database.name)
        .user(&database.user)
        .password(&database.password)
        .application_name(PROXIED);
    config
}

async fn connect(database: &Database) -> Client {
    let (client, connection) = config(database)
        .connect(NoTls)
        .await
        .expect("a connection through the proxy");
    tokio::spawn(connection);
    client
}

/// A proxy before a new database, and a client of it through the proxy that made table `t`.
async fn proxied(postgres: &Postgres) -> (Database, Proxy, Client) {
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let client = connect(&proxy.database()).await;
    client
        .batch_execute("CREATE TABLE t (n integer)")
        .await
        .expect("the table is made");
    (database, proxy, client)
}

/// How many rows `t` holds, read past the proxy.
async fn rows(database: &Database) -> i64 {
    database
        .admin()
        .await
        .query_one("SELECT count(*) FROM t", &[])
        .await
        .expect("the rows are counted")
        .get(0)
}

/// Waits until the server holds no connection the proxy forwarded.
async fn gone(database: &Database) {
    let admin = database.admin().await;
    let gone = async {
        loop {
            let left: i64 = admin
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 \
                     AND datname = current_database()",
                    &[&PROXIED],
                )
                .await
                .expect("the activity is read")
                .get(0);
            if left == 0 {
                return;
            }
            time::sleep(Duration::from_millis(20)).await;
        }
    };
    time::timeout(PATIENCE, gone)
        .await
        .expect("the server ends the connections");
}

/// Copies `rows`, as text, into `t` through `client`; how many rows it copied.
async fn copy(client: &Client, rows: &'static [u8]) -> Result<u64, Error> {
    let sink = client
        .copy_in::<_, &'static [u8]>("COPY t FROM STDIN")
        .await?;
    let mut sink = pin!(sink);
    sink.send(rows).await?;
    sink.as_mut().finish().await
}

/// Waits until `held` holds a connection's messages.
async fn holding(held: &Held) {
    time::timeout(PATIENCE, held.taken())
        .await
        .expect("the proxy holds a connection's messages");
    assert!(held.held(), "a hold taken says it holds");
}

/// Waits until the server shows a `COPY` of a connection the proxy forwarded that waits for its
/// client, and has run for `age` or longer by the server's clock.
async fn waiting_inside_a_copy(database: &Database, age: &str) {
    let admin = database.admin().await;
    let waiting = async {
        loop {
            let copies: i64 = admin
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 \
                     AND datname = current_database() AND state = 'active' \
                     AND query LIKE 'COPY %' AND wait_event = 'ClientRead' \
                     AND clock_timestamp() - query_start >= $2::text::interval",
                    &[&PROXIED, &age],
                )
                .await
                .expect("the activity is read")
                .get(0);
            if copies > 0 {
                return;
            }
            time::sleep(Duration::from_millis(20)).await;
        }
    };
    time::timeout(PATIENCE, waiting)
        .await
        .expect("the server waits inside the COPY");
}

fn cut(result: Result<(), Error>) {
    let error = result.expect_err("the connection is cut");
    assert!(error.is_closed(), "{error}");
}

fn answered(messages: &[SimpleQueryMessage]) -> Vec<String> {
    messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_proxy_forwards_both_ways() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, proxy, client) = proxied(postgres).await;
    client
        .batch_execute("INSERT INTO t VALUES (1), (2)")
        .await
        .expect("the rows are inserted");
    let answer = client.simple_query("SELECT current_database()").await;
    assert_eq!(
        answered(&answer.expect("an answer")),
        [database.name.as_str()]
    );
    assert_eq!(rows(&database).await, 2);
    assert_eq!(proxy.database().name, database.name);
    assert_ne!(proxy.database().port, database.port);
}

#[tokio::test]
async fn a_cut_before_a_query_keeps_it_from_the_server() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, proxy, client) = proxied(postgres).await;
    client
        .batch_execute("BEGIN; INSERT INTO t VALUES (1)")
        .await
        .expect("the row is inserted");
    let armed = proxy.cut_when(Cut::Before("COMMIT"));
    cut(client.batch_execute("COMMIT").await);
    assert!(armed.fired());
    // Had the server been sent the commit, it would have run it before it ended the connection.
    gone(&database).await;
    assert_eq!(rows(&database).await, 0);
}

#[tokio::test]
async fn a_cut_after_a_query_is_sent_runs_it_and_returns_none_of_its_answer() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, proxy, client) = proxied(postgres).await;
    client
        .batch_execute("BEGIN; INSERT INTO t VALUES (1)")
        .await
        .expect("the row is inserted");
    let armed = proxy.cut_when(Cut::AfterSent("COMMIT"));
    cut(client.batch_execute("COMMIT").await);
    assert!(armed.fired());
    assert_eq!(rows(&database).await, 1, "the commit ran");
    // A cut is taken once: the next commit through the proxy is answered.
    let next = connect(&proxy.database()).await;
    next.batch_execute("BEGIN; INSERT INTO t VALUES (2); COMMIT")
        .await
        .expect("the next commit is answered");
    assert_eq!(rows(&database).await, 2);
}

#[tokio::test]
async fn a_cut_after_a_query_is_answered_returns_its_answer() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (_database, proxy, client) = proxied(postgres).await;
    let armed = proxy.cut_when(Cut::AfterAnswered("SELECT 42"));
    let other = client.simple_query("SELECT 41").await;
    assert_eq!(answered(&other.expect("an answer")), ["41"]);
    assert!(!armed.fired(), "a query the cut does not name took it");
    // Queries sent at once are answered in order, and the cut falls after the query it names.
    let (before, named, after) = tokio::join!(
        client.simple_query("SELECT 1"),
        client.simple_query("SELECT 42"),
        client.simple_query("SELECT 2"),
    );
    assert_eq!(answered(&before.expect("an answer")), ["1"]);
    assert_eq!(answered(&named.expect("an answer")), ["42"]);
    cut(after.map(drop));
    assert!(armed.fired());
}

/// A cut before a statement falls on its Parse too, as the extended protocol sends a statement of
/// parameters, and keeps it from the server; a cut after a statement is a simple query's alone.
#[tokio::test]
async fn a_cut_before_a_parse_keeps_its_statement_from_the_server() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, proxy, client) = proxied(postgres).await;
    let after = proxy.cut_when(Cut::AfterSent("INSERT INTO t VALUES ($1)"));
    let inserted = client
        .execute("INSERT INTO t VALUES ($1)", &[&7_i32])
        .await
        .expect("a statement a cut after does not take is answered");
    assert_eq!(inserted, 1);
    assert!(!after.fired(), "a Parse took a cut that falls after it");
    let armed = proxy.cut_when(Cut::Before("INSERT INTO t VALUES ($1)"));
    let refused = client.execute("INSERT INTO t VALUES ($1)", &[&8_i32]).await;
    cut(refused.map(drop));
    assert!(armed.fired(), "the cut fell on no Parse");
    gone(&database).await;
    assert_eq!(rows(&database).await, 1, "the server ran the cut statement");
}

#[tokio::test]
async fn a_cut_whose_query_never_comes_never_fires() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (_database, proxy, client) = proxied(postgres).await;
    let unmatched = proxy.cut_when(Cut::Before("COMMIT"));
    let answer = client.simple_query("SELECT 1").await;
    assert_eq!(answered(&answer.expect("an answer")), ["1"]);
    assert!(!unmatched.fired(), "a cut fired that no query took");
    // A cut armed in its place takes over: the first never fires, the second fires once taken.
    let replaced = proxy.cut_when(Cut::Before("SELECT 7"));
    let taken = proxy.cut_when(Cut::AfterAnswered("SELECT 8"));
    let seven = client.simple_query("SELECT 7").await;
    assert_eq!(answered(&seven.expect("an answer")), ["7"]);
    let eight = client.simple_query("SELECT 8").await;
    assert_eq!(answered(&eight.expect("an answer")), ["8"]);
    cut(client.batch_execute("SELECT 9").await);
    assert!(taken.fired());
    assert!(!replaced.fired(), "a cut armed again in its place fired");
    assert!(!unmatched.fired(), "a cut fired that no query took");
}

#[tokio::test]
async fn a_cut_after_a_copy_falls_on_the_query_it_names() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, proxy, client) = proxied(postgres).await;
    client.batch_execute("BEGIN").await.expect("a transaction");
    // The extended protocol's copy, which syncs before its data and again after it.
    for rows in [&b"1\n"[..], &b"2\n3\n"[..]] {
        let sink = client
            .copy_in::<_, &'static [u8]>("COPY t FROM STDIN")
            .await
            .expect("a copy");
        let mut sink = pin!(sink);
        sink.send(rows).await.expect("the rows are sent");
        sink.as_mut().finish().await.expect("the copy ends");
    }
    let armed = proxy.cut_when(Cut::AfterSent("COMMIT"));
    cut(client.batch_execute("COMMIT").await);
    assert!(armed.fired(), "the cut fell on no COMMIT");
    assert_eq!(rows(&database).await, 3, "the commit ran");
}

#[tokio::test]
async fn cut_now_ends_every_open_connection_and_no_later_one() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (_database, proxy, client) = proxied(postgres).await;
    let other = connect(&proxy.database()).await;
    proxy.cut_now();
    cut(client.batch_execute("SELECT 1").await);
    cut(other.batch_execute("SELECT 1").await);
    let later = connect(&proxy.database()).await;
    later
        .batch_execute("SELECT 1")
        .await
        .expect("a connection made after the cut is answered");
}

#[tokio::test]
async fn a_stalled_proxy_holds_every_byte_back() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, proxy, client) = proxied(postgres).await;
    proxy.stall(true);
    let inserting: JoinHandle<Result<(), Error>> =
        tokio::spawn(async move { client.batch_execute("INSERT INTO t VALUES (1)").await });
    time::sleep(Duration::from_millis(300)).await;
    assert!(
        !inserting.is_finished(),
        "a statement was answered while stalled"
    );
    assert_eq!(
        rows(&database).await,
        0,
        "the server was sent a statement while stalled"
    );
    proxy.stall(false);
    time::timeout(PATIENCE, inserting)
        .await
        .expect("the statement is answered")
        .expect("the task ends")
        .expect("the row is inserted");
    assert_eq!(rows(&database).await, 1);
}

#[tokio::test]
async fn a_held_copy_lands_nothing_until_released_and_holds_nothing_else() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, proxy, client) = proxied(postgres).await;
    let held = proxy.hold_copy();
    assert!(!held.held(), "a hold no COPY took holds a connection");
    let copying = tokio::spawn(async move {
        let copied = copy(&client, b"1\n2\n").await;
        (client, copied)
    });
    holding(&held).await;
    waiting_inside_a_copy(&database, "0 s").await;
    // Another connection is answered meanwhile, and a COPY on it is not held: the hold is taken
    // once.
    let other = connect(&proxy.database()).await;
    other
        .batch_execute("INSERT INTO t VALUES (7)")
        .await
        .expect("another connection's row is inserted");
    let others = copy(&other, b"8\n").await;
    assert_eq!(others.expect("another connection's COPY lands"), 1);
    assert_eq!(rows(&database).await, 2, "the held COPY's rows landed");
    assert!(!copying.is_finished(), "the held COPY was answered");
    held.release();
    let (client, copied) = time::timeout(PATIENCE, copying)
        .await
        .expect("the COPY is answered once released")
        .expect("the task ends");
    assert_eq!(copied.expect("the held COPY lands"), 2);
    // A COPY after the release is not held either.
    let again = copy(&client, b"3\n").await;
    assert_eq!(again.expect("the next COPY lands"), 1);
    assert_eq!(rows(&database).await, 5);
}

#[tokio::test]
async fn a_timeout_that_passes_on_a_held_copy_fails_that_copy_in_step() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, proxy, client) = proxied(postgres).await;
    client
        .batch_execute("SET statement_timeout = '1s'")
        .await
        .expect("the timeout is set");
    let held = proxy.hold_copy();
    let copying = tokio::spawn(async move {
        let copied = copy(&client, b"1\n").await;
        (client, copied)
    });
    holding(&held).await;
    // The server's clock of the statement is past its timeout, and it waits inside the COPY.
    waiting_inside_a_copy(&database, "1.5 s").await;
    held.release();
    let (client, copied) = time::timeout(PATIENCE, copying)
        .await
        .expect("the COPY is answered once released")
        .expect("the task ends");
    let error = copied.expect_err("the timeout fails the COPY");
    assert_eq!(error.code(), Some(&SqlState::QUERY_CANCELED), "{error}");
    // The answers stay in step with what the client asked: its next query is answered.
    let answer = client.simple_query("SELECT 1").await;
    assert_eq!(answered(&answer.expect("an answer")), ["1"]);
    assert_eq!(rows(&database).await, 0);
}

#[tokio::test]
async fn a_hold_no_copy_took_holds_nothing() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (_database, proxy, client) = proxied(postgres).await;
    let replaced = proxy.hold_copy();
    let row = client
        .query_one("SELECT $1::integer", &[&7_i32])
        .await
        .expect("a query of the extended protocol is answered");
    assert_eq!(row.get::<_, i32>(0), 7);
    client
        .batch_execute("INSERT INTO t VALUES (1)")
        .await
        .expect("a simple query is answered");
    assert!(!replaced.held(), "a hold no COPY took holds a connection");
    // A hold armed in its place takes the next COPY, and the first never does.
    let taken = proxy.hold_copy();
    let copying = tokio::spawn(async move { copy(&client, b"2\n").await });
    holding(&taken).await;
    assert!(
        !replaced.held(),
        "a hold armed again in its place held a COPY"
    );
    taken.release();
    let copied = time::timeout(PATIENCE, copying)
        .await
        .expect("the COPY is answered once released")
        .expect("the task ends");
    assert_eq!(copied.expect("the COPY lands"), 1);
}

/// A `COPY` whose data far outgrows what the sockets between the server and its client hold:
/// 50,000 lines of 1,000 bytes and a newline, some 50 MB, so the server waits to write it while
/// the proxy holds it back.
const COPIED: &str = "COPY (SELECT repeat('x', 1000) FROM generate_series(1, 50000)) TO STDOUT";

/// The bytes of [`COPIED`]'s data.
const COPIED_BYTES: usize = 50_000 * 1_001;

/// The bytes of a `COPY`'s data the proxy lets through before it holds the rest.
const LET_THROUGH: usize = 1 << 20;

/// A `COPY` of one line, `1`, of two bytes of data.
const ONE: &str = "COPY (SELECT 1) TO STDOUT";

/// Reads the whole of the `COPY ... TO STDOUT` `sql` through `client`: how many bytes of data it
/// read.
async fn copy_out(client: &Client, sql: &str) -> Result<usize, Error> {
    let stream = client.copy_out(sql).await?;
    let mut stream = pin!(stream);
    let mut read = 0;
    while let Some(chunk) = stream.next().await {
        read += chunk?.len();
    }
    Ok(read)
}

/// Waits until the server shows a `COPY` of a connection the proxy forwarded that waits to write
/// its data to its client.
async fn writing_inside_a_copy(database: &Database) {
    let admin = database.admin().await;
    let waiting = async {
        loop {
            let copies: i64 = admin
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 \
                     AND datname = current_database() AND state = 'active' \
                     AND query LIKE 'COPY %' AND wait_event = 'ClientWrite'",
                    &[&PROXIED],
                )
                .await
                .expect("the activity is read")
                .get(0);
            if copies > 0 {
                return;
            }
            time::sleep(Duration::from_millis(20)).await;
        }
    };
    time::timeout(PATIENCE, waiting)
        .await
        .expect("the server waits to write inside the COPY");
}

/// A hold of a `COPY ... TO STDOUT`'s data lets its first bytes through and holds the rest, so the
/// server waits to write, until it is released; it holds no other connection's, nor a later one.
#[tokio::test]
async fn a_held_copy_out_holds_its_data_past_its_first_bytes_until_released() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, proxy, client) = proxied(postgres).await;
    let held = proxy.hold_copy_out(LET_THROUGH);
    let copying = tokio::spawn(async move {
        let copied = copy_out(&client, COPIED).await;
        (client, copied)
    });
    holding(&held).await;
    writing_inside_a_copy(&database).await;
    let other = connect(&proxy.database()).await;
    let others = copy_out(&other, ONE).await;
    assert_eq!(others.expect("another connection's COPY is read"), 2);
    assert!(!copying.is_finished(), "the held COPY was read whole");
    held.release();
    let (client, copied) = time::timeout(PATIENCE, copying)
        .await
        .expect("the COPY is read once released")
        .expect("the task ends");
    assert_eq!(copied.expect("the held COPY is read"), COPIED_BYTES);
    let again = copy_out(&client, ONE).await;
    assert_eq!(again.expect("a COPY after the release is read"), 2);
}

/// The statement a test prepares while the proxy holds its answer.
const HELD: &str = "SELECT 'held'::text";

/// Waits until the server shows a connection the proxy forwarded idle after it ran `sql`: it
/// answered all it was sent, whatever the proxy holds back.
async fn idle_after(database: &Database, sql: &str) {
    let admin = database.admin().await;
    let idle = async {
        loop {
            let idle: i64 = admin
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 \
                     AND datname = current_database() AND state = 'idle' AND query = $2",
                    &[&PROXIED, &sql],
                )
                .await
                .expect("the activity is read")
                .get(0);
            if idle > 0 {
                return;
            }
            time::sleep(Duration::from_millis(20)).await;
        }
    };
    time::timeout(PATIENCE, idle)
        .await
        .expect("the server answers the statement");
}

#[tokio::test]
async fn held_answers_to_a_parse_come_once_released_and_no_others_are_held() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, proxy, client) = proxied(postgres).await;
    let held = proxy.hold_answers_to_parse();
    client
        .batch_execute("SELECT 1")
        .await
        .expect("a simple query, which sends no Parse, is answered");
    assert!(!held.held(), "a simple query took the hold");
    let preparing = tokio::spawn(async move {
        let prepared = client.prepare(HELD).await;
        (client, prepared)
    });
    holding(&held).await;
    // The server prepared the statement and waits for more, while its answer is held back.
    idle_after(&database, HELD).await;
    // Another connection is answered meanwhile, and a Parse on it is not held: the hold is taken
    // once.
    let other = connect(&proxy.database()).await;
    other
        .prepare("SELECT 2")
        .await
        .expect("another connection's statement is prepared");
    assert!(!preparing.is_finished(), "the held Parse was answered");
    held.release();
    let (client, prepared) = time::timeout(PATIENCE, preparing)
        .await
        .expect("the Parse is answered once released")
        .expect("the task ends");
    prepared.expect("the held statement is prepared");
    // A Parse after the release is not held either.
    client
        .prepare("SELECT 3")
        .await
        .expect("the next statement is prepared");
}

#[tokio::test]
async fn a_client_that_asks_for_tls_is_declined() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let tls = || {
        MakeRustlsConnect::new(
            ClientConfig::builder()
                .with_root_certificates(RootCertStore::empty())
                .with_no_client_auth(),
        )
    };
    let mut preferring = config(&proxy.database());
    preferring.ssl_mode(SslMode::Prefer);
    let (client, connection) = preferring
        .connect(tls())
        .await
        .expect("a client that prefers TLS goes on in the clear");
    tokio::spawn(connection);
    let ssl = client
        .simple_query("SELECT ssl::text FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
        .await
        .expect("an answer");
    assert_eq!(answered(&ssl), ["false"]);
    let mut requiring = config(&proxy.database());
    requiring.ssl_mode(SslMode::Require);
    assert!(
        requiring.connect(tls()).await.is_err(),
        "a client that requires TLS connected through the proxy"
    );
}

/// What the clients of `proxy` asked while `asking` ran, beside what it returned.
async fn asked<T>(proxy: &Proxy, asking: impl Future<Output = T>) -> (T, Counts) {
    let before = proxy.counts();
    let answer = asking.await;
    (answer, proxy.counts().since(before))
}

/// The counts of `trips` round trips, `statements` statements run and `parses` prepared.
const fn counts(trips: u64, statements: u64, parses: u64) -> Counts {
    Counts {
        trips,
        statements,
        parses,
    }
}

#[tokio::test]
async fn a_proxy_counts_the_trips_statements_and_parses_a_client_asks() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (_database, proxy, client) = proxied(postgres).await;
    let (simple, counted) = asked(&proxy, client.simple_query("SELECT 1")).await;
    assert_eq!(answered(&simple.expect("an answer")), ["1"]);
    assert_eq!(counted, counts(1, 1, 0), "a simple query");
    // A statement prepared once and run twice: a trip to prepare it, then one a run.
    let (prepared, counted) = asked(&proxy, client.prepare("SELECT $1::integer")).await;
    let prepared = prepared.expect("the statement is prepared");
    assert_eq!(counted, counts(1, 0, 1), "a preparation");
    for value in [7_i32, 8] {
        let (row, counted) = asked(&proxy, client.query_one(&prepared, &[&value])).await;
        assert_eq!(row.expect("a row").get::<_, i32>(0), value);
        assert_eq!(counted, counts(1, 1, 0), "a run of a prepared statement");
    }
    // Dropped, it is closed with a sync whose answer the client does not await, which counts for
    // nothing.
    drop(prepared);
    let (simple, counted) = asked(&proxy, client.simple_query("SELECT 2")).await;
    assert_eq!(answered(&simple.expect("an answer")), ["2"]);
    assert_eq!(counted, counts(1, 1, 0), "a close and a simple query");
    // A statement of text is prepared, then run: two trips.
    let (row, counted) = asked(&proxy, client.query_one("SELECT 3", &[])).await;
    assert_eq!(row.expect("a row").get::<_, i32>(0), 3);
    assert_eq!(counted, counts(2, 1, 1), "a statement of text");
    // A `COPY` of text is prepared, started, then sent its data and ended: three trips.
    let (copied, counted) = asked(&proxy, copy(&client, b"1\n2\n")).await;
    assert_eq!(copied.expect("the COPY lands"), 2);
    assert_eq!(counted, counts(3, 1, 1), "a COPY");
}

#[tokio::test]
async fn statements_sent_at_once_are_one_trip() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (_database, proxy, client) = proxied(postgres).await;
    let prepared = client
        .prepare("SELECT $1::integer")
        .await
        .expect("the statement is prepared");
    // Each request is queued as its future is first polled, which the join does for all three
    // before the client's connection, on this test's one thread, writes any of them.
    let sent = async {
        tokio::join!(
            client.simple_query("SELECT 1"),
            client.query_one(&prepared, &[&2_i32]),
            client.simple_query("SELECT 3"),
        )
    };
    let ((one, two, three), counted) = asked(&proxy, sent).await;
    assert_eq!(answered(&one.expect("an answer")), ["1"]);
    assert_eq!(two.expect("a row").get::<_, i32>(0), 2);
    assert_eq!(answered(&three.expect("an answer")), ["3"]);
    assert_eq!(counted, counts(1, 3, 0));
    // A trip ends once every answer is returned: the next statement is a trip of its own.
    let (simple, counted) = asked(&proxy, client.simple_query("SELECT 4")).await;
    assert_eq!(answered(&simple.expect("an answer")), ["4"]);
    assert_eq!(counted, counts(1, 1, 0));
}

#[tokio::test]
async fn a_delayed_proxy_holds_each_trip_back_for_its_delay_each_way() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    // Long beside a local trip, so only a lower bound is asserted of a delayed trip, and one of
    // an undelayed trip is far past what a loaded machine takes.
    let delay = Duration::from_secs(1);
    proxy.delay(delay);
    let client = connect(&proxy.database()).await;
    let started = Instant::now();
    let answer = client.simple_query("SELECT 1").await;
    assert_eq!(answered(&answer.expect("an answer")), ["1"]);
    let took = started.elapsed();
    assert!(
        took >= 2 * delay,
        "a trip took {took:?}, under twice the delay"
    );
    // Messages that arrive together are held together: three statements sent at once are one
    // trip, which the delay holds back.
    let started = Instant::now();
    let sent = async {
        tokio::join!(
            client.simple_query("SELECT 1"),
            client.simple_query("SELECT 2"),
            client.simple_query("SELECT 3"),
        )
    };
    let ((one, two, three), counted) = asked(&proxy, sent).await;
    let took = started.elapsed();
    for (answer, expected) in [(one, "1"), (two, "2"), (three, "3")] {
        assert_eq!(answered(&answer.expect("an answer")), [expected]);
    }
    assert_eq!(counted, counts(1, 3, 0));
    assert!(
        took >= 2 * delay,
        "a trip took {took:?}, under twice the delay"
    );
    // A connection made once the delay is taken away is not delayed; one made before still is.
    proxy.delay(Duration::ZERO);
    let undelayed = connect(&proxy.database()).await;
    let started = Instant::now();
    let answer = undelayed.simple_query("SELECT 1").await;
    assert_eq!(answered(&answer.expect("an answer")), ["1"]);
    let took = started.elapsed();
    assert!(
        took < delay,
        "a connection made without a delay took {took:?}"
    );
    let started = Instant::now();
    let answer = client.simple_query("SELECT 1").await;
    assert_eq!(answered(&answer.expect("an answer")), ["1"]);
    let took = started.elapsed();
    assert!(
        took >= 2 * delay,
        "a delayed connection's trip took {took:?}"
    );
}

#[tokio::test]
async fn a_delayed_proxy_still_cuts_and_holds() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    proxy.delay(Duration::from_millis(20));
    let client = connect(&proxy.database()).await;
    client
        .batch_execute("CREATE TABLE t (n integer)")
        .await
        .expect("the table is made");
    let held = proxy.hold_copy();
    let copying = tokio::spawn(async move {
        let copied = copy(&client, b"1\n").await;
        (client, copied)
    });
    holding(&held).await;
    waiting_inside_a_copy(&database, "0 s").await;
    held.release();
    let (client, copied) = time::timeout(PATIENCE, copying)
        .await
        .expect("the COPY is answered once released")
        .expect("the task ends");
    assert_eq!(copied.expect("the held COPY lands"), 1);
    client
        .batch_execute("BEGIN; INSERT INTO t VALUES (2)")
        .await
        .expect("the row is inserted");
    let armed = proxy.cut_when(Cut::Before("COMMIT"));
    cut(client.batch_execute("COMMIT").await);
    assert!(armed.fired());
    gone(&database).await;
    assert_eq!(rows(&database).await, 1);
}

/// The database a proxy stands in front of takes its superuser's connection through the proxy too,
/// as a bench's reads of a run it delays do.
#[tokio::test]
async fn a_database_through_a_proxy_takes_its_superuser_through_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let admin = proxy.database().admin().await;
    let (answer, counted) = asked(&proxy, admin.simple_query("SELECT current_database()")).await;
    assert_eq!(
        answered(&answer.expect("an answer")),
        [database.name.as_str()]
    );
    assert_eq!(counted, counts(1, 1, 0), "the query went through the proxy");
}
