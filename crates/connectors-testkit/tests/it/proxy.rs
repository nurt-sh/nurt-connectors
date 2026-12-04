//! The proxy: what it forwards, and where it cuts a connection or holds its bytes back.

use std::pin::pin;
use std::time::Duration;

use connectors_testkit::{Cut, Database, Postgres, Proxy};
use futures_util::SinkExt as _;
use rustls::{ClientConfig, RootCertStore};
use tokio::task::JoinHandle;
use tokio::time;
use tokio_postgres::config::SslMode;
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
