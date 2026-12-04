//! The pool: its size, and what it does with a connection that is dead, in a transaction or
//! stalled.

use std::time::Duration;

use connectors_testkit::{Database, Postgres};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
    sync::oneshot,
    time,
};

use super::{configuration, purpose, trusting};
use crate::connect::{Dialer, pool::Pool};

#[tokio::test]
async fn a_pool_hands_out_no_more_than_its_size() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 2.try_into().expect("two"));
    let first = pool.get().await.expect("a first");
    let _second = pool.get().await.expect("a second");
    let waiting = time::timeout(Duration::from_millis(300), pool.get()).await;
    assert!(waiting.is_err(), "a third connection was handed out");
    drop(first);
    let third = time::timeout(Duration::from_secs(10), pool.get())
        .await
        .expect("a place after one is dropped")
        .expect("a connection");
    third.query_one("SELECT 1", &[]).await.expect("an answer");
}

#[tokio::test]
async fn a_pool_does_not_hand_out_a_dead_connection() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    pool.get().await.expect("a connection").release().await;
    postgres.terminate(&database).await;
    let connection = pool.get().await.expect("a connection that answers");
    connection
        .query_one("SELECT 1", &[])
        .await
        .expect("an answer");
}

#[tokio::test]
async fn a_pool_hands_a_returned_connection_out_again() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    let first = pool.get().await.expect("a connection");
    let pid: i32 = first
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("a pid")
        .get(0);
    first.release().await;
    let second = pool.get().await.expect("a connection");
    let again: i32 = second
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("a pid")
        .get(0);
    assert_eq!(pid, again, "a returned connection was not kept");
}

async fn backend_pid(client: &tokio_postgres::Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .expect("a pid")
        .get(0)
}

#[tokio::test]
async fn a_dropped_connection_is_not_kept() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    let first = pool.get().await.expect("a connection");
    let pid = backend_pid(&first).await;
    drop(first);
    let second = pool.get().await.expect("a connection");
    assert_ne!(
        pid,
        backend_pid(&second).await,
        "a dropped connection was kept"
    );
}

#[tokio::test]
async fn a_connection_in_a_transaction_is_not_released() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    for statements in ["BEGIN", "BEGIN; SELECT 1/0"] {
        let first = pool.get().await.expect("a connection");
        let pid = backend_pid(&first).await;
        // The second ends in a failed transaction, which the driver reports as an error.
        first.batch_execute(statements).await.ok();
        first.release().await;
        let second = pool.get().await.expect("a connection");
        assert_ne!(pid, backend_pid(&second).await, "{statements}");
        second.release().await;
    }
}

/// How many transactions of `database` the server has counted as rolled back, read on a
/// connection of its own, whose first statement reads the counts afresh.
async fn rolled_back(database: &Database) -> i64 {
    database
        .admin()
        .await
        .query_one(
            "SELECT xact_rollback FROM pg_stat_database WHERE datname = current_database()",
            &[],
        )
        .await
        .expect("the database's counts")
        .get(0)
}

/// A release asks whether its connection is in a transaction without an error, so the server
/// logs no `ERROR` and counts no rollback for it: a busy pipeline releases one at every flush.
#[tokio::test]
async fn a_release_rolls_nothing_back() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    let before = rolled_back(&database).await;
    for _ in 0..3 {
        pool.get().await.expect("a connection").release().await;
    }
    // A rollback of the test's own, which the count must show: it is read once the server has
    // counted what the connection did.
    let connection = pool.get().await.expect("a connection");
    connection
        .batch_execute("BEGIN; ROLLBACK")
        .await
        .expect("a rollback");
    connection.release().await;
    // A backend counts what it did by the time it has ended, which this waits for.
    postgres.terminate(&database).await;
    assert_eq!(
        rolled_back(&database).await - before,
        1,
        "a release rolled a transaction back"
    );
}

#[tokio::test]
async fn a_cancelled_write_is_not_committed_by_the_next_holder() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .admin()
        .await
        .batch_execute(&format!(
            "CREATE TABLE written (id int); GRANT ALL ON written TO \"{}\"",
            database.user
        ))
        .await
        .expect("a table");
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    let (wrote, written) = oneshot::channel();
    let cancelled = tokio::spawn({
        let pool = pool.clone();
        async move {
            let connection = pool.get().await.expect("a connection");
            connection
                .batch_execute("BEGIN")
                .await
                .expect("a transaction");
            connection
                .batch_execute("INSERT INTO written VALUES (1)")
                .await
                .expect("a write");
            wrote.send(()).expect("the test waits for the write");
            // The batch that would end the transaction is never reached: the future is cancelled
            // where it waits, holding the connection.
            std::future::pending::<()>().await;
            connection.release().await;
        }
    });
    time::timeout(Duration::from_secs(30), written)
        .await
        .expect("the write ran in time")
        .expect("the write ran");
    cancelled.abort();
    let ended = cancelled.await.expect_err("the task was cancelled");
    assert!(ended.is_cancelled(), "{ended}");
    let next = pool.get().await.expect("a connection");
    // A COMMIT that finds a transaction open would commit the cancelled write.
    next.batch_execute("COMMIT").await.expect("a commit");
    let rows = database
        .admin()
        .await
        .query_one("SELECT count(*) FROM written", &[])
        .await
        .expect("a count");
    assert_eq!(
        rows.get::<_, i64>(0),
        0,
        "the cancelled write was committed"
    );
    next.release().await;
}

/// A server that accepts a login without a password and then never answers a thing.
async fn stalled() -> tokio_postgres::Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a listener");
    let port = listener.local_addr().expect("an address").port();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("a client");
        let mut length = [0_u8; 4];
        socket.read_exact(&mut length).await.expect("a startup");
        let size = usize::try_from(u32::from_be_bytes(length)).expect("a size");
        socket
            .read_exact(&mut vec![0_u8; size - 4])
            .await
            .expect("a startup");
        socket
            .write_all(&[b'R', 0, 0, 0, 8, 0, 0, 0, 0, b'Z', 0, 0, 0, 5, b'I'])
            .await
            .expect("a login");
        time::sleep(Duration::from_secs(60)).await;
    });
    let stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .expect("a stalled server");
    let mut config = tokio_postgres::Config::new();
    config
        .user("u")
        .ssl_mode(tokio_postgres::config::SslMode::Disable);
    let (client, connection) = config
        .connect_raw(stream, tokio_postgres::NoTls)
        .await
        .expect("a login");
    tokio::spawn(connection);
    client
}

#[tokio::test]
async fn a_pool_does_not_wait_on_an_idle_connection_that_never_answers() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut config = configuration(&database, "localhost", &trusting(&database));
    config.timeouts.connect = Duration::from_millis(500);
    let pool = Pool::new(
        Dialer::new(&config).expect("a dialer"),
        purpose(false),
        1.try_into().expect("one"),
    );
    pool.park(stalled().await);
    let started = time::Instant::now();
    let connection = pool.get().await.expect("a connection that answers");
    assert!(started.elapsed() < Duration::from_secs(10));
    connection
        .query_one("SELECT 1", &[])
        .await
        .expect("an answer");
}
