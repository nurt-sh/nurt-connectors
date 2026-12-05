//! The pool: its size, and what it does with a connection that is dead, returned after its
//! `COMMIT`, cancelled in a transaction or stalled.

use std::time::Duration;

use connectors_testkit::{Counts, Postgres, Proxy};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpListener,
    sync::oneshot,
    time,
};
use tokio_postgres::SimpleQueryMessage;

use super::{configuration, plain, purpose, trusting};
use crate::connect::Dialer;
use crate::connect::pool::{Pool, Pooled, commit};

/// Returns `connection` to its pool as a flush does: once a `COMMIT` its server answered.
async fn released(mut connection: Pooled) {
    let ticket = connection.ticket();
    let transaction = connection.transaction().await.expect("a transaction");
    let committed = commit(transaction, ticket)
        .await
        .expect("the commit is answered");
    connection.release(committed);
}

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
    released(pool.get().await.expect("a connection")).await;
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
    released(first).await;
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

/// Whether `connection` is in no transaction block, asked as the pool once asked it of a
/// connection it was handed back: a statement sent alone outside a block starts its own
/// transaction, at its own time, where one in an open block finds an earlier time, and one in an
/// aborted block is refused.
async fn outside_any_transaction(connection: &Pooled) -> bool {
    let probe = "SELECT pg_catalog.statement_timestamp() = pg_catalog.transaction_timestamp()";
    let Ok(answer) = connection.simple_query(probe).await else {
        return false;
    };
    answer.iter().any(|message| match message {
        SimpleQueryMessage::Row(row) => row.get(0) == Some("t"),
        _ => false,
    })
}

/// A `COMMIT` the server answered ends its transaction block, whether the transaction committed
/// or, an error having aborted it, rolled back: the connection is handed out again as it was
/// returned, in no transaction.
#[tokio::test]
async fn a_connection_returned_after_its_commit_is_in_no_transaction() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    for statement in ["SELECT 1", "SELECT 1/0"] {
        let mut first = pool.get().await.expect("a connection");
        let pid = backend_pid(&first).await;
        let ticket = first.ticket();
        let transaction = first.transaction().await.expect("a transaction");
        // The second fails, and its transaction is aborted.
        transaction.batch_execute(statement).await.ok();
        let committed = commit(transaction, ticket)
            .await
            .expect("the commit is answered");
        first.release(committed);
        let second = pool.get().await.expect("a connection");
        assert_eq!(pid, backend_pid(&second).await, "{statement}");
        assert!(outside_any_transaction(&second).await, "{statement}");
        released(second).await;
    }
}

/// A connection returned after its `COMMIT` is asked nothing more: the commit's answer said all
/// the pool needs.
#[tokio::test]
async fn a_release_asks_nothing_of_its_connection() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let pool = Pool::new(
        Dialer::new(&plain(&proxy.database())).expect("a dialer"),
        purpose(false),
        1.try_into().expect("one"),
    );
    let mut connection = pool.get().await.expect("a connection");
    let ticket = connection.ticket();
    let transaction = connection.transaction().await.expect("a transaction");
    let committed = commit(transaction, ticket)
        .await
        .expect("the commit is answered");
    let before = proxy.counts();
    connection.release(committed);
    // The pool's probe of the idle connection it hands out, alone.
    let again = pool.get().await.expect("a connection");
    let probed = Counts {
        trips: 1,
        statements: 1,
        parses: 0,
    };
    assert_eq!(proxy.counts().since(before), probed);
    assert!(outside_any_transaction(&again).await);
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
            drop(connection);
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

/// The answer to a `COMMIT` on one connection says nothing of another: released with it, the
/// other is ended, not handed out again.
#[tokio::test]
async fn a_connection_released_with_the_commit_of_another_is_ended() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 2.try_into().expect("two"));
    let mut committing = pool.get().await.expect("a connection");
    let other = pool.get().await.expect("a second connection");
    let pid = backend_pid(&other).await;
    let ticket = committing.ticket();
    let transaction = committing.transaction().await.expect("a transaction");
    let committed = commit(transaction, ticket)
        .await
        .expect("the commit is answered");
    other.release(committed);
    drop(committing);
    let next = pool.get().await.expect("a connection");
    assert_ne!(
        pid,
        backend_pid(&next).await,
        "a connection was released on another's commit"
    );
}

/// The statements a connection keeps prepared go back to the pool with it and come out with it
/// again, and end with it.
#[tokio::test]
async fn a_connection_keeps_its_statements_while_it_lives() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let dialer = Dialer::new(&configuration(&database, "localhost", &trusting(&database)))
        .expect("a dialer");
    let pool = Pool::new(dialer, purpose(false), 1.try_into().expect("one"));
    let sql = "SELECT 1::int8";
    let mut first = pool.get().await.expect("a connection");
    let (client, kept) = first.split();
    let statement = client
        .prepare(sql)
        .await
        .expect("the statement is prepared");
    kept.keep(sql, statement);
    released(first).await;
    let mut second = pool.get().await.expect("a connection");
    let (client, kept) = second.split();
    let statement = kept
        .get(sql)
        .expect("the statement came back with its connection");
    let row = client.query_one(&statement, &[]).await.expect("a row");
    assert_eq!(row.get::<_, i64>(0), 1);
    // Dropped, the connection ends, and its statements with it: the next is dialed afresh.
    drop((row, statement, second));
    let mut third = pool.get().await.expect("a connection");
    assert_eq!(third.split().1.count(), 0);
}
