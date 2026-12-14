//! A server cut from its network of its own: both ends of a connection on it notice only by their
//! own probes and timeouts, as on a network gone silent, and a connection made once it speaks
//! again goes on.

use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres};
use tokio_postgres::{Client, Config, NoTls};

/// How long the test's client, and its backend, let data or a probe go unanswered: short, so the
/// test takes seconds.
const SILENCE: Duration = Duration::from_secs(3);

/// The longest either end may take to notice: [`SILENCE`] and the probes' second, on a loaded
/// machine.
const NOTICED_WITHIN: Duration = Duration::from_secs(20);

/// A client of `database`, its socket and its backend's giving up after [`SILENCE`].
async fn impatient(database: &Database) -> Client {
    let mut config = Config::new();
    config
        .host(&database.host)
        .port(database.port)
        .dbname(&database.name)
        .user(&database.user)
        .password(&database.password)
        .application_name("impatient")
        .keepalives_idle(Duration::from_secs(1))
        .keepalives_interval(Duration::from_secs(1))
        .keepalives_retries(2)
        .tcp_user_timeout(SILENCE);
    let (client, connection) = config.connect(NoTls).await.expect("a connection");
    tokio::spawn(connection);
    client
        .batch_execute(
            "SET tcp_keepalives_idle TO 1; SET tcp_keepalives_interval TO 1; \
             SET tcp_keepalives_count TO 2; SET tcp_user_timeout TO 3000",
        )
        .await
        .expect("the backend's end is set");
    client
}

/// The backends of the impatient client, as `admin`, through the published port, sees them.
async fn impatient_backends(admin: &Client) -> i64 {
    admin
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'impatient'",
            &[],
        )
        .await
        .expect("the activity is read")
        .get(0)
}

#[tokio::test]
async fn a_silenced_server_is_lost_to_both_ends_and_speaks_again() {
    let Some(postgres) = Postgres::silenceable().await else {
        return;
    };
    let database = postgres.database().await;
    let reached = postgres.on_its_network(&database).await;
    assert_ne!(reached.host, database.host, "its own address");
    let client = impatient(&reached).await;
    let admin = database.admin().await;
    assert_eq!(impatient_backends(&admin).await, 1);
    postgres.silence().await;
    let silenced = Instant::now();
    // The client writes and is never answered: its socket gives up.
    let lost = client.simple_query("SELECT 1").await;
    let noticed = silenced.elapsed();
    assert!(lost.is_err(), "a query on a silenced network was answered");
    assert!(
        noticed < NOTICED_WITHIN,
        "the client noticed after {noticed:?}"
    );
    // The backend, idle, probes the client and is never answered: the server ends it. The
    // published port is on another network, which the silence leaves as it is.
    while impatient_backends(&admin).await > 0 {
        assert!(
            silenced.elapsed() < NOTICED_WITHIN,
            "the backend outlived the silence by {NOTICED_WITHIN:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    postgres.speak().await;
    let again = impatient(&postgres.on_its_network(&database).await).await;
    again
        .simple_query("SELECT 1")
        .await
        .expect("a new connection, once it speaks again");
    postgres.remove().await;
}
