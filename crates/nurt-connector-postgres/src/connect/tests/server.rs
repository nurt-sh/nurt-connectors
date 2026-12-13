//! The tests of dialing that need a server: the testkit's, which they skip where none can run.

mod login;
mod pool;
mod scripted;
mod session;
mod tls;

use std::fs;
use std::time::Duration;

use connectors_testkit::Database;
use nurt_connector::ConnectorError;
use serde_json::{Value, json};
use tokio::task::JoinHandle;
use tokio::time;

use super::super::{Dialer, Purpose};
use crate::ConnectionConfig;

/// What a stub server came to, which it does within seconds or its client never reached it.
async fn ends<T>(stub: JoinHandle<T>) -> T {
    time::timeout(Duration::from_secs(10), stub)
        .await
        .expect("the stub's client reached it")
        .expect("the stub ends")
}

fn purpose(read_only: bool) -> Purpose {
    Purpose {
        application_name: "nurt-postgres-destination",
        search_path: "public".to_owned(),
        read_only,
        row_security: true,
    }
}

/// The configuration that reaches `database` as `host`, with `tls` and `login` merged in.
fn configuration(database: &Database, host: &str, tls: &Value) -> ConnectionConfig {
    serde_json::from_value(json!({
        "host": host,
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": tls,
    }))
    .expect("a configuration")
}

fn trusting(database: &Database) -> Value {
    json!({ "ca": fs::read_to_string(&database.ca).expect("the CA file") })
}

async fn dial(config: &ConnectionConfig) -> Result<tokio_postgres::Client, ConnectorError> {
    Dialer::new(config)?.dial(&purpose(false)).await
}

/// A connection of the role `database` made for a destination, over TLS that trusts the server.
pub(crate) async fn connected(database: &Database) -> tokio_postgres::Client {
    dial(&configuration(database, "localhost", &trusting(database)))
        .await
        .expect("a connection")
}

/// The configuration that reaches `database` in the clear, as a proxy before it reads it.
pub(crate) fn plain(database: &Database) -> ConnectionConfig {
    serde_json::from_value(json!({
        "host": database.host,
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "mode": "disable" },
        "allow_plaintext": true,
    }))
    .expect("a configuration")
}

/// A connection of the role `database` made for a destination, in the clear, as through a proxy.
pub(crate) async fn connected_plainly(database: &Database) -> tokio_postgres::Client {
    dial(&plain(database)).await.expect("a connection")
}
