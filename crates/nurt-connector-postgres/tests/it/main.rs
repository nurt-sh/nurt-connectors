//! The connector's tests that go through its public surface, its binaries among it, as the engine
//! does, against a real server.
//!
//! Each role's own tests are in its module, `destination` and `source`. The modules beside them
//! are those that shared configuration selects by name, each holding what it holds of either
//! role (`CONTRIBUTING.md`, Layout): certification in process (`certify`) and over the wire
//! (`wire`), the secret scan (`secrets`), the fault tests (`faults`), the soak (`soak`) and the
//! check of the shipped binaries (`shipped`). What the tests of both roles use is here.

#![forbid(unsafe_code)]
#![allow(
    clippy::unwrap_used,
    reason = "every function of this crate is test code, which may unwrap (STYLE.md, Tests): \
              clippy.toml's allow-unwrap-in-tests lets a #[test] function and a #[cfg(test)] \
              module unwrap, and no helper here is either"
)]
#![expect(
    clippy::disallowed_methods,
    reason = "a test may read a row with Row::get, whose panic fails the test as an expect would"
)]

#[cfg(feature = "certify")]
mod certify;
mod destination;
mod faults;
// The secret scan spawns a binary that panics, built with `panicking` alone.
#[cfg(feature = "panicking")]
mod secrets;
mod shipped;
mod soak;
mod source;
// The certify binary, which certification over the wire reaches, is built with `certify` alone.
#[cfg(feature = "certify")]
mod wire;

use std::fs;
use std::future::IntoFuture;
use std::time::Duration;

use connectors_testkit::Database;
use nurt::{Host, Outcome, PipelineBuilder, RunStatus};
use serde_json::{Value, json};
use tempfile::TempDir;

/// The id the connector answers to, as a source and as a destination.
const ID: &str = "sh.nurt.postgres";

/// The shipped binary, as the test build builds it, which serves both roles.
const SHIPPED: &str = env!("CARGO_BIN_EXE_nurt-connector-postgres");

/// A directory holding the shipped binary alone, under the name a host finds it by: a copy of one
/// name, where the build's output links it under a second, among other binaries.
fn found() -> TempDir {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let copy = directory.path().join("nurt-connector-postgres");
    fs::copy(SHIPPED, copy).expect("the binary is copied");
    directory
}

/// `work`, which must end within two minutes.
///
/// A run computes on its host's pool, beyond the test's runtime, so each wait is bounded on the
/// real clock.
async fn within<F: IntoFuture>(work: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(120), work)
        .await
        .expect("it ends within two minutes")
}

/// Builds `builder` on `host`, and runs the pipeline once to its end.
async fn run(host: &Host, builder: PipelineBuilder) -> Outcome {
    let pipeline = within(builder.build(host))
        .await
        .expect("the pipeline builds");
    within(pipeline.start()).await
}

/// `outcome`, of a run that succeeded.
fn succeeded(outcome: Outcome) -> Outcome {
    assert_eq!(
        outcome.status(),
        RunStatus::Succeeded,
        "{:?}",
        outcome.error
    );
    outcome
}

/// How many rows a table [`filled`] makes holds.
const FILLED_ROWS: u64 = 200_000;

/// What makes `table`, named as SQL names it, in a schema the test made: [`FILLED_ROWS`] rows of
/// 192 bytes of text each, which does not compress, filling its pages, analysed, and never again
/// by autovacuum, so that a plan splits it by their bytes, as it splits a user's table, at the
/// same keys each time.
///
/// It takes 46 MiB of pages, as `pg_table_size` counts them, which a plan reads in two ranges, and
/// 38 MB of `COPY` in its bodies alone.
///
/// A plan splits at bounds of the histogram of the table's key, which an `ANALYZE` draws from
/// 30,000 rows sampled at random. The analysis here runs in the inserts' transaction, whose rows
/// count as changed once it commits, so autovacuum would analyse the table again at a time of its
/// own within its minute's nap, and a plan after it would split the table at other keys than one
/// before.
fn filled(table: &str) -> String {
    format!(
        "CREATE TABLE {table} (id bigint PRIMARY KEY, body text NOT NULL) \
             WITH (autovacuum_enabled = false); \
         INSERT INTO {table} SELECT i, repeat(md5(i::text), 6) \
             FROM generate_series(1, {FILLED_ROWS}) AS i; \
         ANALYZE {table}"
    )
}

/// The destination's configuration for `database`: its five fields, the CA that signed the
/// server's certificate as PEM text, and the defaults.
fn config(database: &Database) -> Value {
    json!({
        "host": "localhost",
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "ca": fs::read_to_string(&database.ca).expect("the CA file") },
    })
}

/// The configuration of a destination that reaches `database` over TLS through a proxy that ends
/// TLS itself and passes the login through, as `Proxy::terminating` gives it: at the proxy's
/// address, trusting the proxy's CA, with channel binding disabled, as the guide says such a
/// proxy needs: it is a man in the middle by construction, and a login bound to its certificate
/// the server refuses.
fn terminated(database: &Database) -> Value {
    json!({
        "host": database.host,
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "ca": fs::read_to_string(&database.ca).expect("the proxy's CA file") },
        "login": { "channel_binding": "disable" },
    })
}

/// The configuration of a destination that reaches `database` in the clear, as a proxy reads it.
fn plain(database: &Database) -> Value {
    json!({
        "host": database.host,
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "mode": "disable" },
        "allow_plaintext": true,
    })
}
