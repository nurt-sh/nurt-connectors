//! The connector's tests that go through its public surface, its binaries among it, as the engine
//! does, against a real server.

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
mod commit;
mod faults;
mod loads;
mod placements;
// The secret scan spawns a binary that panics, built with `panicking` alone.
#[cfg(feature = "panicking")]
mod secrets;
mod session;
mod shipped;
mod soak;
mod source;
mod trips;
// The certify binary, which certification over the wire reaches, is built with `certify` alone.
#[cfg(feature = "certify")]
mod wire;
mod writer;

use std::fs;

use connectors_testkit::Database;
use serde_json::{Value, json};

/// The id the connector answers to, as a source and as a destination.
const ID: &str = "sh.nurt.postgres";

/// How many rows a table [`filled`] makes holds.
const FILLED_ROWS: u64 = 200_000;

/// What makes `table`, named as SQL names it, in a schema the test made: [`FILLED_ROWS`] rows of
/// 192 bytes of text each, which does not compress, filling its pages, analysed, so that a plan
/// splits it by their bytes, as it splits a user's table.
///
/// It takes 46 MiB of pages, as `pg_table_size` counts them, which a plan reads in two ranges, and
/// 38 MB of `COPY` in its bodies alone.
fn filled(table: &str) -> String {
    format!(
        "CREATE TABLE {table} (id bigint PRIMARY KEY, body text NOT NULL); \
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
