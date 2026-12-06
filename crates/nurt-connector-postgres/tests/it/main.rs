//! The connector's tests that go through its public surface, its binaries among it, as the engine
//! does, against a real server.

#![forbid(unsafe_code)]

#[cfg(feature = "certify")]
mod certify;
mod commit;
mod faults;
mod loads;
mod placements;
mod retired;
// The secret scan spawns a binary that panics, built with `panicking` alone.
#[cfg(feature = "panicking")]
mod secrets;
mod session;
mod shipped;
mod soak;
mod trips;
// The certify binary, which certification over the wire reaches, is built with `certify` alone.
#[cfg(feature = "certify")]
mod wire;
mod writer;

use std::fs;

use connectors_testkit::Database;
use serde_json::{Value, json};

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
