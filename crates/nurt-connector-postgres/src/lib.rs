//! A nurt connector for PostgreSQL.

#![forbid(unsafe_code)]
#![cfg_attr(
    test,
    expect(
        clippy::disallowed_methods,
        reason = "a unit test may read a row with Row::get, whose panic fails the test as an \
                  expect would; the crate's own code reads with try_get, which clippy holds it \
                  to in the crate's build without its tests"
    )
)]

mod config;
mod connect;

#[cfg(feature = "bench")]
#[doc(hidden)]
pub mod bench;
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing;

pub use config::{ChannelBinding, ConnectionConfig, Login, Timeouts, TlsConfig, TlsMode};
mod destination;
mod source;
#[cfg(test)]
mod tests;
mod types;

pub use destination::{
    PostgresDestination, PostgresDestinationConfig, PostgresSession, PostgresWriter,
};
pub use source::{PostgresSource, PostgresSourceConfig, TableConfig};
pub use types::JsonColumn;
