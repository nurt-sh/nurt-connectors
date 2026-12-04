//! A nurt connector for PostgreSQL.

#![forbid(unsafe_code)]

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
mod types;

pub use destination::{
    PostgresDestination, PostgresDestinationConfig, PostgresSession, PostgresWriter,
};
pub use types::JsonColumn;
