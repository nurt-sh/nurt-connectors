//! A nurt connector for PostgreSQL.

#![forbid(unsafe_code)]

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the connection is dialled with `resolved`, which the next change adds"
    )
)]
mod config;

pub use config::{ChannelBinding, ConnectionConfig, Login, Timeouts, TlsConfig, TlsMode};
