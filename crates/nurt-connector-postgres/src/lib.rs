//! A nurt connector for PostgreSQL.

#![forbid(unsafe_code)]

mod config;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the destination and the sources dial through this, in the changes that follow"
    )
)]
mod connect;

pub use config::{ChannelBinding, ConnectionConfig, Login, Timeouts, TlsConfig, TlsMode};
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the destination's session and writers use these, in the changes that follow"
    )
)]
mod destination;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the destination's statements and its binary COPY read this, in the changes that follow"
    )
)]
mod types;

pub use types::JsonColumn;
