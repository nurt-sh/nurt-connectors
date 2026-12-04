//! A real Postgres for the tests of this repository's connectors, and the probe their
//! certification reads a destination through.
//!
//! [`Postgres::shared`] gives a test the server of its process: a container started from the
//! container CLI, or the server `NURT_TEST_POSTGRES_URL` names. Each test takes a [`Database`] of
//! its own from it, and may reach it through a [`Proxy`] that cuts its connections. A
//! [`ReadingProbe`] reads back what a destination published, through its own read-back.

#![forbid(unsafe_code)]

mod certify;
mod postgres;

pub use certify::ReadingProbe;
pub use postgres::{Cut, Database, Login, Postgres, Proxy, Refused};
