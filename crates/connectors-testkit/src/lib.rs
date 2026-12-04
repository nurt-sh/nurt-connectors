//! A real Postgres for the tests of this repository's connectors.
//!
//! [`Postgres::shared`] gives a test the server of its process: a container started from the
//! container CLI, or the server `NURT_TEST_POSTGRES_URL` names. Each test takes a [`Database`] of
//! its own from it, and may reach it through a [`Proxy`] that cuts its connections.

#![forbid(unsafe_code)]

mod postgres;

pub use postgres::{Cut, Database, Login, Postgres, Proxy};
