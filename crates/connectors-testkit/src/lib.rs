//! A real Postgres for the tests of this repository's connectors, and their certification in each
//! placement.
//!
//! [`Postgres::shared`] gives a test the server of its process: a container started from the
//! container CLI, or the server `NURT_TEST_POSTGRES_URL` names. Each test takes a [`Database`] of
//! its own from it, and may reach it through a [`Proxy`] that cuts its connections. A test that
//! restarts its server starts one of its own, [`Postgres::dedicated`].
//! [`certify`] reaches a connector to certify: a [`ReadingProbe`](certify::ReadingProbe) reads
//! back what a destination published in process, [`certify::spawned`] spawns a connector's binary
//! as a host does, and [`certify::listening`] starts one listening over mutual TLS.

#![forbid(unsafe_code)]

pub mod certify;
mod postgres;

pub use postgres::{Armed, Cut, Database, Login, Postgres, Proxy, Refused};
