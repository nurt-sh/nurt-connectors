//! A real Postgres for the tests of this repository's connectors, and their certification in each
//! placement.
//!
//! [`Postgres::shared`] gives a test the server of its process: a container started from the
//! container CLI, or the server `NURT_TEST_POSTGRES_URL` names. Each test takes a [`Database`] of
//! its own from it, [`Postgres::database`], or one made in a locale it names,
//! [`Postgres::database_in`], dropped with its role as the test returns or panics, and may reach
//! it through a [`Proxy`] that cuts, holds or delays its connections and counts what their clients
//! ask. A test that restarts its server starts one of its own, [`Postgres::dedicated`], one that
//! fills a disk starts one whose databases keep their tables on a small tmpfs,
//! [`Postgres::on_tmpfs`], and one that logs in by a client's certificate starts one that asks for
//! it, [`Postgres::asking_for_certificates`].
//! [`certify`] reaches a connector to certify: a [`ReadingProbe`](certify::ReadingProbe) reads
//! back what a destination published in process, [`certify::spawned`] spawns a connector's binary
//! as a host does, and [`certify::listening`] starts one listening over mutual TLS.
//! [`bench`](mod@bench) holds the method of a bench: a server of its own, synced to disk, which
//! [`Postgres::bench`] starts, and a database for each run, copied from one that holds what the
//! run starts from.

#![forbid(unsafe_code)]

pub mod bench;
pub mod certify;
mod postgres;

pub use postgres::{
    Armed, ClientCertificate, Counts, Cut, Database, Held, Login, Postgres, Proxy, Refused,
};
