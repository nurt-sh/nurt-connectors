//! A real Postgres for the tests of this repository's connectors, and their certification in each
//! placement.
//!
//! [`Postgres::shared`] gives a test the server of its process: a container started from the
//! container CLI, or the server `NURT_TEST_POSTGRES_URL` names. Each test takes a [`Database`] of
//! its own from it, [`Postgres::database`], or one made in a locale it names,
//! [`Postgres::database_in`], dropped with its role as the test returns or panics, and may reach
//! it through a [`Proxy`] that cuts, holds or delays its connections and counts what their clients
//! ask, in the clear or ending their TLS itself, [`Proxy::terminating`]. A test that restarts or
//! crashes its server starts one of its own, [`Postgres::dedicated`], one that fills a disk starts
//! one whose databases keep their tables on a small tmpfs, [`Postgres::on_tmpfs`], one that logs
//! in by a client's certificate starts one that asks for it, [`Postgres::asking_for_certificates`],
//! one that silences the network starts one on a network of its own, [`Postgres::silenceable`],
//! and one that fails over starts a primary and a standby that streams from it, [`StandbyPair`].
//! [`certify`] reaches a connector to certify: a [`ReadingProbe`](certify::ReadingProbe) reads
//! back what a destination published in process, [`certify::spawned`] spawns a connector's binary
//! as a host does, and [`certify::listening`] starts one listening over mutual TLS.
//! [`bench`](mod@bench) holds the method of a bench: a server of its own, synced to disk, which
//! [`Postgres::bench`] starts, and a database for each run, copied from one that holds what the
//! run starts from. [`before_runs`] sets a test up, on a runtime of its own, before a harness
//! that builds a runtime for each of its runs, as the engine's cancellation harness does.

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

pub mod bench;
pub mod certify;
mod postgres;
mod runs;

pub use postgres::{
    Armed, ClientCertificate, Counts, Cut, Database, Held, Login, Postgres, Proxy, Refused,
    StandbyPair,
};
pub use runs::before_runs;
