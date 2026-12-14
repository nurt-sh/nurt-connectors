//! Integration tests of the testkit against a real Postgres.

#![forbid(unsafe_code)]
#![allow(
    clippy::unwrap_used,
    reason = "every function of this crate is test code, which may unwrap (STYLE.md, Tests): \
              clippy.toml's allow-unwrap-in-tests lets a #[test] function and a #[cfg(test)] \
              module unwrap, and no helper here is either"
)]
#![expect(
    clippy::disallowed_methods,
    reason = "a test may read a row with Row::get, whose panic fails the test as an expect would"
)]

mod certificates;
mod postgres;
mod proxy;
mod silence;
mod standby;
mod terminating;
