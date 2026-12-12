//! Integration tests of the testkit against a real Postgres.

#![forbid(unsafe_code)]
#![allow(
    clippy::unwrap_used,
    reason = "every function of this crate is test code, which may unwrap (STYLE.md, Tests): \
              clippy.toml's allow-unwrap-in-tests lets a #[test] function and a #[cfg(test)] \
              module unwrap, and no helper here is either"
)]

mod certificates;
mod postgres;
mod proxy;
