# Working on nurt-connectors

Notes for coding agents. Read `STYLE.md` and `CONTRIBUTING.md` first: the code standard, the
vocabulary and the definition of done, which `just lint` enforces in part.

- The engine is pinned to one commit, named in `Cargo.toml` and again in
  `examples/rust/Cargo.toml`, and is never worked around: a gap in it is fixed in the engine, then
  the pin moves in both, with `STYLE.md` copied again in the same commit (`just style-check` fails
  while they differ, and the examples do not compile while the two pins differ).
- `just engine <args>` runs the engine's `xtask` from the pinned commit, checked out into
  `target/engine`. That directory is the engine's, not this repository's: do not edit it.
- Run `just ready` before you push: lint, pins, tests, examples and mutation testing of your
  change.
- Integration tests need a container runtime. A test that needs a database skips where none can
  start, unless `NURT_REQUIRE_POSTGRES=1` makes it fail. A test that spawns a binary in the
  sandbox skips where none can be made, unless `NURT_REQUIRE_SANDBOX=1` makes it fail. The check
  of the shipped binary builds a release, and runs only where `NURT_CHECK_SHIPPED=1` asks, as
  `just shipped` does. The test that fills a disk starts a server of its own, whose tables sit on
  a small tmpfs, and runs only where `NURT_TEST_POSTGRES_TMPFS=1` asks.
