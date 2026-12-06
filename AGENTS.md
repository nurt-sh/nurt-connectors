# Working on nurt-connectors

Notes for coding agents. Read `STYLE.md` and `CONTRIBUTING.md` first: the code standard, the
vocabulary and the definition of done, which `just lint` enforces in part.

- The engine is pinned to one commit, named once in `Cargo.toml` for this repository's workspaces
  (`fuzz/` reaches it through its path dependency), and is never worked around: a gap in it is
  fixed in the engine, then the pin moves, with `STYLE.md` copied again and every document's
  `nurt-sh/nurt/blob/<commit>` link moved in the same commit (`just style-check` fails while they
  differ). The examples are a workspace of their own, as a
  user's project is, and name the engine themselves in `examples/rust/Cargo.toml`. The build holds
  that naming equal: at another commit the examples do not compile, and `just locked` fails first
  where their lockfile was not brought along. A pin move changes both in its one commit.
- `just engine <args>` runs the engine's `xtask` from the pinned commit, checked out into
  `target/engine`. That directory is the engine's, not this repository's: do not edit it.
- Run `just ready` before you push: everything CI runs (`just ci`) and mutation testing of your
  change. A mutant counts as caught only where a test of its code failed. The first failure ends
  a mutant's tests, and a server that fails, out of shared memory or connections or refusing the
  testkit's own connections and setup, fails every test after it. So where a mutant's log, or the
  baseline's, shows such a failure, `just mutants-diff` and `just mutants` fail and name the logs
  (`untested` in the `justfile`), and the run is not evidence: find the server's cause, and run
  it again.
- Integration tests need a container runtime. A test that needs a database skips where none can
  start, unless `NURT_REQUIRE_POSTGRES=1` makes it fail. A test that spawns a binary in the
  sandbox skips where none can be made, unless `NURT_REQUIRE_SANDBOX=1` makes it fail. The check
  of the shipped binary builds a release, and runs only where `NURT_CHECK_SHIPPED=1` asks, as
  `just shipped` does. Each case of a bench loads a million rows, so a bench runs its cases as
  tests only where `NURT_CHECK_BENCHES=1` asks, as `just bench-check` does. The test that fills a
  disk starts a server of its own, whose tables sit on a small tmpfs, and runs only where
  `NURT_TEST_POSTGRES_TMPFS=1` asks. `NURT_POSTGRES_VERSION` picks the server's major. Each
  server the testkit starts has a memory limit of 6 GiB, swap included, so a runaway statement is
  killed in its container, with the size of its tmpfs on top for a server on one;
  `NURT_TEST_POSTGRES_MEMORY`, such as `8g`, stands in for the 6 GiB. Its `/dev/shm` holds
  1 GiB, or a quarter of the limit where that is less, and each test's database is dropped as
  the test ends, so a server one long run reuses does not fill it. A backend killed at the
  limit while its server runs on shows as a lost connection, of every session of the server at
  once; the testkit names the limit only where a server ends, or does not answer, as it starts.
  `docker inspect`'s `State.OOMKilled`, or the `oom_kill` count in the `memory.events` of the
  container's cgroup, says whether a process was killed.
  `NURT_SOAK_SECONDS` is how long `just soak` loads, a minute where it is unset; the suite leaves
  the soak out, and nightly runs it for an hour. CI sets `NURT_REQUIRE_POSTGRES` (on Linux),
  `NURT_POSTGRES_VERSION` (in each job that starts a server), `NURT_REQUIRE_SANDBOX` (for `test`
  on Linux, `certify` and `coverage`), `NURT_CHECK_SHIPPED` (through `just shipped`) and
  `NURT_CHECK_BENCHES` (through `just bench-check`); nightly sets `NURT_REQUIRE_POSTGRES`,
  `NURT_REQUIRE_SANDBOX` and `NURT_POSTGRES_VERSION` across every major, never
  `NURT_CHECK_SHIPPED` or `NURT_CHECK_BENCHES`, and `NURT_TEST_POSTGRES_TMPFS` in its fault job
  and its test job of the newest major. By hand, none is set, so each such test skips where it
  cannot run: set them to see it fail instead.
