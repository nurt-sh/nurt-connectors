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
- Docs describe what is: a change rewrites the sections of a guide, the blueprint or a perf paper
  that it alters, and a comparison with an earlier commit goes in the pull request
  (CONTRIBUTING.md).
- What belongs to one connector lives under its name, and shared configuration finds it by
  convention, never by a connector's name (CONTRIBUTING.md § Layout).
- Run `just ready` before you push: everything CI runs (`just ci`) and mutation testing of your
  change. A mutant counts as caught only where a test of its code failed, and the first failure
  ends a mutant's tests. So `just mutants-diff` and `just mutants` fail, naming what they read
  (`scripts/untested.sh`), where:
  - a mutant's log, or the baseline's, holds a phrase of the testkit's own failure to reach its
    server or make a database ("connecting to the Postgres server failed", "connecting to the
    database failed", "setting up a test database failed", "reading the server's version
    failed", "making a role of the testkit failed"), the server's words for running out of
    shared memory or connections, or for a crash ("could not resize shared memory segment", "out
    of shared memory", "too many clients already", "crash of another server process"), or the
    cancellation harness's for a wait no run reached ("which must be cut");
  - the server's own log for the run, read from its container, holds "terminated by signal",
    "could not resize shared memory segment", "out of shared memory", "too many clients
    already", "No space left on device" or "in recovery mode";
  - the run left no baseline log, a log cannot be read, or, where its tests need a Postgres
    server, the recipe started none whose log it can read, as where `NURT_TEST_POSTGRES_URL`
    names one.

  The run is then not evidence: find the cause, and run it again. `just untested-check` checks
  the scans.
- CI runs what a change reaches (ADR 0007): `just affected [base]` prints the packages, examples
  and fuzz targets it reaches, the jobs a pull request runs for them and the recipes that run the
  same by hand. Its base, as `mutants-diff`'s, `ready`'s and `commits`' (`NURT_BASE`), is
  `origin/main` where that ref exists, which a worktree's local `main` lags, and `main` where it
  does not. Each recipe that runs tests takes packages, by name, by connector or as
  `testkit` (`just test postgres`), refuses a name that is no package's, and runs every package
  that has its part where none is named. Every package declares what CI runs for it in
  `[package.metadata.nurt.ci]`, which `xtask` reads; a new connector adds its table and changes no
  workflow. The recipes keep to bash 3.2, macOS's own (CONTRIBUTING.md).
- Integration tests need a container runtime. A test that needs a database skips where none can
  start, unless `NURT_REQUIRE_POSTGRES=1` makes it fail. A test that spawns a binary in the
  sandbox skips where none can be made, unless `NURT_REQUIRE_SANDBOX=1` makes it fail. `just
  shipped` runs the engine's check of what each package ships, always, then the release build of
  its shipped binaries, which runs only where `NURT_CHECK_SHIPPED=1` asks, as `just shipped`
  does. Each case of the destination's bench loads a million rows, and each of the source's reads
  a table of 2.2 million, so a bench runs its cases as tests only where `NURT_CHECK_BENCHES=1`
  asks, as `just bench-check` does, which runs the source's on a table of a twentieth of the
  rows. The test that fills a
  disk starts a server of its own, whose tables sit on a small tmpfs, and runs only where
  `NURT_TEST_POSTGRES_TMPFS=1` asks. `NURT_POSTGRES_VERSION` picks the server's major. Each
  server the testkit starts has a memory limit of 6 GiB, swap included, so a runaway statement is
  killed in its container, with the size of its tmpfs on top for a server on one;
  `NURT_TEST_POSTGRES_MEMORY`, such as `8g`, stands in for the 6 GiB. Its `/dev/shm` holds
  1 GiB, or a quarter of the limit where that is less, and each test's database, in the server's
  locale or one the test names, is dropped with its role as the test returns or panics, so a
  server one long run reuses does not fill it; a test killed, as at nextest's timeout, leaves
  its own. A backend killed at the limit while its server runs on shows as a lost connection, of
  every session of the server at once; the testkit names the limit only where a server ends, or
  does not answer, as it starts.
  `docker inspect`'s `State.OOMKilled`, or the `oom_kill` count in the `memory.events` of the
  container's cgroup, says whether a process was killed.
  `NURT_SOAK_SECONDS` is how long `just soak` loads, a minute where it is unset; the suite leaves
  the soak out, and nightly runs it for an hour. CI sets, from the plan's row of each job that
  starts a server, `NURT_POSTGRES_VERSION` and, on Linux, `NURT_REQUIRE_POSTGRES`
  (`.github/server.sh`); `NURT_REQUIRE_SANDBOX` (in a package's test, certification and coverage
  jobs on Linux, where it declares the sandbox), `NURT_CHECK_SHIPPED` (through `just shipped`)
  and `NURT_CHECK_BENCHES` (through `just bench-check`); nightly sets `NURT_REQUIRE_POSTGRES`,
  `NURT_REQUIRE_SANDBOX` and `NURT_POSTGRES_VERSION` across every major, never
  `NURT_CHECK_SHIPPED` or `NURT_CHECK_BENCHES`, and `NURT_TEST_POSTGRES_TMPFS` in its fault jobs
  and its test jobs of the newest major. By hand, none is set, so each such test skips where it
  cannot run: set them to see it fail instead.
