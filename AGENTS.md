# Working on nurt-connectors

Notes for coding agents. Read `STYLE.md` and `CONTRIBUTING.md` first: the code standard, the
vocabulary and the definition of done, which `just lint` enforces in part.

- The engine is pinned to one commit, named once in `Cargo.toml` for this repository's workspaces
  (`fuzz/` reaches it through its path dependency), and is never worked around: a gap in it is
  fixed in the engine, merged to its `main`, then the pin moves to a commit of that `main`, which
  `xtask sources` holds every git source of the lockfiles to, with `STYLE.md` copied again and
  every document's `nurt-sh/nurt/blob/<commit>` link moved in the same commit (`just style-check`
  fails while they differ). The examples are a workspace of their own, as a
  user's project is, and name the engine themselves in `examples/rust/Cargo.toml`. The build holds
  that naming equal: at another commit the examples do not compile, and `just locked` fails first
  where their lockfile was not brought along. A pin move changes both in its one commit. The CLI
  examples run `nurt` built from `target/engine` at the pin, so they follow it with no edit.
- `just engine <args>` runs the engine's `xtask` from the pinned commit, checked out into
  `target/engine`. That directory is the engine's, not this repository's: do not edit it.
- Docs describe what is: a change rewrites the sections of a guide, the blueprint or a perf paper
  that it alters, and a comparison with an earlier commit goes in the pull request
  (CONTRIBUTING.md).
- What belongs to one connector lives under its name, and shared configuration finds it by
  convention, never by a connector's name (CONTRIBUTING.md § Layout).
- Run `just ready` before you push: everything CI runs (`just ci`) and mutation testing of your
  change. A mutant counts as caught only where a test of its code failed, so `just mutants-diff`
  and `just mutants` fail, naming what they read, where a run's logs show a failure that is no
  mutant's: a phrase of `scripts/untested-in-runs.txt`, or of a database's
  `scripts/<database>/untested-in-runs.txt` or `untested-in-server.txt`, which say what each
  phrase is, or a log that is missing. The run is then not evidence: find the cause, and run it
  again. CONTRIBUTING.md § Workflow says which logs each reads.
- CI runs what a change reaches (ADR 0007): `just affected [base]` prints the packages, examples
  and fuzz targets it reaches, the jobs a pull request runs for them and the recipes that run the
  same by hand. Its base, as `mutants-diff`'s, `ready`'s and `commits`' (`NURT_BASE`), is
  `origin/main` where that ref exists, which a worktree's local `main` lags, and `main` where it
  does not. Each recipe that runs tests takes packages, by name, by connector or as
  `testkit` (`just test postgres`), refuses a name that is no package's, and runs every package
  that has its part where none is named. Every package declares what CI runs for it in
  `[package.metadata.nurt.ci]`, which `xtask` reads; a new connector adds its table and changes no
  workflow. The recipes keep to bash 3.2, macOS's own (CONTRIBUTING.md).
- Integration tests need a container runtime. By hand no variable is set, so a test that needs
  a database or the sandbox skips where it cannot have one: set `NURT_REQUIRE_POSTGRES=1` and
  `NURT_REQUIRE_SANDBOX=1` to see it fail instead, as CI's Linux jobs do. The benches' cases, the
  release build of the shipped binaries and the test that fills a disk run only where their own
  variable asks, as `just bench-check` and `just shipped` do. Each server the testkit starts is
  held to a memory limit, and a backend killed at it shows as a lost connection of every session
  of the server: `docker inspect`'s `State.OOMKilled` says whether a process was killed.
  CONTRIBUTING.md § Workflow says what each variable steers, its default, and where CI and nightly
  set it.
