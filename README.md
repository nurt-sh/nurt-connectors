# nurt-connectors

The production connectors of [nurt](https://github.com/nurt-sh/nurt), a data-ingestion engine.
Each connector is a crate of its own that implements the engine's connector contract and ships as
a binary a host spawns or reaches over mutual TLS. The repository is also the blueprint for later
connector repositories: its workspace, lints, checks and workflows mirror the engine's.

The engine is a git dependency pinned to one commit, named once in `Cargo.toml` for this
repository's workspaces. The examples are a workspace of their own, as a user's project is, and
name the engine themselves at the same commit, which their build holds equal; a change of the pin
changes both, `STYLE.md` and the documents' links to the engine in one commit.

## Connectors

| Connector | Id and crate | Status | Guide | Example |
|---|---|---|---|---|
| Postgres | `sh.nurt.postgres`, `nurt-connector-postgres` | destination complete; source available, reading each table whole, in ranges of its key, or by a cursor column, in full and incrementally, served by the same binary and certified, its change data capture still to come | [docs/connectors/postgres](docs/connectors/postgres/README.md) | [postgres/load](examples/postgres/load), [postgres/query](examples/postgres/query) |

## Documentation

- [The user's guides](docs/connectors), one directory a connector: setting up the system, the
  configuration, the type table and the limits.
- [The examples](examples/README.md), each run with `nurt` and a connector's shipped binary, as
  an operator runs one, its README's commands tested as they are written.
- The decision records, each choice a later connector would otherwise make again: [the
  repository's](docs/adr), which every connector keeps to, and each connector's in its guide's
  `adr/`, as [Postgres's](docs/connectors/postgres/adr).
- [The blueprint](docs/blueprint.md): the bar a connector meets, each line with the files that
  show it done for Postgres, and what is still owed.

## Commands

Install the tools with `mise install --locked`, then:

| Command | What it does |
|---|---|
| `just lint` | the lockfiles against their manifests, `STYLE.md` and the documents' links to the engine against the pin, each example's image against the testkit's, rustfmt, taplo, typos, the engine's own lint, cargo-deny, actionlint, shellcheck, the mutation recipes' scans and the bar each connector meets (`just bar`); then clippy, rustdoc and cargo-hack over each feature, which are skipped where a lockfile is behind; then `committed` over the branch's commits: each runs whatever an earlier one found, and the recipe fails at the end naming each that failed |
| `just bar` | that each connector meets the bar of CONTRIBUTING.md's definition of done, in what its manifest and its files show, but for what its manifest's `owes` names, and what each owes |
| `just lock` | every workspace's lockfile, the fuzzing crate's and the examples' included, brought up to its manifests after a dependency changes, moving no other dependency |
| `just pins` | that each action in the workflows is pinned to the commit of the version beside it |
| `just affected [base] [head]` | what a change against `base` (`origin/main` by default, or `main` where there is no `origin/main`) reaches, the jobs a pull request runs for it, and the recipes that run the same by hand |
| `just compile-checks [packages]` | clippy, rustdoc and cargo-hack over each feature, of the packages named or of every one |
| `just test [packages]` | unit, integration and doc tests, of the packages named, such as `postgres` or `testkit`, or of every one |
| `just faults [packages] [times]` | the fault tests, repeated (20 times by default), stopping at the first failure |
| `just soak [packages] [seconds]` | one pipeline following a growing log into an append table and a merge table, for a minute by default (`NURT_SOAK_SECONDS`), its connections held to its writers' and session's and every offset landed once; nightly runs it for an hour |
| `just properties [packages] [cases] [server-cases]` | the tests of each package whose tests draw cases (`PROPTEST_CASES`), but for the parts other jobs run that draw none: a property that needs no server drawing 10,000 cases by default, and one that sends its cases to a server the `server-cases` its package declares; nightly runs it, within an hour a package |
| `just bench-check [packages]` | each case of every bench run once, as a test |
| `just bench <connector> <bench>` | one bench of a connector timed as its record is, such as `just bench postgres source`, the record written to `target/bench/<package>-<bench>-<commit>.txt`; it refuses above a one-minute load average of 1.0 |
| `just certify [packages]` | the engine's certification of each connector, the Postgres source's and destination's: in process, and its binary spawned and listening over mutual TLS |
| `just shipped [packages]` | that each shipped binary, built as a release builds it, holds no surface of a test or of certification, by the engine's check of what ships, and that it builds |
| `just examples [examples]` | each example named, by its name or its connector's, or every one, run as its README shows: a CLI example's commands by the harness, through `nurt` and the shipped binary in the sandbox, and the Rust example's test; with clippy and the docs of the examples' workspace |
| `just coverage [packages]` | line and branch coverage of each connector's code, held to the floors it declares, with the files least covered named |
| `just mutants-diff [base] [jobs] [packages]` | mutation testing of the change against `base`, as `affected` defaults it, files not yet added included, in `jobs` builds at once (4 by default), of the crates named or of every one the change holds; nightly runs it against the last green night |
| `just mutants <package>` | mutation testing of a whole crate, which nightly runs in shards |
| `just fuzz <target> [seconds]` | one fuzz target, from its corpus and seeds, for a number of seconds (60 by default), a crash written to `fuzz/artifacts/<target>/`; needs nightly Rust and `cargo-fuzz` |
| `just fuzz-check [targets]` | each fuzz target named, or every one, built and run once over its seeds, as a pull request that reaches it runs it; on Linux, where `cargo-fuzz` runs |
| `just fuzz-cmin <target>` | a fuzz target's corpus minimised to the fewest inputs that reach what it reaches, as nightly does on Sundays |
| `just ci` | everything the pull-request workflow runs: lint, pins, test, fuzz-check, bench-check, certify, shipped, examples and coverage |
| `just ready [base]` | before a push: `just ci` and mutants-diff against `base`; `committed`, in `just lint`, reads its base from `NURT_BASE`, with the same default |
| `just engine <args>` | one of the engine's `xtask` commands, run from the pinned commit |

`just --list` shows every recipe. Integration tests that need a database start one in a container,
so they need a container runtime; where none can start, they skip, unless
`NURT_REQUIRE_POSTGRES=1` makes them fail. On Linux, a binary certified spawned runs in the
sandbox nurt ships, bubblewrap; where none can be made, that certification skips, unless
`NURT_REQUIRE_SANDBOX=1` makes it fail. `just shipped` runs the engine's check of what each
package ships, then the release build of its shipped binary, which runs only where
`NURT_CHECK_SHIPPED=1` asks, as `just shipped` does: `just test` skips it. The test that fills a
disk starts a server of its own, whose tables sit on a small tmpfs, so it runs only where
`NURT_TEST_POSTGRES_TMPFS=1` asks: `just test` skips it too. Each case of the destination's bench
loads a million rows, and each of the source's reads a table it makes of 110,000, so a bench runs
its cases as tests only where `NURT_CHECK_BENCHES=1` asks, as `just bench-check` does; `just bench`
times them against a server of the bench's own, synced to disk, the source's table of 2,200,000
rows. `NURT_POSTGRES_VERSION` picks the server's major. `NURT_SOAK_SECONDS` is how long
`just soak` loads, a minute where it is unset; `just test` leaves the soak out, and nightly runs it
for an hour. To use a server of your own, set `NURT_TEST_POSTGRES_URL` to its superuser's URL and
`NURT_TEST_POSTGRES_CA` to its CA's PEM file; `NURT_CONTAINER_RUNTIME` names a container command
other than `docker` or `podman`. CI and nightly set these as the justfile and CONTRIBUTING.md say;
by hand, none is set. `just mutants-diff` leaves the fault tests and the source's continuous run
out, for each mutant's run to stay short.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the workflow and the definition of done.
