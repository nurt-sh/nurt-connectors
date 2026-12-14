# Contributing to nurt-connectors

This repository holds the production connectors of [nurt](https://github.com/nurt-sh/nurt), each
in a crate of its own, and is the blueprint a later connector repository copies. It follows the
engine's code standard: how Rust is written is in [STYLE.md](STYLE.md), the engine's own, copied
whole and checked against the engine's at the pinned commit; the standard of comments, errors
and tests is the engine's
[CONTRIBUTING.md](https://github.com/nurt-sh/nurt/blob/70e8eec8cd2bfd256c598263575386738cf699c3/CONTRIBUTING.md)
at that commit, and applies here as it does there. This file holds what is this repository's own.

## Workflow

- Work on a branch and open a pull request; `main` accepts changes only through pull requests
  whose checks pass. One that changes what the build trusts, as `.github/CODEOWNERS` lists it
  (CI and its actions, the dependency policy and audits, the pinned tools, the toolchain and
  cargo's settings), also needs its owner's review.
- Commits follow [Conventional Commits](https://www.conventionalcommits.org) with a crate scope:
  `fix(postgres): release the connection on a failed commit`. Subjects are imperative,
  lowercase, at most 72 characters. Details go in the body, wrapped at 72.
- Keep commits small and focused. Every fixed defect gets a regression test in the same change.
- Docs describe what is, the guides, the blueprint and each connector's perf papers in
  `docs/connectors/<name>/perf` among them: how things stand at the commit they are in, not how
  they came to be. A change that alters what a doc describes rewrites the sections it touches to
  the new state, and a comparison with an earlier commit, such as a figure before and after, goes
  in the pull request, not the doc.
- Run `just ready` before pushing: everything CI runs, which is `just ci` (`just lint`,
  `just pins`, `just test`, `just fuzz-check`, `just bench-check`, `just certify`,
  `just shipped`, `just examples` and `just coverage`), and mutation testing of your change,
  which CI does not repeat. `just fuzz-check` builds each fuzz target and runs it once over its
  seeds, on Linux, where cargo-fuzz runs; elsewhere it says so and runs nothing.
  Nightly runs the mutants of each whole package that declares them, in shards, and, for each
  such package whose own directory changed since the last green night, `just mutants-diff`
  against that night's commit, so a change merged without its author's run shows within a day,
  at the cost of its own mutants; each keeps cargo-mutants' `mutants.out` as an artifact of the
  run, and a red night opens an issue.
  A mutant counts as caught only where a test of its code failed, and the first failure ends a
  mutant's tests. So `just mutants-diff` and `just mutants` fail, naming what they read
  (`scripts/untested.sh`), where:
  - a mutant's log, or the baseline's, holds a phrase of `scripts/untested-in-runs.txt`, the
    engine's cancellation harness's for a wait no run reached, or of a database's
    `scripts/<database>/untested-in-runs.txt`, the testkit's own failures to reach that server or
    make a database there, and the server's words for running out of shared memory or
    connections, or for a crash;
  - the own log of a server the run's tests needed, which its script reads from its container
    (`<database>_server_log`, in `scripts/<database>/server.sh`), holds a phrase of
    `scripts/<database>/untested-in-server.txt`: a process of the server killed, its shared
    memory, connections or disk run out, or the server in recovery;
  - the run left no baseline log, a log cannot be read, or the recipe started no server whose log
    it can read of a database the run's tests need, as where `NURT_TEST_POSTGRES_URL` names one.

  The run is then not evidence: find the cause, and run it again. `just untested-check` checks
  the scans.
- A recipe that reads a change reads the branch's commits since it meets a base: `affected`,
  `mutants-diff` and `ready` take it, and `commits` reads `NURT_BASE`. Each defaults to
  `origin/main`, which a worktree's local `main` lags, or to `main` where there is no
  `origin/main`, as on a fork whose remote has another name; never to the branch's upstream,
  which a pushed branch tracks as itself. CI runs none of them: it gives `committed` and its plan
  their bases itself.
- CI runs what a change reaches ([ADR 0007](docs/adr/0007-ci-runs-what-a-change-reaches.md)):
  each package holding or reading a changed path and each built on one, with the checks of the
  whole repository, or everything where the change touches a file every package's checks read.
  `just affected [base] [head]` prints what your change reaches, the jobs a pull request runs for
  it and the recipes that run the same: each recipe that runs tests takes packages, by name, by
  connector or as `testkit` (`just test postgres`, `just certify postgres`), and runs every
  package that has its part where none is named. A word after the packages that names none is
  refused, so a mistyped name runs nothing rather than every package: a test's name goes to
  nextest after `--` or in `-E`. Every package declares what CI runs for it in its manifest's
  `[package.metadata.nurt.ci]`, which the plan reads, `platforms` and `sandbox` always; a new
  connector adds its table and changes no workflow. A change under `python/` fails the plan until
  a workflow runs the Python connectors' checks. Branch protection requires one check, `required`,
  which passes where every job the plan named passed.
- The recipes run in bash 3.2 or later, the one macOS ships among them: they use nothing bash 4
  added, such as `mapfile`, and expand an array that may be empty as `${a[@]+"${a[@]}"}`, as
  `set -u` in bash 3.2 refuses an empty one. `bench`, which runs on Linux alone, is the exception.
- Variables steer the tests that need more than a build. `NURT_REQUIRE_POSTGRES=1` and
  `NURT_REQUIRE_SANDBOX=1` make a test fail, not skip, where no database or sandbox can be had.
  A test of a network gone silent cuts a server of its own from a network of the runtime's, and
  dials the server at its address there, which a process reaches where the runtime's networks
  are the host's, as Docker's and rootful Podman's on Linux are, and not under rootless Podman or
  Docker Desktop: there it skips, saying why, and fails where `NURT_REQUIRE_POSTGRES=1`.
  `NURT_CHECK_SHIPPED=1` runs the release build of each shipped binary, which `just shipped` runs
  after the engine's check of what each package ships, which it always runs.
  `NURT_CHECK_BENCHES=1` runs each case of every bench once, as a test; each of the destination's
  loads a million rows, and each of the source's reads a table it makes of 110,000, a twentieth of
  its timed table, so `just test` runs none. `NURT_TEST_POSTGRES_TMPFS=1` runs the test that
  fills a disk, on a server of its own whose tables sit on a small tmpfs. `NURT_POSTGRES_VERSION`
  picks the server's major. Each server the testkit starts has a memory limit of 6 GiB, swap
  included, so a runaway statement is killed in its container, with the size of its tmpfs on top
  for a server on one;
  `NURT_TEST_POSTGRES_MEMORY`, such as `8g`, stands in for the 6 GiB. Its `/dev/shm` holds
  1 GiB, or a quarter of the limit where that is less, and each test's database, in the server's
  locale or one the test names, is dropped with its role as the test returns or panics, so a
  server one long run reuses does not fill it; a test killed, as at nextest's timeout, leaves
  its own. A backend killed at the limit while its server runs on shows as a lost connection, of
  every session of the server at once; the testkit names the limit only where a server ends, or
  does not answer, as it starts.
  `docker inspect`'s `State.OOMKilled`, or the `oom_kill` count in the `memory.events` of the
  container's cgroup, says whether a process was killed.
  `NURT_SOAK_SECONDS` is how long `just soak` loads, a minute where it is unset; the suite
  leaves the soak out, and nightly runs it for an hour. `PROPTEST_CASES` is how many cases each
  property draws: proptest's own runner reads it, and so does `nurt_testkit::cases`, which a
  runner given its cases in code, as the Postgres differential test's and drawn round trips',
  takes them from; where it is unset each draws its own default, 256 or fewer. `just properties`
  sets it for each package whose tests depend on proptest, which is how a package is found to
  have properties, within the hour nightly gives each package's properties, so that a hundred
  connectors' nights fit what a night can run: a property that needs no server, a test of a
  module's outside its `tests::server::`, draws 10,000 cases; one that sends its cases to a
  server, an integration test or a test in a module's `tests::server::` (ADR 0002), draws the
  cases its package declares in `[package.metadata.nurt.ci]`, `properties = { server-cases = <n> }`,
  or its own default where it declares none. A connector sizes its own from its measured nights:
  the cases at which the properties job ends within three quarters of the hour, where nextest's
  `properties` profile ends a test, as Postgres's 4,000 do, and no test takes more than 25
  minutes of it, nor holds another test past its own night's time. A property whose case costs
  more than those minutes hold at its package's cases draws fewer: a limit of its own, written
  once in the test beside its reason and its cost measured on CI's runner, which the test prints
  where it holds the count down; it is a property that draws values against its system, which a
  package keeps in a module named `drawn`, whose output nextest's `properties` profile shows where
  it passes, so the night's log names the count. Three of Postgres's do, each of its source's
  drawn reads (`source::drawn::`), which together held its differential test a fifth past its own
  night's time at 4,000 cases: its refusals of special values, 500 cases, each of eight reads
  refused, each of which ends the connection its read ran on; its cursor's order, 2,000 cases,
  each some twenty reads; and its names, 250 cases, each of eight sets of names read through every
  statement and the first landed through the engine's facade. Where each is set: CI sets, in each
  job that starts a server, the variables of the database its package declares, from the plan's row
  (`.github/server.sh`): `NURT_POSTGRES_VERSION`, and `NURT_REQUIRE_POSTGRES` on Linux; it sets
  `NURT_REQUIRE_SANDBOX` in a package's test, certification and coverage jobs on Linux where the
  package declares the sandbox, as Postgres does, `NURT_CHECK_SHIPPED` through `just shipped` and
  `NURT_CHECK_BENCHES` through `just bench-check`; nightly sets `NURT_REQUIRE_POSTGRES`,
  `NURT_REQUIRE_SANDBOX` and `NURT_POSTGRES_VERSION` for every major from 15 to 19, never
  `NURT_CHECK_SHIPPED` or `NURT_CHECK_BENCHES`, and `NURT_TEST_POSTGRES_TMPFS` in its fault jobs,
  which repeat the fault tests twenty times (`just faults`), and in its test jobs of the newest
  major, and `PROPTEST_CASES` through `just properties` in its properties jobs. By hand, none is
  set, and a test that cannot run skips.
- Three variables name a server and a runtime of your own. `NURT_TEST_POSTGRES_URL` is the
  superuser's URL of a server the tests use in place of a container, and `NURT_TEST_POSTGRES_CA`,
  which it needs, is the path of the PEM file of the CA the server's certificate is signed by;
  neither is set in CI. `NURT_CONTAINER_RUNTIME` names the container command to start servers
  with, `docker` and then `podman` where it is not set. `NURT_BENCH_SERVER_CORES` is the CPU list
  a bench's server runs on, which `just bench` sets from its `server` argument.
- `just bench <connector> <bench>`, such as `just bench postgres source`, times one bench of a
  connector, named as the other recipes name a package, and refuses a bench its package does not
  have; the record is `target/bench/<package>-<bench>-<commit>.txt`, and criterion's own data
  `target/criterion/<package>/<bench>`. It fails, its record written, where the bench's stderr,
  which it keeps in `target/bench/stderr.log`, holds a failure of the testkit's, as a database
  dropped after the bench's own server was removed. It refuses to start where the one-minute
  load average is above 1.0, so that a measured round starts on a quiet machine;
  `NURT_BENCH_LOAD_LIMIT` raises the limit for one that never quiets, and the record names it.
  Three variables steer the Postgres benches alone, and name Postgres.
  `NURT_POSTGRES_BENCH_DELAY_US` has each run of the
  destination's bench reach its server through the testkit's proxy, which holds each message that
  many microseconds each way, as a network's latency would. The runtime's timer has a
  millisecond's granularity: a hold ends no sooner than the end of the millisecond its delay falls
  in, so a round trip pays more than twice the delay. `0` takes the proxy's path with no hold and
  no timer, which measures the proxy's copying alone. The run prints the delay, and beside it the
  median and 90th percentile of 200 round trips of `SELECT 1` through the proxy, the latency its
  runs were measured under; the record names both. `NURT_POSTGRES_BENCH_SOURCE_DEFAULTS`,
  `<batch_rows>,<readers>,<MiB>`, names a set of other defaults whose `whole` and `ranges` cases,
  each beside its bare case, the source's bench adds to its own, as its rule for two or more moved
  defaults reads them; a set its rules do not weigh fails the bench before any case runs.
  `NURT_POSTGRES_BENCH_SOURCE_ORDER=reverse` runs the source's cases in reverse order, as the
  second of a pair of rounds runs them, and any other value fails it before any case runs.
  Run as tests, as `just bench-check` runs it, which sets neither, the source's bench takes
  either that is unset as `8192,2,16` and `reverse`, so its check runs the cases that set adds,
  and lists every case in reverse, through the same reading as a timed round's.
- Nextest's profiles are in `.config/nextest.toml`: `default` by hand, `ci` in every CI and
  nightly job that runs this workspace's tests, `mutants` for each mutant's, and `properties` for
  `just properties`, which leaves out the parts other jobs run that draw no case and ends a test
  at 45 minutes. Each ends a hung test, and its `server` group runs at most 24 tests at once,
  which the one server's 500 connections hold, and its `own-servers` group at most three of the
  fault tests that start servers of their own beside it, found by their modules `crashed`,
  `silent`, `promoted` and `standby` under a role's `faults::`, as four cores hold them. Their
  overrides and filters find a package's tests
  by the names [the layout of its tests](#integration-tests) gives them, in any package. `ci` and
  `mutants` run each cancellation test on the real clock (`cancel::`) alone: a load that rises
  beside one can fail it as a wait no run reached, a failure of the machine's that tests nothing
  of the code, and in a mutant's run no mutant.
- `just mutants-diff` runs each mutant's tests under nextest's `mutants` profile, which leaves
  every package's fault tests (`faults::`) out, whose loads of 200,000 rows and more would make
  each run long, and the Postgres source's continuous run (`source::loads::followed::`), which
  waits 90 s for the engine to plan its streams again. `just test`, CI and nightly run them; the
  paths they load keep their own tests, Postgres's `destination::commit::faults::` and
  `destination::writer::faults::`, and the source's incremental loads. It reads the branch's
  changes against `base` and any file under `crates/` not yet added.
- The repository holds three workspaces, each with a lockfile: this one, `Cargo.lock`; the
  fuzzing crate's, `fuzz/Cargo.lock`; and the examples', `examples/rust/Cargo.lock`, the last two
  reaching the connectors by path, so a dependency a connector adds, drops or changes changes what
  each resolves. `just lock` brings the three up to their manifests, moving no dependency the
  change does not, and the change commits them; `just locked`, the first check of `just lint` and
  of CI, fails while one is behind. A package a lockfile locks to a git repository, as each of the
  engine's crates, is admitted only at a commit on that repository's `main`, which went through
  its review: `xtask sources`, among the checks of the whole repository, fetches each
  repository's `main` alone, once, with no tags and no token, over https or, in its tests, from a
  file, git refusing any other transport, and admits the full hash after a source's `#`, never its
  `rev`, only where `git rev-list` of that branch lists it. A commit of another branch or of a
  fork, which GitHub serves under the repository's own URL, is refused, as is a source whose `#`
  names no full hash; a repository whose `main` cannot be fetched, over another transport among
  others, fails the check with no verdict. Which repositories a source may name at all is
  `deny.toml`'s `allow-git`, which `just deny` checks.
- The engine is pinned to one commit of its `main`, named once in `Cargo.toml` for this
  repository's workspaces, the fuzzing crate's through its path dependency. The examples'
  workspace, the embedding example and the harness, is a workspace of its own, as a user's project
  is, and names the engine itself in `examples/rust/Cargo.toml`. The build holds that naming equal: at another
  commit `nurt-connector` is another crate, whose traits the connector does not implement, so the
  examples do not compile, and `just locked` fails first where their lockfile was not brought
  along, as `just lock` brings it. The CLI examples run the `nurt` and the reference connectors
  `just examples` builds from the engine's checkout at the pin, `target/engine`, so they follow it
  with no edit, and the examples' index installs them with a `--rev` of the pin. A change of the
  pin moves the pin, the examples' naming, `STYLE.md`, every document's
  `nurt-sh/nurt/blob/<commit>` link and that `--rev` in one commit: `just style-check` fails while
  `STYLE.md` differs, or a link, the examples' `rev` or a `--rev` names another commit.

## Vocabulary

Use only these words for these concepts, in code, docs, logs and errors.

| Term | Meaning |
|---|---|
| pipeline | A named configuration of one source, one destination, selected streams and their policies |
| run / attempt | One `start()` of a pipeline / one try within it; each retry is a new attempt |
| load | The work of one attempt, identified by the epoch of the session it opened |
| stream | A source-side named sequence of records |
| partition | A source-defined slice of a stream; the unit of parallel reading and of cursor state |
| push | One delivery from a source into the engine: an Arrow batch, JSON bytes or a change batch |
| batch | An Arrow `RecordBatch` |
| checkpoint | A source-emitted cursor marking a resumable position in a partition |
| segment | A partition's data between two consecutive checkpoints; the unit of publication |
| barrier | An engine request asking partitions to checkpoint at their next safe point |
| commit | The atomic publication of sealed segments with the state they imply |
| receipt | The destination's acknowledgment of a commit |
| epoch | The fencing token incremented at every destination open |
| cursor / state | A partition's resume position / the pipeline's committed cursors, schemas, name maps and epoch |
| staging | Written but unpublished destination data |
| table | A destination-side relation |
| writer | One concurrent destination writer inside the engine; it opens a table writer for each table and schema version it writes |
| limit | A numeric bound (not "ceiling", "cap" or "gate") |
| budget | Only the byte-denominated memory backpressure mechanism |

The engine's lint rejects a list of banned words in comments; the list is in the engine's
`xtask/src/rules.rs`.

## Layout

The repository is laid out for hundreds of connectors: what belongs to one connector lies under
its name, a file the connectors share needs no edit for another, and no two connectors meet in a
name, a path or a variable. Below, `<name>` is the connector's, `postgres` in
`nurt-connector-postgres`, and `<database>` the system its tests start a server of, as its
manifest's `database` names it.

| What | Where |
|---|---|
| The crate | `crates/nurt-connector-<name>/` ([ADR 0002](docs/adr/0002-one-crate-a-connector.md)), its benches in its `benches/` |
| Tests | a crate's integration tests in one binary, `tests/it/`, laid out by role and by the parts shared configuration selects, as [below](#integration-tests). The tests a call is cut in at every wait by the engine's harness are in a module named `cancel`, which CI's runs and each mutant's run run alone; its properties that draw values against its system are in a module named `drawn`, whose output nightly's properties show where they pass. What a crate's `tests/` holds, the binaries of `tests/bin/` among it, is test code, which mutation testing leaves out |
| The user's guide | `docs/connectors/<name>/`, which the connector's tests read, so a change to it runs them |
| Perf papers | `docs/connectors/<name>/perf/`, one a bench, named after it, which no test reads |
| Decision records | a connector's in `docs/connectors/<name>/adr/`, which no test reads, so a change to one runs only the checks of the whole repository, as a perf paper's does; and the repository's own, which every connector keeps to, in `docs/adr/`. No two records in the repository share a number, which the engine's lint holds, so a record named by its number is one record wherever it lies |
| Examples | `examples/<name>/<example>/`, each a CLI example of files alone, `nurt.yaml`, `compose.yaml` and a README whose console blocks the harness, `examples/rust/harness/`, runs through the `nurt` CLI and the shipped binary; and one Rust example of embedding the engine, `examples/rust/<name>-<example>/`, a package of the examples' workspace with its own test, one directory deep, as the engine's lint holds an example's code to the rules of code that ships only in `examples/rust/<example>/src/`. `xtask` finds each by its directory, and refuses a directory of `examples/` that names no package, one of its examples without a `nurt.yaml`, and a Rust example named after no connector it is built on |
| Fuzz targets | `fuzz/fuzz_targets/<name>/<target>.rs`, named `<name>_<target>`, as cargo-fuzz needs a name unique; the libFuzzer options a target needs, if any, in `fuzz/fuzz_targets/<name>/<target>.options` beside it, one a line with the reason for each in `#` comments, which `just fuzz`, `just fuzz-check` and `just fuzz-cmin` read; their seeds in `fuzz/seeds/<name>/<target>/`, which a pull request that reaches the target runs it once over (`just fuzz-check`); and the corpus a run keeps, `fuzz/corpus/<name>/<target>/`, which git ignores and nightly keeps in a cache |
| Scripts | `scripts/<database>/server.sh`, which the recipes source for each database the tests need, and which defines `<database>_server_log`, the reader of its server's log for the mutation recipes' scan; beside it, the phrases of its server's failures that scan reads, `untested-in-runs.txt` and `untested-in-server.txt`, which `just untested-check` requires; a script of no one system stays in `scripts/` |
| Benches' records | `target/bench/<package>-<bench>-<commit>.txt`, which `just bench <name> <bench>` writes |
| Variables | `NURT_<NAME>_*` for one whose meaning is the connector's own, which its code alone reads, as `NURT_POSTGRES_BENCH_SOURCE_ORDER`; `NURT_<DATABASE>_VERSION`, `NURT_REQUIRE_<DATABASE>` and `NURT_TEST_<DATABASE>_*` for its database's server, which the testkit reads; a name of no connector only for one that a shared recipe or CI sets for every package with the part it steers, and that each reads alike, as `NURT_CHECK_BENCHES`, `NURT_CHECK_SHIPPED` and `NURT_SOAK_SECONDS`, which Postgres's tests are the first to read |

Shared configuration selects by convention, never by a connector's package name: the plan reads
what each package declares in its manifest, and a guide, a perf paper, a fuzz target and its
options, or a server's script and its phrases by the directory each is in; the recipes take a
connector by its name, and a bench run as tests runs its own variants; nextest's profiles, the
mutation tests' configuration and each manifest's declarations find tests by the names of their
modules, which the layout of a crate's tests below gives them. Each convention is checked where
it can be: `xtask` refuses a fuzz target outside its connector's directory and a file of options
beside no target, `scripts/fuzz.sh` an options line of another form, `just untested-check` a
server's script without its phrases or the reader of its log, and `just lint` a connector without
a part [the definition of done](#definition-of-done) finds where this layout puts it. What a
shared file still names of
Postgres is listed in the
[blueprint](docs/blueprint.md#what-a-connector-declares-and-what-still-names-postgres), each with
why no convention selects it.

### Integration tests

A crate's integration tests are one binary, `tests/it/`, and a test's path in it is its name to
nextest, as `destination::commit::merges::a_merge_keeps_one_row_a_key`. Its top modules are of
two kinds, and where a test goes follows from what it tests:

- **A role's own tests** are in the module of the role's name, `destination::` and `source::`,
  or in a module beneath it for each part of the role, as `destination::commit::` and
  `source::reads::`. A connector of one role has the one.
- **The parts shared configuration selects by name** stay at the top level, each holding what it
  holds of either role: `certify::` and `wire::`, certification in process and over the wire, and
  `secrets::`, the secret scan, which take the longest limits; `faults::`, which `just faults`
  and nightly's fault jobs repeat and each mutant's run leaves out; `soak::`, a soak of each role
  that runs continuously, which `just soak` runs beside each other and apart from every other
  test; and `shipped::`, the check of the shipped binary. Each is found by its name anchored at
  the top, as `test(/^faults::/)`, so a fault test of the source's under `source::` would run in
  each mutant's run and in none of the jobs that repeat the fault tests; and an unanchored name
  would take in a role's own tests of that name, as `destination::commit::faults::`, which load
  little and run in each mutant's run. A part that holds both roles' tests in files of their own
  holds each role's in a module of its name, as `faults::destination::` and `faults::source::`,
  and `soak::destination::` and `soak::source::`; one that holds them in one file names each
  test's role, as `certify::the_source_is_certified_in_process`.

What both roles' tests use is in the crate root, `tests/it/main.rs`: for Postgres, the
configuration of a database, a table filled to be split, the shipped binary and a pipeline run
through the engine's facade. What one role's tests use is in that role's module, where a part
reaches it, as `faults::destination::` reaches `destination::loads::`. A filter that names a test
no convention selects names its package and the test's whole path, as nextest's profiles name
Postgres's `destination::loads::differential::` and the mutants profile its
`source::loads::followed::`.

## Definition of done

A change is done when `just ready` passes, with no lint allowance lacking a reason (use
`#[expect(.., reason = "..")]`), its public items are documented, its tests are behavioral and
cover every defect it fixes, and it uses the vocabulary above.

A connector is done when it meets the bar below, each of its files where [the layout](#layout)
puts it. Each line says what it requires and what checks it:

- `just lint`, and so CI's `lint` job, for what a connector's manifest and its files show
  without a build: among the checks of the whole repository, `xtask bar` holds each connector to
  the bar. It names each requirement by an id, in brackets below, a role's with the role after a
  colon, as `cancel:source`, and checks that a file or a declaration is there, not what it holds,
  which its tests and review hold. A connector is a package named `nurt-connector-<name>`, and
  its roles are the modules of a role it has, `src/source.rs` and `src/destination.rs`;
- a test or a job of CI, as named;
- review, where neither checks it yet: the reviewer of a connector's pull request holds it.

A requirement a connector does not yet meet is named in its manifest's `owes`, by its id, with
the work that meets it in a comment beside. `just lint` fails on a requirement unmet that `owes`
does not name, on one `owes` names that is met, so the list only shrinks as work lands, and on
one the bar does not ask of the connector; a line added to `owes` is review's to accept. What a
connector owes of what review holds, [the blueprint](docs/blueprint.md) names, line by line, for
Postgres, the first connector held to the bar.

1. **One crate**, `nurt-connector-<name>`, with the module cut of the Postgres connector's, a
   module a role and the role's own tests in `tests/it/<role>.rs`; one shipped binary whose
   `main` only serves; one certify binary behind a feature. *Checked by* `just lint` [`roles`,
   `tests:<role>`, `shipped` declared] and `just shipped`, the engine's check of what ships; the
   cut and the `main`, by review.
2. **A configuration** type with a JSON Schema, every credential a `Secret`, unknown fields
   refused, and every refusal a typed `Config` error that quotes no value. *Checked by*
   `just lint` [`config`, a fuzz target `<name>_config`, which resolves any JSON as the
   configuration and fails where a refusal quotes a value of it]; what the target holds, and the
   rest, by review.
3. **`check`** succeeds exactly when a run can read or write, and names the missing grant when it
   cannot. *Checked by* review, of the role's tests.
4. **Certification** of each role in the three placements, in process, spawned, and listening
   over mutual TLS, at every major the connector supports. *Checked by* `just lint` [`certify`
   declared, with `tests/it/certify.rs` in process and `tests/it/wire.rs` over the wire;
   `majors`, two or more where a `database` is declared]; CI's `certify` job at the oldest and
   newest majors, and nightly's at each; each role in each placement, by review, until the engine
   reports what a run certified.
5. **A type table** in the user's guide, generated from or checked by a test: every type of the
   system, what it lands as, and what is refused. *Checked by* review.
6. **Fuzzing**: a fuzz target for every parser of input the connector does not control, what its
   system sends, the state it stored, certificates and a catalog's text among them. *Checked by*
   `just lint` [`fuzz`, one or more; `seeds:<target>`, a seed in `fuzz/seeds/<name>/<target>/`;
   `options:<target>`, its options setting `-malloc_limit_mb`]; CI's `fuzz-check`, which builds
   each target a pull request reaches and runs it over its seeds; nightly's `fuzz`; a target for
   every parser, by review.
7. **Faults**: each role's fault tests, the connector killed, its connections cut and the system
   restarted, each converging to every row once; and each class of fault its system has, as a
   statement cancelled by the server, a TLS connection cut, latency, a silent network, a standby
   promoted and a writer beside a read. *Checked by* `just lint` [`faults` declared;
   `faults:<role>`, `tests/it/faults/<role>.rs`]; nightly's twenty runs of them (`just faults`);
   the classes, by review.
8. **Secrets and values**: no credential in any error, log, span or report, checked by a test that
   plants one at every boundary, and no row's value in an error. *Checked by* `just lint`
   [`secrets`, `tests/it/secrets.rs`]; every boundary, and the values, by review.
9. **Benchmarks** with a bare-system baseline, and a record in `docs/connectors/<name>/perf` with
   its machine, method, commit and range. *Checked by* `just lint` [`bench`, one or more;
   `paper:<bench>`, `perf/<bench>.md`]; CI's `bench-check`, which runs each case once; the
   baseline and the record, by review.
10. **Examples** run through the `nurt` CLI and the connector's shipped binary, tested as their
    README's commands are written; a connector may add one Rust example that embeds it through
    the facade, with a test of its own. *Checked by* `just lint` [`example`, a CLI example in
    `examples/<name>/`]; CI's `examples` job.
11. **A user's guide**: setup of the system, least-privilege grants, every configuration field,
    the type table, the limits, and for each role an Errors table of every code that reaches its
    user, which a test holds to the code both ways: the connector's own codes, the SDK's it gives
    itself, and those `nurt_connector::codes::given_by` the parts of the SDK it uses, as its
    planner or its source adapter, give on its behalf, the SDK's each marked `(SDK)`. The codes
    the protocol, the host and certification give are the same for every connector: the
    engine's documentation lists them, and the guide names them once, with a link to that list,
    its table leaving them out. *Checked by* `just lint` [`guide`,
    `docs/connectors/<name>/README.md`]; the Errors tables, by the guide's test; the rest, by
    review.
12. **Decision records**, one for each choice a later connector would otherwise make again.
    *Checked by* review.
13. **Coverage** floors no lower than 97 % of lines and 94 % of branches, each the total measured
    when it was set less half a point. *Checked by* `just lint` [`coverage` declared, no floor
    below the bar's]; CI's `coverage` job, which fails below a floor and names the files least
    covered; floors that follow the totals, and each file's coverage, by review, until the
    engine's gate holds a floor a file.
14. **Mutation**: no mutant of a change survives its tests, nor of the whole package each night.
    *Checked by* `just lint` [`mutants` declared]; nightly's shards, and its `mutants-diff` of each
    package changed since the last green night; `just ready` before a push, by review.
15. **Drawn values** of every type a role reads or writes, round-tripped through it against its
    system. *Checked by* review; nightly's `properties` draws them at the server cases the
    connector declares, where they are properties.
16. **A differential test** of what the connector writes or reads against a reference.
    *Checked by* review.
17. **Cancellation**: each role's calls cut at every wait by the engine's harness, in a module
    named `cancel`. *Checked by* `just lint` [`cancel:<role>`, a `cancel.rs` beneath a `tests`
    module of `src/<role>/`, or in `tests/it/<role>/`]; CI's runs and each mutant's, which run it
    alone; every call cut, by review.
18. **A soak** of each role that runs continuously, each in a module of the role's name under
    `soak::`. *Checked by* `just lint` [`soak:<role>`, `soak` declared, with
    `tests/it/soak/<role>.rs`]; nightly's hour of them, which `just soak` runs beside each other;
    what each soak holds, by review.
19. **Properties** of the pure code that plans, splits, encodes and decodes. *Checked by* review;
    nightly's `properties`, which draws each that needs no server 10,000 times, within the hour
    of a package whose tests depend on proptest.
