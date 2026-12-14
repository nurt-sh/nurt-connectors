# ADR 0007: CI runs what a change reaches, planned from what each package declares

Status: accepted, 2026-12-05.

## Context

Every job of the pull-request workflow ran the whole workspace: a typo fixed in a decision record
ran Postgres 15 and 19 on Linux, macOS, certification, coverage, the benches and the examples. In
a repository of a hundred connectors, each change would run a hundred connectors' suites, and
every connector added would be another edit to each workflow: the test matrix named Postgres's
majors, nightly listed the fuzz targets and the crate whose mutants it ran, and the recipes named
the Postgres crate. The blueprint listed each of those places.

What a change can reach is knowable from where its paths lie. `cargo metadata` lists each package
of a workspace, its directory and its dependencies; a few files are read by every package's
checks; documents are read by the checks of the whole repository alone, but for a guide whose
tables a connector's tests check, and a README an example's test prints.

The engine's `xtask` has two commands near this. `deps` checks that the engine's crates depend on
each other only as its architecture allows, and computes no reach. `touched` computes the crates a
change reaches over normal and build dependencies, and leaves dev-dependencies out, since the
proofs it serves build no test; it reads the engine's own workspace and takes no root. Here a
change to the testkit must reach every connector whose tests use it, which is a dev-dependency,
and a plan needs more than the crates: what each package declares, the examples' and the fuzz
targets' workspaces, the documents a test reads, and the matrices of the jobs. That is this
repository's own automation, as `touched` is the engine's, and no gap in the engine.

## Decision

**A plan computes what a change reaches.** `xtask`, a package of this workspace as the engine's
is of its own, reads the paths a change holds, `git diff --name-only --no-renames` from the commit
where the change meets its base: a pull request's merge against its first parent, a push to
`main` against the commit before it, and a contributor's branch with what is not committed and the
files not yet added. A file moved is both its old path and its new one; a file deleted is its old
path. Each path selects what reads it:

| A changed path | Selects |
|---|---|
| `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `mise.toml`, `mise.lock`, `justfile`, `clippy.toml`, `.cargo/`, `.config/`, `.github/workflows/`, `.github/sandbox.sh`, `.github/server.sh`, `.github/required.sh`, `scripts/` and `xtask/` | everything |
| a package's directory, or a path among the `inputs` it declares | that package |
| `docs/connectors/<connector>/`, a connector's guide, but its perf papers in `perf/` and its decision records in `adr/` | the connector the directory names, as a recipe takes its name; everything where it names no package |
| the rest of `docs/`, the root's Markdown files, `LICENSE`, `deny.toml`, `committed.toml`, `_typos.toml`, `taplo.toml`, `rustfmt.toml`, `.gitignore`, `.github/pull_request_template.md` and `examples/README.md` | no package: only the checks of the whole repository read them, which every run runs |
| an example's directory, a CLI example's `examples/<connector>/<example>/` or the Rust example's under `examples/rust/` | that example |
| the harness, `examples/rust/harness/` | every CLI example |
| the examples' workspace's own files, its manifest and lockfile | every example |
| any other path under `examples/`, which a directory of no connector's would be, and which the plan refuses | everything |
| `fuzz/fuzz_targets/<connector>/<name>.rs`, its libFuzzer options beside it, `<name>.options`, and `fuzz/seeds/<connector>/<name>/` | that fuzz target, `<connector>_<name>` |
| the fuzzing workspace's own files | every fuzz target |
| `python/` | nothing: the plan fails, as no CI covers `python/` yet |
| any other path, such as a crate's directory no package holds any more | everything |

Each package selected then selects every package that depends on it, as a normal, build or
dev-dependency, directly or not; each example that uses a package selected, a CLI example the
connector its directory names, whose shipped binary it runs; and each fuzz target of a package
selected. A rule narrows only where it is known to be narrow: a path no rule names
runs everything, and so does a base git cannot read.

**What runs everything, and what is narrowed.**

- The workspace's `Cargo.toml` holds the engine's commit, the lints, the profiles and every
  dependency's version, and `Cargo.lock` the resolution of them all: each runs everything.
  Narrowing both is computable without the network, and is the next narrowing to make, for
  dependency updates, which change both files. The lockfile is the resolved graph, every kind of
  edge in it, so the members it reaches from the entries that differ between the base's lockfile
  and the change's are a superset of what the change rebuilds; a change confined to the
  manifest's `[workspace.dependencies]` reaches the members that inherit the entries it changed,
  and the rest of the manifest runs everything. It is not made yet: a mistake in it merges an
  update untested, which only the nightly run would find.
- The toolchain, the tools mise installs, the recipes and the configurations of clippy, cargo and
  nextest say what every job runs and how.
- The workflows, the scripts they and the recipes run, and `xtask` are the machinery of every
  run: a change to them runs everything, which tests the machinery.
- `deny.toml`, `rustfmt.toml`, `_typos.toml`, `taplo.toml`, `committed.toml` and `STYLE.md`
  configure checks of the whole repository alone. `rustfmt.toml` configures the examples'
  formatting too, which those checks run for both workspaces.
- The documents are read by the checks of the whole repository, typos and the links to the
  engine, but a connector's tests read its guide, whose type table and grants they check. Each
  guide is `docs/connectors/<connector>/` and reaches its connector by that name, with no
  declaration to forget; a guide whose directory names no package runs everything. The
  connector's perf papers, in the guide's `perf/`, and its decision records, in the guide's
  `adr/`, are read by no test, and reach no package. A package declares any other path its tests
  read among its `inputs`, and the example's README lies in the example's directory.
- An example is its own: a change to it runs it, and not its connector. A fuzz target is its
  own too: a change to its file, its options or its seeds runs it alone, as a change to its
  connector runs it beside the connector's jobs. A pull request and a push to `main` build each
  target reached and run it once over its seeds (`just fuzz-check`), so a change that breaks one,
  in the target or in the connector source a target includes, or that makes a seed fail, fails
  there; the nightly run fuzzes it.
- A Python connector, when one comes, lives in `python/<connector>/` and declares the same keys in
  its `pyproject.toml`, under `[tool.nurt.ci]`. Until a workflow runs its checks, a change under
  `python/` fails the plan, saying that no CI covers it: running everything would test none of it,
  and the failure has the first Python connector bring its workflow, a `package.yml` that runs
  `uv` and `pytest`, which the plan's Python connectors then call.

**A package declares its CI needs as data,** in `[package.metadata.nurt.ci]` of its manifest,
which `cargo metadata` reports. Every package of the workspace declares the table, the testkit and
`xtask` too, and in it where its tests run and whether in the sandbox; the plan fails on a package
that leaves out either, so no package is left untested, or tested on fewer systems or outside the
sandbox, unseen.

| Key | What it says | Where it is not given |
|---|---|---|
| `platforms` | `linux`, `macos`: the systems its tests and compile checks run on | refused |
| `database`, `majors`, `default-major` | the server its tests start, which `scripts/<database>/server.sh` starts and `NURT_<DATABASE>_VERSION` picks the major of; every major the package supports, oldest first; and the major a run of one server takes | no server |
| `sandbox` | whether its tests spawn a binary in the sandbox nurt ships, which a job on Linux then makes, and `NURT_REQUIRE_SANDBOX` requires | refused |
| `inputs` | the paths outside its directory and its guide that its tests read, each of which the repository must have, a directory with its `/` or without | none |
| `certify`, `shipped`, `faults`, `soak` | the nextest arguments that select each part's tests; `shipped` runs in certification's job | the part is not run |
| `ships`, `surfaces` | the binaries the package ships, and its features that add a test's or certification's surface, which the engine's `xtask shipped` checks a build of the package alone against, beside the engine's own; given with `shipped` alone, which needs `ships` and takes `surfaces` where the package adds any | `ships` refused with `shipped`; `surfaces` none, as without `shipped` |
| `coverage` | `{ lines, branches }`, the floors of its own code's coverage | not measured |
| `mutants` | the shards nightly cuts its mutation testing into | not run |
| `properties` | `{ server-cases }`, the cases each of its properties that sends them to a server draws each night, sized from its measured nights so its properties' job ends within three quarters of its hour; refused where the package depends on no proptest | each such property draws its own default |
| `fuzz` | the targets of `fuzz/` that fuzz its code, each declared by one package and named `<connector>_<name>` after its file, `fuzz/fuzz_targets/<connector>/<name>.rs`, in the directory of the declaring package's connector, with the libFuzzer options it needs, if any, in `<name>.options` beside its file, which the plan refuses beside no target's file | none |
| `owes` | what a connector does not yet meet of the bar CONTRIBUTING.md's definition of done sets, each requirement by the id `just lint` names it by, which `just lint` holds to what is still unmet, so the list only shrinks | none |

A bench is not declared: a package with a bench target runs `bench-check`. Nor are properties: a
package that depends on proptest, whose cases `PROPTEST_CASES` sets, runs its properties at many
cases each night, and declares, with `properties`, only how many those that need a server draw.
What reaches a shell, a
job's name or a variable's name is checked when it is read: a database is a lower-case word, a
major a number, and a package, an example or a fuzz target a name of lower-case letters, digits,
`-` and `_`.

**The pull-request workflow.** `ci.yml` runs:

- `plan`, which builds `xtask` and writes two matrices to its outputs, `compile` and `packages`,
  and the plan as `just affected` prints it to the run's summary;
- the checks of the whole repository, which no change narrows: `lint`, `just global-checks`, the
  lockfiles, `STYLE.md` and the links to the engine, each example's image, the formatting of both
  workspaces, typos, the engine's lint, the advisories, each git source's commit on its
  repository's `main` (`xtask sources`), actionlint and shellcheck, on Linux alone
  as none depends on the system; `pins`, alone with the token; and `commits`;
- `compile`, `just compile-checks` on each system over the packages reached that run on it,
  twenty a job: clippy, rustdoc and cargo-hack in one build, which shares the dependencies the
  packages share. It is cheaper than a job a package, and as correct as the workspace's, since
  the plan holds every package that depends on one changed; twenty a job keeps each within its
  limit where a change reaches a hundred;
- `packages`, a matrix of the packages reached, and of those whose examples or fuzz targets are,
  each calling `package.yml` with each of its jobs' rows: its tests on Linux at the oldest and
  newest majors it supports and on macOS at its default, its certification on Linux at the same
  majors, then the check of its shipped binary, its coverage and benches at its default, its fuzz
  targets reached, built and run once over their seeds in one job, so the connector builds once
  for them, and its examples reached at its default, which their compose files name, in the
  sandbox where a CLI example is among them. A job of `package.yml` that has no rows is skipped;
  the examples of a hundred connectors so stay within a matrix's 256 jobs, as their tests do;
- and `required`, the one check branch protection requires, since a matrix the plan writes cannot
  be required by name. It needs every job and runs whatever they did. It passes where the plan,
  `lint` and `pins` passed, `commits` on a pull request, and each matrix job passed or was skipped
  where the plan named none of its rows. A job skipped otherwise, as when the plan fails, fails it.
  `.github/required.sh` decides, which `xtask`'s tests run as a script; it is given, for each
  matrix job, whether the plan named rows, `true` or `false`, and not the rows, whose size grows
  with the packages past what a step's environment holds.

A push to `main` runs the same, planned against the commit before it, at each package's default
major; where GitHub names no commit before it, everything runs.

A row names its runner, its server and its major, and `.github/server.sh` names them in the job's
environment: `NURT_<DATABASE>_VERSION`, `NURT_REQUIRE_<DATABASE>=1` on Linux, and
`NURT_TEST_<DATABASE>_TMPFS=1` where the row asks. Those values come from manifests a pull request
can change, so the script refuses a database that is not a lower-case word and a major that is
not a number, and no `run:` step interpolates a value of the plan: each reaches its step through
`env:`. The workflows keep every other property they had: a token that reads the repository and
nothing else, given to `pins` alone among the jobs that run the repository's code; actions by
commit, `persist-credentials: false`, mise held to its checksums, and the sandbox nurt ships in
each test, certification and coverage job of a package that declares it.

**The caches are shared.** Every package's jobs of one kind share a cache on each system, so the
connectors share the builds of the dependencies they have in common, the engine's, Arrow's,
tokio's and rustls's: `<system>-dev` for the tests, the benches, the faults, the soak, the
properties and the examples, `<system>-certify` for the certification and the shipped binary's
release build, `<system>-coverage` for coverage's instrumented build and `<system>-check` for the
compile checks. One job saves each, on `main` alone: the plan marks its row, the first of the package the
most packages use, which builds what they build alike, the testkit today, and the first compile
job of each system. Every other job restores the cache and saves nothing, and a pull request saves
none. The examples' jobs keep one more cache, of the `nurt` and the reference connectors they
build from the engine's checkout, keyed by the engine's commit, the toolchain and the system: the
first job to build them saves it, as a commit's binaries never change, so they build once a pin. Features unify within the package a job builds, so a connector finds in the cache what it
builds as the testkit does, and builds the rest. The caches number about eight for each lockfile,
whatever the number of connectors: Linux's four and macOS's `-dev` and `-check`, and `plan`'s and
`lint`'s own, beside mise's, which are small. The nightly fuzzing keeps one more a fuzz target, its
corpus, which grows with the targets, not with the lockfile, and which its weekly minimising keeps
small. A change of the lockfile, or of the toolchain, saves
a new set, and GitHub evicts the old as the ten gigabytes fill.

**GitHub's limits.** A matrix runs at most 256 jobs. The packages are one matrix, and each
package's jobs are matrices of their own inside `package.yml`, so a change that reaches a hundred
connectors runs a hundred calls of a few jobs each, not a matrix of three hundred tests. Whether
the matrices inside a called workflow count against the calling matrix's limit, or against a
limit of a run's jobs in all, three packages cannot show: it is an open risk until a plan of many
packages runs. If it bites, the plan cuts the `packages` matrix into parts of a hundred, each a
job of `ci.yml` calling `package.yml` for its packages, which `required` reads together; past that,
each kind of job becomes one flat matrix in `ci.yml`, its rows cut into parts the same way, and
the calls per package go.

**The nightly run** plans every package with `--event nightly` and calls `package.yml` for each:
its tests at every major on Linux, the newest with the tests of a server on a tmpfs; its
certification and its examples at every major; its fault tests twenty times over, its soak for an
hour and, where its tests depend on proptest, its properties within an hour, at its default
major; each of its fuzz targets for twenty minutes, from a corpus kept for it in a cache of its
own, restored from the newest night's and saved anew under the run's key, minimised first on
Sundays or where a run asks, and its crash, where it finds one, kept as an artifact of the run;
and its mutants in the shards it declares. A package's night is a group of jobs of its own, so a
red night names the package.

The properties' hour is a budget that scales: a hundred connectors' properties take a hundred
runner-hours, where hours more each would not fit the night. In it, `just properties` runs a
property that needs no server, a test of a module's outside its `tests::server::`, at 10,000
cases, each a few microseconds to milliseconds; and one that sends its cases to a server, an
integration test or a test in a module's `tests::server::`, as ADR 0002 lays them out, each case
a round trip or a whole load, at the `server-cases` its package declares under `properties`, or
at its own default where it declares none. A connector sizes that count from its measured nights,
so its job ends within three quarters of the hour, which is where nextest's `properties` profile
ends a test: one that outgrows it fails by its name, and its count comes down. Neither proptest
nor nextest runs a property for a time rather than a count, so the count is what is sized.
Postgres's is 4,000, beside the 64 to 256 a run of its tests draws: the part of its job no count
moves, its build, its server and its pass of 10,000 cases, takes some eleven minutes, and its
differential test, which takes the server pass's time, 0.37 s a case, so the job ends near 36.

Each night also runs, for each package that declares its mutants and whose own directory changed
since the last green night, the mutants of that change against that night's commit,
`just mutants-diff <commit> 2 <package>`: a change merged without its author's `just ready` shows
within a day, and the job costs the change's own mutants, so it stays cheap at a hundred
connectors, where a change reaches few. A job of its own, `since`, whose token may read the
workflow's runs and which runs nothing of the repository's, reads that commit from the newest
scheduled run on `main` that passed, and the plan, `xtask plan --since <commit>`, names the
packages; where no night was green, none runs, and the full pass stands. Each mutation job keeps
cargo-mutants' `mutants.out`, its outcomes and each mutant's log, as an artifact of the run.

`advisories` stays a job of the whole repository, and `report` reads every job as before, a job the
plan named no rows of being skipped and not red.

**The nightly run at scale, designed and not built.** A connector's night is some twenty jobs, the
mutants' eight shards of up to four hours and an hour's soak among them, so a hundred connectors
ask some two thousand jobs and runner-hours a night, more than a night holds at a hosted runner's
concurrency. The plan then splits the night: the short suite, each package's tests and
certification at every major, runs every night for every package; the long parts, the faults,
the soak, the properties, the fuzz targets and the mutants, run each night for the packages a
change reached since
the last green night, which `xtask plan --base <that commit>` computes as a pull request's plan,
and for a seventh of the rest, chosen by the package's place in the plan and the day of the week,
so that each package's long parts run at least once a week. The last green night's commit is the
one `since` reads already for the mutants of each change.

**Releases, designed and not built.** A connector is released alone. Its crate takes a version of
its own when it first ships, in place of the workspace's `0.0.0`, and a release is a tag that names
the connector and the version, `postgres-v0.1.0`. A `release.yml` on such tags has `xtask` read
the tag, find the connector by its name, and check that the tag's version is the crate's; then
runs the connector's nightly plan, and builds its shipped binary alone, `cargo build --release
--locked -p nurt-connector-postgres --bin nurt-connector-postgres`, on each target, checked as
`just shipped` checks it. The binaries, their checksums and their provenance attestations are
published to a GitHub release of that tag, by a job of their own, the only one whose token may
write. A change that reaches every connector, such as the testkit's, releases none until each is
tagged. A Python connector's tag names it the same way, and its release publishes its package.

**The same scope by hand.** The recipes take packages, each by its name, by its connector's
(`postgres`) or by what follows `connectors-` (`testkit`): `just test postgres`, `just certify
postgres`, `just compile-checks postgres`, `just coverage postgres`, `just bench-check postgres`,
`just faults postgres 5`, `just soak postgres 600`, `just properties postgres 1000` and `just
mutants postgres`, and `just
examples` takes examples, each by its name, as `just examples postgres-load`, or every one of a
connector by its name, as `just examples postgres`, and `just fuzz-check` fuzz targets, as
`just fuzz-check postgres_config`. Where none is named, a recipe runs every package that has
the part, so `just ci` and `just ready` run everything, as before. A word after the names that
names nothing is refused, with every name a recipe takes, rather than handed to nextest as a
filter that matches no test and passes: a test's name goes after `--` or in `-E`. The recipes
need bash 3.2, macOS's own, and use nothing newer, but `bench`, which runs on Linux alone.
`just affected [base] [head]` prints what a change reaches, the jobs a pull request runs for it
and the recipes that run the same.

## Consequences

- A change to one connector runs that connector's jobs, its examples' and the checks of the whole
  repository; a change to the testkit runs every package built on it; a document runs the checks
  of the whole repository alone; a change to the workspace's files, the recipes or the workflows
  runs everything.
- A new connector declares its needs in its manifest and changes no workflow. A new database adds
  its script, its module of the testkit and the declarations that name it; the workflows name no
  database.
- `xtask` decides what runs, and a defect in it skips a job. A change to it runs everything, its
  tests cover each kind of path, and the nightly run runs everything whatever it decides.
- `main` runs what each push reaches: a package no push reached for a while is tested each night.
- A connector builds, in each job, the dependencies the testkit does not have, as no cache holds
  them, in exchange for caches whose number does not grow with the connectors.
- No change under `python/` merges before a workflow runs its checks.
- Every run waits for the plan, which builds `xtask`, a minute on a cold cache. A change that
  reaches everything runs more jobs than before: each package's tests in jobs of their own, the
  testkit's among them, each building its dependencies.
- macOS runs a package's compile checks and tests only where it declares `macos`, and the checks
  of the whole repository no longer run there, as none depends on the system.
- Branch protection requires `required` alone, in place of each job's name.
- A dependency update runs everything until the narrowing of the lockfile and the manifest is
  made, and the nightly run runs every long part for every package until it is split.
