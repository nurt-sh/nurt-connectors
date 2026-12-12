# The blueprint

A connector of this repository, or of a later repository that copies it, is done when each line
of the checklist in [CONTRIBUTING.md](../CONTRIBUTING.md#definition-of-done) holds. Postgres is
the first to meet it. For each line, this page names the files that show it done for the
Postgres destination, which is what to read and copy, and what the Postgres source has done of
it and still owes it. A path under `crates/` is in `crates/nurt-connector-postgres` unless it
names another crate.

The source has its configuration, its discovery, its `check`, the read direction of every Postgres
type, and reads of each table, whole, in ranges of its key read in parallel, or by a cursor column,
in full and incrementally; the binaries serve it beside the destination, it is certified in
process, spawned and listening, its loads run through the engine's facade, a full read into
`append`, `replace`, `merge` and `history` and an incremental one into `append`, `merge` and
`history`, every type round-trips through both roles, and its reads converge through faults; its
example reads a table into SQLite in full and then incrementally, and its guide lists every error
it returns. What remains of the queried source is what the table names it owes: its bench's
record.
Then comes change data capture, opened by its four spikes.

| | The line | Done for the destination by | Done and owed by the source |
|---|---|---|---|
| 1 | One crate with the module cut of the Postgres connector's; one shipped binary whose `main` only serves; one certify binary behind a feature | `crates/nurt-connector-postgres/`: `src/lib.rs` and its modules, `src/bin/nurt-connector-postgres.rs`, `src/bin/nurt-connector-postgres-certify.rs` behind `certify` in `Cargo.toml`; the engine's check of what ships, which `just shipped` runs on the `ships` and `surfaces` of `[package.metadata.nurt.ci]`, and `tests/it/shipped.rs`, the release build it runs after; [ADR 0002](adr/0002-one-crate-a-connector.md) | The `source` module, `src/source.rs` and its parts, on the same `config`, `connect` and `types`, served by the same binaries beside the destination |
| 2 | A configuration type with a JSON Schema, every credential a `Secret`, unknown fields refused, and every refusal a typed `Config` error that quotes no value | `src/config.rs`, `src/config/tls.rs`, `src/config/login.rs`, `PostgresDestinationConfig` in `src/destination.rs`; `src/config/tests.rs`; `tests/it/session.rs`; `fuzz/fuzz_targets/postgres/config.rs` | The queried source's fields, in `PostgresSourceConfig`, `src/source/config.rs`: the schemas it reads, each table's cursor column and columns read as text, its readers and its batches' rows; `src/source/config/tests.rs`; `fuzz/fuzz_targets/postgres/config.rs`, which resolves the source's configuration too. Owed: the publication, the slot and whether to create it |
| 3 | `check` succeeds exactly when a run can read or write, and names the missing grant when it cannot | `check` in `src/destination.rs`, `prepared` and `granted` in `src/destination/session.rs`; `tests/it/session.rs`: `check_names_a_missing_grant`, `check_names_a_missing_usage`, `check_passes_exactly_when_open_does`, `the_guides_grants_are_what_check_needs` | The queried source's `check`, in `src/source.rs` and `holds` in `src/source/catalog/standing.rs`: each table it found still stands under its name, with each column it found of the same name and type, holding no nulls where it held none, and the same primary key, and a read can still read it whole: `USAGE`, `SELECT`, no row-level security binding the role, a view's query the server runs, a materialized view holding data; `tests/it/source.rs`: `check_passes_where_reading_can`, `check_fails_where_the_role_lost_select`, `check_fails_where_a_table_changed`, `check_fails_where_a_read_could_no_longer_read_whole`, `the_guides_grants_are_what_reading_needs`; a read, and a plan of a table read by its key, refuse the same, in the same words, before any row, from the same `holds`, in the transaction `src/source/snapshot.rs` opens, which `tests/it/source/refused.rs` holds to `check`'s cases. Owed: the `REPLICATION` attribute, the publication, the slot and each published table's replica identity for change data capture |
| 4 | Certification of each role in the three placements: in process, spawned, and listening over mutual TLS | `tests/it/certify.rs` in process, `tests/it/wire.rs` spawned and listening, `crates/connectors-testkit/src/certify.rs`; `just certify` and CI's `certify` job | The queried source's: `the_source_is_certified_in_process` in `tests/it/certify.rs`, on the tables `source_database` makes there, and `the_source_is_certified_spawned` and `the_source_is_certified_listening` in `tests/it/wire.rs`, through the shipped binary, each with the report [the source's guide](connectors/postgres/source.md#certification) states. Owed: the change source's |
| 5 | A type table in the user's guide, generated from or checked by a test: every type of the system, what it lands as, and what is refused | [types](connectors/postgres/types.md), `src/types.rs`; `src/types/tests/guide.rs`, `the_type_table_in_the_guide_is_the_code_s`; the round trips against Postgres in `src/types/tests/server.rs` | The read direction is on the same page, [reading a table](connectors/postgres/types.md#reading-a-table), from `src/types/read.rs`, checked by `the_read_table_in_the_guide_is_the_code_s` and read from Postgres in `src/types/read/tests/server.rs`, each column's type read by discovery's own query; a column the source's `as_text` lists is read as its text ([the source](connectors/postgres/source.md#configuration)); and every row of it read by the source and loaded by the destination, held to the original in Postgres by the text of each value, and a value of each kind a read refuses refused with its code, `every_type_round_trips_through_both_roles` in `tests/it/source/round_trip.rs`, but a row too large for a frame, which the source's reads test |
| 6 | Fuzz targets for every decoder of bytes the connector does not control | `fuzz/fuzz_targets/postgres/copy_decode.rs`, the binary `COPY` decoder; `fuzz/fuzz_targets/postgres/config.rs`, the configuration and its `dsn`; `fuzz/fuzz_targets/postgres/login.rs`, the login follower of `src/connect/login.rs`, which reads the server's login messages; `just fuzz` and the nightly `fuzz` job | The `pgoutput` decoder |
| 7 | Fault tests: the connector killed, its connections cut, the system restarted, each converging to every row once | `tests/it/faults.rs`: connections cut while staging and at each point of a commit, Postgres restarted, a statement stalled past its timeout; `tests/it/commit/faults.rs`, `tests/it/writer/faults.rs`; the testkit's proxy, `crates/connectors-testkit/src/postgres/proxy.rs`. The shipped binary killed during a run, `tests/it/faults/killed.rs`, and a full disk, `tests/it/faults/disk.rs`, which runs only where `NURT_TEST_POSTGRES_TMPFS=1` is set, as the nightly `faults` job and the nightly `test` job at 19 set it, so `just test` skips it; `just faults`, which repeats them, and the nightly `faults` job | The queried source's, `tests/it/faults/reads.rs`: a read's backend ended by `pg_terminate_backend`, the shipped binary serving the source killed, and its server restarted, each while a read is held unfinished at its `COPY`, from its prepare to its `COMMIT`, behind the testkit's proxy, after a commit of rows already read, each converging to every row once, appended so a row read twice would land twice; under `faults::`, which `just faults` and the nightly `faults` job repeat. Owed: change data capture's, the slot dropped, and the slot never ahead of the destination through every kill |
| 8 | A secret scan: no credential in any error, log, span or report, checked by a test that plants one at every boundary | `tests/it/secrets.rs`, `no_secret_leaves_the_connector`, which reads what the process's panic hook is shown too, with a binary that panics for it, `tests/bin/panicking.rs`, behind the `panicking` feature the shipped build never has; a refused login is told by its `SQLSTATE` and condition alone, `src/connect/errors.rs` | The queried source's boundaries in the same scan, in process and spawned: a failed login, a read refused as `cursor_null`, a read stopped while it waits for rows, and its certification report. Owed: change data capture's |
| 9 | Benchmarks with a bare-system baseline, and a record in `docs/connectors/<name>/perf` with its machine, method, commit and range | `crates/nurt-connector-postgres/benches/destination.rs`, `crates/connectors-testkit/src/bench.rs`, `just bench` and `just bench-check`; the record, a paper, [`docs/connectors/postgres/perf/destination.md`](connectors/postgres/perf/destination.md): the system it measures, its method, machine and commits, its figures and ranges with each case's share of its baseline, where an append's and a merge's time goes, [loading at once](connectors/postgres/perf/destination.md#loading-at-once), several tables, table writers or pipelines beside as many bare `COPY`s, with its rules and their verdicts, and the cases behind a network's latency | The queried source's snapshot, `crates/nurt-connector-postgres/benches/source.rs`: a table of 2,200,000 rows read whole and in ranges of its key, at each batch size, number of readers and range size its rules weigh, each beside the same statements run bare, which `bench::statements` in `src/bench.rs` gives, through the source split by a range size the bench names, `bench::source_factory`; `just bench postgres source` and `just bench-check`; its record, a paper, [`docs/connectors/postgres/perf/source.md`](connectors/postgres/perf/source.md): the system it measures, its method, machine and commit, its figures and ranges with each case's share of its baseline, what holds in every round, and its rules, their verdicts and why no default moved. Owed: changes a second against `pg_recvlogical`, with its record. Owed by the source's paper, as [its limits](connectors/postgres/perf/source.md#limits-and-open-questions) say: what holds a ranged read at four and eight readers, and a read on a runtime of more workers; reads from disk, of wide rows, by a key of another type, whole for want of a key, of a view and by a cursor column; and a read through a whole pipeline, or from a source spawned or reached over the network. Owed by the destination's paper, as [its limits](connectors/postgres/perf/destination.md#limits-and-open-questions) say: a case that loads at once through the engine's own runtime, which shows how the engine routes a run's streams to its writers; why one pipeline's commit at eight tables or table writers is shorter than at one, which the commit rule asks to be examined; a change stream's first load, a million changes into an empty table, and where a change stream's commit spends its time; fewer round trips in a session's open, 50 where a flush takes six and a commit six, or eight where it empties its staging ([ADR 0008](adr/0008-statements-kept-prepared-and-sent-in-flights.md)), and a count of a table writer's; a choice of the kind of an appending table's staging index, which the engine's planner makes and a dialect cannot choose; a load that commits as it goes and stages ahead, whose commits delete from staging; and whether a staging's insert-driven autovacuum, which can take the emptying from a commit, should be left off ([ADR 0009](adr/0009-a-commit-empties-a-staging-that-holds-only-its-rows.md)) |
| 10 | Examples that run with one command, print what their README shows, and are tested | `examples/rust/postgres-load/`: its README, `src/main.rs`, `nurt.yaml`, `compose.yaml` and `tests/it/main.rs`; `just examples` and CI's `examples` job. The one command, `cargo run -q -p postgres-load`, needs its server and connection first: `docker compose --file examples/rust/postgres-load/compose.yaml up --detach --wait`, then the `export` of `POSTGRES_LOAD_DSN` its README shows | `examples/rust/postgres-query/`: the same five files, a table of Postgres into the reference SQLite destination, in full into `replace`, then, once rows are added and changed, incrementally into `merge`, twice, the second committing nothing; its test runs it twice on a database of the testkit's, the second run printing the same, and checks that a login the server refuses is told by its `SQLSTATE` alone; `just examples` and CI's `examples` job. Owed: `postgres/replicate`, Postgres into Postgres by change data capture while rows change. Owed beside them: both examples connect in the clear (`tls: { mode: disable }`, `allow_plaintext: true`), bound to the loopback by their `compose.yaml`; an example of a server over TLS, with a CA to trust, is not written |
| 11 | A user's guide: setup of the system, least-privilege grants, every configuration field, the type table, and the limits | [`docs/connectors/postgres/`](connectors/postgres/README.md): [the destination](connectors/postgres/destination.md) and [types](connectors/postgres/types.md) | [The source](connectors/postgres/source.md): its grants, its fields with their defaults and bounds, what it discovers, what `check` verifies, and how a table is read, whole, in ranges of its key, or by a cursor column, with what such a read assumes, and the reads it refuses; [every error it returns](connectors/postgres/source.md#errors), with its kind, its code and what to do. Owed: the limits of a shared slot |
| 12 | A decision record for each choice a later connector would otherwise make again | [ADR 0001](adr/0001-the-postgres-dialect.md), the dialect and what the destination declares; [0002](adr/0002-one-crate-a-connector.md), one crate a connector; [0003](adr/0003-the-testkit-starts-servers-with-the-container-cli.md), the testkit's server; [0004](adr/0004-a-session-owns-one-connection-and-writers-share-a-pool.md), sessions and the pool; [0005](adr/0005-staging-by-binary-copy-through-stage-bulk.md), staging by binary `COPY`; [0006](adr/0006-a-merging-commit-analyzes-its-staging.md), a merging commit analyzes its staging; [0008](adr/0008-statements-kept-prepared-and-sent-in-flights.md), statements kept prepared and sent in flights | [ADR 0010](adr/0010-key-ranges-carry-their-bounds.md), key ranges carry their bounds; [0011](adr/0011-cursor-reads-checkpoint-between-values.md), cursor reads checkpoint between values. Owed: a record of each spike that opens change data capture, of the replication transport, and of the slot shared by a source's streams |

## For a later connector

Copy the layout and the checks, then each line's files in turn. The layout puts what belongs to
one connector under its name, so that a shared file needs no edit for it and no two connectors
meet in a name, a path or a variable; [CONTRIBUTING](../CONTRIBUTING.md#layout) says where each
thing lies, and the plan and the recipes find each there by its directory, never by a package's
name:

- the workspace, its lints, `justfile`, `mise.toml`, `deny.toml`, `xtask` and the workflows,
  which mirror the engine's, with `STYLE.md` checked against the engine's at the commit the
  workspace names;
- `crates/connectors-testkit`, which holds only what a second connector would also use, and
  takes a module of its own for another system's server, with its script in
  `scripts/<database>/`;
- a crate cut as [ADR 0002](adr/0002-one-crate-a-connector.md) says, its tests where they reach
  what they test, its benches, which `just bench <name> <bench>` times, and its manifest's
  `[package.metadata.nurt.ci]`, which is all the workflows read of it (below);
- an example in `examples/rust`, its README's console block checked by its test;
- a guide in `docs/connectors/<name>`, its type table checked by a test, and its perf papers in
  its `perf/`;
- its fuzz targets in `fuzz/fuzz_targets/<name>/`, each named `<name>_<target>`, and their seeds
  in `fuzz/seeds/<name>/`;
- each variable whose meaning is its own named after it, `NURT_<NAME>_*`.

A connector meets the checklist line by line, and a line it cannot meet is a gap to close,
named here, not a line to drop.

### What a connector declares, and what still names Postgres

A crate added beside `nurt-connector-postgres` declares what CI runs for it in its manifest's
`[package.metadata.nurt.ci]` ([ADR 0007](adr/0007-ci-runs-what-a-change-reaches.md)), and changes
no workflow: `xtask plan` reads the table of each package a change reaches, and the pull-request
and nightly workflows run its jobs through `package.yml`. Postgres's table is the one to copy: the
systems its tests run on and whether in the sandbox, which every table says, its database and the
majors it supports, the nextest arguments that select its certification, its shipped binary's
release build, its faults and its soak, the binaries it ships and its features that add a
test's or certification's surface, which the engine's check of what ships reads, its coverage
floors, its mutants' shards and its fuzz targets. Its guide needs no line: a change under
`docs/connectors/<name>/` reaches the connector of that name, but for its perf papers in `perf/`,
which no test reads, and `inputs` names any other path a connector's tests read, each of which
must exist. A bench needs no line either: a crate with a bench target runs `bench-check`. The
plan refuses a package that declares no table or leaves out `platforms` or `sandbox`, an input the
repository does not have, a fuzz target that no package or two declare or that lies outside its
connector's directory, a target `fuzz/` does not have, and, until a workflow runs their checks, a
change under `python/`; `just affected` prints what a change reaches, and runs.

The recipes take the crate by its name or its connector's, as `just test <name>` and
`just certify <name>`, refuse a name that is no package's, and read the same table, so none names
a connector's crate. These still name Postgres, or its crate, and a second connector changes them
where it needs to:

- **Recipes** (`justfile`). `fuzz` gives the options of the two Postgres targets that need them
  (`postgres_copy_decode`, `postgres_login`); another target's options go beside them.
  `bench-check` runs each bench named `source` a second time with the Postgres source's two
  variables set, `NURT_POSTGRES_BENCH_SOURCE_DEFAULTS` and `NURT_POSTGRES_BENCH_SOURCE_ORDER`,
  which another connector's bench does not read. `compose-check` compares each example's
  `compose.yaml` with the testkit's Postgres images.
- **A server.** Each recipe that runs tests starts, through `scripts/select.sh`, one server of
  each database the packages it runs declare, with `scripts/<database>/server.sh`;
  `scripts/postgres/server.sh` has the testkit's binary start Postgres for the run. A system with
  a server of its own needs a module in `crates/connectors-testkit` that starts it, as `postgres`
  does (container runtime, images by digest, a certificate for TLS, a cleanup that outlives a
  killed process), a binary of the testkit's named after it, `connectors-testkit-<database>`,
  which `soak-build` builds ahead of the soak, a script in a directory named after its database,
  which `just lint` checks with no line of its own and whose trap on the recipe's exit keeps the
  one Postgres's sets, and the declarations that name it. Its variables take the database's name,
  `NURT_<DATABASE>_VERSION`, `NURT_REQUIRE_<DATABASE>` and `NURT_TEST_<DATABASE>_TMPFS`, which
  `.github/server.sh` sets in CI from the plan's rows.
- **CI.** No job names a connector, a database or a major. macOS runs no test that needs a
  server, since its runners have no container runtime, so a defect that shows only there, in
  code a server test reaches, is found by no job; `just test` on a Mac with a container runtime
  runs them.
- **Configuration.** `.cargo/mutants.toml` excludes the testkit and
  `crates/nurt-connector-postgres/tests/bin/panicking.rs`, the binary that panics for the secret
  scan: a connector with such a binary excludes its own. `.config/nextest.toml` names the crate in
  the filters of its overrides, the soak's, the shipped check's and the longest tests' limits,
  and in the `mutants` profile's `default-filter`, which leaves the fault tests out, and the
  source's continuous run, which waits on the engine's plan of its streams every 60 s; its `server`
  group runs at most 24 tests at once, sized to the one server's 500 connections at some twenty
  a test, which a connector whose tests hold more lowers. `deny.toml`, `mise.toml` and
  `rust-toolchain.toml` name no connector.
- **Documents.** The README's connectors table, and CONTRIBUTING's variables, which name
  Postgres's.
