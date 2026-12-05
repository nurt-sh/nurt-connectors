# The blueprint

A connector of this repository, or of a later repository that copies it, is done when each line
of the checklist in [CONTRIBUTING.md](../CONTRIBUTING.md#definition-of-done) holds. Postgres is
the first to meet it. For each line, this page names the files that show it done for the
Postgres destination, which is what to read and copy, and what the Postgres source, still to
come, owes it. A path under `crates/` is in `crates/nurt-connector-postgres` unless it names
another crate.

The source comes in two more steps of work: first the queried source, its discovery, the read
direction of every Postgres type, and full and incremental reads; then change data capture,
opened by its four spikes.

| | The line | Done for the destination by | Owed by the source |
|---|---|---|---|
| 1 | One crate with the module cut of the Postgres connector's; one shipped binary whose `main` only serves; one certify binary behind a feature | `crates/nurt-connector-postgres/`: `src/lib.rs` and its modules, `src/bin/nurt-connector-postgres.rs`, `src/bin/nurt-connector-postgres-certify.rs` behind `certify` in `Cargo.toml`; `tests/it/shipped.rs`, which `just shipped` runs; [ADR 0002](adr/0002-one-crate-a-connector.md) | The `source` module, on the same `config`, `connect` and `types`, served by the same binaries |
| 2 | A configuration type with a JSON Schema, every credential a `Secret`, unknown fields refused, and every refusal a typed `Config` error that quotes no value | `src/config.rs`, `src/config/tls.rs`, `src/config/login.rs`, `PostgresDestinationConfig` in `src/destination.rs`; `src/config/tests.rs`; `tests/it/session.rs`; `fuzz/fuzz_targets/postgres_config.rs` | The source's fields: the schemas it reads, the publication, the slot and whether to create it, and each table's cursor column and columns read as text |
| 3 | `check` succeeds exactly when a run can read or write, and names the missing grant when it cannot | `check` in `src/destination.rs`, `prepared` and `granted` in `src/destination/session.rs`; `tests/it/session.rs`: `check_names_a_missing_grant`, `check_names_a_missing_usage`, `check_passes_exactly_when_open_does`, `the_guides_grants_are_what_check_needs` | The source's `check`: `CONNECT`, `USAGE` and `SELECT` for a queried source, and the `REPLICATION` attribute, the publication, the slot and each published table's replica identity for change data capture |
| 4 | Certification of each role in the three placements: in process, spawned, and listening over mutual TLS | `tests/it/certify.rs` in process, `tests/it/wire.rs` spawned and listening, `crates/connectors-testkit/src/certify.rs`; `just certify` and CI's `certify` job | The queried source's and the change source's certification, each with the report the design expects of it |
| 5 | A type table in the user's guide, generated from or checked by a test: every type of the system, what it lands as, and what is refused | [types](connectors/postgres/types.md), `src/types.rs`; `src/types/tests/guide.rs`, `the_type_table_in_the_guide_is_the_code_s`; the round trips against Postgres in `src/types/tests/server.rs` | The read direction of every Postgres type: numerics with and without precision and their special values, times and intervals, arrays, enums, domains, ranges, composites, network and geometric types and extensions' types, and the `as_text` way out, in the same table |
| 6 | Fuzz targets for every decoder of bytes the connector does not control | `fuzz/fuzz_targets/postgres_copy_decode.rs`, the binary `COPY` decoder; `fuzz/fuzz_targets/postgres_config.rs`, the configuration and its `dsn`; `fuzz/fuzz_targets/postgres_login.rs`, the login follower of `src/connect/login.rs`, which reads the server's login messages; `just fuzz` and the nightly `fuzz` job | The `pgoutput` decoder |
| 7 | Fault tests: the connector killed, its connections cut, the system restarted, each converging to every row once | `tests/it/faults.rs`: connections cut while staging and at each point of a commit, Postgres restarted, a statement stalled past its timeout; `tests/it/commit/faults.rs`, `tests/it/writer/faults.rs`; the testkit's proxy, `crates/connectors-testkit/src/postgres/proxy.rs`. The shipped binary killed during a run, `tests/it/faults/killed.rs`, and a full disk, `tests/it/faults/disk.rs`, which runs only where `NURT_TEST_POSTGRES_TMPFS=1` is set, as the nightly `faults` job and the nightly `test` job at 19 set it, so `just test` skips it; `just faults`, which repeats them, and the nightly `faults` job | The source's faults, and change data capture's: the slot dropped, and the slot never ahead of the destination through every kill |
| 8 | A secret scan: no credential in any error, log, span or report, checked by a test that plants one at every boundary | `tests/it/secrets.rs`, `no_secret_leaves_the_connector`, with a binary that panics for it, `tests/bin/panicking.rs`, behind the `panicking` feature the shipped build never has; a refused login is told by its `SQLSTATE` and condition alone, `src/connect/errors.rs` | The source's boundaries in the same scan |
| 9 | Benchmarks with a bare-system baseline, and a record in `docs/perf` with its machine, method, commit and range | `crates/nurt-connector-postgres/benches/destination.rs`, `crates/connectors-testkit/src/bench.rs`, `just bench` and `just bench-check`; the record, [`docs/perf/postgres-destination.md`](perf/postgres-destination.md): its method, machine, commit, figures and ranges, each case's share of its baseline, and where an append's time goes; and its [loading at once](perf/postgres-destination.md#loading-at-once), several tables, table writers or pipelines beside as many bare `COPY`s, with its rules and their verdicts | The source's benches, a snapshot's rows a second against a bare `COPY … TO STDOUT` and changes a second against `pg_recvlogical`, with their records. Owed by the destination's record: the case that loads at once through the engine's own runtime, which shows how the engine routes a run's streams to its writers (Task 21b); every case measured again at the engine's next pin, the loading at once among them, whose commit rule was inconclusive here; the changes cases measured again at that pin, which rewrites the change merge; a change stream's first load, a million changes into an empty table, measured once that pin lands; the destination's round trips and catalog reads at every flush and commit, an open finding; and the staging index of an appending table, the engine's, whose kind a dialect cannot choose |
| 10 | Examples that run with one command, print what their README shows, and are tested | `examples/rust/postgres-load/`: its README, `src/main.rs`, `nurt.yaml`, `compose.yaml` and `tests/it/main.rs`; `just examples` and CI's `examples` job. The one command, `cargo run -q -p postgres-load`, needs its server and connection first: `docker compose --file examples/rust/postgres-load/compose.yaml up --detach --wait`, then the `export` of `POSTGRES_LOAD_DSN` its README shows | `postgres/query`, a table into SQLite in full and then incrementally, and `postgres/replicate`, Postgres into Postgres by change data capture while rows change. Owed beside them: `postgres-load` connects in the clear (`tls: { mode: disable }`, `allow_plaintext: true`), bound to the loopback by its `compose.yaml`; an example of a server over TLS, with a CA to trust, is not written |
| 11 | A user's guide: setup of the system, least-privilege grants, every configuration field, the type table, and the limits | [`docs/connectors/postgres/`](connectors/postgres/README.md): [the destination](connectors/postgres/destination.md) and [types](connectors/postgres/types.md) | The source's page: its grants, fields, how each table is read and what each read assumes, and the limits of a shared slot |
| 12 | A decision record for each choice a later connector would otherwise make again | [ADR 0001](adr/0001-the-postgres-dialect.md), the dialect and what the destination declares; [0002](adr/0002-one-crate-a-connector.md), one crate a connector; [0003](adr/0003-the-testkit-starts-servers-with-the-container-cli.md), the testkit's server; [0004](adr/0004-a-session-owns-one-connection-and-writers-share-a-pool.md), sessions and the pool; [0005](adr/0005-staging-by-binary-copy-through-stage-bulk.md), staging by binary `COPY`; [0006](adr/0006-a-merging-commit-analyzes-its-staging.md), a merging commit analyzes its staging; [0008](adr/0008-statements-kept-prepared-and-sent-in-flights.md), statements kept prepared and sent in flights | A record of each spike that opens change data capture, of the replication transport, and of the slot shared by a source's streams |

## For a later connector

Copy the layout and the checks, then each line's files in turn:

- the workspace, its lints, `justfile`, `mise.toml`, `deny.toml` and the workflows, which mirror
  the engine's, with `STYLE.md` checked against the engine's at the commit the workspace names;
- `crates/connectors-testkit`, which holds only what a second connector would also use, and
  takes a module of its own for another system's server;
- a crate cut as [ADR 0002](adr/0002-one-crate-a-connector.md) says, its tests where they reach
  what they test;
- an example in `examples/rust`, its README's console block checked by its test;
- a guide in `docs/connectors/<name>`, its type table checked by a test.

A connector meets the checklist line by line, and a line it cannot meet is a gap to close,
named here, not a line to drop.

### What names this connector outside `crates/`

A crate added beside `nurt-connector-postgres` gets the generic gates without a change:
formatting, lints, `deny`, `coverage`, `bench`, `bench-check`, `mutants-diff`, `mutants` and the
engine's lint all read every crate of the workspace. These name Postgres, or its crate, and do
not reach a second connector until each is changed:

- **Recipes** (`justfile`). `certify`, `shipped`, `faults`, `soak` and `soak-build` name
  `-p nurt-connector-postgres` and its `--test it`, `certify` and `shipped` its
  `--features certify`, and `faults` the testkit's own test of a server on a tmpfs beside the
  destination's `faults::`. A second crate's `shipped::` test never runs, since
  `NURT_CHECK_SHIPPED=1` is set only by `just shipped`, which names Postgres's crate alone. Its
  certification never runs in `just certify` or CI's `certify` job, which certify Postgres's crate
  alone. Its faults are never repeated, since `just faults`, which nightly runs 20 times, names
  Postgres's crate alone, and its soak never runs, since `just soak` does too. Add its own line to
  each, or make the recipe loop over `crates/nurt-connector-*`. `fuzz` gives the options of the two
  Postgres targets that need them (`postgres_copy_decode`, `postgres_login`); another target's
  options go beside them. `compose-check` compares the example's `compose.yaml` with the testkit's
  Postgres images.
- **A server.** `test`, `faults`, `soak`, `certify`, `examples`, `bench-check`, `coverage`,
  `mutants` and `mutants-diff` source `scripts/postgres-server.sh`, which has the testkit's binary
  start one Postgres for the run. A system with a server of its own needs a module in
  `crates/connectors-testkit` that starts it, as `postgres` does (container runtime, images by
  digest, a certificate for TLS, a cleanup that outlives a killed process), and a script like that
  one, sourced by the same recipes for its tests; with two servers, one script that starts both, or
  recipes that start the one a crate names.
- **CI** (`.github/workflows/ci.yml`). The `test` job's matrix is Postgres majors
  (`NURT_POSTGRES_VERSION`); `certify` runs `just certify` and `just shipped` on those majors;
  `bench-check`, `coverage` and `examples` start Postgres at the default. A second system's
  versions are another matrix, its server another variable, and each job sets
  `NURT_REQUIRE_POSTGRES` for the database it must have. macOS runs no test that needs a server,
  since its runners have no container runtime, so a defect that shows only there, in code a
  server test reaches, is found by no job; `just test` on a Mac with a container runtime runs
  them.
- **Nightly** (`.github/workflows/nightly.yml`). `test` runs every Postgres major, 15 to 19, with
  `just test` and `just certify`, and the two tests of a server on a tmpfs at 19
  (`NURT_TEST_POSTGRES_TMPFS`); `faults` runs `just faults 20` at the default major and takes
  both tmpfs tests with `NURT_TEST_POSTGRES_TMPFS`; `soak` runs `just soak 3600`, an hour of the
  destination's `soak::` test at the default major, after `just soak-build` under a limit of its
  own; `fuzz` lists the three Postgres targets; `mutants` lists the crate and eight shards of it,
  which a larger crate raises; `report` names every job in its `needs`. A new crate adds its
  entries to each.
- **Configuration.** `.cargo/mutants.toml` excludes the testkit and
  `crates/nurt-connector-postgres/tests/bin/panicking.rs`, the binary that panics for the secret
  scan: a connector with such a binary excludes its own. `justfile`'s `coverage` leaves out
  `/crates/connectors-testkit/` by regular expression. `.config/nextest.toml` names the crate in
  the filters of its overrides, the soak's, the shipped check's and the longest tests' limits,
  and in the `mutants` profile's `default-filter`, which leaves the fault tests out; its `server`
  group runs at most 24 tests at once, sized to the one server's 500 connections at some twenty
  a test, which a connector whose tests hold more lowers. `deny.toml`, `mise.toml` and
  `rust-toolchain.toml` name no connector.
- **Documents.** The README's connectors table and commands, and CONTRIBUTING's variables, which
  name Postgres's.
