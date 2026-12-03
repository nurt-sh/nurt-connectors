# The connectors repository and the Postgres destination — implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use
> checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stand up `nurt-connectors` as the blueprint every connector copies, and build a
certified Postgres destination in it.

**Architecture:** One crate, `nurt-connector-postgres`, built on the engine's SDK and its SQL
planner `sqlgen`. The connector supplies a Postgres dialect, runs the planner's statements in its
own transactions over `tokio-postgres`, and stages rows by binary `COPY`. Two small engine
changes come first, so that nothing here works around the engine.

**Tech stack:** Rust (edition 2024, the engine's toolchain), `nurt-connector` from git at one
pinned commit, `tokio-postgres` over rustls, Arrow 59, Postgres 15 to 19 in containers.

**Spec:** `docs/superpowers/specs/2026-12-03-postgres-connector-design.md`. Read it first. This
is plan 1 of 3; the queried source and CDC have plans of their own, written later.

**The engine** is checked out beside this repository at `../nurt` (github `nurt-sh/nurt`), at
`f2b4b081ad8eafd989f5d84e4d8679313535b645` when this was written. Read its `AGENTS.md`,
`CONTRIBUTING.md` and `STYLE.md` before writing code in either repository. The SQLite reference
destination, `../nurt/crates/nurt-connector-reference/src/sqlite.rs` and `sqlite/`, is the model
for the destination here: the same planner calls in the same order.

## Global constraints

- The engine is one git dependency at one commit, named once in the root `Cargo.toml`'s
  `[workspace.dependencies]`. Moving the pin is a commit of its own.
- No workaround for an engine gap. A gap whose fix helps every connector is fixed in the engine
  by a pull request there; any other is filed as an issue.
- `#![forbid(unsafe_code)]` at the root of every target: library, binary, test, bench, example,
  fuzz target.
- The engine's `STYLE.md` and vocabulary apply here, `STYLE.md` as a checked copy of the
  engine's at the pinned commit: no `mod.rs`, tests in
  `<module>/tests.rs`, `#[expect(.., reason = "..")]` never `allow`, `biased;` in every
  `select!`, `parking_lot` locks, the words limit and budget as the engine defines them.
- Connector id `sh.nurt.postgres`; crate and shipped binary `nurt-connector-postgres`.
- Postgres 15, 16, 17, 18, 19. Linux and macOS.
- Arrow crates at the engine's major version, 59.
- Licence Apache-2.0; every dependency within the engine's `deny.toml` allow-list.
- TLS is `verify-full` by default. No OpenSSL, no libpq.
- No secret and no part of a connection string in any error, log line, span or report.
- A value is stored as itself or refused with a typed error. Nothing is rounded, cut, re-zoned
  or nulled silently.
- Coverage limits: 97% of lines, 94% of branches, with the integration tests included.
- No mutant of a change may survive `just mutants-diff`.
- Conventional Commits, body lines of at most 72 characters, in both repositories.
- Pushing a branch and opening a pull request, in either repository, need the owner's go-ahead
  the first time. Commit locally until then.

## Branches and pull requests

- Each engine task is a pull request of its own on `nurt-sh/nurt`.
- Here, four pull requests, each from a branch of its own, in order: Part B; Part C; Tasks 7
  to 13 (the destination, certified in process); Tasks 14 to 20.
- `just mutants-diff` runs as the last step of every task that adds code, against the task's
  own change, so no pull request meets its mutants for the first time at its end.
- Nothing is pinned to an unmerged engine commit. Task 11 and the engine lint wait for the
  owner to merge Tasks 2 and 1; Parts B and C and Tasks 7 to 10 do not.

## Review focus

Inputs the spec implies and a user will meet. Each has a test in the task that owns the code.

1. **A role without `CREATE` on the target schema, or a schema that does not exist.** `check`
   fails with a `Config` error that names the schema and the missing grant, before any run
   (Task 9).
2. **The connection lost while a commit is in flight.** The commit's outcome is unknown to the
   client. The next session answers the same commit from the landed key: once, never twice,
   never zero times (Task 12, Task 16).
3. **Table and column names with quotes, upper case, spaces, SQL keywords, 63 bytes of
   multi-byte text.** Each lands under exactly that name or is refused with a typed error; none
   reaches a statement unquoted (Task 7, Task 9).
4. **Batches a destination rarely sees in a demo:** no rows, a subset of the table's columns, a
   column of only nulls, a dictionary-encoded column, a narrower type after a widen. Each stages
   exactly (Task 10, Task 11).
5. **Credentials with `@`, `/`, `%`, `:`, spaces and quotes,** in fields and in a `dsn`. They
   connect, and never appear in an error (Task 5, Task 6, Task 17).

## File structure

```text
Cargo.toml                         workspace, the engine pin, the lint table
rust-toolchain.toml  rustfmt.toml  clippy.toml  taplo.toml  _typos.toml
committed.toml  deny.toml  mise.toml  mise.lock  justfile  .cargo/config.toml  .gitignore
LICENSE  README.md  AGENTS.md  CONTRIBUTING.md  STYLE.md  SECURITY.md
.github/workflows/ci.yml  .github/workflows/nightly.yml
crates/connectors-testkit/
  src/lib.rs                       re-exports
  src/postgres.rs                  a Postgres in a container, or one given by URL
  src/postgres/tls.rs              the test CA and server certificate
  src/certify.rs                   certification runs in the three placements
  src/bench.rs                     the bench method: rounds, records
crates/nurt-connector-postgres/
  src/lib.rs                       PostgresDestination, its configuration; nothing else public
  src/config.rs                    ConnectionConfig: fields or dsn, validation
  src/config/tls.rs                TlsConfig, TlsMode
  src/config/login.rs              Login
  src/connect.rs                   Dialer: one way to open a connection
  src/connect/errors.rs            a Postgres error to a ConnectorError, by SQLSTATE
  src/connect/pool.rs              a pool of dialed connections
  src/types.rs                     the native type table, one place for both directions
  src/types/encode.rs              Arrow columns to binary COPY rows
  src/types/decode.rs              binary COPY rows to Arrow columns
  src/destination.rs               PostgresDestination, capabilities, ReadBack
  src/destination/dialect.rs       Postgres: SqlDialect
  src/destination/database.rs      running sqlgen Statements on a transaction
  src/destination/session.rs       PostgresSession: open, apply_schema, discard, close
  src/destination/session/owners.rs   who owns a table; the witness for each change
  src/destination/session/commit.rs   fence, publish, swap, drop, state, land
  src/destination/session/writer.rs   PostgresWriter: staging by COPY
  src/bin/nurt-connector-postgres.rs
  src/bin/nurt-connector-postgres-certify.rs
  tests/it/main.rs  tests/it/*.rs  integration tests against a real Postgres
  benches/destination.rs
examples/rust/postgres-load/       examples/rust is a workspace of its own, as in the engine
fuzz/                              one workspace for every connector's fuzz targets
docs/adr/  docs/perf/  docs/connectors/postgres/
```

Each `foo.rs` with a `foo/` directory keeps its unit tests in `foo/tests.rs`.

The spec's tree shows an `xtask/` here. None is made in this plan: the engine's `xtask` is run
from the pinned commit (`just engine`, Task 3), and nothing yet needs automation of this
repository's own.

---

## Part A: the engine

Both tasks are done in `../nurt`, each on a branch of its own off `main`, each ending in a pull
request the owner merges. They follow the engine's rules: `just ready` passes before a push.
Parts B and C do not wait for them. Task 11 waits for Task 2, and the engine lint in `just lint`
waits for Task 1; Task 13 moves the pin once both are merged.

### Task 1: the engine's lint takes a root

**Files (in `../nurt`):**
- Modify: `xtask/src/main.rs` (the `Lint` command and `workspace_root`)
- Modify: `xtask/src/unsafe_code.rs` (`AUDITED_CRATE`)
- Test: `xtask/src/lint/tests.rs` or the test module `lint.rs` already has

**Interfaces:**
- Produces: `cargo xtask lint --root <dir>`. Without `--root` it behaves as today. With it, the
  lint reads `<dir>` as a repository: every rule applies, the ADR rule reads `<dir>/docs/adr`
  where that exists, and no crate is the audited one, so `unsafe` is refused everywhere.

- [ ] **Step 1: Write the failing tests**

  Two tests over temporary trees, built by the test:
  - `a_foreign_root_is_linted`: a tree holding `crates/a/src/lib.rs` (starting with
    `#![forbid(unsafe_code)]`) and `crates/a/src/b/mod.rs`. `lint::run` with that root fails
    and its report names `b/mod.rs`.
  - `a_foreign_root_has_no_audited_crate`: a tree holding `crates/nurt-adopt/src/lib.rs` with
    an `unsafe` block. Linted as a foreign root it fails; the engine's own root still passes.

- [ ] **Step 2: Run them and see them fail**

  Run: `cargo test -p xtask a_foreign_root`
  Expected: FAIL, since `lint::run` takes no notion of a foreign root.

- [ ] **Step 3: Implement**

  Add `#[arg(long)] root: Option<PathBuf>` to `Command::Lint`. Pass `lint::run` the root and
  whether it is the engine's own. `AUDITED_CRATE` applies only to the engine's own root.

- [ ] **Step 4: Run the tests, then `just lint` and `just test`**

  Expected: PASS, and `cargo xtask lint` on the engine prints what it printed before.

- [ ] **Step 5: Commit, `just ready`, and ask the owner before pushing**

  `feat(xtask): lint a repository other than this one`

### Task 2: `sqlgen` plans a bulk stage

**Files (in `../nurt`):**
- Modify: `crates/nurt-connector/src/sqlgen/publish.rs` (beside `stage`)
- Modify: `crates/nurt-connector/src/sqlgen.rs` (re-export)
- Test: `crates/nurt-connector/src/sqlgen/publish/tests.rs`
- Modify: `docs/adr/0006-sql-and-file-connectors.md` (one bullet under "Staged rows carry who
  staged them")

**Interfaces:**
- Produces:

  ```rust
  /// Where and how a table writer stages many rows in one statement of the database's own,
  /// as PostgreSQL's `COPY`.
  #[derive(Clone, Debug, PartialEq, Eq)]
  pub struct BulkStage {
      /// The staging table's identifier, unquoted.
      pub table: String,
      /// Every column a staged row holds, unquoted, in order: the staging columns, then
      /// `columns` as given.
      pub columns: Vec<String>,
      /// The values of the staging columns, which every row of the statement repeats:
      /// pipeline, epoch, segment, generation.
      pub leading: [SqlValue; 4],
  }

  impl<D: SqlDialect> SqlPlanner<D> {
      pub fn stage_bulk(
          &self,
          owned: &Owned<'_>,
          table: &TableRef,
          epoch: Epoch,
          segment: SegmentId,
          columns: &[&str],
      ) -> Result<BulkStage>;
  }
  ```

  It refuses what `stage` refuses, under the same codes: a witness of another table, and a
  column named as a staging column (`column_name_reserved`).

- [ ] **Step 1: Write the failing tests**

  - `a_bulk_stage_names_what_a_row_stage_writes`: for one table, epoch, segment and columns,
    `stage_bulk`'s `table`, `columns` and `leading` equal the table, column list and first four
    parameters of `stage`'s statement. Rows written to SQLite through a multi-row `INSERT`
    built from the `BulkStage`, then published, equal rows staged through `stage`.
  - `a_bulk_stage_refuses_a_reserved_column`: a column named `STAGING_COLUMNS[0]` is a `Config`
    error coded `column_name_reserved`.
  - `a_bulk_stage_refuses_another_tables_witness`: an `Owned` of table `a` with a `TableRef` of
    table `b` is refused as `stage` refuses it.

- [ ] **Step 2: Run them and see them fail** (`cargo test -p nurt-connector --features sqlgen bulk_stage`)

- [ ] **Step 3: Implement `stage_bulk`,** sharing the checks and the leading values with `stage`
  so the two cannot drift: `stage` builds its `INSERT` from a `BulkStage`.

- [ ] **Step 4: Run the tests, then `just lint`, `just test`, `just mutants-diff`**

- [ ] **Step 5: Commit, `just ready`, and ask the owner before pushing**

  `feat(sqlgen): plan a bulk stage for destinations that copy rows in`

### Task 2b: duration and size text in the connector SDK

Connector configurations need durations and sizes in the form a pipeline document writes them
(`10s`, `512MiB`). The engine parses that form in `crates/nurt/src/document/units.rs`, private to
the facade, so a connector would have to copy it or take `humantime`, which carries an advisory
the engine ignores.

**Files (in `../nurt`):**
- Move: `crates/nurt/src/document/units.rs` and its tests into `crates/nurt-connector/src/units.rs`
  (public), keeping the facade's behaviour by using it from there.
- Modify: `crates/nurt-connector/src/lib.rs`, `crates/nurt/src/document.rs` and the facade's uses.

**Interfaces:**
- Produces, public in `nurt_connector::units`: the parse and render functions for sizes and
  durations, the JSON Schema of each text form, and the serde `with` modules for `u64` bytes and
  `Duration`, under the names the facade uses today made public. A connector writes
  `#[serde(with = "nurt_connector::units::duration")] connect: Duration` and gets the
  document's grammar, its refusals and its schema.

- [ ] **Step 1: Move the module and its tests; make the API public; the facade uses it.**
- [ ] **Step 2: Add a test in `nurt-connector` that a configuration struct using the serde
  module deserializes `"10s"` and refuses `"10"` and `"10 s"` as the document refuses them, and
  that its JSON Schema is the facade's.**
- [ ] **Step 3: `just lint`, `just test`, `just public-api` (the facade's API must not change),
  `just mutants-diff`.**
- [ ] **Step 4: Commit, and ask the owner before pushing.**
  `refactor(connector): share the document's sizes and durations with connectors`

Until Task 2b is merged and pinned, Task 5 parses its timeouts with a private copy of that
grammar, deleted in the commit that moves the pin.

### Task 2c: `sqlgen`'s change merges and history run on Postgres

Task 8b found three statements `sqlgen` plans that only SQLite takes, each reproduced on
Postgres 15 and 18:

- **A.** `publish/changes.rs` compares a staged flag byte with `X'01'`, which Postgres reads as a
  bit string (`42883 operator does not exist: bytea = bit`).
- **B.** The change merge's and history's compute statement is
  `INSERT INTO staging … SELECT $5, $6, $7, NULL, … UNION ALL SELECT …`; Postgres types bare
  placeholders and `NULL` in a `UNION` as text (`42804 column "_nurt_epoch" is of type bigint but
  expression is of type text`).
- **C.** `MAX`/`MIN` over the `bytea` sequence column, which Postgres has only from 16
  (`42883 function max(bytea) does not exist` on 15).

**Files (in `../nurt`):** `crates/nurt-connector/src/sqlgen/` where each statement is planned,
its tests, and ADR 0028 (the portable forms it lists).

- [ ] **Step 1: Pin each form in a test that fails today:** a planned change merge, history and
  child-table commit holds no `X'` literal; every placeholder and `NULL` in a `UNION`'s select
  list is cast to its column's declared type; no `MAX` or `MIN` takes a byte column.
- [ ] **Step 2: Plan portable forms,** each standard SQL that SQLite also runs, so the existing
  SQLite tests and the differential tests stay green: a flag compared with a bound one-byte
  value (or a dialect hook, if a bind does not fit); `CAST(<placeholder or NULL> AS <the
  dialect's declared type>)`; the greatest or least sequence found without an aggregate over
  bytes (a window function or a correlated `NOT EXISTS`, as the planner already uses).
- [ ] **Step 3: Verify on Postgres** from `nurt-connectors`' Task 8b tests, through a local,
  uncommitted `[patch]` of the engine dependency pointing at this worktree, on Postgres 15 and 18.
- [ ] **Step 4: `just lint`, `just test`, `just mutants-diff`; commit; `just ready`; push and open
  the pull request (the owner approved engine pull requests).**
  `fix(sqlgen): plan change merges that PostgreSQL runs`

Until Task 2c is merged and pinned, Task 8b's change-merge, history, discard/drop and (on 15)
child-table tests stay red on this branch, and Task 12 cannot pass.

---

## Part B: the repository

### Task 3: the workspace and its checks

**Files:** create every top-level file of [File structure](#file-structure) except the two
crates' sources, plus `crates/nurt-connector-postgres/Cargo.toml` and `src/lib.rs`, and
`.github/workflows/ci.yml`.

**Decisions:**
- `Cargo.toml`: `resolver = "3"`, `members = ["crates/*"]`, `exclude = ["examples/rust", "fuzz"]`: the engine's layout for nested workspaces, which the
  engine's lint knows. `examples/rust/.cargo/config.toml` builds the examples into the root's
  `target`, as the engine's does.
  `[workspace.package]`: `version = "0.0.0"`, `edition = "2024"`, `rust-version = "1.98"`,
  `license = "Apache-2.0"`, `repository = "https://github.com/nurt-sh/nurt-connectors"`.
- The engine pin, once:
  `nurt-connector = { git = "https://github.com/nurt-sh/nurt", rev = "f2b4b081ad8eafd989f5d84e4d8679313535b645" }`,
  and the same `rev` for `nurt`, `nurt-certify`, `nurt-host`, `nurt-connector-reference` and
  `nurt-testkit`, which tests use. Every dependency line carries a comment saying why it is
  there, as the engine's do.
- `[workspace.lints]`: the engine's three tables, copied whole from `../nurt/Cargo.toml`, less
  the `kani` cfg.
- `rust-toolchain.toml`, `rustfmt.toml`, `clippy.toml`, `taplo.toml`, `_typos.toml`,
  `committed.toml`, `deny.toml`, `.cargo/config.toml` (the `[env]` block): copied from the
  engine, each trimmed of what names an engine crate.
- `mise.toml`: the engine's tools this repository uses (`just`, `cargo-nextest`,
  `cargo-llvm-cov`, `cargo-deny`, `cargo-mutants`, `cargo-fuzz`, `cargo-hack`, `committed`,
  `typos`, `taplo`, `actionlint`, `pinact`, `shellcheck`, `mold`), at the engine's versions,
  locked in `mise.lock`.
- `justfile` recipes, with the engine's names: `default`, `fmt`, `lint`, `deny`, `test`,
  `coverage`, `style-check`, `mutants-diff`, `ready`, `ci`. Later tasks add `certify`, `examples`, `fuzz`,
  `bench`. `just engine <args>` runs the engine's `xtask` from the pinned commit: it reads the
  `rev` from `Cargo.toml`, checks that commit out into `target/engine`, and runs
  `cargo run --quiet --manifest-path target/engine/xtask/Cargo.toml -- <args>`.
- `just coverage` runs `cargo llvm-cov` with the integration tests and passes its export to
  `just engine coverage-gate <export> --lines 97 --branches 94`.
- `README.md`: what the repository is, the connectors table (Postgres: in progress), the
  commands. `SECURITY.md`: how to report, and a link to the engine's trust model.
- `STYLE.md`: the engine's, byte for byte, at the pinned commit. `just lint` runs
  `just style-check`, which compares it with `target/engine/STYLE.md` (the checkout `just
  engine` keeps) and fails where they differ, saying to copy it again in the commit that moves
  the pin. Nothing in it is edited here.
- `CONTRIBUTING.md`: this repository's own, short: the workflow (branches, pull requests,
  `just ready`), the engine's vocabulary table copied whole, the definition of done as the
  spec's blueprint checklist, and a link to the engine's `CONTRIBUTING.md` at the pinned commit
  for its standard of comments, errors and tests, which applies here.
- `AGENTS.md`: notes for coding agents here: read `STYLE.md` and `CONTRIBUTING.md` first; the
  engine is pinned and never worked around; integration tests need a container runtime.
- `ci.yml`: on pull requests, Linux and macOS: `just lint`, `just test`; Linux alone:
  `just coverage`. Actions are named by commit SHA.
- `lib.rs` holds `#![forbid(unsafe_code)]` and a crate doc comment of one sentence.

- [ ] **Step 1: Write the files.**
- [ ] **Step 2: Run `mise install --locked && just lint && just test`.**
  Expected: both pass; `just lint` runs rustfmt, clippy, typos, taplo, cargo-deny and
  `committed` over the branch.
- [ ] **Step 3: Run `actionlint` and `pinact run --check` on the workflow.** Expected: clean.
- [ ] **Step 4: Commit.** `build: the workspace, its lints and its checks`

### Task 4: the testkit's Postgres

**Files:**
- Create: `crates/connectors-testkit/Cargo.toml`, `src/lib.rs`, `src/postgres.rs`,
  `src/postgres/tls.rs`
- Test: `crates/connectors-testkit/tests/it/main.rs`, `tests/it/postgres.rs`

**Decisions:**
- Containers are started with the container CLI, not a client library: `docker` or `podman`,
  whichever `NURT_CONTAINER_RUNTIME` names or `PATH` holds, in that order. Image
  `docker.io/library/postgres:<major>`, pinned by digest in one table in `postgres.rs`.
- `NURT_TEST_POSTGRES_URL`, where set, names a superuser connection to a server already
  running, and no container is started. `NURT_TEST_POSTGRES_CA` then names the PEM file of the
  CA that signed that server's certificate; a URL without it is refused with a message saying
  so.
- The testkit has a binary, `connectors-testkit-postgres`, that starts the container exactly
  as `Postgres::shared` does, prints the two variables as `export` lines, and stops the
  container when it is interrupted. `just mutants-diff` runs it once and exports what it
  prints, so every mutant shares one server.
- A server the testkit did not start cannot be restarted by it. `Postgres::restart` panics
  there, and `Postgres::restartable` says which case holds, so a test that restarts returns
  early where it cannot.
- **macOS.** CI's macOS job runs lint and the tests that need no server; it does not set
  `NURT_REQUIRE_POSTGRES`, so the integration tests return early there. Check first whether
  GitHub's macOS runners can start a container; if they can, set it there too. A developer on
  macOS with a container runtime runs everything.
- `NURT_POSTGRES_VERSION` picks the major, `18` by default.
- Where neither a URL nor a container runtime is found, `Postgres::shared` returns `None` and
  the calling test returns early, printing why. With `NURT_REQUIRE_POSTGRES=1` it panics
  instead. CI sets it.
- The server runs with TLS on: `tls.rs` makes a CA and a server certificate for `localhost`
  with `rcgen`, written to a temporary directory the container mounts.
- A container is removed when its process ends: `--rm`, and a label the testkit also sweeps for
  at start.

**Interfaces:**
- Produces:

  ```rust
  /// A running Postgres server tests share.
  pub struct Postgres { /* private */ }

  impl Postgres {
      /// The server of this test process, started on first use; `None` where none can run.
      pub async fn shared() -> Option<&'static Postgres>;
      /// The server's major version.
      pub fn major(&self) -> u32;
      /// A new, empty database with a role of its own that holds only what a destination
      /// needs: CONNECT, and USAGE and CREATE on schema `public`.
      pub async fn database(&self) -> Database;
      /// Ends every connection of `database` but the caller's, as `pg_terminate_backend` does.
      pub async fn terminate(&self, database: &Database);
      /// Whether the testkit started this server, and so can restart it.
      pub fn restartable(&self) -> bool;
      /// Stops the server and starts it again, keeping its data; panics where it is not
      /// [`restartable`](Self::restartable).
      pub async fn restart(&self);
  }

  /// One database of a [`Postgres`] and how to reach it.
  pub struct Database {
      pub host: String,
      pub port: u16,
      pub name: String,
      pub user: String,
      pub password: String,
      /// The CA that signed the server's certificate, as a PEM file.
      pub ca: std::path::PathBuf,
  }

  impl Database {
      /// A superuser client of this database, for a test's own setup and checks.
      pub async fn admin(&self) -> tokio_postgres::Client;
  }
  ```

- [ ] **Step 1: Write the failing tests** in `tests/it/postgres.rs`:
  - `the_server_is_the_version_asked_for`: `SELECT current_setting('server_version_num')::int / 10000` equals `shared().major()`.
  - `a_database_is_its_own`: a table created in one `database()` is not in a second.
  - `a_databases_role_holds_only_what_a_destination_needs`: connected as `user`, `CREATE TABLE public.t()` succeeds, `CREATE SCHEMA s` fails with SQLSTATE `42501`, and `SELECT rolsuper, rolreplication FROM pg_roles WHERE rolname = current_user` is `(false, false)`.
  - `the_server_speaks_tls_its_ca_verifies`: a rustls client trusting only `ca` connects to `localhost`; one trusting an unrelated CA fails.
  - `terminate_ends_other_connections`: a second client's next query fails with SQLSTATE `57P01`.
- [ ] **Step 2: Run them and see them fail.** `cargo nextest run -p connectors-testkit`
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run them with `NURT_REQUIRE_POSTGRES=1`.** Expected: PASS. Run once with
  `NURT_CONTAINER_RUNTIME=/nonexistent` and no URL: the tests return early and say why.
- [ ] **Step 5: Add a Postgres to `ci.yml`** (`NURT_REQUIRE_POSTGRES=1`; majors 15 and 19 on
  pull requests) **and commit.** `test(testkit): a Postgres in a container for tests`

---

## Part C: the connection

### Task 5: the connection's configuration

**Files:**
- Create: `crates/nurt-connector-postgres/src/config.rs`, `config/tls.rs`, `config/login.rs`,
  `config/tests.rs`

**Interfaces:**
- Produces (all `Deserialize + JsonSchema`, `#[serde(deny_unknown_fields)]`, `Debug` that
  prints no secret):

  ```rust
  pub struct ConnectionConfig {
      pub host: Option<String>,
      pub port: Option<u16>,              // 5432 where absent
      pub database: Option<String>,
      pub user: Option<String>,
      pub password: Option<Secret<String>>,
      /// A whole connection string, in place of the five fields above.
      pub dsn: Option<Secret<String>>,
      #[serde(default)] pub tls: TlsConfig,
      #[serde(default)] pub login: Login,
      #[serde(default)] pub timeouts: Timeouts,
      #[serde(default)] pub allow_plaintext: bool,
  }
  pub struct TlsConfig {
      pub mode: TlsMode,                  // VerifyFull by default
      /// PEM text of the CA certificates to trust; the system's roots where absent.
      pub ca: Option<String>,
      /// PEM text of the client's certificate chain.
      pub client_cert: Option<String>,
      /// PEM text of the client's key.
      pub client_key: Option<Secret<String>>,
  }
  pub enum TlsMode { VerifyFull, VerifyCa, Require, Disable }   // serde: kebab-case
  pub struct Login {
      pub channel_binding: ChannelBinding,       // Prefer by default
      pub allow_md5: bool,
      pub allow_cleartext: bool,
  }
  pub enum ChannelBinding { Prefer, Require, Disable }
  pub struct Timeouts {                           // humantime text in JSON: "30s"
      pub connect: Duration,              // 10 s
      pub statement: Duration,            // 30 min
      pub lock: Duration,                 // 30 s
      pub idle_in_transaction: Duration,  // 5 min
  }

  impl ConnectionConfig {
      /// The connection this configuration names, or a `Config` error that quotes no value.
      pub(crate) fn resolved(&self) -> Result<Target>;
  }
  /// Host, port, database, user and password, from the fields or parsed from the dsn.
  pub(crate) struct Target { /* host, port, database, user, password: Option<Secret<String>> */ }
  ```

- **TLS material is PEM text, never a path.** The host resolves a reference such as
  `"${file:/etc/nurt/pg-ca.pem}"` before the connector sees its configuration, so a sandboxed
  connector needs no read grant for it, and the three fields are given one way. A value that
  is not PEM is refused as `tls_material_invalid`. Later connectors copy this.
- Refusals, each a `Config` error with the code given, none quoting a value:
  - `dsn` together with any of the five fields: `connection_ambiguous`
  - neither `dsn` nor `host`: `connection_missing`
  - `TlsMode::Disable` without `allow_plaintext`: `plaintext_refused`
  - `client_cert` without `client_key`, or the reverse: `client_identity_incomplete`
  - a `dsn` that is not a `postgres://` or `postgresql://` URL, or that carries a parameter
    other than `sslmode`: `dsn_invalid`. A `dsn`'s `sslmode` weaker than `tls.mode` is refused
    as `connection_ambiguous`; the configuration's `tls` decides.

- [ ] **Step 1: Write the failing tests** in `config/tests.rs`: one per refusal above asserting
  its code and that the message holds neither the password nor any part of the dsn, and:
  - `fields_and_a_dsn_name_the_same_target`: `{"host":"h","port":6432,"database":"d","user":"u","password":"p"}` and `{"dsn":"postgres://u:p@h:6432/d"}` resolve to equal targets.
  - `credentials_keep_their_characters` (review focus 5): user `a@b:c` and password
    `p@ss/w%rd :'"` resolve exactly from fields, and from a dsn that percent-encodes them.
  - `an_unknown_field_is_refused`.
  - `debug_prints_no_secret`: `format!("{config:?}")` holds neither password nor dsn.
  - `the_schema_marks_secrets`: the JSON Schema's `password`, `dsn` and `client_key` are what
    the SDK's `Secret` renders (compare with `Secret<String>`'s own schema).
- [ ] **Step 2: Run them and see them fail.** `cargo nextest run -p nurt-connector-postgres config`
- [ ] **Step 3: Implement.** Parse the dsn with the `url` crate.
- [ ] **Step 4: Run them.** Expected: PASS.
- [ ] **Step 5: Commit.** `feat(postgres): the connection's configuration`

### Task 6: dialing

**Files:**
- Create: `src/connect.rs`, `connect/errors.rs`, `connect/pool.rs`, `connect/tests.rs`
- Test: `tests/it/main.rs`, `tests/it/connect.rs`

**Interfaces:**
- Consumes: `ConnectionConfig`, `Target` (Task 5); `Postgres`, `Database` (Task 4).
- Produces:

  ```rust
  /// What a connection is for, which decides its session settings.
  #[derive(Clone, Debug)]
  pub(crate) struct Purpose {
      pub application_name: &'static str,  // "nurt-postgres-destination"
      pub search_path: String,             // the one schema a bare name may reach
      pub read_only: bool,
  }

  /// Opens connections one way: TLS, login, then the session's settings.
  #[derive(Clone, Debug)]
  pub(crate) struct Dialer { /* config, rustls ClientConfig */ }

  impl Dialer {
      pub(crate) fn new(config: &ConnectionConfig) -> Result<Self>;
      /// A connection whose driver task is spawned and ends with it.
      pub(crate) async fn dial(&self, purpose: &Purpose) -> Result<tokio_postgres::Client>;
  }

  /// At most `size` connections of one purpose, dialed when first needed.
  #[derive(Clone, Debug)]
  pub(crate) struct Pool { /* Dialer, Purpose, semaphore, idle list */ }

  impl Pool {
      pub(crate) fn new(dialer: Dialer, purpose: Purpose, size: NonZeroU16) -> Self;
      /// Waits for a place, then hands out an idle connection that still answers, or dials.
      pub(crate) async fn get(&self) -> Result<Pooled>;
  }
  /// A pooled connection; dropped, it returns to the pool unless it was marked broken.
  pub(crate) struct Pooled { /* Deref<Target = Client> */ }
  impl Pooled { pub(crate) fn broken(self); }

  /// `error` as the connector's error for `what` was being done, which the message starts with.
  pub(crate) fn failed(what: &'static str) -> impl Fn(tokio_postgres::Error) -> ConnectorError;
  ```

- Session settings a dial sends in one batch: `search_path` set to the quoted schema and
  nothing else; `application_name`; `statement_timeout`, `lock_timeout`,
  `idle_in_transaction_session_timeout` from `Timeouts`; `default_transaction_read_only` on
  where `read_only`; `standard_conforming_strings` on; `client_encoding` UTF8;
  `TimeZone` UTC; `DateStyle` ISO; `IntervalStyle` iso_8601; `extra_float_digits` 3.
- The SQLSTATE map of `failed` (unit-tested as a table):

  | SQLSTATE | Kind | Code |
  |---|---|---|
  | class `08`, `57P01`, `57P02`, `57P03`, no SQLSTATE (I/O) | `Transient` | `connection_lost` |
  | `40001`, `40P01`, `55P03` | `Transient` | `serialization_failed`, `deadlock`, `lock_timeout` |
  | `53100` | `Transient` | `disk_full` |
  | `53300` | `Transient` | `too_many_connections` |
  | `57014` | `Transient` | `statement_timeout` |
  | class `28` | `Auth` | `login_failed` |
  | `42501` | `Config` | `permission_denied` |
  | `3D000`, `3F000` | `Config` | `database_missing`, `schema_missing` |
  | class `22`, class `23` | `Data` | `value_refused` |
  | anything else | `Internal` | — |

  The message is `what`, then the SQLSTATE and Postgres's own message text. It never holds
  the `DETAIL` field, which quotes row values, nor any parameter.
- TLS failures at dial are `Config`, coded `tls_untrusted` (the certificate does not verify) or
  `tls_unavailable` (the server offers none).
- A login method the configuration does not allow is `Auth`, coded `login_method_refused`.

**Open point, to resolve in Step 3, not to guess:** `tokio-postgres` 0.7.18 may give no way to
refuse MD5 or clear-text logins while accepting SCRAM without channel binding. Read its `Config`
and its connect path. If it gives none, stop and report to the owner with the two options:
requiring channel binding by default, or carrying the login exchange in this crate over
`postgres-protocol`. Do not ship a setting that does not hold.

- [ ] **Step 1: Write the failing tests.**
  Unit, `connect/tests.rs`: `the_sqlstate_map` (each row of the table), and
  `a_message_holds_no_detail`.
  Integration, `tests/it/connect.rs`:
  - `verify_full_connects_with_the_servers_ca`.
  - `an_unknown_ca_is_refused`: `Config`, code `tls_untrusted`.
  - `a_wrong_hostname_is_refused_under_verify_full_and_taken_under_verify_ca`: dialing
    `127.0.0.1` against a certificate for `localhost`.
  - `a_wrong_password_is_an_auth_error_that_does_not_quote_it` (review focus 5): password
    `wr@ng/p%ss`; kind `Auth`; the error's text and `Debug` hold no part of it.
  - `an_md5_role_is_refused_unless_allowed`: a role created with
    `SET password_encryption = 'md5'`; `login_method_refused`, then connects with
    `allow_md5: true`. On Postgres 19, where MD5 logins may be gone, the test skips with the
    server's message.
  - `a_session_is_set_as_its_purpose_says`: `SHOW search_path` is the one schema;
    `SHOW default_transaction_read_only` is `on` for a read-only purpose; `SHOW TimeZone` is `UTC`.
  - `a_pool_hands_out_no_more_than_its_size`: with size 2, a third `get` waits until one is dropped.
  - `a_pool_does_not_hand_out_a_dead_connection`: after `Postgres::terminate`, `get` returns a
    connection that answers `SELECT 1`.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement,** with `tokio-postgres-rustls` and the engine's rustls provider
  (aws-lc-rs).
- [ ] **Step 4: Run them.** Expected: PASS on majors 15 and 19 (`NURT_POSTGRES_VERSION`).
- [ ] **Step 5: Commit.** `feat(postgres): dial with verified TLS and pinned session settings`

---

## Part D: the destination

### Task 7: the dialect and the capabilities

**Files:**
- Create: `src/types.rs`, `src/destination.rs` (capabilities only for now),
  `src/destination/dialect.rs`, `destination/dialect/tests.rs`
- Create: `docs/adr/0001-the-postgres-dialect.md`
- Test: `tests/it/dialect.rs`

**Step 0, a check that decides a default.** Read how certification compares a JSON value a
destination reads back: `../nurt/crates/nurt-connector/src/testing/destination/rows.rs`,
`read.rs` and `encoding.rs`, and how `LogicalType::Json` is carried in Arrow
(`../nurt/crates/nurt-connector/src/types.rs`). If two JSON texts of one meaning (`{"a":1,"b":2}`
and `{ "b": 2, "a": 1 }`) compare equal, the default JSON column is `jsonb`; if they compare by
text, it is `json`. Record which, and the evidence, in the ADR. The configuration's `json`
field (`"jsonb"` or `"json"`) selects the other.

**The native type table** (`types.rs`, one `const` table both directions read). A type is
rendered exactly as Postgres's `format_type` renders it, so the default `SqlDialect::holds`
compares like with like:

| `LogicalType` | Declared as | Notes |
|---|---|---|
| `Bool` | `boolean` | |
| `Int8`, `Int16` | `smallint` | |
| `Int32` | `integer` | |
| `Int64` | `bigint` | |
| `Float32` | `real` | NaN, the infinities and negative zero are kept |
| `Float64` | `double precision` | as above |
| `Decimal` of precision `p`, scale `s`, `0 <= s <= p` | `numeric(p,s)` | a negative scale is not native |
| `Utf8` | `text` | a NUL is refused: `text_unstorable` |
| `Binary` | `bytea` | |
| `Date` | `date` | outside 4713 BC to 5874897 AD: `value_out_of_range` |
| `Time` of seconds, milliseconds or microseconds | `time without time zone` | nanoseconds are not native |
| `Timestamp` of those units, no zone | `timestamp without time zone` | outside 4713 BC to 294276 AD: `value_out_of_range` |
| `Timestamp` of those units, zone `UTC` | `timestamp with time zone` | any other zone is not native: the column would lose it |
| `Uuid` | `uuid` | |
| `Json` | `jsonb` or `json` | as Step 0 decides |
| `Null`, `Duration`, `Struct`, `List`, anything else | not native | the engine lowers them |

**The dialect** (`Postgres { json: JsonColumn }`):
- `placeholder(n)` is `$n`. `upserts` is `OnConflict`. `transactional_ddl` is true.
  `max_identifier` is `Some(63)`. `max_params` is `65_535`. `lock_clause`, `byte_at`, `quote`,
  `create_index`, `drop_index`, `folds` and `values_table` keep their defaults.
- `column_type` reads the table above. `declares(declared)` parses what `format_type` printed,
  parameters included, and answers the table's own rendering or `None`.
- `widen` answers `ALTER TABLE {table} ALTER COLUMN {column} TYPE {declared}` for these pairs
  and no other: `smallint` to `integer` or `bigint`; `integer` to `bigint`; `real` to
  `double precision`; `numeric(p,s)` to `numeric(p2,s2)` where `s2 >= s` and
  `p2 - s2 >= p - s`.
- `columns(table)`: name and `format_type(atttypid, atttypmod)` from `pg_catalog.pg_attribute`,
  for the ordinary or partitioned table of that name in `current_schema()`, live columns in
  `attnum` order. Every catalog object in the query is schema-qualified with `pg_catalog`.
- `resolves(name)`: every `pg_class.relname` and `pg_type.typname` equal to `name` in
  `current_schema()`, in name order, each once.
- `reserves_table(name)`: a name starting with `pg_`, in any ASCII case.

**Capabilities** (`destination.rs`, `fn capabilities(json: JsonColumn, writers: NonZeroU16) -> Capabilities`):
`write_modes` all four; `delete_modes` hard and soft; `partial_updates`, `merge_changes`,
`drop_tables` true; `nested` is `{ structs: false, lists: false, json: true }`; `types` the
kinds of the table above; `schema_changes` is `add_column: true` and the widenings above by
kind; `identifiers` is case `Preserve` (or the SDK's name for it), 63 bytes, any characters,
`reserved` the `STAGING_COLUMNS`, `reserved_table_prefixes` `[TABLE_PREFIX, "pg_"]`;
`max_parallel_writers` as given.

**Interfaces:**
- Produces: `#[derive(Clone, Copy, Debug, Default)] pub(crate) struct Postgres { json: JsonColumn }`;
  `pub enum JsonColumn { Jsonb, Json }` (public, since the destination's configuration holds it:
  `Deserialize`, `JsonSchema`, serde names `jsonb` and `json`, `Default` as Step 0 decides);
  `impl SqlDialect for Postgres`, `types::native(&LogicalType, JsonColumn) -> Option<Native>`,
  `types::declared(&str) -> Option<Native>`, `fn capabilities(..)`.

- [ ] **Step 1: Do Step 0 and write the ADR.**
- [ ] **Step 2: Write the failing tests.**
  Unit: `the_type_table` (every row above, both directions); `a_declared_type_reads_back`
  (property: for every native `LogicalType` drawn with `nurt-connector`'s `strategy` feature,
  `declares(column_type(t)) == column_type(t)`); `only_exact_widenings_are_planned`;
  `a_name_under_pg_is_reserved`; `the_planner_takes_the_dialect` (`SqlPlanner::try_new(Postgres::default())` is `Ok`).
  Integration, `tests/it/dialect.rs`:
  - `the_catalog_is_created`: every statement of `planner.bootstrap()` runs, twice.
  - `columns_are_listed_as_declared`: a table created with every native type lists each column
    with a `declared` that `holds` its logical type.
  - `a_name_resolves_to_whatever_holds_it`: a table, a view, an index, a sequence and a
    composite type each make `resolves(name)` answer the name; a name in another schema does not.
  - `odd_names_are_quoted_whole` (review focus 3): tables and columns named `a"b`, `Sel ect`,
    `ORDER`, `ünï`, and 63 bytes of `é` are created and listed back byte for byte.
  - `a_widen_keeps_every_value`: for each planned pair, a column holding the narrow type's
    extremes holds them after the statement runs.
- [ ] **Step 3: Run them and see them fail.**
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run them on majors 15 and 19, and commit.**
  `feat(postgres): the Postgres dialect of sqlgen and what the destination declares`

### Task 8: running the planner's statements

**Files:**
- Create: `src/destination/database.rs`, `destination/database/tests.rs`
- Test: `tests/it/database.rs`

**Interfaces:**
- Consumes: `failed` (Task 6); `Postgres` (Task 7).
- Produces, each taking a `&tokio_postgres::Transaction<'_>`:

  ```rust
  pub(super) async fn run(tx: &Transaction<'_>, statement: &Statement) -> Result<u64>;
  pub(super) async fn run_all(tx: &Transaction<'_>, statements: &[Statement]) -> Result<()>;
  /// Every row, each value as the planner's own value type.
  pub(super) async fn query(tx: &Transaction<'_>, statement: &Statement) -> Result<Vec<Vec<SqlValue>>>;
  pub(super) async fn columns(tx: &Transaction<'_>, dialect: &Postgres, table: &str) -> Result<Vec<Column>>;
  pub(super) fn text(value: &SqlValue) -> Result<String>;
  pub(super) fn integer(value: &SqlValue) -> Result<i64>;
  ```

- A `SqlValue` binds as the type Postgres inferred for its placeholder: `Integer` to `int2`,
  `int4`, `int8` or `numeric`; `Text` to `text`, `varchar` or `name`; `Blob` to `bytea`;
  `Null` to anything. A pair outside that list is an `Internal` error naming the two types,
  never a silent cast. A row's value reads back the same way; a type outside it is `Internal`.
- Statements are prepared and cached a connection (`prepare_cached`), since a load repeats them.

- [ ] **Step 1: Write the failing tests:** `a_value_binds_as_its_placeholders_type` (each pair
  above, through `SELECT $1::int4`-shaped statements and through an `INSERT` into typed
  columns); `a_value_of_another_type_is_an_internal_error`; `an_integer_out_of_the_columns_range_is_refused`
  (`Integer(70000)` into `int2`: `Internal`, not truncated); `rows_read_back_as_sql_values`.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement,** with one `ToSql` wrapper over `&SqlValue`.
- [ ] **Step 4: Run them.**
- [ ] **Step 5: Commit.** `feat(postgres): run sqlgen's statements on a transaction`

### Task 8b: `sqlgen`'s plans run on Postgres

`sqlgen`'s statements have only ever run on SQLite. This task runs every kind of them on
Postgres before a session is built on them, with the planner's own row `stage`, so it needs
neither Task 2 nor Task 9.

**Files:**
- Test: `tests/it/plans.rs`

**Interfaces:**
- Consumes: `Postgres` the dialect (Task 7); `run`, `run_all`, `query`, `columns` (Task 8).
- Produces: nothing later tasks call. Its helpers stay in the test.

**Model:** `../nurt/crates/nurt-connector/src/sqlgen/tests.rs` and
`sqlgen/publish/*/tests.rs`, which drive the planner against SQLite through `rusqlite`. Port
the driving, not the cases: one small case a plan.

- [ ] **Step 1: Write the tests,** each on one connection, in transactions, driving
  `SqlPlanner<Postgres>` by hand as the SQLite session does (`check` and `answered` for the
  witness; `change`; `stage`; `record_segment`; `staged`; `publish`; `land`):
  - `an_append_table_is_created_staged_and_published`
  - `a_merge_replaces_the_rows_of_its_keys`
  - `a_change_merge_applies_updates_partial_updates_deletes_and_a_truncate`, hard and soft
  - `a_history_table_opens_and_closes_versions`
  - `a_child_table_follows_its_root`
  - `a_generation_is_created_filled_and_swapped_in`
  - `staging_is_discarded_and_a_table_is_dropped`
  - `state_is_written_and_read`, with as many records as take `state_changes` past one
    statement's `max_params`
- [ ] **Step 2: Run them on majors 15 and 19.** A statement Postgres refuses, or a result that
  differs from SQLite's for the same plan, is one of three things, in this order of
  likelihood: the dialect's (fix Task 7's code); the binding's (fix Task 8's); or `sqlgen`'s,
  which wrote something only SQLite takes. The last is fixed in the engine, by a pull request
  there with a test that runs the statement's form on SQLite as well, and a pin move here. It
  is never fixed by rewriting the planner's SQL in the connector.
- [ ] **Step 3: Commit.** `test(postgres): sqlgen's plans run on Postgres`

### Task 9: the session: open, check, schema changes, discard

**Files:**
- Create: `src/destination/session.rs`, `session/owners.rs`, `session/tests.rs`
- Modify: `src/destination.rs` (`PostgresDestination`, its configuration, `connect`, `check`,
  `open`), `src/lib.rs` (re-exports)
- Test: `tests/it/session.rs`

**Model:** `../nurt/crates/nurt-connector-reference/src/sqlite/session.rs` and
`session/owners.rs`. Port them call for call: the same planner methods, in the same order, in
one transaction where SQLite uses one. What differs is stated here.

**Interfaces:**
- Consumes: `Dialer`, `Pool`, `Purpose` (Task 6); `Postgres`, `capabilities` (Task 7);
  `database::*` (Task 8).
- Produces:

  ```rust
  #[derive(Debug, Deserialize, JsonSchema)]
  #[serde(deny_unknown_fields)]
  pub struct PostgresDestinationConfig {
      #[serde(flatten)] pub connection: ConnectionConfig,
      /// The schema tables are created in.
      #[serde(default = "public")] pub schema: String,
      /// The most table writers staging at once.
      #[serde(default = "eight")] pub writers: NonZeroU16,
      /// The type a JSON column is declared with.
      #[serde(default)] pub json: JsonColumn,
  }

  #[derive(Debug)]
  pub struct PostgresDestination { /* Dialer, Pool (staging), Arc<SqlPlanner<Postgres>>, schema, json, writers */ }

  #[destination(id = "sh.nurt.postgres")]
  impl DestinationConnector for PostgresDestination {
      type Config = PostgresDestinationConfig;
      type Session = PostgresSession;
      /* capabilities, connect, check, open */
  }

  #[derive(Debug)]
  pub struct PostgresSession { /* its own Client, the staging Pool, planner, pipeline, epoch, Written */ }
  impl Session for PostgresSession { type Writer = PostgresWriter; /* Task 11 adds writer, Task 12 commit */ }
  ```

  `Written` and `Columns` are SQLite's, moved here unchanged in meaning.

- Produces, for every later integration test, in `tests/it/main.rs`:
  `fn config(database: &Database) -> serde_json::Value`, the destination's configuration for a
  testkit database: its five fields, `tls.ca` as the PEM text read from `Database::ca`, and
  the defaults.

- **Connections.** A session dials one connection of its own and keeps it for its life; it is
  never taken from the pool and never dialed again. A session whose connection is lost fails
  every later call as `Transient`, and the engine's next attempt opens a new session. Table
  writers take staging connections from the destination's `Pool`, of size `writers`.
- **`connect`** validates the configuration and builds the dialer; it opens no connection.
  `schema` is refused as `Config`, code `schema_reserved`, where it starts with `pg_` or is
  `information_schema`.
- **`check`** dials, then in one transaction that it rolls back: finds the schema
  (`schema_missing` where absent), asks `has_schema_privilege(current_user, $1, 'USAGE')` and
  `'CREATE'` (`permission_denied`, the message naming the schema and the grant that is
  missing), and runs the catalog's bootstrap statements. It leaves nothing behind.
- **Transactions** run at `READ COMMITTED`. The fence row's `FOR UPDATE` is what orders two
  sessions.
- **`close`** ends the session's connection.
- **So that this task compiles and passes alone,** it adds `PostgresWriter` as an empty struct
  whose `write` and `flush`, and the session's `writer` and `commit`, each return a
  `ConnectorError` of kind `Unsupported` saying which task supplies it. Tasks 11 and 12
  replace them. No `todo!()`: the lint table refuses it.

- [ ] **Step 1: Write the failing tests** in `tests/it/session.rs` (each opens through
  `nurt_connector::destination_factory::<PostgresDestination>()`, as the engine does):
  - `each_open_raises_the_epoch`: three opens of one pipeline return strictly rising epochs;
    another pipeline's epochs are its own.
  - `an_open_answers_what_was_committed`: `landed` is `None` and `state` empty at first.
  - `check_names_a_missing_grant` (review focus 1): a role without `CREATE` on the schema
    fails as `Config`, code `permission_denied`, with the schema's name and the word `CREATE`
    in the message; a schema that does not exist fails as `schema_missing`; a role with both
    passes; after each, the database holds no `_nurt_` table.
  - `check_passes_exactly_when_open_does`: for the three roles above, `check().is_ok()` equals
    `open(..).is_ok()`.
  - `a_table_is_created_with_its_staging`: `TableChange::Create` of a table with every native
    type; `dialect.columns` lists it, and the staging table beside it.
  - `a_schema_change_is_applied_once`: adding a column twice changes the table once; a widen
    from `Int32` to `Int64` leaves a `bigint` column holding its old rows.
  - `another_pipelines_table_is_refused`: `Config`, code `table_owned`, nothing changed.
  - `a_table_nobody_created_is_not_adopted`: a table made by hand under the name is
    `table_unowned`.
  - `odd_table_names_are_created_or_refused` (review focus 3): `a"b` and 63 bytes of `é` are
    created; `pg_x` and `_nurt_x` are refused as `table_name_reserved`.
  - `discard_removes_only_older_sessions_staging`: rows planted in a staging table for epochs
    1 and 3, by hand; the session of epoch 2 discards epoch 1's and keeps epoch 3's.
  - `a_fenced_session_claims_nothing`: after a newer open, the older session's
    `TableChange::Create` of a new table fails as fenced.
  - `a_lost_connection_is_transient`: after `Postgres::terminate`, `apply_schema` fails as
    `Transient`, code `connection_lost`.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run them on majors 15 and 19.**
- [ ] **Step 5: Commit.** `feat(postgres): open a session, check it, change its tables`

### Task 10: Arrow to binary `COPY`, and back

**Files:**
- Create: `src/types/encode.rs`, `src/types/decode.rs`, `types/encode/tests.rs`,
  `types/decode/tests.rs`
- Test: `tests/it/types.rs`

**Interfaces:**
- Consumes: the type table (Task 7).
- Produces:

  ```rust
  /// Checks that the destination can store every value of `batch`'s columns as `columns`
  /// declares them, before anything is sent.
  pub(crate) fn storable(batch: &RecordBatch, columns: &[Native]) -> Result<()>;

  /// Appends `batch`'s rows to `out` as binary COPY tuples, each starting with `leading`,
  /// already encoded. Writes no header and no trailer.
  pub(crate) fn encode(
      batch: &RecordBatch, columns: &[Native], leading: &[u8], leading_fields: u16, out: &mut BytesMut,
  ) -> Result<()>;
  pub(crate) const COPY_HEADER: &[u8];    // "PGCOPY\n\xff\r\n\0", flags 0, extension length 0
  pub(crate) const COPY_TRAILER: &[u8];   // a field count of -1

  /// Reads binary COPY data, with its header, into batches of at most `rows` rows.
  pub(crate) struct Decoder { /* schema, builders, the bytes of a tuple not yet whole */ }
  impl Decoder {
      pub(crate) fn new(schema: SchemaRef, columns: Vec<Native>, rows: usize) -> Self;
      /// Takes the next chunk of the stream; answers a batch each time one fills.
      pub(crate) fn push(&mut self, chunk: Bytes) -> Result<Option<RecordBatch>>;
      /// The last batch, once the stream ended; an error where it ended inside a tuple.
      pub(crate) fn finish(self) -> Result<Option<RecordBatch>>;
  }
  ```

- **Encoding rules.** A column arrives at its table's type or a narrower one the column holds,
  plain or dictionary-encoded (`D-ENCODING`); every Arrow encoding of a logical type the engine
  can send is taken (`Utf8`, `LargeUtf8`, `Utf8View`; `Binary`, `LargeBinary`, `BinaryView`,
  `FixedSizeBinary`; `Decimal128`, `Decimal256`). Read the engine's lowering for the full list:
  `../nurt/crates/nurt-connector/src/types.rs` and the engine's `lower` module.
- **Refusals,** each a `Data` error from `storable`, before a byte is sent, naming the column
  and the row's index in its batch, never the value: `text_unstorable` (a NUL in text);
  `value_out_of_range` (a date or timestamp outside the table's bounds; a decimal with more
  digits than its column); `type_unstorable` (an Arrow type the column does not hold).
- **Decoding** is bounded: a field length beyond 1 GiB, a field count that is not the schema's,
  or a stream that ends inside a tuple is an `Internal` error, never an allocation of the
  length read.

- [ ] **Step 1: Write the failing tests.**
  Unit: `a_tuple_is_laid_out_as_postgres_reads_it` (one row of each type against bytes written
  out in the test); `storable` refusals, one per code; `a_decoder_takes_any_chunking`
  (property: the same stream cut at every offset decodes to the same batch);
  `a_decoder_refuses_what_is_not_copy_data` (a wrong header, a length of `i32::MAX`, a short
  stream).
  Integration, `tests/it/types.rs`:
  - `postgres_reads_what_is_encoded` (property, 256 cases a type): batches drawn with
    `nurt-testkit` for every native type, extremes and nulls included, are sent with
    `COPY t FROM STDIN (FORMAT binary)`; `SELECT col::text` equals the expected text of each
    value, computed in the test from the Arrow value.
  - `what_is_decoded_is_what_was_encoded` (property): the same batches, read back with
    `COPY t TO STDOUT (FORMAT binary)` through `Decoder`, equal what was sent, column by column.
  - `floats_keep_their_bits`: NaN, both infinities and negative zero.
  - `odd_batches_encode` (review focus 4): no rows; a column of only nulls; a
    dictionary-encoded column; `Int32` values into a `bigint` column; a `Utf8View` column.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.** Use `postgres-protocol`'s `types::*_to_sql` and `*_from_sql`
  where one exists for the type; write `numeric` here, to and from Arrow's decimal words, with
  no text and no float between.
- [ ] **Step 4: Run them on majors 15 and 19.**
- [ ] **Step 5: Commit.** `feat(postgres): Arrow to and from binary COPY, exactly`

### Task 11: the table writer

**Waits for Task 2 to be merged.** Its first step moves the pin.

**Files:**
- Modify: root `Cargo.toml` (the pin, to the engine commit that holds Task 2)
- Create: `src/destination/session/writer.rs`, `session/writer/tests.rs`
- Modify: `src/destination/session.rs` (`Session::writer`)
- Test: `tests/it/writer.rs`

**Model:** `../nurt/crates/nurt-connector-reference/src/sqlite/session/writer.rs`: `ready` is
ported call for call onto the session's connection.

**Interfaces:**
- Consumes: `SqlPlanner::stage_bulk -> BulkStage` (Task 2); `storable`, `encode`,
  `COPY_HEADER`, `COPY_TRAILER` (Task 10); `Pool` (Task 6); `owners::owned`, `Written` (Task 9).
- Produces:

  ```rust
  #[derive(Debug)]
  pub struct PostgresWriter { /* Pool, planner, pipeline, epoch, TableRef, buffered: Vec<(SegmentId, RecordBatch)>, Written */ }
  impl TableWriter for PostgresWriter { /* write buffers; flush stages */ }
  ```

- **`write`** only buffers, as SQLite's does.
- **`flush`** takes a staging connection from the pool and runs one transaction:
  1. the ownership witness for the table (`owners::owned`), and the target's columns;
  2. for each buffered batch: `sqlgen::staged_batch`, then `storable` against the target's
     columns. A refusal here ends the flush with nothing staged;
  3. batches are grouped in order by their column set. Each group is one
     `COPY <staging> (<BulkStage.columns>) FROM STDIN (FORMAT binary)`, its tuples carrying
     each batch's own `leading` values, so one `COPY` may hold several segments;
  4. `record_segment` for each batch, as SQLite's writer records it;
  5. commit, then note each segment's columns in `Written`.
- Encoded bytes are sent in chunks of at most 1 MiB, so a flush holds one chunk beyond its
  batches.
- A staging connection that fails is marked `broken`, and the flush fails as the error maps.
  A flush retried by the engine stages again from its own buffer only if the transaction rolled
  back, which a lost connection guarantees.

- [ ] **Step 1: Move the pin and run `just test`.** Commit: `build: pin the engine at its bulk stage`.
- [ ] **Step 2: Write the failing tests** in `tests/it/writer.rs`:
  - `a_flush_stages_rows_under_who_staged_them`: two segments of a table; the staging table
    holds each row with the session's pipeline, epoch and its segment; the base table is empty;
    `WriteStats.rows` is the count.
  - `a_flush_stages_all_of_its_batches_or_none`: three batches, the third holding a NUL in
    text; the flush fails as `Data`, code `text_unstorable`; the staging table and the segment
    catalog hold nothing of the three.
  - `batches_of_different_columns_stage_together` (review focus 4): one batch with all the
    table's columns and one with a subset; the subset's rows hold nulls in the others.
  - `an_empty_flush_stages_nothing` and `an_empty_batch_stages_nothing`.
  - `a_change_tables_flags_are_staged_as_bytes`: a `TableRef` whose merge key has changes; a
    batch with op and unchanged columns stages what `sqlgen::staged_batch` makes of it.
  - `a_reserved_column_is_refused`: a batch column named as a staging column is
    `column_name_reserved`.
  - `a_column_the_table_lacks_is_refused`: `Data`, code `column_missing`, nothing staged.
  - `writers_stage_at_once`: eight writers of eight tables flush concurrently with a pool of
    two; all rows are staged.
  - `a_connection_lost_mid_copy_stages_nothing`: the staging connection is terminated while a
    large flush is in flight; the flush fails as `Transient`; the staging table holds none of
    its rows; the same writer's next flush of new batches succeeds.
- [ ] **Step 3: Run them and see them fail.**
- [ ] **Step 4: Implement.**
- [ ] **Step 5: Run them on majors 15 and 19, and commit.**
  `feat(postgres): stage a table's rows by binary COPY`

### Task 12: the commit

**Files:**
- Create: `src/destination/session/commit.rs`, `session/commit/tests.rs`
- Modify: `src/destination/session.rs` (`Session::commit`)
- Modify: `crates/connectors-testkit/src/postgres.rs` (the `Proxy` below)
- Test: `tests/it/commit.rs`

**Interfaces:**
- Produces, in the testkit:

  ```rust
  /// A TCP proxy in front of a [`Database`], which a test tells when to cut its connections.
  pub struct Proxy { /* private */ }
  /// When a proxy cuts a connection, by the simple query whose text starts with the SQL given.
  pub enum Cut {
      /// Before the query is forwarded to the server.
      Before(&'static str),
      /// Once the query is forwarded, before any of its answer is returned.
      AfterSent(&'static str),
      /// Once its whole answer is returned.
      AfterAnswered(&'static str),
  }
  impl Proxy {
      pub async fn before(database: &Database) -> Proxy;
      /// The database as reached through the proxy.
      pub fn database(&self) -> Database;
      pub fn cut_now(&self);
      pub fn cut_when(&self, when: Cut);
      /// Holds every byte back while `stalled`.
      pub fn stall(&self, stalled: bool);
  }
  ```

  The proxy reads the protocol's messages in clear text, so a test that cuts on a query
  connects with `tls.mode: disable` and `allow_plaintext: true`. It is a test fixture, not a
  product path.

**Model:** `../nurt/crates/nurt-connector-reference/src/sqlite/session/commit.rs` and the
`commit` method of `sqlite/session.rs`: `fence(..).decide(&meta)`, the epoch check, `publish`,
`finish`, `drop_tables`, `state_changes`, `land`, in that order, in one transaction on the
session's connection.

**What differs from SQLite:**
- The receipt's `committed_at` is the client's clock, as SQLite's is.
- A receipt is returned only after Postgres answers `COMMIT`. Where the connection is lost
  before that answer, the commit fails as `Transient`: its outcome is unknown, and the next
  session's `fence` answers it from the landed key.
- Each transaction sets `synchronous_commit` to `on` locally, whatever the server's default,
  so a receipt returned is durable.

- [ ] **Step 1: Write the failing tests** in `tests/it/commit.rs`:
  - `a_commit_publishes_its_segments_and_state`: two tables' rows and two state records land
    together; staging is empty of them; the receipt counts the rows staged.
  - `a_commit_sent_again_publishes_nothing_and_answers_its_receipt`.
  - `a_commit_after_another_key_is_stale`: fenced, code `commit_stale`, nothing published.
  - `an_older_sessions_commit_is_fenced`.
  - `a_commit_whose_answer_was_lost_is_answered_by_the_next_session` (review focus 2): a
    `Proxy` with `Cut::AfterSent("COMMIT")` drops the session's connection once `COMMIT` is
    forwarded and before its answer returns. The commit fails as `Transient`. A new session's
    `landed` is that commit's key, the same commit sent to it returns the receipt, and the table
    holds the rows once.
  - `a_commit_cut_before_commit_publishes_nothing`: `Cut::Before("COMMIT")`; the next session's `landed` is the commit before, and the table is as
    it was.
  - `a_replace_generation_swaps_in_with_the_commit`: the base table holds the generation's
    rows after the finishing commit and its old rows until then.
  - `a_merge_keeps_one_row_a_key`, `a_change_merge_applies_deletes_and_guards_by_sequence`,
    `a_history_keeps_every_version`: one small case each, checked against the table's rows.
    Certification covers these in depth; these catch a broken plan early.
  - `a_dropped_column_fails_the_commit`: a column dropped by hand after staging; `Data`, code
    `column_missing`, nothing published.
  - `a_commit_drops_the_tables_it_names`, and another pipeline's table is `table_owned`.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run them on majors 15 and 19.**
- [ ] **Step 5: Commit.** `feat(postgres): commit staged segments with their state, fenced`

### Task 13: read-back, and certification in process

**Waits for Task 1 to be merged** for its last step only.

**Files:**
- Modify: `src/destination.rs` (`impl ReadBack for PostgresDestination`, behind `certify`)
- Modify: `crates/nurt-connector-postgres/Cargo.toml` (feature
  `certify = ["nurt-connector/certify"]`)
- Create: `crates/connectors-testkit/src/certify.rs`
- Test: `tests/it/certify.rs`
- Modify: `justfile` (`certify`; the engine lint in `lint`), `ci.yml`

**Interfaces:**
- Consumes: `Decoder` (Task 10); `owners::published`-style lookup (port SQLite's `readable`).
- Produces: `ReadBack::published`, which reads a published table on a read-only connection by
  `COPY (SELECT <columns> FROM <table>) TO STDOUT (FORMAT binary)`, sending batches of at most
  8,192 rows; a table that is missing sends nothing; a reserved name is `table_name_reserved`;
  a table no pipeline owns is `table_unowned`.
- Produces, in the testkit:

  ```rust
  /// A probe that reads a destination's tables through its own `ReadBack`, and drops a
  /// column as someone outside the pipeline would, through `drop`.
  pub struct ReadingProbe<D> { /* reader, drop: Box<dyn Fn(&TableRef, &str) -> BoxFuture<Result<()>>> */ }
  impl<D: Send + Sync> nurt_connector::testing::Probe for ReadingProbe<D> { /* reads: true, drops_columns: true */ }
  ```

- [ ] **Step 1: Write the failing test** in `tests/it/certify.rs`:

  ```rust
  #[tokio::test]
  async fn the_destination_is_certified_in_process() {
      let Some(postgres) = Postgres::shared().await else { return };
      let database = postgres.database().await;
      let probe = probe(&database); // ReadBack, and ALTER TABLE .. DROP COLUMN as admin
      // Certified again, the database it certified before passes alike.
      for _ in 0..2 {
          let report = certify_destination::<PostgresDestination>(config(&database), &probe).await;
          report.assert_passed();
          let not_passed: Vec<_> = report.results.iter()
              .filter(|result| !matches!(result.outcome, Outcome::Passed))
              .map(|result| result.clause.id)
              .collect();
          assert_eq!(not_passed, [] as [&str; 0], "{report}");
          assert_eq!(report.note("D-TABLES"), None, "{report}");
      }
  }
  ```

- [ ] **Step 2: Run it and see it fail,** since nothing reads back.
- [ ] **Step 3: Implement `ReadBack` and the probe.**
- [ ] **Step 4: Run it, and work through the report.** Every clause is expected to pass and
  none to be inapplicable. A clause that fails or does not apply is a finding, of one of three
  kinds. The destination is wrong: fix it. The expectation is wrong: correct the expected list
  in this test and in the spec's Acceptance table, with the reason in the commit. `sqlgen`
  plans something Postgres does differently from SQLite: fix it in the engine, as Task 8b
  says, and move the pin. A clause is never made to pass by declaring less.
- [ ] **Step 5: Run it on every major, 15 to 19.**
- [ ] **Step 6: Add `just certify`** (this test, for now) and run it in `ci.yml`. Commit.
  `feat(postgres): read back what was published; certify the destination in process`
- [ ] **Step 7: Once Task 1 is merged, move the pin and add `just engine lint --root .` to
  `just lint`.** Fix what it finds. Commit: `build: run the engine's lint here`.

### Task 14: the binaries, and certification over the wire

**Files:**
- Create: `src/bin/nurt-connector-postgres.rs`, `src/bin/nurt-connector-postgres-certify.rs`
- Modify: `crates/nurt-connector-postgres/Cargo.toml` (`[[bin]]` entries; the certify binary
  has `required-features = ["certify"]`), `crates/connectors-testkit/src/certify.rs`
- Test: `tests/it/wire.rs`, `tests/it/shipped.rs`

**Models:** `../nurt/crates/nurt-certify/tests/it/spawned.rs`, `listening.rs` and `killed.rs`
for how a `Target` is built for each placement, and
`../nurt/crates/nurt-certify/examples/serve_reference.rs` for a certify binary's `main`.

**Interfaces:**
- Produces: the shipped binary's `main` is
  `Served::serve(|| Served::new().with_destination(destination_factory::<PostgresDestination>()))`.
  The certify binary's is the same with `readable_destination_factory`. Plan 2 adds the source
  to both.
- Produces, in the testkit: `certify::spawned(binary: &Path, id: &str, network: bool) -> Target`
  and `certify::listening(binary: &Path, id: &str) -> (Target, Listening)`, the second starting
  the binary with `--listen` on a free port with certificates the testkit makes, and stopping
  it when `Listening` drops.

- [ ] **Step 1: Write the failing tests** in `tests/it/wire.rs`, each using
  `nurt_certify::certify_destination(&target, config, &probe)`:
  - `the_destination_is_certified_spawned`: the certify binary, sandboxed with the network
    grant on Linux and trusted on macOS. The report passes, `K-DESTINATION` among its passed
    clauses with the note `killed`. Where no sandbox can be made it skips, unless
    `NURT_REQUIRE_SANDBOX=1`.
  - `the_destination_is_certified_listening`: the certify binary listening over mutual TLS;
    the report passes, `K-DESTINATION` with the note `cut`.
  - `the_shipped_binary_serves_no_probe`: certified spawned from the shipped binary, the
    verdict is `incomplete`, and no clause failed.

  And in `tests/it/shipped.rs`: `the_shipped_binary_holds_no_test_surface`, which runs
  `just engine shipped` if that command can take this repository's binary, and otherwise builds
  the shipped binary alone (`cargo build --release --bin nurt-connector-postgres`) and asserts
  with `cargo tree -e features` that neither `certify` nor `testing` is on.
- [ ] **Step 2: Run them and see them fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run them; work through the reports as in Task 13.**
- [ ] **Step 5: Extend `just certify` to the three placements, and commit.**
  `feat(postgres): serve the destination; certify it spawned and listening`

### Task 15: loads through the facade

**Files:**
- Test: `tests/it/loads.rs`, `tests/it/placements.rs`

**Interfaces:**
- Consumes: the engine's facade `nurt` and its reference sources: `GeneratorSource`
  (`sh.nurt.generator`), `ChangesSource` (`sh.nurt.changes`), `LogSource` (`sh.nurt.log`).

- [ ] **Step 1: Write the failing tests.** Each builds a `Pipeline` with
  `Host::new().source::<..>().destination::<PostgresDestination>()`, runs it, and compares the
  table in Postgres, read by SQL as admin, with what the source's own model says
  (`nurt_connector_reference::changes::expected` for change streams).
  - `append_loads_every_row_once`, run twice: the second run of a full append doubles the rows;
    the second run of an incremental append commits nothing.
  - `replace_swaps_the_table_whole`.
  - `merge_keeps_one_row_a_key`.
  - `history_keeps_every_version`, from a `ChangesSource` stream with `partial: false`.
  - `a_change_stream_merges_with_hard_deletes`, `..with_soft_deletes`, `..ignoring_deletes`,
    each with a truncate among the changes.
  - `a_change_log_appends_every_change`.
  - `a_continuous_run_commits_and_stops`: `until: forever` over a `LogSource`, stopped after its
    third commit with `StopMode::AfterCommit`; a second run reads on.
  - `a_schema_evolves`: a generator stream whose second run adds a column and widens one.
  - `nested_values_land_as_json` and `nested_values_normalize_into_child_tables`.
  - `two_pipelines_share_a_database`: each loads its own tables; one naming the other's table
    is refused as `table_owned`.
  - `racing_runs_land_every_row_once`: two runs of one pipeline started together.
  - `the_same_commits_land_the_same_rows_in_sqlite_and_postgres` (property, 64 cases): batches
    drawn with `nurt-testkit` for a merge table and a change table, committed in the same
    order to the engine's `SqliteDestination` and to `PostgresDestination` through their
    sessions; after each commit both tables, read back, hold the same rows and the same
    tombstones, compared by value. This is the spec's differential test of the dialect.

  And in `tests/it/placements.rs`, one load, a merge of 10,000 generated rows, through each of:
  in process; the shipped binary sandboxed with the network grant; the shipped binary trusted;
  the shipped binary listening over mutual TLS. Each lands every row once.
- [ ] **Step 2: Run them.** A failure here is a defect in Tasks 7 to 14; fix it there, with a
  test at the level of the defect.
- [ ] **Step 3: Run them on every major, and commit.**
  `test(postgres): every write mode and placement through the facade`

### Task 16: faults

**Files:**
- Test: `tests/it/faults.rs`
- Create: `.github/workflows/nightly.yml`

**Interfaces:**
- Consumes: `Proxy`, `Cut` (Task 12); `Postgres::restart`, `Postgres::terminate` (Task 4).

- [ ] **Step 1: Write the failing tests.** Each runs a merge of 200,000 generated rows with a
  commit every 10,000, injects its fault while the run is under way, lets the engine's retries
  or a second run finish, and asserts the table holds every row once and the staging tables are
  empty of older epochs' rows:
  - `connections_cut_during_staging`
  - `connections_cut_during_a_commit` (review focus 2), at each of `Cut::Before`,
    `Cut::AfterSent` and `Cut::AfterAnswered` of `COMMIT`
  - `the_server_restarts_during_a_run`
  - `the_server_stalls_past_the_statement_timeout`: the run fails over as `Transient`, code
    `statement_timeout`, and converges
  - `the_connector_is_killed_during_a_run`: the shipped binary, spawned, killed with its
    process group; the next run converges
  - `the_disk_fills`: skipped unless `NURT_TEST_POSTGRES_TMPFS=1`; a database on a small tmpfs
    tablespace; the run fails as `Transient`, code `disk_full`, and nothing is half published
- [ ] **Step 2: Run them; fix what they find where it lives.**
- [ ] **Step 3: Write `nightly.yml`:** every major 15 to 19 for `just test` and `just certify`;
  the fault tests repeated 20 times; `cargo deny check advisories`. Later tasks add fuzzing and
  benches.
- [ ] **Step 4: Commit.** `test(postgres): loads converge through cut connections and restarts`

### Task 17: the secret scan

**Files:**
- Test: `tests/it/secrets.rs`

- [ ] **Step 1: Write the failing test `no_secret_leaves_the_connector`.** It plants three
  values with unmistakable text, a password, a whole `dsn` and a client key, through the
  host's secret references, and collects everything the connector and the engine emit at each
  of these boundaries: a refused configuration (each refusal of Task 5); a failed login; a TLS
  failure; a failed `check`; a run that fails mid-load on a cut connection; a panic injected in
  the connector; the spawned binary's standard error; a certification report. Collected:
  `Error` text and `Debug`, `Error::report()` as JSON, every event as NDJSON, `tracing` output
  at `TRACE`, the run's `Report` as JSON. It asserts no collected text holds any planted value
  in any of the forms the engine's own scan checks (plain, escaped, hex, percent-encoded,
  base64): reuse the engine's scan helper if it is public, and say so in the test if it had to
  be copied. The same holds for the dsn's user and host, which are part of a connection string.
- [ ] **Step 2: Run it. Fix each leak where it is made,** never by filtering output.
- [ ] **Step 3: Commit.** `test(postgres): no credential reaches an error, a log or a report`

### Task 18: fuzzing

**Files:**
- Create: `fuzz/Cargo.toml` (a workspace of its own at the root, as the engine's),
  `fuzz/fuzz_targets/postgres_copy_decode.rs`, `fuzz/fuzz_targets/postgres_config.rs`,
  `fuzz/seeds/`
- Modify: `crates/nurt-connector-postgres/Cargo.toml` (a `fuzzing` feature that makes
  `Decoder` and `ConnectionConfig::resolved` reachable), `justfile` (`fuzz`), `nightly.yml`

- [ ] **Step 1: Write the two targets.** `postgres_copy_decode` feeds arbitrary bytes, cut at arbitrary
  points, to `Decoder` for a schema drawn from the input, and requires an answer without a
  panic, an allocation past the decoder's bound, or a batch that fails `RecordBatch::validate_full`.
  `postgres_config` feeds arbitrary JSON to the configuration and requires that `resolved` returns
  without a panic and that an error's text holds no substring of length 8 or more of any string
  value in the input.
- [ ] **Step 2: Seed each** from the unit tests' bytes, and run `just fuzz postgres_copy_decode 300`
  and `just fuzz postgres_config 300`. Fix what they find, each with a regression test from the input.
- [ ] **Step 3: Add both to `nightly.yml`,** 1,200 s a target, and commit.
  `test(postgres): fuzz the COPY decoder and the configuration`

### Task 19: benchmarks and the first performance record

**Files:**
- Create: `crates/connectors-testkit/src/bench.rs`,
  `crates/nurt-connector-postgres/benches/destination.rs`,
  `docs/perf/postgres-destination.md`
- Modify: `justfile` (`bench`)

**Decisions:**
- The method is the engine's (`../nurt/docs/perf/sqlite.md` is the model record, and
  `../nurt/justfile`'s `bench` recipe the model run): criterion, the release profile with
  `lto = "fat"` and `codegen-units = 1`, three rounds, the median and the range, the commit
  and the machine recorded, each round started under a one-minute load average of 1.0.
- Rows: the engine's passthrough bench's ten mixed columns, drawn through `nurt-testkit`.
- Postgres: the container, its data on a named volume on local disk, `fsync` and
  `synchronous_commit` on, `shared_buffers` 1 GB, otherwise defaults. The record states these.
- Cases and baselines:

  | Case | Baseline, run in the same process against the same server |
  |---|---|
  | `append/1000000/once` and `append/1000000/10000` (a commit every 10,000 rows) | One binary `COPY` of the same encoded bytes into a plain table, one transaction |
  | `merge/1000000` (a million rows into a table of a million, a tenth updates) | `INSERT … ON CONFLICT (id) DO UPDATE` from a staging table filled by the same `COPY` |
  | `changes/1000` into a table of 1,000,000, hard and soft deletes | None; the record sets it beside SQLite's figure |

- Every run reads the table back for its row count and checks staging is empty.

- [ ] **Step 1: Write the bench and the baselines.**
- [ ] **Step 2: Run each case once under `just test`** (criterion's test mode), so a bench that
  breaks fails a pull request.
- [ ] **Step 3: Run `just bench destination`,** write the record with its method, machine,
  commit, figures, ranges, and each case's share of its baseline.
- [ ] **Step 4: Read the figures.** An append under half of bare `COPY`, or a merge under a
  third of its baseline, is a finding: profile it (`just profiling` in the engine is the
  model), fix what is the connector's, and file what is `sqlgen`'s as an engine issue with the
  profile. Record what was found either way.
- [ ] **Step 5: Commit.** `perf(postgres): bench the destination against bare COPY, with a record`

### Task 20: the example, the guide and the decisions

**Files:**
- Create: `examples/rust/Cargo.toml`, `examples/rust/.cargo/config.toml`, `examples/README.md`,
  `examples/rust/postgres-load/` (`Cargo.toml`,
  `src/main.rs`, `nurt.yaml`, `compose.yaml`, `README.md`, `tests/it/main.rs`)
- Create: `docs/connectors/postgres/README.md`, `destination.md`, `types.md`
- Create: `docs/adr/0002-…` to `0005-…` (below), `docs/blueprint.md`
- Modify: `justfile` (`examples`), `ci.yml`, `README.md`

**Decisions:**
- `postgres-load` loads the reference generator's rows into Postgres four times, once in each
  write mode, and prints each table's row count; run again, it prints what a second run does
  in each mode. `compose.yaml` starts the Postgres it uses. Its test runs it against the
  testkit's server and compares its output with the README's.
- `docs/connectors/postgres/destination.md`: setting up the database and the role (the exact
  `GRANT`s), every configuration field, the catalog tables it keeps, what each write mode
  makes, and the limits (one schema; lists and structs as JSON; the refusals and their codes).
  It says what a sandboxed placement's network grant shares, the host's whole network
  namespace, and recommends remote placement where that is too much.
- `types.md`: the type table of Task 7, with the refusals. A test,
  `the_type_table_in_the_guide_is_the_code_s`, renders the table from `types.rs` and fails
  where the file differs.
- Decision records, each stating the decision and its reason in the engine's ADR form:
  `0002` one crate a connector, and its module cut; `0003` the testkit starts servers with the
  container CLI; `0004` sessions own one connection and writers share a pool;
  `0005` staging by binary `COPY` through `stage_bulk`.
- `docs/blueprint.md`: the spec's twelve-line checklist, each line with the file in this
  repository that shows it done for Postgres, and the lines the source plans still owe.

- [ ] **Step 1: Write the example and its test; run `just examples`.**
- [ ] **Step 2: Write the guide and the type-table test; run `just test`.**
- [ ] **Step 3: Write the decision records and `docs/blueprint.md`.**
- [ ] **Step 4: Run `just ready`** (lint with the engine's lint, tests, certification in the
  three placements, examples, coverage at 97% and 94%, `mutants-diff`). Fix what it finds.
- [ ] **Step 5: Commit, and ask the owner before pushing or opening the pull request.**
  `docs(postgres): the destination's guide, its example and the blueprint`

---

## What this plan leaves for the next two

- The source: discovery, the read direction of every Postgres type, full and incremental
  reads (plan 2), then CDC and its four spikes (plan 3).
- `types/decode.rs` reads only the destination's native types here. Plan 2 extends it to every
  Postgres type.
- Engine gaps this plan does not fix, to be filed as issues while it runs, with the owner's
  go-ahead for the first: `sqlgen` writes `CREATE TABLE` itself (unlogged staging); `sqlgen`
  names a table by one identifier (several schemas); capabilities say lists or not, once
  confirmed.
