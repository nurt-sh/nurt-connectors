# The connectors repository and its Postgres connector — design

Status: draft for the owner's approval (2026-12-03). Written against nurt at `f2b4b081`.

Each decision below is marked **(owner)** where the owner made it in the brainstorm, and
**(call)** where it is the author's proposal, which the owner may overturn while reading.

## Intent

nurt's engine is finished enough to load real data, and has only reference connectors, which are
test fixtures. This repository holds the production connectors. Its first, Postgres, does two
jobs:

- It is a complete Postgres source and destination: every read mode, write mode and placement
  the engine offers, fast, and safe to point at a production database.
- It is the blueprint. Every later connector copies its layout, its tests, its benchmarks and
  its examples, so what it gets wrong is copied too.

The engine's ADR 0001 and ADR 0006 already put production connectors and the Postgres dialect of
`sqlgen` here, and the engine's README names the connector `sh.nurt.postgres`.

## Goals

- **Complete against the engine's contract (owner).** The bar is what the engine offers today,
  not parity with another product. The connector implements each primitive properly and invents
  none.
  - Read modes: full, incremental, CDC.
  - Write modes: append, replace, merge, history.
  - Delete modes: hard, soft, ignore. Truncates applied or ignored.
  - Runs: bounded, and continuous (`until: forever`).
  - Placement: in process, sandboxed process, trusted process, remote over mutual TLS.
- **Standard Postgres, tested in containers (owner).** Managed services work where they behave
  as stock Postgres does. None is tested in this round.
- **Certified.** Each role's certification report is the one [Acceptance](#acceptance) states,
  in process, spawned and listening.
- **Exact.** Every Postgres value lands as itself, or is refused with a typed error. Nothing is
  rounded, cut, re-zoned or nulled silently.
- **Fast, with records.** Each hot path has a benchmark against a bare-Postgres baseline and a
  performance record in the engine's format.
- **Safe by default.** TLS verified, secrets only through the host, least privilege on both
  databases, nothing created on a source database unless its operator says so.
- **A blueprint.** A checklist every connector meets ([below](#the-blueprint-checklist)), with
  Postgres as its first full example.

## Non-goals

Left out of this round, each for a later one:

- Logins of managed services (IAM tokens of RDS, Cloud SQL, Azure), and tests against managed
  services. The authentication layer is shaped so one slots in (owner).
- SSH tunnels.
- Incremental reads by `xmin`. Incremental reads use a cursor column the pipeline names.
- Decoding plugins other than `pgoutput`.
- Streaming of transactions still in progress (`pgoutput` protocol 2 and later) and two-phase
  transactions. A transaction is read once it commits.
- Native array or composite columns in the destination. Lists and structs land as JSON.
- Tables of one pipeline landing in several destination schemas.
- Windows, and a Python version of the connector.

## Anti-goals

The work has failed, even if it runs, where any of these is true:

- A value changes on the way and nothing says so.
- A replication slot moves before the destination's commit lands, or to anywhere but the cursor
  the engine told.
- The connector works around a gap in the engine. A missing primitive stops the work and
  becomes an issue on the engine (owner); [Engine gaps](#engine-gaps) lists those known now.
- A shared SQL framework is extracted before a second SQL connector exists to shape it.
- A performance claim has no baseline, no method or no record.
- A secret, or any part of a connection string, reaches an error, a log line, a span or a
  report.

## Constraints

- **The engine is pre-release and unpublished.** This repository depends on it from git, at one
  commit for the whole workspace, named once in the root manifest's `[workspace.dependencies]`.
  Moving the pin is a pull request of its own.
- **The engine's standard applies.** `CONTRIBUTING.md`, `STYLE.md` and the vocabulary of the
  engine are this repository's too, by link at the pinned commit, not by copy. The words
  pipeline, stream, partition, push, checkpoint, segment, commit, epoch, staging and writer mean
  what they mean there.
- **`unsafe` is forbidden** in every target here: `#![forbid(unsafe_code)]` at each root.
- **Linux and macOS.** The sandbox is Linux only, as in the engine.
- **Rust (owner),** edition 2024, the engine's minimum toolchain.
- **Arrow 59,** the engine's major version.
- **Licence Apache-2.0,** and every dependency within the engine's `deny.toml` allow-list.

## Approaches

Three shapes for the blueprint were considered.

- **A. One crate per connector (chosen, owner).** `nurt-connector-postgres` holds the source,
  the destination and what they share, and one binary serves both roles. It mirrors
  `nurt-connector-reference`. Two later SQL connectors will share some code by copy until the
  second shows what is common.
- **B. Crates by role:** `postgres-core`, `postgres-source`, `postgres-destination` and a
  binary crate. Sharper boundaries and a role shipped alone, for four crates of ceremony a
  connector, when the engine already serves both roles from one binary.
- **C. Framework first:** generic `sql-source` and `sql-destination` kits with Postgres as
  their first instance. Less code for the next database, but an abstraction drawn from one
  example, and the engine already holds the shared part (`sqlgen`, the SDK).

A was chosen because it is the engine's own shape and commits to nothing unproven. Its modules
are cut where B would cut crates, so a later split moves files and changes no design.

## The repository

```text
nurt-connectors/
  Cargo.toml              one workspace; the engine's git commit pinned once
  crates/
    nurt-connector-postgres/
      src/
        lib.rs            PostgresSource, PostgresDestination, their configurations
        config/           configuration, validation, the TLS and login settings
        connect/          one way to open a connection: TLS, login, session settings
        types/            Postgres types to and from Arrow: binary decode and encode
        source/
          discover/       the catalog: tables, keys, types, publications
          query/          full and incremental reads
          cdc/            snapshot, pgoutput decoder, slot, the hub
        destination/
          dialect.rs      the Postgres SqlDialect
          session/        open, schema changes, commit
          writer/         staging by binary COPY
        bin/
          nurt-connector-postgres.rs           serve both roles; nothing else
          nurt-connector-postgres-certify.rs   the same with certification's probes
      tests/it/           integration tests against a real Postgres
      benches/
      fuzz/               a workspace of its own, as in the engine
    connectors-testkit/   a Postgres in a container, certification helpers, bench method
  examples/               a workspace of its own
    postgres/
  docs/
    adr/                  this repository's decisions
    perf/                 performance records
    connectors/postgres/  the user's guide: setup, configuration, types, limits
  xtask/  justfile  mise.toml  mise.lock  deny.toml  clippy.toml  rustfmt.toml
  .github/workflows/      ci.yml (pull requests), nightly.yml
  README.md  AGENTS.md  CONTRIBUTING.md  SECURITY.md  LICENSE
```

- **Names (call).** Connector id `sh.nurt.postgres`, one id for both roles. Crate and binary
  `nurt-connector-postgres`, which is the name a host looks a local connector up by.
- **Two binaries.** The shipped one serves `PostgresSource` and `PostgresDestination` through
  `Served` and nothing else. The certify one, behind the crate's `certify` feature, serves
  `readable_destination_factory` and `acknowledging_source_factory`. A check fails a shipped
  binary that holds a probe, as the engine's `xtask shipped` does.
- **`connectors-testkit`** holds only what a second connector would also use: starting a
  database in a container, the certification runs of the three placements, and the bench
  method. Anything Postgres-specific stays in the connector's own tests.

### Checks, and where each runs

The recipes carry the engine's names, so a contributor types the same commands in both
repositories (call).

| Recipe | What it runs |
|---|---|
| `just lint` | rustfmt, clippy with the engine's lint table, typos, taplo, cargo-deny, action SHAs, `committed` |
| `just test` | unit, property and integration tests, doc tests, each bench once |
| `just certify` | certification of both roles: in process, spawned, listening over mutual TLS |
| `just examples` | each example's lints and tests, in its own workspace |
| `just fuzz <target> <seconds>` | one fuzz target |
| `just bench <name>` | a recorded figure, written under `target/bench` |
| `just mutants-diff` | cargo-mutants over the change |
| `just ready` | before a push: lint, test, certify, examples, mutants-diff |
| `just ci` | what the pull-request workflow runs |

- **Pull requests** run lint, tests on Linux and macOS, certification, examples, coverage, and
  the integration tests against the oldest and the newest supported Postgres.
- **Nightly** runs every supported Postgres version, fuzzing, the fault and soak tests, and
  cargo-deny's advisories.
- **Coverage (call):** the engine's limits, 97% of lines and 94% of branches, measured with the
  integration tests included, since most of a connector's code runs only against a database.
- **Mutation testing (call):** no mutant of a change may survive, as in the engine (its
  ADR 0003). Tests that need Postgres share one container across mutants.
- **A test that needs Postgres skips where no container can start,** unless
  `NURT_REQUIRE_POSTGRES=1` makes it fail, as CI does. This mirrors the engine's
  `NURT_REQUIRE_SANDBOX`.
- **The engine's own lint** (`cargo xtask lint`: comment rules, banned words, no `mod.rs`,
  `biased;` in every `select!`, where `unsafe` may be) finds its root at compile time, so it
  cannot run here. Until the engine lets it take a root ([Engine gaps](#engine-gaps)), this
  repository copies the configuration files and reviews by hand against `STYLE.md`. It does not
  fork the lint.

### The blueprint checklist

A connector is done when each line holds. Postgres is the first to meet it.

1. One crate, `nurt-connector-<name>`, with the module cut above; one shipped binary whose
   `main` only serves; one certify binary behind a feature.
2. A configuration type with a JSON Schema, every credential a `Secret`, unknown fields
   refused, and every refusal a typed `Config` error that quotes no value.
3. `check` succeeds exactly when a run can read or write, and names the missing grant when it
   cannot.
4. Certification as [Acceptance](#acceptance) states for its roles, in the three placements.
5. A type table, in the user's guide, generated from or checked by a test: every type of the
   system, what it lands as, and what is refused.
6. Fuzz targets for every decoder of bytes the connector does not control.
7. Fault tests: the connector killed, its connections cut, the system restarted, each
   converging to every row once.
8. A secret scan: no credential in any error, log, span or report, checked by a test that
   plants one at every boundary.
9. Benchmarks with a bare-system baseline, and a record in `docs/perf` with its machine,
   method, commit and range.
10. Examples that run with one command, print what their README shows, and are tested.
11. A user's guide: setup of the system, least-privilege grants, every configuration field,
    the type table, and the limits.
12. A decision record for each choice a later connector would otherwise make again.

## What the two roles share

- **Driver (call).** `tokio-postgres` over rustls for queries and `COPY`. No OpenSSL and no
  libpq.
- **Configuration (call).** Either discrete fields (`host`, `port`, `database`, `user`,
  `password`) or one `dsn`, which is a secret as a whole; both together are refused. The
  engine's README already writes `dsn: "${secret:pg_dsn}"`.
- **TLS.** `verify-full` by default, against the system's roots or a CA the configuration
  names. A client certificate and key are optional. A weaker mode is used only where the
  configuration says so, and `disable` only together with an explicit `allow_plaintext: true`.
- **Login.** SCRAM-SHA-256, with channel binding where the server offers it. MD5 and
  clear-text passwords are refused unless the configuration allows them by name. The login is
  an enum with one variant today, so a token login of a managed service is a new variant.
- **Session settings.** Every connection pins `search_path`, sets an `application_name`, and
  sets statement, lock and idle-in-transaction timeouts from the configuration. A source's
  query connections are read only (`default_transaction_read_only`).
- **Statements.** Identifiers are quoted by the dialect, values are bound or sent by `COPY`,
  and no statement carries text the database or the host chose (the engine's ADR 0049).
- **Errors.** A Postgres error maps to the engine's kinds by its SQLSTATE class: connection
  loss, serialization failure, deadlock and admin shutdown are `Transient`; a failed login is
  `Auth`; a missing grant or object is `Config`; a value the column refuses is `Data`.
  Anything else is `Internal`. The message keeps the SQLSTATE and Postgres's own text, never
  the statement's parameters.
- **Versions (call).** Postgres 15 to 19: the versions the project supports on the day of
  writing. The owner agreed "14 to 18" in the brainstorm; 14 reached its end of life on
  2026-11-12, so this changes the range and is raised at handover.
- **Types.** One module converts both ways. The rule: a Postgres type maps to an Arrow type
  natively only where every value of it fits; otherwise it lands as text or JSON in its exact
  canonical form. The full table is a tested deliverable, not prose here. Cases the table must
  settle, each with a test:
  - `numeric` with and without precision, `NaN` and the infinities;
  - `timestamp` and `timestamptz` at their extremes and `infinity`; `date` likewise;
  - `time`, `timetz`, `interval`;
  - `json` and `jsonb`, `uuid`, `bytea`, `text` and its relatives, `bit`;
  - arrays of every dimension, with null elements;
  - enums, domains, ranges and multiranges, composites;
  - network, geometric, text search, `money`, `xml`, `oid` types;
  - types of extensions (`hstore`, `citext`, `ltree`, PostGIS), by their text form.

## The destination

Built on `sqlgen`, as the SQLite reference destination is. `sqlgen` plans the catalog, the fence
row, staging, publishing, merges, change merges, history, generation swaps and drops. The
connector supplies the dialect, runs the statements in its own transactions, and stages rows.

- **Dialect.** `Postgres` implements `SqlDialect`:
  - `$n` placeholders; `Upserts::OnConflict`; `transactional_ddl` true, so replace is offered;
  - identifiers of at most 63 bytes; at most 65,535 bound values a statement;
  - `column_type`, `holds` and `declares` for the native types, parameters included
    (`numeric(p,s)`), since `declares` is what lets the planner copy a column's type;
  - `widen` by `ALTER TABLE … ALTER COLUMN … TYPE`, for the widenings that keep every value;
  - `columns` and `resolves` from `pg_catalog`, for the target schema alone. `resolves` answers
    every relation and type the name would collide with, since a table shares its schema's
    names with views, indexes, sequences and row types;
  - `reserves_table` refuses names under `pg_`.
- **Capabilities declared.** All four write modes; hard and soft deletes; partial updates;
  change merges; table drops; added columns and the exact widenings; JSON for nested values
  (structs and lists are not native); identifiers kept in the case given, 63 bytes.
- **One target schema (call).** The configuration names a schema, `public` by default. Each
  connection's `search_path` is that schema and nothing a user table could shadow, so a bare
  name reaches only it. `sqlgen` names a table by one identifier, so a pipeline's tables land in
  one schema; several are an [engine gap](#engine-gaps). The catalog tables (`_nurt_*`) live in
  the same schema.
- **Connections.** A session holds one connection for schema changes and commits. Each table
  writer stages on a connection of its own, from a pool no larger than
  `max_parallel_writers`, which the configuration sets (8 by default, call).
- **Staging by `COPY`.** A flush sends its batches to the staging table with
  `COPY … FROM STDIN (FORMAT binary)`, the staging columns first, encoded straight from Arrow
  with no row objects between. It runs the same checks `SqlPlanner::stage` runs (ownership,
  reserved column names, `staged_batch` for a change stream's flags) and records the segment as
  the planner says. `sqlgen` has no entry for a bulk stage yet; see
  [Engine gaps](#engine-gaps) for how this is done meanwhile.
- **A flush stages all of a batch or none.** A value its column cannot hold is refused before
  the `COPY` starts where the connector can tell, and by Postgres inside the flush's transaction
  where it cannot. Known refusals carry codes of their own: a NUL in text (`text_unstorable`),
  a date or timestamp outside Postgres's range (`value_out_of_range`).
- **Commit.** One transaction: read the fence row `FOR UPDATE`, answer through
  `nurt_connector::answer`, publish, write state, write the landed key. A receipt is returned
  only after Postgres reports the commit durable; `synchronous_commit` is left on.
- **JSON columns (call).** `jsonb` by default, since it is what users query and index. `jsonb`
  does not keep a document's text (key order, repeated keys, spacing), which the engine's
  certification compares by meaning. A configuration switch selects `json` for those who need
  the text.
- **Unlogged staging (call, to be measured).** Staging tables may be `UNLOGGED`, which removes
  about half of a load's WAL. It is adopted only with a crash test proving that a commit never
  publishes from staging that crash recovery emptied, and only if the bench shows the gain.
- **Read-back.** `ReadBack`, behind the `certify` feature, reads a published table on a
  read-only connection and creates nothing.

## The source

Which tables a source offers as what depends on whether its configuration names a publication.

| Table | Offered as | Read modes | Can be read again |
|---|---|---|---|
| In the configured publication | A change stream | `cdc` | No |
| Any other table, a view, a materialized view | A queried stream | `full`, `incremental` | Yes |

A stream has one `StreamSpec`, and the spec says once whether the stream can be read again. A
replication slot cannot be: it drops what it was told is committed (the engine's ADR 0034). So a
table is either a change stream or a queried stream, never both in one configuration (call). A
pipeline that needs a full read of a published table uses a source without the publication.

- **Discovery.** One stream a table, named `<schema>.<table>`, with its columns, exact types and
  primary key. Partitioned tables are one stream at their root. System schemas are left out.
  A table the role cannot `SELECT` is left out, and `check` says which selected tables are.
- **Limits.** The catalog, a row and a value are held to the engine's limits
  (`Emitter::limits`). A value past them is a typed `Data` error naming its table and column,
  never a cut value.

### Queried streams: full and incremental

- **Reading.** `COPY (SELECT …) TO STDOUT (FORMAT binary)`, decoded straight into Arrow
  builders, pushed with `Emitter::batch`. Excluded columns are left out of the query.
- **Partitions.** A table with a primary key is split into ranges of its key, sized from the
  planner's statistics. Each partition's cursor is the last key read, and a checkpoint follows
  each batch, so a failed attempt resumes mid-table.
- **Tables without a key** are read as one partition, in one transaction, with no checkpoint
  before the end. A resumed read would run under a new snapshot, in which a row's physical
  place may have moved, so rows could be missed. Such a table starts again if interrupted. The
  user's guide says so.
- **Incremental.** The pipeline names a cursor column. The read orders by that column and then
  the key, and checkpoints only between rows of different cursor values, so rows sharing a
  value are never split across a resume. The guide states what every cursor-column read
  assumes: values only grow, and a row committed late with an old value is missed.
- **Consistency.** A full read's partitions each read a consistent snapshot, not one shared by
  the table. Rows are complete; they are not all as of one instant. CDC is the mode that gives
  one consistent history.

### Change streams: CDC

The engine's rules a change source keeps (ADR 0023, 0030, 0034) are restated here because
every decision below follows from them:

1. A stream reads in phases: a snapshot, then changes.
2. A phase's start cursors come from the stream's committed state alone.
3. The source is told a cursor only after the commit holding the rows before it has landed. Its
   position outside the engine moves only then, and exactly to that cursor.
4. It never serves a row from before a cursor it issued. It refuses, as transient, a read from
   before the cursor it was last told.
5. Rows sharing a sequence travel in one segment.

**The pieces**

- **Publication and slot (call).** The operator creates both, and the configuration names
  them. The connector creates the slot only where the configuration says `create_slot: true`,
  and never creates a publication: that needs ownership of the tables.
- **One slot a source configuration, shared by its change streams (call; the owner's to
  confirm).** A slot per table is exact but costs the source database a WAL sender and a full
  decode of its log for each table, and Postgres allows ten slots by default. See
  [Slot topology](#slot-topology) for what the shared slot costs against the engine's contract.
- **Replication transport (call, after a spike).** The spike tries `pgwire-replication`
  (tokio, rustls, SCRAM). It is kept only if it gives exact control of standby feedback, is
  safe to cancel, and passes cargo-deny. Otherwise the connector writes the transport itself.
  The plan for CDC starts with this spike and records its outcome as a decision.
- **Decoder.** The connector owns the `pgoutput` decoder (protocol 1): relation, begin, commit,
  insert, update, delete, truncate, type and origin messages. It is fuzzed, since it reads bytes
  a database sends.
- **The hub.** One task holds the replication connection and decodes. Each change stream's
  read of its `changes` partition subscribes to the hub and receives its own table's changes
  through a queue bounded in bytes. A stream whose queue is full holds the hub back, so memory
  stays bounded; this is head-of-line blocking across the tables of one pipeline, accepted
  because they share one destination.

**Sequences and cursors**

- **A change's sequence** is 16 bytes: the LSN at which its transaction committed, then the
  change's ordinal within the transaction. Changes therefore order as Postgres committed them.
- **The cursor of a `changes` partition** is one LSN: the end of the last transaction wholly
  delivered. It holds nothing else, so it can be rebuilt from the slot (rule 3, and ADR 0030's
  "exact cursors"). Checkpoints therefore fall only between transactions. A large transaction
  is one segment, which the engine stages as it arrives and does not hold in memory.
- **Aligned checkpoints.** The hub marks the same transaction boundaries for every subscriber,
  and each stream checkpoints at those marks, with or without rows of its own. A table that
  never changes still moves forward, so it never pins the slot, and the streams of one commit
  are told the same LSN in the usual case. Change streams declare `Checkpointing::OnDemand` and
  answer a barrier at the next mark.

**The snapshot, and its handoff to changes**

- **An exact pair.** A snapshot is useful only with the exact LSN it is consistent with.
  Postgres gives that pair in one place: creating a logical slot exports a snapshot together
  with its consistent point. The pipeline's first snapshot gets its pair from creating the main
  slot, or where the slot already exists, from a temporary slot. A later snapshot (a table
  added to the pipeline, or a snapshot resumed after a failed attempt) gets its pair from a
  temporary slot.
- **Snapshot rows carry their snapshot's LSN as their sequence.** The destination's sequence
  guard then drops a replayed change at or before a row's snapshot and applies one after it.
  This is what makes partitions read under different snapshots exact together.
- **Partitions** are ranges of the primary key, read in parallel under the exported snapshot
  (`SET TRANSACTION SNAPSHOT`), by binary `COPY` as queried streams are. Ranges of the key,
  never of physical position: a row keeps its key range across snapshots, so a resumed snapshot
  misses none.
- **A snapshot partition's cursor** holds the stream's start LSN, the snapshot LSN its rows
  were read under, the last key read, and whether it is done. A finished partition ends on a
  checkpoint that says done, as the reference change source's does, so the cursor stays in
  state.
- **The changes phase starts at the stream's start LSN,** the LSN of its first snapshot,
  which `plan` reads from the snapshot partitions' cursors in state (rule 2). The same plan
  after a failed attempt therefore names the same start.
- **The slot never passes a stream that has not joined.** The position reported to Postgres is
  the least of: every following stream's last told cursor, and the start LSN of every change
  stream still in its snapshot. A stream registers its start with the hub when it is planned.
  When a stream joins below the hub's position, the hub restarts streaming from the least
  position, and each subscriber drops transactions at or before its own cursor.
- **A table without a primary key** is refused as a change stream unless its replica identity
  is `FULL`, and then it loads only as a change log (`cdc` with `append`), since a merge needs
  a key.

**Changes**

- **Inserts, updates, deletes and truncates** become change batches with the engine's op,
  sequence and unchanged columns.
- **Unchanged TOAST values.** An update that leaves a TOASTed column untouched arrives without
  it. The row is sent as a partial update with that column flagged unchanged. Consequences the
  guide states: such a stream needs a destination with `partial_updates`, and cannot load into a
  history table (the engine's ADR 0035) unless the table's replica identity is `FULL`.
- **A changed key.** An update of the key arrives with the old key; it is sent as a delete of
  the old key and an insert of the new, at consecutive ordinals of one transaction.
- **Schema changes.** A relation message that differs from the last one seen changes the
  stream's schema from that transaction on: the next batch carries the new schema, and the
  engine's schema policy decides what follows.
- **Change time.** Each change carries its transaction's commit time, declared as the stream's
  change time.
- **Told and acknowledged.** `committed` records the told LSN with the hub, sends standby
  feedback, and returns only once `pg_replication_slots` shows the slot at the reported
  position (ADR 0030, "visibility"). `acknowledged` reads the slot's confirmed position on a
  connection of its own. Snapshot partitions keep no position.
- **A read from before the slot's position** is refused as transient (rule 4). Postgres would
  otherwise start silently from where the slot stands and lose the rows between.
- **A slot that is gone or invalidated** (dropped, or past `max_slot_wal_keep_size`) fails the
  read with the connector code `retention_lost`.
- **A slot another connection holds** fails the read as transient, coded `slot_active`. Two
  racing runs of a pipeline converge this way: the newer run's open fences the older at the
  destination, the older ends at its next commit and frees the slot, and the newer's retry
  takes it.
- **Lag.** A following read reports `behind` with the slot's headroom in bytes where
  `max_slot_wal_keep_size` is set.
- **Idle databases.** The hub answers keepalives and reports its position on a timer, so a
  slot on a quiet database does not hold WAL written by other databases of the cluster longer
  than the report interval.

### Slot topology

The engine's contract is per partition: each is told its own cursor and, where it keeps a
position, stands at exactly that cursor (ADR 0030). A Postgres slot keeps one position for
every table it carries. Three ways to fit them:

| | Shared slot (chosen) | A slot a table | Shared slot and a positions table |
|---|---|---|---|
| Cost to the source database | One WAL sender, one decode | One of each a table; ten slots allowed by default | One WAL sender, and writes to a table of ours |
| A stream's kept position | The least told of all streams: never ahead, sometimes behind | Exact | Exact |
| Works on a read replica | Yes (Postgres 16 and later) | Yes | No |

With the shared slot, exactly-once holds: the slot is never ahead of any stream, which is what
the guarantee rests on. Where streams of one pipeline are told different LSNs, the slot stands
at the least, so a stream may stand behind what it was told. `S-ACK` certifies one stream,
alone on its slot, where the position is exact. The gap between the contract's letter and a
shared slot is recorded under [Engine gaps](#engine-gaps).

## Security

Beyond what [the two roles share](#what-the-two-roles-share):

- **Least privilege, stated in the guide and checked by `check`.**
  - Queried source: `CONNECT`, `USAGE` on the schemas, `SELECT` on the tables.
  - CDC source: the same, and the `REPLICATION` attribute. Nothing is written to the source
    database. With `create_slot`, the slot is the only object the connector creates there.
  - Destination: `CONNECT`, and `USAGE` and `CREATE` on the one target schema. No superuser, no
    ownership of anything it did not create.
- **Placement.** A sandboxed connector needs the network grant, which shares the host's whole
  network namespace (the engine's SECURITY.md). The guide says so, and recommends remote
  placement where that is too much.
- **The secret scan** plants a password, a DSN and a client key and fails where any appears, in
  any encoding the engine's own scan checks, in errors, logs, spans, reports or certification
  output. Postgres's own messages are covered: a failed login's message is checked too.
- **A table the pipeline did not create is never loaded into,** by `sqlgen`'s ownership rules.

## Tests

| Layer | What it checks |
|---|---|
| Unit and property | The decoder, the binary `COPY` codec, the dialect's statements, cursor and plan logic, the SQLSTATE map |
| Type round trips | Every type of the table: a value written by Postgres, read by the source, loaded by the destination and read back equals the first, compared in Postgres itself |
| Differential | The dialect's plans against SQLite's for the same commits, as `sqlgen`'s own tests compare styles |
| Integration | Each read mode into each write mode against a real Postgres, bounded and continuous |
| Certification | Both roles, three placements, as [Acceptance](#acceptance) states |
| Faults | The connector killed; a connection ended with `pg_terminate_backend`; Postgres restarted; the slot dropped; each run again to every row once, and the slot never ahead of the destination |
| Fuzzing | The `pgoutput` decoder, the binary `COPY` decoder, the configuration and DSN parser |
| Secret scan | As above |
| Versions | The integration suite on every supported Postgres nightly, the oldest and newest on pull requests |
| Examples | Each prints what its README shows |

## Benchmarks

Each has a record under `docs/perf`, in the engine's format: method, machine, commit, the
median of three rounds and their range, and the baseline beside it.

| Bench | Measures | Baseline |
|---|---|---|
| `destination-append` | Rows a second appended, one commit and many | A bare binary `COPY` into a plain table |
| `destination-merge` | A million rows merged into a table of a million | `INSERT … ON CONFLICT` of the same rows |
| `destination-changes` | A thousand changes into a table of a million, soft and hard deletes | — (compared with the SQLite record) |
| `source-snapshot` | Rows a second from one partition and from many | A bare binary `COPY … TO STDOUT` |
| `source-changes` | Changes a second, and push-to-landed latency at a 1 s commit | `pg_recvlogical` reading the same slot |

A bench states what share of the baseline it reaches, so a regression of the connector is told
from a slow disk.

## Examples

Each runs with one command and a container, and is tested (owner asked for end-to-end
examples; the set is a call):

- `postgres/load`: the reference generator into Postgres, once in each write mode.
- `postgres/query`: a Postgres table into SQLite, in full and then incrementally, run twice.
- `postgres/replicate`: Postgres into Postgres by CDC, continuous, with inserts, updates,
  deletes and a schema change made while it runs.
- Each has a `nurt.yaml` for the command line beside its Rust program.

## Acceptance

A certification clause passes only where what it requires was observed. The reports below are
the expected ones; the first certification run of each role confirms or corrects them, and a
difference is a finding, not something to tune away.

| Role | Expected report |
|---|---|
| Destination | Every protocol and destination clause passes, with `K-DESTINATION`, from the certify binary. None is expected not to apply. |
| Queried source | `S-CHECK`, `S-DISCOVER`, `S-PLAN`, `S-RESUME`, `S-PARTITION`, `S-STOP` and `K-SOURCE` pass. `S-BARRIER` and `S-ACK` do not apply. |
| CDC source | The source clauses pass, `S-BARRIER` and `S-ACK` among them, against a slot of its own. `K-SOURCE` is unobserved, as ADR 0034 states for a source that cannot read again, so the verdict is `incomplete` by design and CI requires `--require partial` for this role alone. |

Beyond certification, the work is accepted when the blueprint checklist holds for Postgres.

## Order of work (call)

One design, three plans, each written when the one before it has landed:

1. **The repository and the destination.** The destination has the smaller contract and forces
   the test, certification, bench and example scaffolding into being.
2. **The queried source:** discovery, types in the read direction, full and incremental reads.
3. **CDC,** starting with the transport spike.

## Engine gaps

Known now. Each becomes an issue on the engine; none is worked around here.

| Gap | Effect here until it closes |
|---|---|
| `xtask lint` finds its root at compile time | The engine's comment and structure rules are reviewed by hand |
| `sqlgen` has no entry for a bulk stage | The writer calls `SqlPlanner::stage` for its checks and discards its statement, then stages by `COPY` |
| `sqlgen` writes `CREATE TABLE` itself | Unlogged staging needs an `ALTER TABLE` after creation |
| `sqlgen` names a table by one identifier | One destination schema a pipeline |
| A stream that cannot be read again cannot be reset, and a pipeline whose state reads cannot be reset whole | One CDC table cannot be snapshotted again; only a new pipeline does it |
| A run follows fewer unbounded partitions than its read slots, and a served source has 198 | A continuous run follows at most 197 CDC tables through a spawned or remote connector |
| ADR 0030 wants each partition at exactly its told cursor | A shared slot stands at the least told ([Slot topology](#slot-topology)) |
| ADR 0035: no partial updates into a history table | CDC into `history` needs replica identity `FULL` |
| ADR 0023: change streams are not normalized | CDC tables keep nested values whole |
| ADR 0023: a table a full merge filled cannot take changes | Moving a table to CDC needs a new table |

## Left to the builder

- The module layout below the directories named above.
- Pool sizes, batch sizes and timeouts' defaults, each justified by a bench or a limit.
- How the testkit starts containers (a crate or the container CLI), provided tests skip or fail
  as stated.
- The exact widenings the dialect declares, each proven exact by a test.
- The SQL of discovery and of key-range planning.
- Whether the decoder and codec live in modules or small private crates, if fuzzing or build
  times ask for it.
- The names of connector-specific error codes beyond those named here.
