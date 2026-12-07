# The Postgres queried source — implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use
> checkbox (`- [ ]`) syntax for tracking.

**Goal:** A certified Postgres source in `nurt-connector-postgres` that discovers a database's
tables and reads them in full, by ranges of their key in parallel, and incrementally, by a
cursor column the configuration names, with every Postgres type landing as itself or refused
with a typed error.

**Architecture:** A `source` module beside `destination` in the one crate. `connect` dials,
reads the catalog and builds one stream a table, since the SDK builds its streams once at
connect. Each read is one `REPEATABLE READ READ ONLY` transaction that runs
`COPY (SELECT …) TO STDOUT (FORMAT binary)` and decodes it with the crate's existing
`types::Decoder` into Arrow batches. A keyed table's partitions are ranges of its leading key
column, whose bounds travel in the partition id. A table with a cursor column is one partition,
read in cursor order and checkpointed only between rows of different cursor values.

**Tech stack:** Rust (edition 2024), `nurt-connector` from git at the pinned engine commit,
`tokio-postgres` over rustls, Arrow 59, Postgres 15 to 19 in containers.

**Spec:** `docs/superpowers/specs/2026-12-03-postgres-connector-design.md`. Read the sections
*What the two roles share*, *The source* (up to *Change streams*), *Security*, *Tests*,
*Benchmarks*, *Examples*, *Acceptance* and *Engine gaps*. This is plan 2 of 3; CDC is plan 3.

**The engine** is at `../nurt` (github `nurt-sh/nurt`). Read its `AGENTS.md`, `CONTRIBUTING.md`
and `STYLE.md`, and this repository's `AGENTS.md`, `CONTRIBUTING.md` and `docs/blueprint.md`,
before writing code. The source contract is `../nurt/crates/nurt-connector/src/source.rs`
(`SourceConnector`, `ReadStream`, the rules in `read`'s and `plan`'s doc comments),
`emitter.rs`, `source/plan.rs`, `catalog.rs` and `id.rs`. The reference log source with
`bounded: true` (`../nurt/crates/nurt-connector-reference/src/log.rs`, `log/start.rs`) is the
model of a polled table; the generator (`generator.rs`) is the model of bounded partitions. A
digest of all of it, with file and line, is in the controller's ledger; ask for it.

## Global constraints

Everything plan 1's constraints say still holds; these are the ones a source task meets.

- No workaround for an engine gap: a gap is fixed in the engine by a pull request there, merged,
  then the pin moves (memory rule, owner).
- `#![forbid(unsafe_code)]` at every root. The engine's `STYLE.md` and vocabulary apply: no
  `mod.rs`, tests in `<module>/tests.rs`, `#[expect(.., reason = "..")]`, `biased;` in every
  `select!`, `parking_lot` locks.
- Connector id `sh.nurt.postgres`, shared with the destination; one shipped binary serves both
  roles.
- Postgres 15, 16, 17, 18, 19. Linux and macOS.
- No secret and no part of a connection string (host, port, database, role, password) in any
  error, log line, span, report, PR body or record, test output included.
- A value is read as itself or refused with a typed error. Nothing is rounded, cut, re-zoned or
  nulled silently.
- No statement carries text the database or the host chose: identifiers are quoted, values are
  bound (engine ADR 0049).
- Nothing is written to a source database. Its sessions are read only.
- Coverage floors 97% of lines, 94% of branches. No surviving mutant in `just mutants-diff`.
- Docs describe what is: a guide, the blueprint or a perf paper reads as how things stand, and a
  comparison with an earlier commit goes in the pull request (`CONTRIBUTING.md`).
- Heavy commands run under `nice -n 19`, one at a time. Every Postgres server the testkit starts
  is capped at 6 GiB. Benchmarks start only once the one-minute load has held under 1.0 for
  30 s, and only Task 8 measures.
- Conventional Commits, body lines of at most 72 characters, ending
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- A refused command is reported, never run again another way.

## Branches and pull requests

- Each task is a pull request of its own on `main`, merged by rebase once CI is green.
- Task 1 starts after the engine's open `sqlgen` pull requests are merged and their pin move has
  landed here, so no source task conflicts with the destination files that pin move edits.
- `just mutants-diff` runs as the last step of every task that adds code.

## Review focus

Inputs the spec implies and a user will meet. Each has a test in the task that owns the code.

1. **A table altered after the source connected.** Streams are built at connect and binary
   `COPY` carries no types, so a column retyped, dropped or renamed since is refused before any
   row, as a `Transient` error coded `stream_changed`, never decoded as its old type (Task 3).
2. **Cursor columns that compare equal but print differently,** such as `numeric` `1.0` and
   `1.00`, `citext` `'A'` and `'a'`, or a nondeterministic collation's equal strings. Rows equal to
   the last cursor value are never split across a resume, never read twice and never skipped
   (Task 5).
3. **A nullable cursor column.** `c > $last` never returns a null, so its rows would be missed
   silently. `connect` refuses it as `Config`, `cursor_nullable` (Task 2).
4. **A peer's lowered limits:** a 4 KiB cursor, a 4 MiB frame, 1,024 rows a batch. A key too long
   for a cursor, and a value larger than a frame, are each handled as Tasks 3 to 5 state, never
   cut (Tasks 3, 4, 5).
5. **Names a user writes:** quotes, upper case, spaces, keywords, 63 bytes of multi-byte text, a
   dot inside a table name. Each stream is named and read exactly, and a `tables` entry finds
   exactly its table (Task 2).

## File structure

```
crates/nurt-connector-postgres/src/
  source.rs                 PostgresSource: SourceConnector; connect, check, streams
  source/config.rs          PostgresSourceConfig, TableConfig
  source/catalog.rs         discovery: tables, columns, keys, privileges; Table, CatalogColumn
  source/stream.rs          QueriedTable: ReadStream; spec(), plan(), read()
  source/query.rs           the COPY statement of a read: select list, ranges, order
  source/read.rs            one read: transaction, drift check, COPY, decode, push, checkpoint
  source/ranges.rs          key ranges: split from statistics, ids, plans from state
  source/cursor.rs          Position (the cursor type), its checks
  source/boundary.rs        cursor-column reads: checkpoints at value boundaries
  types/read.rs             the read direction of the type table: catalog type -> Reading
  types/decode.rs           (extended) special values, extension metadata, value limits
  bin/nurt-connector-postgres.rs, bin/nurt-connector-postgres-certify.rs  (serve both roles)
crates/nurt-connector-postgres/tests/it/
  source.rs, source/*.rs    reads through the facade, faults, round trips
  certify.rs, wire.rs       (extended) the source's certification
crates/nurt-connector-postgres/benches/source.rs  source-snapshot
examples/rust/postgres-query/   a Postgres table into SQLite, full then incremental
docs/connectors/postgres/source.md, types.md (read direction), docs/perf/postgres-source.md
docs/adr/0010-key-ranges-carry-their-bounds.md, docs/adr/0011-cursor-reads-checkpoint-between-values.md
```

---

### Task 1: The read direction of the type table

**Files:**
- Create: `src/types/read.rs`, `src/types/read/tests.rs`
- Modify: `src/types.rs`, `src/types/decode.rs`, `src/types/decode/builder.rs`,
  `docs/connectors/postgres/types.md`
- Test: `src/types/read/tests.rs`, `src/types/decode/tests.rs`, server tests beside them

**Interfaces:**
- Consumes: `Native`, `Decoder::{new, push, finish}`, `declared()` in `src/types.rs`.
- Produces:
  ```rust
  /// What discovery knows of a column, as the catalog states it.
  pub(crate) struct CatalogColumn {
      pub name: String,
      /// `format_type(atttypid, atttypmod)` of the column, a domain resolved to its base type.
      pub declared: String,
      /// The resolved type's `typtype` (b, c, d, e, m, r) and `typcategory` (A for arrays).
      pub typtype: u8,
      pub category: u8,
      pub not_null: bool,
  }
  /// How a column is read and what it lands as.
  pub(crate) struct Reading {
      pub field: nurt_connector::Field,     // name, logical type, nullable
      pub selected: Selected,
      /// Whether a value may be a special one the logical type cannot hold.
      pub special: Option<Special>,
  }
  pub(crate) enum Selected { Native(Native), Text, Json }
  pub(crate) enum Special { Infinite, NotANumber }
  pub(crate) fn reading(column: &CatalogColumn, as_text: bool) -> Reading;
  /// The select-list expression of `column` read as `selected`, its name quoted.
  pub(crate) fn selected(quoted: &str, reading: &Reading) -> String;
  ```
  `Decoder` refuses a special value as `Data`, coded `value_unrepresentable`, with the field's
  index and the row's key fields (see Step 5).

The table, which this task's tests pin and `types.md` states:

| Postgres | Lands as | Read by |
|---|---|---|
| `boolean`, `smallint`, `integer`, `bigint`, `real`, `double precision` | themselves | binary |
| `oid` | `int64` | `::int8`, binary |
| `numeric(p,s)`, 1 <= p <= 76, 0 <= s <= p | `decimal(p,s)`; `NaN`, `±Infinity` refused | binary |
| `numeric` unconstrained, or p > 76, s < 0, s > p | `utf8`, its exact text | `::text` |
| `money` | `utf8`, the exact number | `::numeric::text` |
| `text`, `varchar(n)`, `char(n)`, `name`, `"char"`, `citext`, enums | `utf8` | `::text` where not `text` |
| `bytea` | `binary` | binary |
| `uuid` | `uuid` | binary |
| `json`, `jsonb` | `json` | binary |
| `date` | `date`; `±infinity` refused | binary |
| `time` | `time(Microsecond)` | binary |
| `timestamp` | `timestamp(Microsecond)`; `±infinity` refused | binary |
| `timestamptz` | `timestamp(Microsecond, UTC)`; `±infinity` refused | binary |
| `timetz`, `interval`, `bit`, `varbit`, network, geometric, text search, `xml`, `pg_lsn`, ranges, multiranges, `reg*`, extension types (`hstore`, `ltree`, PostGIS) | `utf8`, the type's text | `::text` |
| arrays of any type and dimension | `json`; an array whose lower bound is not 1 refused | `to_json(…)` |
| composites | `json` | `to_json(…)` |
| a domain | its base type's row | as the base type |
| any column `as_text` names | `utf8`, its exact text, special values included | `::text` |

Sessions already pin `TimeZone` UTC, `DateStyle` ISO, `IntervalStyle` iso_8601 and
`extra_float_digits` 3 (`connect.rs` `settings`), which make each text form exact.

- [ ] **Step 1: Write the failing unit tests of `reading`.** In `types/read/tests.rs`, one test a
  row of the table above, each asserting the `Field`'s logical type, `Selected` and `Special`.
  Names: `natives_read_as_themselves`, `numeric_maps_by_its_typmod`,
  `unconstrained_numeric_reads_as_text`, `money_reads_as_its_number`,
  `arrays_and_composites_read_as_json`, `domains_read_as_their_base`,
  `every_other_type_reads_as_its_text`, `as_text_reads_any_column_as_text`,
  `a_not_null_column_is_not_nullable`.
- [ ] **Step 2: Run them; they fail** (`cargo nextest run -p nurt-connector-postgres -E
  'test(/types::read::/)'`: `reading` not found).
- [ ] **Step 3: Implement `reading` and `selected`** in `types/read.rs` from the table. Parse
  `declared` with the existing `declared()` for natives; everything else is decided by `typtype`
  and `category` before the name.
- [ ] **Step 4: Run them; they pass.**
- [ ] **Step 5: Write the failing decoder tests.**
  - `an_infinite_date_is_refused_naming_its_column_and_key`: binary `COPY` bytes of a row whose
    key field reads `7` and whose date field is `i32::MAX` decode to `Data`,
    `value_unrepresentable`, and the message names the column index's field and `7`. The same
    for `-infinity` (`i32::MIN`) and for `timestamp`/`timestamptz` (`i64::MAX`, `i64::MIN`).
  - `a_numeric_nan_and_infinities_are_refused` (sign words `0xC000`, `0xD000`, `0xF000`).
  - `uuid_and_json_columns_carry_their_extension_names`: the decoded batch's fields carry
    `nurt_connector`'s extension names, so they type as `uuid` and `json`.
  - `a_value_larger_than_the_frame_is_refused_naming_its_column`: with a decoder built for
    `frame_bytes` 4 MiB, a 5 MiB `text` value is `Data`, `limit_exceeded`, naming the column,
    and is not cut.
- [ ] **Step 6: Run them; they fail.**
- [ ] **Step 7: Extend `Decoder`.** `Decoder::new` takes the `Field`s (carrying extension
  metadata, `Field::to_arrow`), the `Native`s, `rows`, a byte limit and the indexes of the
  key's text fields, which a read places first in its select list so a refused row can be named.
  Special values are found in the binary form, before a builder takes them. Its callers move
  with it: the destination's read-back (`destination/read_back.rs`) and the `postgres_copy_decode`
  fuzz target.
- [ ] **Step 8: Run them; they pass.**
- [ ] **Step 9: Server tests of every row of the table.** In a `server` test module, for each
  row: create a table with the type, insert values Postgres writes (ordinary, extreme, null; the
  special values where they exist; arrays of 0, 1, 2 and 3 dimensions with null elements; an
  array `'[0:1]={1,2}'`), read them by `COPY (SELECT <selected>) TO STDOUT (FORMAT binary)` into
  the decoder, and assert each value equals what `SELECT <expr>::text` (or `to_json`) answers for
  it, compared exactly. Extension types run where the server has the extension
  (`hstore`, `ltree`, `citext`), and skip otherwise.
- [ ] **Step 10: Write the read direction into `docs/connectors/postgres/types.md`:** the table
  above as it is, the refused values and `as_text` as the way out.
- [ ] **Step 11: `just lint`, the tests, `just mutants-diff`; commit**
  `feat(postgres): read every Postgres type as itself or refuse it`.

### Task 2: The source, its configuration and its catalog

**Files:**
- Create: `src/source.rs`, `src/source/config.rs`, `src/source/catalog.rs`, their `tests.rs`
  and `tests/server.rs`
- Modify: `src/lib.rs`, `src/connect.rs` (a crate-wide `quoted`)
- Test: the modules' tests; `tests/it/source.rs` for the public surface

**Interfaces:**
- Consumes: `ConnectionConfig`, `Dialer::{new, dial}`, `Purpose`, `Pool`, `reading()` (Task 1).
- Produces:
  ```rust
  #[derive(Debug, Deserialize, JsonSchema)] #[serde(deny_unknown_fields)]
  pub struct PostgresSourceConfig {
      #[serde(flatten)] pub connection: ConnectionConfig,
      /// The schemas discovery reads; every schema but the system's where absent.
      pub schemas: Option<Vec<String>>,
      /// Settings by schema, then table.
      #[serde(default)] pub tables: BTreeMap<String, BTreeMap<String, TableConfig>>,
      /// The most connections reading at once. Default 4 (Task 8 measures it).
      #[serde(default = "four")] pub readers: NonZeroU16,
      /// Rows a batch holds at most, 1 to 1,048,576. Default 65,536 (Task 8 measures it).
      #[serde(default = "batch_rows")] pub batch_rows: NonZeroU32,
  }
  #[derive(Debug, Default, Deserialize, JsonSchema)] #[serde(deny_unknown_fields)]
  pub struct TableConfig {
      pub cursor: Option<String>,
      #[serde(default)] pub as_text: Vec<String>,
  }
  pub struct PostgresSource { /* dialer, pool, tables: Arc<[Table]> */ }
  #[source(id = "sh.nurt.postgres")] impl SourceConnector for PostgresSource { .. }

  pub(crate) struct Table {
      pub schema: String, pub name: String, pub oid: u32,
      pub kind: TableKind,                  // Table, Partitioned, View, Materialized
      pub columns: Vec<(CatalogColumn, Reading)>,
      pub key: Vec<usize>,                  // primary key columns, by index into `columns`
      pub cursor: Option<usize>,
  }
  pub(crate) async fn discover(client: &Client, config: &PostgresSourceConfig) -> Result<Vec<Table>>;
  ```
- Where a bad `tables` entry surfaces: **`connect`**, as `Config`, naming the entry by schema,
  table and column (table missing or unreadable: `table_missing`; column missing:
  `column_missing`; cursor nullable: `cursor_nullable`; cursor of a type with no btree ordering:
  `cursor_unordered`). `check` re-reads the catalog and fails where `connect`'s view no longer
  holds, or the role lost `SELECT` (`permission_denied`, naming the table).

- [ ] **Step 1: Write the failing configuration tests** (`source/config/tests.rs`):
  `the_defaults_read_every_schema_four_at_once`, `tables_are_set_by_schema_then_table`,
  `a_dsn_and_fields_together_are_refused` (as the destination's),
  `batch_rows_past_the_engine_limit_is_refused` (1,048,577), `debug_prints_no_part_of_a_connection_string`.
- [ ] **Step 2: Run; fail. Step 3: Implement `config.rs`. Step 4: Run; pass.**
- [ ] **Step 5: Write the failing discovery tests** (`source/catalog/tests/server.rs`, a fresh
  database each):
  - `every_readable_table_view_and_materialized_view_is_found_with_its_key`: tables with and
    without a primary key (one of two columns), a view, a materialized view; each found with its
    columns in `attnum` order, their `Reading`s and its key.
  - `system_schemas_and_partitions_are_left_out_and_a_partitioned_table_is_one_stream`.
  - `a_table_the_role_cannot_select_is_left_out` (a role with `CONNECT` and `USAGE` only, and
    `SELECT` on one table).
  - `schemas_limit_discovery_and_a_missing_schema_is_refused` (`Config`, `schema_missing`).
  - `names_are_found_exactly`: tables and columns named `Quoted "Name"`, `select`, `a.b`, and 63
    bytes of multi-byte text; each stream named `StreamName::with_namespace(schema, table)`.
  - `a_tables_entry_finds_its_table_or_is_refused`: each refusal code above, the message naming
    the entry, and a `tables` entry for `"a.b"` under schema `public` finding the table `a.b`.
  - `a_nullable_cursor_is_refused` and `an_unordered_cursor_is_refused` (`json`).
- [ ] **Step 6: Run; fail. Step 7: Implement `catalog.rs`:** one catalog query for tables
  (`relkind` in `r p v m`, `NOT relispartition`, `has_table_privilege(oid, 'SELECT')`, schema
  filter), one for their columns (`attnum > 0`, `NOT attisdropped`, domains resolved), one for
  primary keys (`indisprimary`). Every name is bound, never spliced. **Step 8: Run; pass.**
- [ ] **Step 9: Write the failing source tests** (`source/tests/server.rs` and `tests/it/source.rs`):
  - `connect_builds_one_stream_a_table_with_its_spec`: `StreamSpec` with the schema of the
    `Reading`s' fields, the primary key, `read_modes` `[Full]`, or `[Full, Incremental]` where
    `tables` names a cursor, `Checkpointing::Natural`, replayable.
  - `discover_is_stable`: two `discover()` calls are equal, streams ordered by schema then table.
  - `a_catalog_past_the_limit_is_refused`: with the stream limit lowered by a test seam to 2,
    three tables refuse `connect` as `Config`, `limit_exceeded`, advising `schemas`.
  - `check_fails_where_the_role_lost_select` and `check_passes_where_reading_can`.
  - `a_failed_login_names_no_secret` (as the destination's secret tests do).
- [ ] **Step 10: Run; fail. Step 11: Implement `source.rs`:** `connect` resolves the
  configuration, dials once with a source `Purpose` (`application_name`
  `nurt-postgres-source`, `search_path` `pg_catalog`, read only), discovers, and keeps a `Pool`
  of `readers` connections; `streams()` returns one `QueriedTable` (a stub until Task 3) a table.
  Export `PostgresSource`, `PostgresSourceConfig` and `TableConfig` from `lib.rs`.
  **Step 12: Run; pass.**
- [ ] **Step 12a: Fuzz the source's configuration:** the `postgres_config` fuzz target resolves a
  `PostgresSourceConfig` as well as the destination's, through `fuzzing`.
- [ ] **Step 13: `just lint`, tests, `just mutants-diff`; commit**
  `feat(postgres): discover a database's tables as streams`.

### Task 3: Reading a partition

**Files:**
- Create: `src/source/stream.rs`, `src/source/query.rs`, `src/source/read.rs`,
  `src/source/cursor.rs`, their tests
- Test: the modules' tests; `tests/it/source/reads.rs`

**Interfaces:**
- Consumes: `Table`, `Reading`, `selected()`, `Decoder` (Tasks 1, 2), `Pool::get`.
- Produces:
  ```rust
  pub(crate) struct QueriedTable { table: Arc<Table> }
  impl ReadStream<PostgresSource> for QueriedTable { type Cursor = Position; .. }
  /// Where a partition's read stands: nothing read yet, or past this key, or past this cursor
  /// value. Each value is the column's exact text, compared in Postgres by its own type.
  #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
  pub(crate) enum Position { #[default] Start, Key(Vec<String>), Value(String) }
  pub(crate) struct Query { pub sql: String, pub params: Vec<String> }
  pub(crate) fn query(table: &Table, part: &Part, from: &Position, excluded: &Exclusion) -> Query;
  pub(crate) enum Part { Whole, Range(Range), Cursor }   // Range from Task 4
  pub(crate) async fn read(source: &PostgresSource, table: &Table, part: &Part,
      from: Position, out: &mut Emitter<Position>) -> Result<()>;
  ```
  The select list: the key's columns as `::text` first (hidden: dropped before the push), the
  cursor column as `::text` where the table has one (hidden), then every column not excluded,
  each as `selected()` reads it. Values travel as text parameters, cast in SQL:
  `$n::text::<declared>`.

- [ ] **Step 1: Write the failing query tests** (`source/query/tests.rs`): the exact SQL for a
  keyless table, a keyed table from `Start` and from `Key`, a two-column key (row comparison
  `(k1, k2) > ($1::text::int4, $2::text::text)`), an excluded column left out, an `as_text`
  column, and names that need quoting. No value appears in `sql`.
- [ ] **Step 2: Run; fail. Step 3: Implement `query.rs`. Step 4: Run; pass.**
- [ ] **Step 5: Write the failing read tests** (`source/read/tests/server.rs`, driving
  `ReadStream::read` through `partition_channel` as the engine's reference tests do):
  - `a_keyless_table_is_read_whole_in_one_transaction_with_no_checkpoint`.
  - `rows_land_as_batches_of_at_most_batch_rows`.
  - `excluded_columns_are_not_read`.
  - `a_table_retyped_since_connect_is_refused_before_any_row`: `ALTER COLUMN … TYPE bigint`
    after connect; the read fails `Transient`, `stream_changed`, having pushed nothing. The same
    for a dropped and a renamed column.
  - `a_stopped_read_ends_cleanly_while_it_waits_for_a_connection_and_while_it_reads`.
  - `a_cursor_of_another_shape_is_refused_before_any_push` (`Data`, `cursor_invalid`, as the
    reference generator refuses one: a `Value` for a table with no cursor column, a `Key` of the
    wrong arity, a `Key` outside its range). The source does not act on committed reports
    (`ACKNOWLEDGES` is false), so it needs no `cursor_unissued`.
  - `a_long_read_is_not_cut_by_the_statement_timeout`: with `statement` timeout 1 s and
    `pg_sleep` in a view, the read completes.
- [ ] **Step 6: Run; fail. Step 7: Implement `read.rs`:** take a pooled connection (selecting on
  `out.stopped()`), `BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY`, `LOCK TABLE … IN ACCESS
  SHARE MODE`, compare the columns' `format_type` with the `Table`'s (`stream_changed`), `SET
  LOCAL statement_timeout = 0`, `COPY … TO STDOUT (FORMAT binary)`, feed each chunk to the
  decoder, push each batch with its hidden columns dropped, `COMMIT`. **Step 8: Run; pass.**
- [ ] **Step 9: `just lint`, tests, `just mutants-diff`; commit**
  `feat(postgres): read a table by binary COPY into batches`.

### Task 4: Key ranges

**Files:**
- Create: `src/source/ranges.rs`, its tests; `docs/adr/0010-key-ranges-carry-their-bounds.md`
- Modify: `src/source/stream.rs` (`plan`), `src/source/read.rs` (checkpoints)
- Test: `src/source/ranges/tests.rs`, `tests/server.rs`

**Interfaces:**
- Produces:
  ```rust
  /// A range of the leading key column: from `low` (inclusive) to `high` (exclusive), each the
  /// column's exact text, absent for an open end.
  #[derive(Clone, Debug, PartialEq, Eq)]
  pub(crate) struct Range { pub low: Option<String>, pub high: Option<String> }
  impl Range {
      /// `r:<low>:<high>`, each bound percent-escaped to printable ASCII; `None` where it would
      /// pass 256 bytes.
      pub(crate) fn id(&self) -> Option<PartitionId>;
      pub(crate) fn parse(id: &PartitionId) -> Option<Self>;
  }
  /// The ranges a plan from empty state reads: from `pg_stats`' histogram of the leading key
  /// column, one range a `RANGE_BYTES` of the table's size, at most `MAX_RANGES`.
  pub(crate) async fn split(client: &Client, table: &Table) -> Result<Vec<Range>>;
  /// The plan from `state`: the ranges its ids name, and one range for each stretch of the key
  /// they leave uncovered, ordered in Postgres by the column's own type.
  pub(crate) async fn replanned(client: &Client, table: &Table, state: &StreamState) -> Result<Vec<Range>>;
  ```
- The rule (spec): a partition's rows are a function of its id alone. What the engine does
  (read at the pinned commit): a full stream is planned once an attempt, before any partition
  reads; its state is empty exactly where no position of the cycle has landed, so a plan from
  empty state may split afresh. State records only partitions that sealed a position, so a
  resumed cycle's state may name some ranges and not others. A plan from non-empty state
  therefore names the ranges its ids carry and covers every stretch of the key they leave out,
  never re-splitting from statistics. A table whose split is one range, or whose bounds do not
  fit an id, is one partition, `whole`.
- Checkpoints: after each batch but the last, at `Position::Key` of the batch's last row, unless
  its encoding passes `out.limits().cursor_bytes`, in which case that checkpoint is skipped. A
  range's read pushes its last batch with no checkpoint after it, so the engine records the
  partition done; a range with no rows records nothing.

- [ ] **Step 1: Failing unit tests:** `a_range_id_round_trips_and_escapes_its_bounds`,
  `bounds_too_long_for_an_id_answer_none`, `an_id_of_another_shape_parses_to_none`.
- [ ] **Step 2: Failing server tests:**
  - `a_large_table_splits_into_ranges_that_cover_every_row_once` (a million `bigint` keys,
    analysed): each row in exactly one range; the same for `uuid`, `text` under a non-C
    collation, `timestamptz`, and a two-column key.
  - `an_unanalysed_table_is_one_partition`.
  - `a_plan_from_state_keeps_its_ranges_and_covers_the_rest`: plan, then a state holding the
    first and third ranges' ids only; the replan names those two and covers the second's stretch
    with one range; the rows of the whole plan equal a full read's, as a multiset.
  - `a_plan_from_state_ignores_statistics_that_moved` (plan, keep two ranges' ids as state,
    insert and `ANALYZE` so a fresh split would differ, plan from the state: the same ranges and
    gaps as before).
  - `a_read_resumed_from_a_key_reads_the_rest_of_its_range`, for each key type above.
  - `a_key_too_long_for_a_cursor_skips_its_checkpoint` (cursor limit 4 KiB, a 5 KiB text key).
- [ ] **Step 3: Run; fail. Step 4: Implement `ranges.rs` and the stream's `plan` and the
  checkpoints. Step 5: Run; pass.**
- [ ] **Step 6: Write ADR 0010:** the partition id carries its bounds; why statistics never
  decide a plan with state; the gap covering; the `whole` fallback.
- [ ] **Step 7: `just lint`, tests, `just mutants-diff`; commit**
  `feat(postgres): read a keyed table by ranges of its key in parallel`.

### Task 5: Cursor-column reads

**Files:**
- Create: `src/source/boundary.rs`, its tests; `docs/adr/0011-cursor-reads-checkpoint-between-values.md`
- Modify: `src/source/read.rs`, `src/source/query.rs`, `src/source/stream.rs`
- Test: `src/source/boundary/tests.rs`, `tests/it/source/incremental.rs`

**Interfaces:**
- A table with a cursor column is one bounded partition, `cursor`, read `WHERE c > $1::text::<t>`
  from `Position::Value`, `ORDER BY c, <key>` (or `c` alone for a keyless table). The select list
  carries a hidden boolean, `c IS DISTINCT FROM lead(c) OVER (ORDER BY c, <key>)`: true on a
  row whose next row's value differs, by Postgres's own equality.
- `boundary.rs` produces `pub(crate) struct Boundaries` that takes each decoded batch and answers
  the rows to push and the `Position::Value` to checkpoint after them: rows up to the last row
  whose flag is true, then the checkpoint; the rows after it are held and pushed with the next
  batch. Held rows past `batch_rows` are pushed without a checkpoint. A read ends with a
  checkpoint at the last row's value, so every read of this partition ends at a checkpoint (a
  stream read both ways ends its full reads at a checkpoint too).
- A cursor value whose encoding passes `out.limits().cursor_bytes` is refused as `Data`,
  `limit_exceeded`, naming the table and the cursor column.

- [ ] **Step 1: Failing unit tests of `Boundaries`:** a run of equal values split across two
  batches is never split by a checkpoint; a run longer than `batch_rows` is pushed in pieces and
  checkpointed once it ends; the last row's value is the final checkpoint.
  A read with nothing new pushes nothing and sends no checkpoint: the engine seals the partition
  at the cursor it started from again. In a following run the engine re-plans an incremental
  stream every 60 s; the plan always names the one partition `cursor`, so a re-plan never moves
  it.
- [ ] **Step 2: Failing server tests:**
  - `a_full_read_then_incremental_reads_read_each_row_once` (insert between reads).
  - `rows_sharing_a_value_are_never_split_across_a_resume`, for `numeric` `1.0`/`1.00`, `citext`
    `'A'`/`'a'`, and a nondeterministic ICU collation's equal strings: resumed from every
    checkpoint, the rows after it equal a full read's tail.
  - `a_read_with_nothing_new_ends_at_its_cursor`.
  - `a_cursor_value_too_long_is_refused_naming_its_column`.
  - `a_keyless_table_with_a_cursor_column_reads_incrementally`.
- [ ] **Step 3: Run; fail. Step 4: Implement. Step 5: Run; pass.**
- [ ] **Step 6: Write ADR 0011:** checkpoints between values, by Postgres's equality; what a
  cursor-column read assumes (values only grow, a late commit with an old value is missed, the
  column wants an index).
- [ ] **Step 7: `just lint`, tests, `just mutants-diff`; commit**
  `feat(postgres): read a table incrementally by its cursor column`.

### Task 6: Both roles served, and certified

**Files:**
- Modify: `src/bin/nurt-connector-postgres.rs`, `src/bin/nurt-connector-postgres-certify.rs`,
  `tests/it/certify.rs`, `tests/it/wire.rs`, `tests/it/secrets*.rs`, `Cargo.toml` (CI metadata
  if needed), `docs/connectors/postgres/README.md` and any doc that states the destination's
  expected report
- Test: `tests/it/certify.rs`, `tests/it/wire.rs`, `tests/it/secrets.rs`

**Interfaces:**
- Both binaries serve `Served::new().with_source(source_factory::<PostgresSource>())
  .with_destination(…)`. `P-ROLE` then does not apply to either role (it serves both), so the
  destination's expected not-passed set becomes `P-CREDIT` and `P-ROLE`.
- The certification database: three keyed tables, analysed so the largest splits into at least
  two ranges, one table with a cursor column, the first stream in catalog order holding rows, at
  most 100,000 rows in all, read with `batch_rows` 1,000 so every partition checkpoints before
  its end, and one small keyless table. `S-RESUME` and `S-PARTITION` skip a partition that never
  checkpoints, and pass on the others; `K-SOURCE` needs every stream replayable, which every
  queried stream is.

- [ ] **Step 1: Failing in-process test:** `certify::the_source_certifies_in_process`:
  `certify_source::<PostgresSource>(config)`, asserting `S-CHECK`, `S-DISCOVER`, `S-PLAN`,
  `S-RESUME`, `S-PARTITION`, `S-STOP` passed, `S-BARRIER` and `S-ACK` inapplicable.
- [ ] **Step 2: Failing wire tests:** spawned and listening, `nurt_certify::certify_source`; the
  same, with `K-SOURCE` passed and noted `killed` (spawned) or `cut` (listening), and the P
  clauses passed but `P-ROLE`. Update the destination's wire assertions to `P-CREDIT` and
  `P-ROLE`.
- [ ] **Step 3: Failing secret scan:** the source's config with the planted password, DSN and
  client key; a failed login, a refused read and a stopped read; none of the plants appears in
  any error, log line, span or report, in any encoding the engine's scan checks.
- [ ] **Step 4: Run; fail. Step 5: Serve the source in both binaries; fix what certification
  finds in the source, never in the fixture's favour. Step 6: Run; pass.**
- [ ] **Step 7: `just ready`; commit** `feat(postgres): serve the source beside the destination,
  certified`. A clause that does not pass as expected is a finding for the report, not a
  fixture to tune.

### Task 7: Loads end to end, and faults

**Files:**
- Create: `tests/it/source/loads.rs`, `tests/it/source/faults.rs`, `tests/it/source/round_trip.rs`
- Modify: `tests/it/main.rs`

- [ ] **Step 1: Loads through the facade** (`Host::new().source::<PostgresSource>()`), against a
  Postgres destination and the reference SQLite destination:
  `full_into_append_replace_merge_and_history`, `incremental_into_append_merge_and_history`
  (rows inserted and updated between runs; each row once, its latest version merged),
  `a_continuous_run_reads_rows_inserted_while_it_runs` (`until` 90 s, the engine re-plans every
  60 s), `a_full_read_after_incremental_reads_starts_again`.
- [ ] **Step 2: The type round trip:** `every_type_round_trips_through_both_roles`: a table of
  every row of Task 1's table, read by the source, loaded by the destination, compared with the
  original in Postgres itself (`EXCEPT` both ways, on the text forms), refused values left out
  and asserted refused.
- [ ] **Step 3: Faults** (in the `faults::` filter, so the mutation profile leaves them out):
  `a_read_ended_by_pg_terminate_backend_resumes_to_every_row_once`,
  `a_spawned_source_killed_mid_read_resumes_to_every_row_once`,
  `a_server_restarted_mid_read_resumes`, each comparing the landed rows with the table exactly.
- [ ] **Step 4: Run; each fails where the source is wrong; fix the source. Run; pass.**
- [ ] **Step 5: `just ready`; commit** `test(postgres): load every read mode into every write mode`.

### Task 8: Measurements

All of this task's figures come from one quiet-machine session, with its rules fixed before any
run. No code task waits on it.

**Files:**
- Create: `benches/source.rs`, `docs/perf/postgres-source.md`
- Modify: `Cargo.toml` (`[[bench]]`), the defaults in `source/config.rs` and `source/ranges.rs`
  where the rules below move them, `justfile` if the bench recipe needs it

- [ ] **Step 1: Write the bench `source-snapshot`:** a million rows of the engine's ten mixed
  columns (as the destination bench builds them), read by the source with one partition and with
  ranges, against the bare baseline `COPY (SELECT …) TO STDOUT (FORMAT binary)` drained by
  `tokio-postgres` and discarded. It reports rows a second and its share of the baseline.
- [ ] **Step 2: Fix the rules before running.** `batch_rows` default: the smallest of 8,192,
  16,384, 65,536 within 3% of the best rows a second. `readers` default: the smallest of 2, 4, 8
  within 5% of the best on the ranged read. `RANGE_BYTES` and `MAX_RANGES`: whichever of 64,
  256 and 1,024 MiB gives the most rows a second with at least two ranges on the bench's table.
  All on two rounds, each starting only at the load gate.
- [ ] **Step 3: Run, two rounds; apply the rules; commit the defaults.**
- [ ] **Step 4: Write `docs/perf/postgres-source.md` as a paper** (the destination's is the
  model): abstract, the system under test with its commit, method, results with the baseline
  beside each, where the time goes, limits. Commit
  `perf(postgres): measure the source against bare COPY`.

### Task 9: The example and the guide

**Files:**
- Create: `examples/rust/postgres-query/` (`Cargo.toml`, `src/main.rs`, `nurt.yaml`,
  `compose.yaml`, `README.md`), `docs/connectors/postgres/source.md`
- Modify: `examples/rust/Cargo.toml` (workspace member), `docs/connectors/postgres/README.md`,
  `docs/blueprint.md`, the README's connector table

- [ ] **Step 1: The example:** a Postgres table into SQLite, `ReadMode::Full` with `Replace`,
  then `ReadMode::Incremental` with `Merge` after inserting and updating rows, run twice; it
  prints what its README shows, and `just examples` checks that output.
- [ ] **Step 2: The guide `source.md`:** configuration (every field), least privilege
  (`CONNECT`, `USAGE`, `SELECT`; what `check` verifies), how a table is read (ranges, the cursor
  column and what it assumes, keyless tables starting again when interrupted, each partition its
  own snapshot), types (link to `types.md`), placements (the network grant), errors and their
  codes.
- [ ] **Step 3: `just ready`; commit** `docs(postgres): the source's guide and its example`.

## What this plan leaves for the next one

- CDC (plan 3): `publication`, `slot` and `create_slot`; change streams; the four spikes.
- Engine gaps still open that this plan meets: a read is not told its run's mode (the source
  reads one way whatever the mode, as the spec says).
