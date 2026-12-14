# The blueprint

A connector of this repository, or of a later repository that copies it, is done when it meets
the bar of [CONTRIBUTING.md's definition of done](../CONTRIBUTING.md#definition-of-done), each
line of which says what checks it: `just lint`, a test or a job of CI, or review. Postgres is the
first connector held to it. For each line, this page names the files that show it done for the
Postgres destination, which is what to read and copy, and what the Postgres source has done of
it and still owes it. Postgres owes nothing `just lint` checks, so its manifest names no
`owes`; what it owes, review holds, and this page names. A path
under `crates/` is in `crates/nurt-connector-postgres` unless it names another crate.

The source has its configuration, its discovery, its `check`, the read direction of every Postgres
type, and reads of each table, whole, in ranges of its key read in parallel, or by a cursor column,
in full and incrementally; the binaries serve it beside the destination, it is certified in
process, spawned and listening, its loads run through the engine's facade, a full read into
`append`, `replace`, `merge` and `history` and an incremental one into `append`, `merge` and
`history`, every type round-trips through both roles, values drawn of each type it reads and the
order its cursor reads in are held to Postgres's own, and its reads converge through faults; its
example reads a table into SQLite incrementally through `nurt` and the shipped binary, and in full
again after a reset of its position, its guide lists every error it
returns, and its bench's record is a paper beside the destination's. What the source owes is what
the table names under each line: change data capture, which four spikes open, and the cases its
performance paper leaves open.

| | The line | Done for the destination by | Done and owed by the source |
|---|---|---|---|
| 1 | One crate with the module cut of the Postgres connector's, a module a role and the role's own tests in `tests/it/<role>.rs`; one shipped binary whose `main` only serves; one certify binary behind a feature | `crates/nurt-connector-postgres/`: `src/lib.rs` and its modules, `src/destination.rs` and its own tests in `tests/it/destination.rs`, `src/bin/nurt-connector-postgres.rs`, `src/bin/nurt-connector-postgres-certify.rs` behind `certify` in `Cargo.toml`; the engine's check of what ships, which `just shipped` runs on the `ships` and `surfaces` of `[package.metadata.nurt.ci]`, and `tests/it/shipped.rs`, the release build it runs after; [ADR 0002](adr/0002-one-crate-a-connector.md) | The `source` module, `src/source.rs` and its parts, on the same `config`, `connect` and `types`, served by the same binaries beside the destination; its own tests in `tests/it/source.rs` |
| 2 | A configuration type with a JSON Schema, every credential a `Secret`, unknown fields refused, and every refusal a typed `Config` error that quotes no value | `src/config.rs`, `src/config/tls.rs`, `src/config/login.rs`, `PostgresDestinationConfig` in `src/destination.rs`; `src/config/tests.rs`; `tests/it/destination/session.rs`; `fuzz/fuzz_targets/postgres/config.rs` | The queried source's fields, in `PostgresSourceConfig`, `src/source/config.rs`: the schemas it reads, each table's cursor column and columns read as text, its readers and its batches' rows; `src/source/config/tests.rs`; `fuzz/fuzz_targets/postgres/config.rs`, which resolves the source's configuration too. Owed: the publication, the slot and whether to create it |
| 3 | `check` succeeds exactly when a run can read or write, and names the missing grant when it cannot | `check` in `src/destination.rs`, `prepared` and `granted` in `src/destination/session.rs`; `tests/it/destination/session.rs`: `check_names_a_missing_grant`, `check_names_a_missing_usage`, `check_passes_exactly_when_open_does`, `the_guides_grants_are_what_check_needs` | The queried source's `check`, in `src/source.rs` and `holds` in `src/source/catalog/standing.rs`: each table it found still stands under its name, with each column it found of the same name and type, holding no nulls where it held none, and the same primary key, and a read can still read it whole: `USAGE`, `SELECT`, no row-level security binding the role, a view's query the server runs, a materialized view holding data; `tests/it/source.rs`: `check_passes_where_reading_can`, `check_fails_where_the_role_lost_select`, `check_fails_where_a_table_changed`, `check_fails_where_a_read_could_no_longer_read_whole`, `the_guides_grants_are_what_reading_needs`; a read, and a plan of a table read by its key, refuse the same, in the same words, before any row, from the same `holds`, in the transaction `src/source/snapshot.rs` opens, which `tests/it/source/refused.rs` holds to `check`'s cases. Owed: the `REPLICATION` attribute, the publication, the slot and each published table's replica identity for change data capture |
| 4 | Certification of each role in the three placements: in process, spawned, and listening over mutual TLS, at every major it supports | `tests/it/certify.rs` in process, `tests/it/wire.rs` spawned and listening, `crates/connectors-testkit/src/certify.rs`; `just certify`, CI's `certify` job at Postgres 15 and 19, and nightly's at each major from 15 to 19, which `majors` in `Cargo.toml` names | The queried source's: `the_source_is_certified_in_process` in `tests/it/certify.rs`, on the tables `source_database` makes there, and `the_source_is_certified_spawned` and `the_source_is_certified_listening` in `tests/it/wire.rs`, through the shipped binary, each with the report [the source's guide](connectors/postgres/source.md#certification) states. Owed: the change source's |
| 5 | A type table in the user's guide, generated from or checked by a test: every type of the system, what it lands as, and what is refused | [types](connectors/postgres/types.md), `src/types.rs`; `src/types/tests/guide.rs`, `the_type_table_in_the_guide_is_the_code_s`; the round trips against Postgres in `src/types/tests/server.rs` | The read direction is on the same page, [reading a table](connectors/postgres/types.md#reading-a-table), from `src/types/read.rs`, checked by `the_read_table_in_the_guide_is_the_code_s` and read from Postgres in `src/types/read/tests/server.rs`, each column's type read by discovery's own query; a column the source's `as_text` lists is read as its text ([the source](connectors/postgres/source.md#configuration)); and every row of it read by the source and loaded by the destination, held to the original in Postgres by the text of each value, and a value of each kind a read refuses refused with its code, `every_type_round_trips_through_both_roles` in `tests/it/source/round_trip.rs`, but a row too large for a frame, which the source's reads test |
| 6 | A fuzz target for every parser of input the connector does not control | `fuzz/fuzz_targets/postgres/copy_decode.rs`, the binary `COPY` decoder; `fuzz/fuzz_targets/postgres/config.rs`, the configuration and its `dsn`; `fuzz/fuzz_targets/postgres/login.rs`, the login follower of `src/connect/login.rs`, which reads the server's login messages; each with its seeds in `fuzz/seeds/postgres/`, which `just fuzz-check` runs it once over on each pull request that reaches it, and its options beside it, which set the largest allocation a call may make; `just fuzz` and the nightly `fuzz` job, which keeps each target's corpus and a crash as an artifact. The TLS material the configuration holds is checked by the dial's own PEM reader, rustls's, which the property `the_check_takes_the_tls_material_the_dial_reads` in `src/connect/tls/tests.rs` holds the check to | `fuzz/fuzz_targets/postgres/state.rs`: a read started from any state a stream stored, its partition's id and its cursor, as `Part::of` in `src/source/part.rs` and `Position::starts` in `src/source/cursor.rs` take them, against a table of each way the source reads one (`src/source/fuzzing.rs`), each refusal `partition_invalid` or `cursor_invalid` and quoting nothing of the state, beside the properties of line 19; its seeds, the ids and cursors the source's tests write, in `fuzz/seeds/postgres/state/`, and its options beside it, as the destination's targets keep theirs. Owed: the `pgoutput` decoder |
| 7 | Each role's fault tests: the connector killed, its connections cut, the system restarted, each converging to every row once; and each class of fault the system has | `tests/it/faults/destination.rs`: connections cut while staging and at each point of a commit, Postgres restarted, a statement stalled past its timeout; `tests/it/faults/destination/cancelled.rs`, a `COPY` into staging and a commit cancelled by the server, each held at a point the server holds, `statement_timeout`; `tests/it/faults/destination/delayed.rs`, a load through a network that delays each message ten milliseconds each way, one attempt and no retry; `tests/it/destination/commit/faults.rs`, `tests/it/destination/writer/faults.rs`; the testkit's proxy, `crates/connectors-testkit/src/postgres/proxy.rs`, which cuts a connection by a query's or a Parse's text, holds a `COPY`'s data either way, and delays each message. The shipped binary killed during a run, `tests/it/faults/destination/killed.rs`, and a full disk, `tests/it/faults/destination/disk.rs`, which runs only where `NURT_TEST_POSTGRES_TMPFS=1` is set, as the nightly `faults` job and the nightly `test` job at 19 set it, so `just test` skips it. `tests/it/faults/destination/tls.rs`, connections cut while staging over TLS, through the proxy ending TLS itself (`Proxy::terminating`), every backend the cut left out of its transaction; `tests/it/faults/destination/silent.rs`, a load whose network goes silent while a statement waits inside a flush's transaction, on a server the testkit cuts from a network of its own (`Postgres::silenceable`), failing as `connection_lost` within the connector's two minutes and its backend gone within them and the client check's five seconds; `tests/it/faults/destination/crashed.rs`, Postgres crashed, stopped at once (`Postgres::crash`), mid-`COPY` and at the first commit; `tests/it/faults/destination/promoted.rs`, a load across a failover, the standby of a streaming pair promoted (`StandbyPair`) and the address the destination dials moved to it. `just faults`, which repeats them, and the nightly `faults` job | The queried source's, `tests/it/faults/source.rs`: a read's backend ended by `pg_terminate_backend`, the shipped binary serving the source killed, and its server restarted, each while a read is held unfinished at its `COPY`, from its prepare to its `COMMIT`, behind the testkit's proxy, after a commit of rows already read, each converging to every row once, appended so a row read twice would land twice; `faults/source/cut.rs`, a read's connections cut on the client's side while its client waits inside its `COPY`, in the clear and over TLS through the proxy ending TLS itself, each backend the cut left gone with its snapshot and lock; `faults/source/crashed.rs`, its server crashed while a read is held unfinished; `faults/source/silent.rs`, a read whose network goes silent while it waits inside its `COPY`, its backend then sending its rows or waiting on a lock, failing as `connection_lost` within two minutes, its backend gone within them and five seconds with its snapshot and lock; `faults/source/promoted.rs`, a read across a failover, resumed on the promoted standby; `faults/source/standby.rs`, a read of a hot standby that its replay cancels, `serialization_failed`, retried; `faults/source/cancelled.rs`, a read's `COPY` cancelled by the server, `statement_timeout`; `faults/source/planned.rs`, a plan cut as it reads and ranks the histogram and `connect` cut as discovery reads the relations, `connection_lost`, each called again to the same result; `faults/source/delayed.rs`, a read through a network that delays each message; and `faults/source/written.rs`, a writer beside reads of two ranges, a resumed range and a cursor column, each read held to what the guide says of it; under `faults::`, which `just faults` and the nightly `faults` job repeat. Owed: change data capture's, the slot dropped, and the slot never ahead of the destination through every kill |
| 8 | A secret scan: no credential in any error, log, span or report, checked by a test that plants one at every boundary; and no row's value in an error | `tests/it/secrets.rs`, `no_secret_leaves_the_connector`, which reads what the process's panic hook is shown too, with a binary that panics for it, `tests/bin/panicking.rs`, behind the `panicking` feature the shipped build never has; a refused login is told by its `SQLSTATE` and condition alone, `src/connect/errors.rs`; and a row's value, of a column neither a key nor a cursor, planted beside a value the destination's server refuses at its commit, `value_refused`, which the scan watches for as it watches a secret, in process and spawned, `tests/it/secrets/valued.rs` | The queried source's boundaries in the same scan, in process and spawned: a failed login, a read refused as `cursor_null`, a read stopped while it waits for rows, its certification report, and a row's value planted beside an infinite date the source refuses, `value_unrepresentable`, held out of everything said; and, in process, a stored key its column's type does not read, one outside its range, and a range of the key no plan names, each refusal held to quoting none of it, as the guide says, keys and bounds being what the stream's state, the engine's events and reports and the logs that name them hold. Owed: change data capture's |
| 9 | Benchmarks with a bare-system baseline, and a record in `docs/connectors/<name>/perf` with its machine, method, commit and range | `crates/nurt-connector-postgres/benches/destination.rs`, `crates/connectors-testkit/src/bench.rs`, `just bench` and `just bench-check`; the record, a paper, [`docs/connectors/postgres/perf/destination.md`](connectors/postgres/perf/destination.md): the system it measures, its method, machine and commits, its figures and ranges with each case's share of its baseline, where an append's and a merge's time goes, [loading at once](connectors/postgres/perf/destination.md#loading-at-once), several tables, table writers or pipelines beside as many bare `COPY`s, with its rules and their verdicts, and the cases behind a network's latency | The queried source's snapshot, `crates/nurt-connector-postgres/benches/source.rs`: a table of 2,200,000 rows read whole and in ranges of its key, at each batch size, number of readers and range size its rules weigh, each beside the same statements run bare, which `bench::statements` in `src/bench.rs` gives, through the source split by a range size the bench names, `bench::source_factory`; `just bench postgres source` and `just bench-check`; its record, a paper, [`docs/connectors/postgres/perf/source.md`](connectors/postgres/perf/source.md): the system it measures, its method, machine and commit, its figures and ranges with each case's share of its baseline, what holds in every round, and its rules, their verdicts and why no default moved. Owed: changes a second against `pg_recvlogical`, with its record. Owed by the source's paper, as [its limits](connectors/postgres/perf/source.md#limits-and-open-questions) say: what holds a ranged read at four and eight readers, and a read on a runtime of more workers; reads from disk, of wide rows, by a key of another type, whole for want of a key, of a view and by a cursor column; and a read through a whole pipeline, or from a source spawned or reached over the network. Owed by the destination's paper, as [its limits](connectors/postgres/perf/destination.md#limits-and-open-questions) say: a case that loads at once through the engine's own runtime, which shows how the engine routes a run's streams to its writers; why one pipeline's commit at eight tables or table writers is shorter than at one, which the commit rule asks to be examined; a change stream's first load, a million changes into an empty table, and where a change stream's commit spends its time; fewer round trips in a session's open, 50 where a flush takes six and a commit six, or eight where it empties its staging ([ADR 0008](connectors/postgres/adr/0008-statements-kept-prepared-and-sent-in-flights.md)), and a count of a table writer's; a choice of the kind of an appending table's staging index, which the engine's planner makes and a dialect cannot choose; a load that commits as it goes and stages ahead, whose commits delete from staging; and whether a staging's insert-driven autovacuum, which can take the emptying from a commit, should be left off ([ADR 0009](connectors/postgres/adr/0009-a-commit-empties-a-staging-that-holds-only-its-rows.md)) |
| 10 | Examples run through the `nurt` CLI and the connector's shipped binary, tested as their README's commands are written; a connector may add one Rust example that embeds it through the facade, with a test of its own | `examples/postgres/load/`: its `nurt.yaml`, `compose.yaml`, `counts.sql` and a README whose console blocks are one session, `nurt check` and two `nurt run`s, each followed by a count of each table through `psql`; the harness, `examples/rust/harness/`, runs it as written, each `nurt` on a pseudo-terminal, the binaries installed by `nurt connector install`, in the sandbox, against the testkit's server, and holds what each prints to its block, bytes, times and rates masked; `just examples postgres` and each package's `examples` job. `examples/rust/postgres-embedded/` runs the destination compiled into a program, with its own test | `examples/postgres/query/`: a table of Postgres, which `orders.sql` makes, read into the reference SQLite destination by its cursor column and merged by its key: the whole table from no cursor, then the fifteen rows changed through `psql`, then nothing new, then, after `nurt state reset` of its position, the whole table again; what SQLite holds counted through `sqlite3`; its database relative to its document, in `data/`, which `--allow-write` grants. Owed: `postgres/replicate`, Postgres into Postgres by change data capture while rows change. Owed beside them: both examples connect in the clear (`tls: { mode: disable }`, `allow_plaintext: true`), bound to the loopback by their `compose.yaml`; an example of a server over TLS, with a CA to trust, is not written |
| 11 | A user's guide: setup of the system, least-privilege grants, every configuration field, the type table, the limits, and for each role an Errors table of every code that reaches its user, held to the code by a test both ways | [`docs/connectors/postgres/`](connectors/postgres/README.md): [the destination](connectors/postgres/destination.md), with [every error it returns](connectors/postgres/destination.md#errors), its kind, its code and what to do, held to the codes that reach its user by `the_destination_s_guide_lists_every_code_that_reaches_its_user` in `src/tests/guides.rs`, and [types](connectors/postgres/types.md) | [The source](connectors/postgres/source.md): its grants, its fields with their defaults and bounds, what it discovers, what `check` verifies, and how a table is read, whole, in ranges of its key, or by a cursor column, with what such a read assumes, and the reads it refuses; [every error it returns](connectors/postgres/source.md#errors), with its kind, its code and what to do, held to the codes that reach its user by `the_source_s_guide_lists_every_code_that_reaches_its_user`. Owed: the limits of a shared slot |
| 12 | A decision record for each choice a later connector would otherwise make again | The connector's, in `docs/connectors/postgres/adr/`: [ADR 0001](connectors/postgres/adr/0001-the-postgres-dialect.md), the dialect and what the destination declares; [0004](connectors/postgres/adr/0004-a-session-owns-one-connection-and-writers-share-a-pool.md), sessions and the pool; [0005](connectors/postgres/adr/0005-staging-by-binary-copy-through-stage-bulk.md), staging by binary `COPY`; [0006](connectors/postgres/adr/0006-a-merging-commit-analyzes-its-staging.md), a merging commit analyzes its staging; [0008](connectors/postgres/adr/0008-statements-kept-prepared-and-sent-in-flights.md), statements kept prepared and sent in flights; [0009](connectors/postgres/adr/0009-a-commit-empties-a-staging-that-holds-only-its-rows.md), a commit empties a staging that holds only its rows. The repository's, in `docs/adr/`, which every connector keeps to: [ADR 0002](adr/0002-one-crate-a-connector.md), one crate a connector; [0003](adr/0003-the-testkit-starts-servers-with-the-container-cli.md), the testkit's server; [0007](adr/0007-ci-runs-what-a-change-reaches.md), CI runs what a change reaches | In the connector's `adr/` too: [ADR 0010](connectors/postgres/adr/0010-key-ranges-carry-their-bounds.md), key ranges carry their bounds; [0011](connectors/postgres/adr/0011-cursor-reads-checkpoint-between-values.md), cursor reads checkpoint between values; and of its change streams, [0012](connectors/postgres/adr/0012-the-cdc-source-replicates-through-pgwire-replication.md), the transport, `pgwire-replication` from a fork nurt maintains, on a connection the connector opens; [0013](connectors/postgres/adr/0013-a-snapshot-row-is-sequenced-at-its-consistent-point.md), a snapshot row is sequenced at its slot's consistent point; [0014](connectors/postgres/adr/0014-a-change-stream-resumes-at-its-last-transactions-end.md), a change stream resumes at its last transaction's end, checked against the slot it holds; [0015](connectors/postgres/adr/0015-one-slot-held-at-the-least-of-its-streams.md), one slot, held at the least of its streams; [0016](connectors/postgres/adr/0016-change-streams-read-pgoutput-s-text.md), change streams read `pgoutput`'s text, their arrays made JSON as `to_json` makes them, and a column holding a composite read as its text or refused |
| 13 | Coverage floors no lower than 97 % of lines and 94 % of branches, each the total measured when it was set less half a point | `coverage = { lines = 97.12, branches = 96.3 }` in `Cargo.toml`, the package's totals when they were set, 97.62 % and 96.80 %, less half a point; `just coverage postgres` and CI's `coverage` job, which name the files least covered | The same floors, as the package is measured whole |
| 14 | No mutant of a change survives its tests, nor of the whole package each night | `mutants = 8` in `Cargo.toml`; `.cargo/mutants.toml`, which leaves out the testkit, what `tests/` holds and the one mutant of the destination no test can tell from the code, with why; nightly's eight shards and its `mutants-diff` of the change since the last green night, each keeping `mutants.out`; `just mutants-diff` before a push | The same pass, over the whole package. Owed: the text of its statements, which no mutant changes, as a mutation of each statement's terms would |
| 15 | Values drawn of every type a role reads or writes, round-tripped through it against the system | `src/types/tests/server/drawn.rs`: `postgres_reads_what_is_encoded` and `what_is_decoded_is_what_was_encoded`, each type's batches drawn 256 times a run and 4,000 times a night, the server cases `properties` in `Cargo.toml` declares | `tests/it/source/drawn/values.rs`, `every_read_type_reads_drawn_values_as_postgres_shows_them`: drawn values of a column of each way [the type table](connectors/postgres/types.md#reading-a-table) reads one, by its binary form, by its output and as JSON, collated text, domains, ranges, intervals, an enum and `money` among them, read by the source and each held to what Postgres says it is in a session set as the source's; the special values a read refuses, `infinity`, `-infinity`, `NaN`, an instant past Arrow's and an array counting from another bound, landing as their text where `as_text` lists their column, 32 cases a run and 4,000 a night; and `every_special_value_a_read_refuses_is_refused_as_the_type_table_says`, a table of each special value, each refused as `value_unrepresentable`, naming its column and its row's key, where `as_text` does not list it, 8 cases a run and 500 a night, as each refusal ends the connection its read ran on; beside `every_type_round_trips_through_both_roles` in `tests/it/source/round_trip.rs`, a fixed set of each type's values through both roles. And the order a cursor reads in, `tests/it/source/drawn/ordered.rs`, `a_read_by_a_cursor_column_reads_in_postgres_s_order_resumed_at_every_checkpoint`: drawn values of `numeric`, `citext`, text of a nondeterministic collation and `timestamptz`, each with a run of one value of distinct texts longer than two batches, at a drawn `batch_rows`, read from the start and again past each checkpoint, each read holding exactly the rows past its cursor, in the type's order and then the key's, its checkpoints rising and none within a run, by the type's own `<` and `=`; 16 cases a run and 2,000 a night. And names, `tests/it/source/drawn/names.rs`, `drawn_names_are_read_and_landed_through_every_statement`: a schema, a table read by its key and one by its cursor column, a key of two columns, a cursor column and another column: the schema, the keyed table, the key's leading column and the cursor column each holding a double quote, a dot, a space, both cases, a character past ASCII and `${`, which the pipeline's host takes written `$${`, as [the guide](connectors/postgres/source.md#configuration) says, the table and the cursor column of Postgres's longest 63 bytes; the key's second column of one byte; the other table and column keywords of SQL; made, discovered, planned whole and in ranges from state, read whole, past a key, in each range and by the cursor column from its start and past a value, and landed by the destination through the engine's facade, every name and row held; eight sets of names a case, each in a schema of its own, which the source connects to once and reads each of, and the first set landed, so one in eight lands; 4 cases a run and 250 a night, the night's 2,000 sets of names |
| 16 | A differential test of what the connector writes or reads against a reference | `tests/it/destination/loads/differential.rs`, `the_same_commits_land_the_same_rows_in_sqlite_and_postgres`: drawn commits staged and committed alike through the engine's SQLite destination and this one, a table merged by key and one merged from a change stream, the same rows and tombstones in each, 64 cases a run and 4,000 a night | Owed: none is written of the source's reads |
| 17 | Each role's calls cut at every wait by the engine's harness, in a module named `cancel` | `src/destination/session/tests/cancel.rs`: a flush, a commit and an open, each cut at every wait by `nurt_testkit::cancel::at_every_wait`, each run alone in CI and in each mutant's run | `tests/it/source/cancel.rs`: a read of a range resumed past a key, a read by a cursor column resumed past a value, a plan from empty state of a table its histogram splits, a plan from state, `connect` and `check`, each cut at every wait by `at_every_wait`, through the SDK's `Drain` for a read, each table made before the runs by the testkit's `before_runs`; after each cut no session of the source's in a transaction, no lock it holds and no more sessions than it reads with, and the next call reads every row once; each run alone in CI and in each mutant's run |
| 18 | A soak of each role that runs continuously | `tests/it/soak/destination.rs`, `a_followed_log_lands_every_offset_once_on_a_bounded_pool`, beside what both roles' soaks share in `tests/it/soak.rs`: a log followed into an append and a merge table for as long as `NURT_SOAK_SECONDS` says, its connections held to its writers' and its session's, each staging table's rows to what the log writes in half a minute and its bytes to 128 MiB, four times the most the night's hour measured, every offset landed once and staging empty at the end; `just soak`, which runs each role's soak beside the other's, and nightly's hour | `tests/it/soak/source.rs`, `a_followed_table_lands_every_row_once_on_its_readers`: a table a writer grows in one session as it is read, followed by its cursor column into an append table, its connections held to its readers; once the writer stops, the run goes on until the table it lands holds the writer's last key, within four minutes, as the engine plans a following run's streams again every 60 s, an interval the facade does not let a test set, and then holds every key from the first to the writer's last once |
| 19 | Properties of the pure code that plans, splits, encodes and decodes | proptest's properties in `src/types/decode/tests.rs`, `src/types/numeric/tests.rs`, `src/destination/dialect/tests.rs` and `src/destination/database/tests.rs`, beside the drawn round trips and the differential test; and of what both roles share: a DSN resolved as the same fields are, in `src/config/tests.rs`, the TLS material held to the dial's reader, in `src/connect/tls/tests.rs`, and the classification of every `SQLSTATE`, in `src/connect/tests.rs`; `just properties` and nightly's `properties` job | Its stored partition ids, which escape and read back and parse only to the range that writes them, in `src/source/part/tests.rs`; its range planner, whose ranges meet end to end, whose plans are sorted, contiguous and refuse an overlap, whose points rise within their bounds and whose weighing keeps the weight, in `src/source/ranges/tests.rs`; the cursor a read resumes from, a position of each kind written as its kind and its texts and read back as itself, a stored cursor of no position's shape refused as `cursor_invalid` quoting none of it, and a read of each way of reading a table starting where [the guide](connectors/postgres/source.md#refused-reads) says, at the start, past a key of its key's count of columns or past a value, `Position::starts`, in `src/source/cursor/tests.rs`; and the text of an array a read binds, which the server reads back and whose NUL it refuses as `value_refused`, in `src/source/query/tests/server.rs` |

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
  `scripts/<database>/` and the phrases of its server's failures beside it;
- a crate cut as [ADR 0002](adr/0002-one-crate-a-connector.md) says, its tests where they reach
  what they test, its benches, which `just bench <name> <bench>` times, and its manifest's
  `[package.metadata.nurt.ci]`, which is all the workflows read of it (below);
- a guide in `docs/connectors/<name>`, its type table checked by a test, its perf papers in its
  `perf/` and its decision records in its `adr/`, each a number no other record in the
  repository takes;
- its examples in `examples/<name>/<example>/`, files alone, a README whose console blocks the
  harness runs through `nurt` and its shipped binary, and a `compose.yaml` of its server;
- its fuzz targets in `fuzz/fuzz_targets/<name>/`, each named `<name>_<target>`, with the
  libFuzzer options a target needs beside it, `<target>.options`, and their seeds in
  `fuzz/seeds/<name>/`;
- its tests named as the shared configuration selects them, its integration tests' parts by
  their top modules (`certify::`, `wire::`, `secrets::`, `faults::`, `soak::`, `shipped::`), and
  each role's own tests in the module of its name (`destination::`, `source::`);
- each variable whose meaning is its own named after it, `NURT_<NAME>_*`.

A connector meets the bar line by line, and a line it cannot meet is a gap to close, named in its
manifest's `owes` where `just lint` checks it and here where review holds it, not a line to drop.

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
`docs/connectors/<name>/` reaches the connector of that name, but for its perf papers in `perf/`
and its decision records in `adr/`, which no test reads. `inputs` names any other path a
connector's tests read, each of which must exist. A bench needs no line either: a crate with a
bench target runs `bench-check`. Nor do its properties: a crate whose tests depend on proptest
runs them each night within an hour (`just properties`), each that needs no server drawing
10,000 cases, which a runner given its cases in code takes from `nurt_testkit::cases`; only the
cases of those that send theirs to a server are its line to write, `properties = { server-cases
= <n> }`, sized from its measured nights to end within three quarters of the hour, as
Postgres's 4,000 are, each drawing its own default where it writes none. The plan refuses a
package that
declares no table or leaves out `platforms` or `sandbox`, an input the repository does not have, a
fuzz target that no package or two declare or that lies outside its connector's directory, a
target `fuzz/` does not have, a file of libFuzzer options beside no target's file, and, until a
workflow runs their checks, a change under `python/`; `just affected` prints what a change
reaches, and runs. `just lint`, through `xtask bar`, holds a connector to the bar beside: its
table declares `certify`, `shipped`, `faults`, `soak`, `mutants`, `coverage` at the bar's floors
or above, two `majors` or more where it names a `database`, and `fuzz` with its `<name>_config`
target, and names in `owes`, by its id, each requirement it does not yet meet, as
`cancel:source` for a source whose calls no module named `cancel` cuts; Postgres names none.

The recipes take the crate by its name or its connector's, as `just test <name>` and
`just certify <name>`, refuse a name that is no package's, and read the same table, so none names
a connector's crate. The shared files find the rest of a connector's parts by convention, each
where Postgres's are, so a second connector adds files of its own and edits none of these:

- **Fuzz targets.** `just fuzz`, `just fuzz-check` and `just fuzz-cmin` run a target with the
  libFuzzer options in `fuzz/fuzz_targets/<name>/<target>.options`, where it has the file: one a
  line, with the reason for each in `#` comments, as `postgres/copy_decode.options` and
  `postgres/login.options` hold the largest input and allocation of theirs. `scripts/fuzz.sh`,
  which the three read a target's files with, refuses any other line, and `xtask` a file beside
  no target's. A change that reaches a target has `fuzz-check` build it and run it once over
  `fuzz/seeds/<name>/<target>/` on the pull request, and the nightly `fuzz` job keeps its corpus,
  `fuzz/corpus/<name>/<target>/`, in a cache named after the target, and a crash in
  `fuzz/artifacts/<target>/` as an artifact of the run.
- **Benches.** `just bench-check` sets `NURT_CHECK_BENCHES=1` and nothing else: a bench run as
  tests stands in, of its own accord, for the variables of its own its timed rounds set, as the
  source's reads a set of other defaults and lists its cases in reverse
  (`Listing::Checked` in `benches/source/cases.rs`).
- **A server.** Each recipe that runs tests starts, through `scripts/select.sh`, one server of
  each database the packages it runs declare, with `scripts/<database>/server.sh`;
  `scripts/postgres/server.sh` has the testkit's binary start Postgres for the run, and defines
  `postgres_server_log`, which writes that server's log into a file. The mutation recipes read
  the log of each server the run needed through its `<database>_server_log`, and fail on a
  phrase of `untested-in-server.txt` beside its script, as on a phrase of its
  `untested-in-runs.txt` in a mutant's log; `just untested-check` checks every phrase of each
  database, and fails where a server's script has either file missing or defines no reader. A
  system with a server of its own needs a module in `crates/connectors-testkit` that starts it,
  as `postgres` does (container runtime, images by digest, a certificate for TLS, a cleanup that
  outlives a killed process, containers named as `container_log` in `scripts/untested.sh` finds
  them), a binary of the testkit's named after it, `connectors-testkit-<database>`, which
  `soak-build` builds ahead of the soak, the script and its two files in a directory named after
  its database, which `just lint` checks with no line of their own, the script's trap on the
  recipe's exit keeping the one Postgres's sets, and the declarations that name it. Its
  variables take the database's name, `NURT_<DATABASE>_VERSION`, `NURT_REQUIRE_<DATABASE>` and
  `NURT_TEST_<DATABASE>_TMPFS`, which `.github/server.sh` sets in CI from the plan's rows.
- **Tests.** Nextest's profiles and the mutation tests' configuration find a package's tests by
  their names ([CONTRIBUTING](../CONTRIBUTING.md#integration-tests)): in its integration tests'
  binary, `it`, whose top modules are each role's own tests, `destination::` and `source::`, and
  the parts these select, `certify::`, `wire::` and `secrets::` take the longest limits, the soaks
  of `soak::`, one a role, run beside each other, `shipped::` takes a release build's limit, and
  each mutant's run leaves `faults::`
  out; a module named `cancel`, of calls cut at every wait, runs alone in CI's runs and in each
  mutant's; a module named `drawn`, of properties that draw values against the system, shows its
  output where it passes in nightly's properties, which names the count of each that draws fewer
  cases than its package's; and
  mutation testing leaves out whatever a crate's `tests/` holds, its binaries in `tests/bin/`
  among it.
- **CI.** No job names a connector, a database or a major. macOS runs no test that needs a
  server, since its runners have no container runtime, so a defect that shows only there, in
  code a server test reaches, is found by no job; `just test` on a Mac with a container runtime
  runs them.

These still name Postgres, or its crate, each with why no convention selects what it names;
where a second connector needs the like, it adds its own line beside Postgres's:

- **One connector's tests.** `.config/nextest.toml` gives Postgres's own longest tests their
  limit, its differential test (`destination::loads::differential::`) and the drawn round trips
  of its types (`types::tests::server::drawn::`): what one connector's tests need, by their names
  in its crate. Its `mutants` profile leaves the Postgres source's continuous run
  (`source::loads::followed::`) out of each mutant's run, as it waits on the engine's plan of its
  streams every 60 s, an interval the engine's facade does not let a test set: the gap is the
  engine's, and closes there, which lets the run stay in. Its `server` group runs at most 24
  tests at once, sized to the one server's 500 connections at some twenty a test, which a
  connector whose tests hold more lowers.
- **One mutant.** `.cargo/mutants.toml` leaves out, by its file and its name, the one mutant of
  the destination no test can tell from the code, with why: cargo-mutants reads one configuration
  a tree, and a connector's such mutant goes beside it, with its reason.
- **`compose-check`** (`justfile`) holds each example's `compose.yaml`, a CLI example's in
  `examples/*/*/` and the embedding example's, to the testkit's Postgres
  images, the image's name and the digests it reads from
  `crates/connectors-testkit/src/postgres/container.rs`: forms of the Postgres module's own,
  which another database's module need not share, so a convention in the shell would guess. The
  check belongs in each database's module of the testkit, as a test of the examples of the
  packages that declare its database, which the next database's module brings.
- **The testkit.** `crates/connectors-testkit` is shared, and holds a module a database: Postgres's
  is `src/postgres/`, its binary `src/bin/connectors-testkit-postgres.rs`. Outside them it still
  holds Postgres's parts: `src/bench.rs`, the bench server, an `impl Postgres`; `src/lib.rs`, its
  docs and the re-exports of Postgres's types, as a crate declares its modules; `tests/it/`,
  whose tests are of the Postgres module; and its manifest, which describes it as Postgres's and
  declares one database, as a package declares one, so its tests of a second database's module
  would need that database's server beside Postgres's. The bench server and the tests can move
  under the module's name as a second database's module comes; the re-exports and the one
  database cannot.
- **Manifests.** The workspace's `Cargo.toml` holds every crate's dependencies, `tokio-postgres`
  and `postgres-protocol` among them, each once, as cargo has the crates inherit them; the
  examples' workspace lists its members, the harness and the embedding example, and the connector
  the embedding example builds on (`examples/rust/Cargo.toml`), which a CLI example needs no
  line in; and `fuzz/Cargo.toml` names each target, a `[[bin]]` cargo-fuzz
  builds, and the connector the targets reach. Cargo finds a workspace's crates by a glob, and a
  package's targets only in fixed directories, as `src/bin/`, which cannot hold
  `fuzz_targets/<name>/<target>.rs`, and no manifest's dependencies; the lockfiles follow their
  manifests.
- **The harness's stand-ins.** The harness runs a CLI example's `nurt` commands as they are
  written, and stands in for its server's client by a module of its own, `postgres.rs`, which
  reads compose's connection and runs what `psql` would, as it stands in for `sqlite3`: a
  connector on another database brings that database's module, as it brings its testkit's.
- **Documents and lint configuration.** The README's connectors table and `examples/README.md`'s
  examples, each an index a person reads, a row a connector or an example; CONTRIBUTING's
  variables, which name Postgres's as the instances of each convention, beside the three that
  steer its benches, which its perf papers could hold instead; `_typos.toml`'s word of Postgres's
  (`brin`), as typos reads one configuration a tree; and `deny.toml`'s comment on what the wire
  is. `mise.toml` and `rust-toolchain.toml` name no connector.
- **Postgres as the example.** The recipes' comments, `scripts/select.sh`'s, `xtask`'s and those
  of `.cargo/mutants.toml` and `.config/nextest.toml`, AGENTS.md and the README name Postgres as
  the instance of what they say, as `just test postgres`, its coverage floors, its certification's
  placements and its server's variables, and `xtask`'s tests hold this repository's
  declarations, Postgres's among them, beside fixtures of their own: each stays true beside a
  second connector, which need edit none of them.

No check holds a package's declared nextest selections (`certify`, `shipped`, `faults`, `soak`)
equal to the names the shared filters select its tests by.
