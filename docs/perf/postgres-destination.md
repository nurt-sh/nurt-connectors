# Postgres destination

The Postgres destination stages a table writer's rows by binary `COPY` into a staging table beside
the table, and a commit publishes them from there in one transaction with its pipeline's fence
row. This record keeps what that costs against Postgres doing the same work by hand: a million
rows appended, at one commit and at a commit every 10 000 rows, beside one binary `COPY` of them;
a million rows merged by key into a table of a million, beside `INSERT … ON CONFLICT` from a
staging table; and a thousand changes into a change stream's table of a million, which has no
bare baseline.

## Method

- **Rows.** The engine's passthrough bench's ten mixed columns, three 64-bit integers, two floats,
  two short strings, a timestamp, a boolean and a 32-bit integer, named, typed and valued as the
  engine's fixtures make them and built through `nurt-testkit`, with the columns the engine adds
  to each row it hands a destination: `_nurt_load_epoch`, `_nurt_loaded_at`, and `_nurt_seq`
  where the table merges. Batches of 10 000 rows for the appends and 50 000 for the merge, each
  batch a segment, as in the engine's [SQLite record](https://github.com/nurt-sh/nurt/blob/d1ef9c1ca49b44a108d3faf10b47a4538abb726e/docs/perf/sqlite.md).
- **Cases.**

  | Case | What a run times | Baseline |
  |---|---|---|
  | `append/1000000/once` | A session opens, creates the table, opens a table writer, writes the 100 batches, flushes once and commits once | `bare-copy/1000000` |
  | `append/1000000/10000` | The same, with a flush and a commit after each batch: 100 commits | `bare-copy/1000000` |
  | `bare-copy/1000000` | One binary `COPY` of the same rows, encoded once by the destination's own encoder, into a plain table of the same columns and types, in one transaction | |
  | `merge/1000000` | A session opens a table writer, writes 20 batches of 50 000 rows, flushes once and commits once, into the table the destination's merge of a million rows made. The rows are the SQLite bench's: ids 0 to 99 999 again with every value changed, and 900 000 new ids, every batch holding both | `bare-upsert/1000000` |
  | `bare-upsert/1000000` | One transaction: a binary `COPY` of the same rows into a staging table, `INSERT … SELECT * … ON CONFLICT (id) DO UPDATE SET` every other column, and `TRUNCATE` of the staging table, into a plain table keyed by `id` holding the same million | |
  | `changes/1000/hard`, `changes/1000/soft` | A session opens a table writer, writes one batch of 1 000 changes, flushes once and commits once, into a change stream's table of a million whose deletes remove rows or mark them. Of every ten changes three insert a new id, five update an id the table holds and two delete one, each id changed once, every change flagging no column unchanged | None |

- **Timing.** A case from its session's open to its last commit's answer, which includes, where it
  appends, the creation of its table, its staging table and the destination's catalog; a baseline
  from its transaction's start to its commit's answer, its client connected, its table made and
  its bytes encoded before its timer starts[^table]. The destination's `COPY` carries four more
  fields a row than the baselines' does: the pipeline, epoch, segment and generation that staged
  it. Both reach the server in the clear, as the same role.
- **Preparation.** Each case's start is made once a round, then vacuumed and analyzed as the
  server's superuser (`VACUUM ANALYZE` of its database), and each run loads into a copy of it
  (`CREATE DATABASE … TEMPLATE … STRATEGY FILE_COPY`) after a `CHECKPOINT`. The merge's table is
  the destination's own merge of a million rows into an empty table, in one commit. The changes'
  table is created by the destination, which readies its staging table, its tombstones table and
  their key indexes, and its million rows, those a merge of their inserts would leave, are copied
  in bare, not through the destination: a change stream's first load is not what these cases
  measure (see [Change streams](#change-streams)). So the table a merge or the changes go into
  holds the statistics autovacuum would take of it, which the destination never takes itself,
  beside an empty staging table. A commit that merges analyzes its own staging before it
  publishes ([ADR 0006](../adr/0006-a-merging-commit-analyzes-its-staging.md)), so the merge and
  the changes are planned from the rows they staged, though a change stream's statements after
  its computation read rows that computation wrote after the analysis; an append's staging is
  never analyzed, and its publish reads the staged rows once. Autovacuum runs as the server's
  defaults have it, on the copies too. The timed run prints this preparation beside the server's
  settings.
- **Checks.** Every run reads the table back for its rows: 1 000 000 after an append, 1 900 000
  after the merge or the upsert, 1 000 100 after the hard changes, and 1 000 300 after the soft
  ones, 200 of them marked deleted. It counts the rows the load wrote holding their values,
  checks the staging table is empty, and, after an append, reads the destination's fence row: the
  place of the last commit that landed, 1 or 100, and its rows, 1 000 000 or 10 000. None of it is
  timed.
- **Server.** The testkit's bench server: Postgres 18.7 (Debian 18.7-1.pgdg13+5), the `postgres`
  image of major 18 by its digest
  `sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328`, with `fsync=on`,
  `synchronous_commit=on` and `shared_buffers=1GB`, and the image's defaults otherwise, its data
  on a named Docker volume on the host's disk, removed with the server after each round.
- **Machine.** An Intel Core Ultra X7 358H, one thread a core: four performance cores (CPUs 0–3,
  up to 4.7–4.8 GHz), eight efficient cores (4–11, up to 3.7 GHz) and four low-power efficient
  cores (12–15, up to 3.3 GHz, without L3 cache); 31 GiB of memory; an XPG MARS 970 PLUS NVMe disk
  of 2 TB, encrypted by LUKS, with btrfs (`compress=zstd:3`) under Docker's data root and so under
  the server's volume; Linux 7.2.15 (Omarchy); Docker 29.9.2 (overlayfs, cgroup v2); rustc 1.98.1;
  mains power.
- **Running.** `just bench destination 0-3 "" 4-11`: the bench's process on the four performance
  cores, as the engine's records run, and the server's container on the eight efficient cores
  (`--cpuset-cpus 4-11`), the four low-power cores, which have no L3 cache, left to the rest of
  the machine. Release profile, `lto = "fat"`, `codegen-units = 1`. Criterion, ten samples of one
  run each after one warm-up run. Three rounds, each started at a one-minute load average under
  1.0, which the recipe checks; no limit was raised. A case's figure in a round is the median of
  its ten timed runs, which the bench prints, and its share of its baseline is its baseline's
  median over its own, within the round.

[^table]: The append baseline's plain table is created before its timer starts, where an append's
    session creates its table, staging table, index and the destination's catalog inside its time:
    milliseconds against seconds.

## Results

The machine above, 2026-12-05, the bench at commit `d8cb83c1` (the commit of this record adds
only the record, the blueprint's line naming it and a word `typos` allows), the engine at its pin
`d1ef9c1ca`; governor `powersave` with energy preference `balance_performance` on every CPU;
one-minute load average 0.47, 0.45 and 0.18 at the start of the three rounds. The median of the
three rounds' figures and their range, how many rounds fall within ±3 % of the median, and each
case's share of its baseline, its baseline's time over its own within a round, with the median
and range of the three rounds' shares.

| Case | Time a run | Rounds within ±3 % | Rows a second | Share of its baseline |
|---|---|---|---|---|
| `append/1000000/once` | 3.234 s (3.044–3.305 s) | 2 of 3 | 309 k | 26.1 % (25.9–26.2 %) |
| `append/1000000/10000` | 5.411 s (4.828–5.468 s) | 2 of 3 | 185 k | 15.9 % (15.5–16.3 %) |
| `bare-copy/1000000` | 0.848 s (0.787–0.862 s) | 2 of 3 | 1.18 M | |
| `merge/1000000` | 6.516 s (6.302–6.527 s) | 2 of 3 | 153 k | 80.2 % (79.9–82.7 %) |
| `bare-upsert/1000000` | 5.215 s (5.211–5.226 s) | 3 of 3 | 192 k | |
| `changes/1000/hard` | 22.201 s (22.174–22.228 s) | 3 of 3 | 45 | None |
| `changes/1000/soft` | 0.311 s (0.289–0.312 s) | 2 of 3 | 3.2 k | None |

- Five rounds fall outside ±3 % of their case's median: the first round of both appends and of the
  bare `COPY`, 6–12 % faster than the other two rounds; the first round of the merge, 3.3 % faster
  than its median; and the third round of `changes/1000/soft`, 7 % faster than its. The first
  round's shift is unexplained, and criterion flagged the second round's appends and bare `COPY` as
  slower than the first's at p < 0.05. The appends' shares hold within a point from round to round;
  the merge's moves from 79.9 % to 82.7 %.
- The merge's ten runs did not fall into two plans: criterion's intervals were 6.26–6.92 s,
  6.52–6.70 s and 6.41–6.61 s, and the third round's runs 6.22–6.79 s. Its commit analyzes its
  staging before it publishes, so its plan does not wait on autovacuum.
- The figures are the efficient cores' server's. An unmeasured run of `bare-copy/1000000` with
  the server's container on every CPU took 0.55 s, against 0.79–0.86 s here.
- The engine's SQLite destination took 2.74 s, 2.73 s and 12.45 s for the two appends and the
  merge ([its record](https://github.com/nurt-sh/nurt/blob/d1ef9c1ca49b44a108d3faf10b47a4538abb726e/docs/perf/sqlite.md)),
  in the engine's process on the performance cores at energy preference `performance`, where this
  record's server ran apart on the efficient cores at `balance_performance`. That record holds no
  change stream: nothing of SQLite's stands beside `changes/1000`.

## Reading the figures

Both appends missed the plan's bar of half of their bare `COPY`, at about a quarter and a sixth of
it: the staging design alone holds an append near 40 % of it, by the profile runs below, which were
not measured, and `sqlgen`'s staging index takes it further below that. The merge, at four fifths of
its upsert, is no finding, since the plan makes one of a merge under a third of its baseline. Where
an append's time goes was read from the server: each case was profiled
over one to five runs with every statement's duration logged (`log_min_duration_statement = 0` set
on the bench server once it started, `perf record` of the bench's process), runs taken for the
profile and not measured; and each part of the staging was timed alone on a server started as the
bench's is, by a `COPY` from a file the server reads, also outside the measured rounds.

**`append/1000000/once`, 3.09 s a run in its profile.**

| Part | A run | Whose |
|---|---|---|
| `COPY` of the million rows into the staging table | 1.77 s | |
| of which the bare `COPY` of the same rows (file `COPY`, 0.72–0.74 s) | 0.73 s | Postgres |
| of which the four staging fields (file `COPY` without the index, 0.87–0.92 s) | about 0.15 s | the staging design |
| of which the staging table's index by who staged its rows (file `COPY` with it, 1.68–1.83 s) | about 0.85 s | `sqlgen` |
| `INSERT … SELECT` of the staged rows into the table | 0.87 s | the staging design, about 0.1 s of it the index's (file probe: 0.78–0.89 s with it, 0.73–0.74 s without) |
| `DELETE` of them from the staging table | 0.32 s | the staging design |
| Commits, the catalog, the table's creation | about 0.1 s | |
| The server waiting on the bench's process between statements | about 0.1 s | the destination |

- The staging design is the engine's, its
  [ADR 0006](https://github.com/nurt-sh/nurt/blob/d1ef9c1ca49b44a108d3faf10b47a4538abb726e/docs/adr/0006-sql-and-file-connectors.md),
  which this destination stages by ([ADR 0005](../adr/0005-staging-by-binary-copy-through-stage-bulk.md)):
  a commit publishes what a table writer staged, in its own transaction, so every row is written
  twice and deleted once. Without the index and with nothing of the destination's own, the parts
  above still add to about 2.1 s, which puts the append at about 40 % of the bare `COPY`.
- Copying the staged rows and deleting them in one statement (`WITH moved AS (DELETE … RETURNING
  …) INSERT … SELECT … FROM moved`) took 1.38–1.49 s against about 1.1 s for the two, so the
  publish's two statements stay.
- The bench's process spends at most about 0.2 s of CPU a run (1.33 s over its whole profiled
  process, rows built and five runs), as much checking that each value is one the table stores
  (`storable`, a pass over every batch before anything is sent) as encoding it, 18 % of its
  samples each. The encoding runs while the server copies, and the server is what the `COPY`
  waits on: the same rows from a file take as long.

**`append/1000000/10000`, 5.01 s a run in its profile.** The same parts, and three more:

- Two transactions a commit, the flush's and the commit's, each answered once it is durable, as
  a flush makes its writes durable in staging: 204 `COMMIT`s a run, 1.24 s, about 6 ms each on
  this disk.
- The server waits on the bench's process for 0.78–0.80 s a run, against 0.1 s at one commit.
  About half of the wait is the CPU of the bench's process, which runs the destination, between
  statements: its checks, encoding and planning, about 0.4 s a run here against 0.2 s at one
  commit. The rest holds the round trips, which the profile did not separate: a run sends about
  2 100 statements, 21 a commit, each prepared, then bound and executed, about 4 200 round trips.
  A separate `pgbench` probe on this machine timed one statement's round trip at 0.026–0.045 ms
  through Docker's proxy of the server's published port and 0.012–0.018 ms to the container
  directly, so the run's trips cost about 0.1–0.2 s here, about 0.1 s of it the proxy's, which is
  the bench's setup. About 0.2 s of the wait is left that the profile does not account for.
- The reads of the catalog among the statements, each table's columns and owner read again at
  every flush and commit, take 0.25 s of the server's time a run. They are read again because a
  table can be dropped and claimed by another pipeline, or widened, since its writer opened.
- On a real network, at 0.2–1 ms a round trip, the same 4 200 trips would cost about 0.8–4 s for
  a million rows committed every 10 000, so how many statements and round trips a commit makes
  matters more there than this bench shows.
- This is an open finding of the destination's: its CPU between statements, its catalog reads at
  every flush and commit, and two round trips a statement. Sending each statement in one round
  trip means binding without the parameter types the server infers, which the destination checks
  every value against, or keeping prepared statements across the schema changes the destination
  makes itself; reading the catalog less means knowing a table did not change without reading
  it.

**The engine issue, written and not filed.**

> **sqlgen: the staging index of an appending table doubles a one-commit append's staging on
> Postgres.** `SqlPlanner::staged_index` (`crates/nurt-connector/src/sqlgen/tables.rs` at
> `d1ef9c1ca`) indexes an appending table's staging by `(_nurt_pipeline, _nurt_epoch,
> _nurt_segment)`, an index every staged row is inserted into. It is a B-tree because the default
> of `SqlDialect::create_index` (`crates/nurt-connector/src/sqlgen.rs`), which renders every index
> the planner makes, names no kind; a dialect that overrides it changes them all, so choosing this
> index's kind needs a hook of its own.
>
> On the Postgres destination's bench (a million rows of ten mixed columns, `fsync` on, the server
> on eight efficient cores of an Intel Core Ultra X7 358H), a one-commit append takes 3.1 s, of
> which the staging `COPY` takes 1.77 s. Timed apart, by a `COPY` from a file on a server started
> as the bench's is (the same image, settings and CPUs, its data on a volume of its own), the
> staged rows took 0.87–0.92 s to copy into the staging table without the index and 1.68–1.83 s
> with it; the `INSERT … SELECT` and `DELETE` that publish them took 0.78–0.89 s and 0.29–0.34 s
> with it, 0.73–0.74 s and 0.31 s without, about 0.1 s of the `INSERT` the index's. A BRIN index of
> the same columns cost 0.96–0.99 s at one commit, but its pages are summarized only by vacuum, so a
> commit's scan reads every page staged since, and the append that commits every 10 000 rows,
> which the B-tree serves by finding a commit's rows among the ones earlier commits deleted, was
> not measured with it. Copying the staged rows and deleting them in one statement (`WITH moved AS
> (DELETE … RETURNING …) INSERT …`) took 1.38–1.49 s, slower than the two. The engine's SQLite
> record shows the same kind of cost, its one-commit append a third slower with the index.
>
> The probe's rows are made in SQL with the bench's values, a million of them as one epoch of 100
> segments of 10 000 rows, and written once to two binary files, the table's columns alone and
> with the four staging fields before them. Each variant ran three times by the second script
> below, its tables made again and a `CHECKPOINT` taken before its `COPY`: the staging table with
> a B-tree, a BRIN index or none, publishing by `INSERT … SELECT` and `DELETE`, and with a B-tree
> or a BRIN index, publishing by the one statement. An earlier script, the same way, ran three
> times more the plain table's `COPY` (`COPY events FROM '/tmp/plain.bin' (FORMAT binary)`) and
> the staging table's without an index and with the B-tree, publishing by `INSERT … SELECT` and
> `DELETE`; each range is of every run of its part. The rows, made once as the server's
> superuser:
>
> ```sql
> \set ON_ERROR_STOP on
> CREATE TABLE src AS SELECT id::bigint AS id, id * 7 AS a, id * 13 AS b, id * 0.5::float8 AS x, id * 1.25::float8 AS y,
>   'user-' || lpad(id::text, 8, '0') AS name, 'city-' || lpad(id::text, 8, '0') AS city,
>   to_timestamp(1790000000) + make_interval(secs => id / 1e6) AS at, id % 3 = 0 AS flag, (id % 1000)::int AS n,
>   1::bigint AS _nurt_load_epoch, to_timestamp(1790000000) AS _nurt_loaded_at
>   FROM generate_series(0::bigint, 999999) AS id;
> COPY src TO '/tmp/plain.bin' (FORMAT binary);
> COPY (SELECT 'bench'::text, 2::bigint, 1000 + id / 10000, NULL::bigint, * FROM src ORDER BY id) TO '/tmp/staged.bin' (FORMAT binary);
> ```
>
> Each variant, as `psql -v index=btree -v move=false -f index.sql` (`index` left out for none,
> `move=true` for the one statement):
>
> ```sql
> \set ON_ERROR_STOP on
> \set cols '"id" bigint, "a" bigint, "b" bigint, "x" double precision, "y" double precision, "name" text, "city" text, "at" timestamp with time zone, "flag" boolean, "n" integer, "_nurt_load_epoch" bigint, "_nurt_loaded_at" timestamp with time zone'
> \set names '"id", "a", "b", "x", "y", "name", "city", "at", "flag", "n", "_nurt_load_epoch", "_nurt_loaded_at"'
> \set rows '"_nurt_pipeline" = \'bench\' AND "_nurt_epoch" = 2 AND ("_nurt_segment" BETWEEN 1000 AND 1099) AND "_nurt_generation" IS NULL'
> DROP TABLE IF EXISTS events, staging;
> CREATE TABLE events (:cols);
> CREATE TABLE staging ("_nurt_pipeline" text NOT NULL, "_nurt_epoch" bigint NOT NULL, "_nurt_segment" bigint NOT NULL, "_nurt_generation" bigint, :cols);
> \if :{?index}
> CREATE INDEX staged ON staging USING :index ("_nurt_pipeline", "_nurt_epoch", "_nurt_segment");
> \endif
> CHECKPOINT;
> \echo :index copy
> \timing on
> COPY staging FROM '/tmp/staged.bin' (FORMAT binary);
> \if :move
> \echo move
> WITH moved AS (DELETE FROM staging WHERE :rows RETURNING :names) INSERT INTO events (:names) SELECT :names FROM moved;
> \else
> \echo insert
> INSERT INTO events (:names) SELECT :names FROM staging WHERE :rows;
> \echo delete
> DELETE FROM staging WHERE :rows;
> \endif
> \timing off
> ```
>
> Suggested: measure the many-commit append and a staging table holding dead rows under each kind
> of index, or none, before choosing; a hook of the dialect's for the staging index's kind would let
> each destination take its own.

**The merge and the changes.** The merge spends its 6.34 s a run (its profile) on the `COPY`
into staging, 2.58 s, the `INSERT` of each key's last row, 2.49 s, the `DELETE` of the keys it
replaces, 0.45 s, the `DELETE` from staging, 0.34 s, and the `ANALYZE` of its staging, 0.31 s;
its upsert spends 4.35 s in `INSERT … ON CONFLICT` and 0.84 s in its `COPY`. Of
`changes/1000/hard`'s 22.5 s a run (its profile), one statement, `sqlgen`'s computation of the
change merge (`INSERT INTO "_nurt_staging__events" … WITH _nurt_flag … SELECT …`), takes 22.4 s;
`changes/1000/soft` spends 0.19 s of its 0.30 s in the same statement's soft form. That
statement is what the engine change below rewrites.

## Change streams

The engine's fix for a change stream's commit, a computation of the change merge with no join
between results it computes (the branch `fix/sqlgen-linear-change-merge`), is not merged, so these
figures are the pin's, `d1ef9c1ca`: `changes/1000/hard` holds that statement's growth with the
commit's changes, which the fix is written to remove, and its figure under the fix is expected, not
shown here. Its cases are measured again when the pin moves to the fix. The changes' table is filled
in bare, not by the destination's first commit of a million changes, which at the pin does not
finish in minutes; a change stream's first load, a million changes into an empty table through the
destination, is measured once the fix lands.

## Planned: loading at once

Not measured yet: the cases are in the bench, `just bench-check` runs each once as a test, and the
rules that will read their figures are written here first. Each appends the million rows of
`append/1000000/once` in N shares at once, N = 1, 2, 4 and 8, share `k` holding every N-th batch
from the `k`-th, each pipeline committing once. The bench's module doc holds the whole method.

| Case | What a run times | Baseline |
|---|---|---|
| `parallel/tables/N` | One session creates a table of each share and opens a table writer of each, in turn; each table writer writes and flushes on a task of its own, all at once; one commit | `bare-copy/tables/N` |
| `parallel/writers/N` | The same into one table: a table writer of each share | `bare-copy/one-table/N` |
| `parallel/pipelines/N` | N pipelines at once, each with its own destination, session, table and table writer, none waiting for another | `bare-copy/tables/N` |
| `bare-copy/tables/N` | N clients, each one transaction with one binary `COPY` of its share into a plain table of its own, all at once, connected and their tables made before the timer | |
| `bare-copy/one-table/N` | The same into one plain table | |

- **What they show, and do not.** The destination is driven through its API with the concurrency
  the engine gives it, a task a table writer, so these cases measure the destination and
  Postgres. They do not show how the engine routes writes to its writers: today it sends stream
  `i` to writer `2i mod W`, W = 4 on the four performance cores, so `parallel/tables/4` measures
  what the engine gives once that is fixed. At N = 8 the cases overstate what the engine gives on
  four cores, routing fixed or not: with W = 4 it flushes at most four table writers at once, and
  a stream of eight partitions shares four table writers, so `parallel/tables/8` and
  `parallel/writers/8` are what it gives only where a pipeline sets its writers to eight or the
  host has eight cores. The bench's runtime, which checks and encodes each flush's rows, has four
  workers on the performance cores, where the engine's runtime in process has two there.
- **Readings.** Each case prints its setup, staging and commit apart. For several pipelines the
  setup and the commit are each the longest among them, and the staging is the span from the
  first pipeline's end of setup to the last one's last flush; the parts overlap. Each table
  writer's first flush dials its pooled connection inside the staging, where the bare clients
  connect before their time. Every case prints the WAL and checkpoints of a run, the bench's CPU
  time, the most anonymous and shared memory the server's container held, its memory events, and
  the bench process's peak resident set. Each destination case prints its staging table's indexes.
- **The rig changed.** The figures above were measured with no memory limit and no readings
  beside them. Now the bench server has a 6 GiB limit, and every run, those of the seven cases
  above too, loads beside a 10 ms sampler of the server's memory, a task of the bench's runtime
  reading the cgroup's files, and an idle admin connection on the run's database, which reads the
  WAL before and after. Their cost is not measured: by reasoning, the sampler takes well under 1 %
  of one core. These cases compare N > 1 only with N = 1 of the same rounds. The planned run
  repeats two of the seven cases above, `append/1000000/once` and `bare-copy/1000000`, and a
  figure above is set beside the new ones only where the same rounds' figures of those two match
  it; the other five figures above stand for the rig without a limit or readings until a full run
  replaces them.
- **When, and with what.** The run follows the order ruling R92 gives: engine round 3, the move of
  the engine's pin, the outcome of the staged index's design (R94), then 19c. The record names,
  beside its figures, the engine's commit the bench was built at and the staging table's indexes
  the bench prints, and each rule below is read with those.
- **Running.** `just bench destination 0-3 'parallel/|bare-copy/|append/1000000/once' 4-11`,
  three rounds as above. At N = 8 the server's eight CPUs are expected to be all busy.
- **Guard.** A run fails where the container's limit killed one of the server's processes since
  its case began. Timed, it also fails where the server held more than half its limit or the bench
  more than 2 GiB, which would mean the model of memory behind these cases is wrong, and the bench
  does not start where it cannot read the server's memory and limit.
- **The publish's plan.** Run once as a test, `parallel/tables/1` prints Postgres's plans of its
  commit's publish, the destination's `INSERT … SELECT` from staging, as the commit plans it and
  with index scans off beside the `SELECT` alone, and fails where the publish plans a `Gather`.
  Captured once, on the test server of Postgres 18, 2026-12-05, `COSTS OFF`. As the commit plans
  it, an index scan of the staged index, the staging table being never analyzed:

  ```text
  Insert on events_0
    ->  Index Scan using _nurt_staged___nurt_staging__events_0 on _nurt_staging__events_0
          Index Cond: ((_nurt_pipeline = 'bench'::text) AND (_nurt_epoch = 1) AND (_nurt_segment >= 1000) AND (_nurt_segment <= 1099))
          Filter: (_nurt_generation IS NULL)
  ```

  With index scans off, the `SELECT` alone plans two parallel workers, and the publish none:

  ```text
  Gather
    Workers Planned: 2
    ->  Parallel Seq Scan on _nurt_staging__events_0
          Filter: ((_nurt_generation IS NULL) AND (_nurt_segment >= 1000) AND (_nurt_segment <= 1099) AND (_nurt_pipeline = 'bench'::text) AND (_nurt_epoch = 1))

  Insert on events_0
    ->  Seq Scan on _nurt_staging__events_0
          Filter: ((_nurt_generation IS NULL) AND (_nurt_segment >= 1000) AND (_nurt_segment <= 1099) AND (_nurt_pipeline = 'bench'::text) AND (_nurt_epoch = 1))
  ```

**Decision rules.** Each compares figures of the same rounds, at the same engine commit and
staging index, a case's figure the median of its rounds.

- A case's scaling efficiency at N is its rows a second at N over N times its rows a second at
  N = 1, read beside its baseline's at the same N.
- The engine is asked to spread one partition's writes for a table over several writers only if
  `parallel/writers/4` moves at least 1.3 times the rows a second of `parallel/writers/1`, the
  ranges of their rounds apart.
- The destination splits one table writer's flush over several connections only if that rule
  passes and the engine declines to spread the writes on the engine's own merits.
- Several pipelines become the documented way to load much data fast only if
  `parallel/pipelines/4` moves at least 1.5 times the rows a second of `parallel/tables/4`, the
  ranges of their rounds apart.
- A case is profiled by its server's wait events before anything is built on it where its staging
  at N = 4 scales under half as well as its baseline: its staging time at N = 1 over N = 4, against
  its baseline's whole time at N = 1 over N = 4. Its commit and setup do not scale, so its share of
  its baseline falls with N anyway. Where the baseline's own figure is under 2, the rig is examined
  first, the path to the server among it, since a baseline that does not scale lets any staging
  pass.
- The commit is taken as independent of N while the commit of `parallel/tables/N` and of
  `parallel/writers/N` at no N has the range of its rounds apart from the same case's at N = 1;
  where one has, the commit is examined before any rule above is applied. That a commit runs on
  one backend rests on the plan above, with no `Gather`, not on these times.
