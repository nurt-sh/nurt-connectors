# Postgres destination

The Postgres destination stages a table writer's rows by binary `COPY` into a staging table beside
the table, and a commit publishes them from there in one transaction with its pipeline's fence
row. This record keeps what that costs against Postgres doing the same work by hand: a million
rows appended, at one commit and at a commit every 10 000 rows, beside one binary `COPY` of them;
a million rows merged by key into a table of a million, beside `INSERT … ON CONFLICT` from a
staging table; a thousand changes into a change stream's table of a million, which has no
bare baseline; in [Behind a network's latency](#behind-a-networks-latency), the append that commits
every 10 000 rows, the merge and the changes again, through a proxy that holds each message as a
network would; and, in [Loading at once](#loading-at-once), a million rows appended by several
tables, table writers or pipelines at once, beside as many binary `COPY`s at once.

## Method

- **Rows.** The engine's passthrough bench's ten mixed columns, three 64-bit integers, two floats,
  two short strings, a timestamp, a boolean and a 32-bit integer, named, typed and valued as the
  engine's fixtures make them and built through `nurt-testkit`, with the columns the engine adds
  to each row it hands a destination: `_nurt_load_epoch`, `_nurt_loaded_at`, and `_nurt_seq`
  where the table merges. Batches of 10 000 rows for the appends and 50 000 for the merge, each
  batch a segment, as in the engine's [SQLite record](https://github.com/nurt-sh/nurt/blob/bbf19fcfa92a9e125fc8d7766afe386d56e2911d/docs/perf/sqlite.md).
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
  it. Both reach the server in the clear, as the same role; directly, except in
  [Behind a network's latency](#behind-a-networks-latency).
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
  1.0, which the recipe checks; no limit was raised. The run at `c48f2c1` differs in how its
  rounds started and what they held: a script built the bench before them and started each round
  only once the one-minute load had stayed under 1.0 for 30 s, and each round ran every case, those
  of [Loading at once](#loading-at-once) after these. A case's figure in a round is the median of
  its ten timed runs, which the bench prints, and its share of its baseline is its baseline's
  median over its own, within the round.

[^table]: The append baseline's plain table is created before its timer starts, where an append's
    session creates its table, staging table, index and the destination's catalog inside its time:
    milliseconds against seconds.

## Results

The machine above, 2026-12-05, the bench at commit `c48f2c1` (the commit of this record adds
only the record), the engine at its pin `bbf19fcfa`; governor `powersave` with energy preference
`balance_performance` on every CPU; the server's container limited to 6 GiB, and every run beside
the readings [Loading at once](#loading-at-once) names. The one-, five- and fifteen-minute load
averages were 0.57, 2.65 and 4.58; 0.61, 1.84 and 2.89; and 0.80, 1.85 and 2.30 as the three rounds
started, and the one-minute 3.04, 2.83 and 4.02 as they ended. A load average counts the bench's
own work, its server's among it, as it counts other work's, so the record cannot tell them apart
within a round. The median of the three rounds' figures and their range, how many rounds fall
within ±3 % of the median, and each case's share of its baseline, its baseline's time over its own
within a round, with the median and range of the three rounds' shares. Beside them, before: the
record's figures at the bench's commit `d8cb83c1`, the engine at its pin `d1ef9c1ca`, read the same
way, from three rounds with no memory limit and no readings beside a run, which started at a
one-minute load average of 0.47, 0.45 and 0.18.

Four things changed between the two, none measured apart: the engine's fix of a change stream's
merge, which the pin's move to `bbf19fcfa` brought (see [Change streams](#change-streams)); JIT,
turned off in the destination's sessions; the round trips of a flush and a commit, fewer since
statements are kept prepared and sent in flights
([ADR 0008](../adr/0008-statements-kept-prepared-and-sent-in-flights.md)); and the testkit's limit
of 6 GiB on the server's memory, with the readings beside every run.

| Case | Time a run | Rounds within ±3 % | Rows a second | Share of its baseline | Time a run before | Share before |
|---|---|---|---|---|---|---|
| `append/1000000/once` | 3.120 s (3.020–3.178 s) | 2 of 3 | 321 k | 27.4 % (26.7–28.6 %) | 3.234 s (3.044–3.305 s) | 26.1 % (25.9–26.2 %) |
| `append/1000000/10000` | 4.559 s (4.217–4.600 s) | 2 of 3 | 219 k | 19.1 % (18.8–19.8 %) | 5.411 s (4.828–5.468 s) | 15.9 % (15.5–16.3 %) |
| `bare-copy/1000000` | 0.855 s (0.805–0.910 s) | 1 of 3 | 1.17 M | | 0.848 s (0.787–0.862 s) | |
| `merge/1000000` | 6.353 s (6.151–6.463 s) | 2 of 3 | 157 k | 82.1 % (81.0–84.5 %) | 6.516 s (6.302–6.527 s) | 80.2 % (79.9–82.7 %) |
| `bare-upsert/1000000` | 5.217 s (5.197–5.238 s) | 3 of 3 | 192 k | | 5.215 s (5.211–5.226 s) | |
| `changes/1000/hard` | 0.101 s (0.098–0.145 s) | 2 of 3 | 9.9 k | None | 22.201 s (22.174–22.228 s) | None |
| `changes/1000/soft` | 0.114 s (0.111–0.115 s) | 3 of 3 | 8.8 k | None | 0.311 s (0.289–0.312 s) | None |

- **What moved.** The change streams fell the most, `changes/1000/hard` from 22.201 s to 0.101 s
  ([Change streams](#change-streams)). The append that commits every 10 000 rows ran 0.85 s faster,
  4.559 s against 5.411 s, the ranges apart, its share up from 15.9 % to 19.1 %: a cycle of a
  flush and a commit takes 12 round trips where it took 44 (ADR 0008), and JIT is off; which of
  them gave how much is not measured. The one-commit append and the merge moved within their
  ranges, 3.120 s against 3.234 s and 6.353 s against 6.516 s; the bare `COPY` and the upsert held.
- **Six rounds fall outside ±3 %** of their case's median.
  - Round 3's first four cases, both appends, the bare `COPY` and the merge, ran 3.2–7.5 % faster
    than their medians, and criterion flagged each as faster than round 2's at p < 0.05. The
    round's upsert and changes ran as the other two rounds' did. The shift is unexplained. The
    shares, read within a round, held: the appends' within two points, while the merge's rose to
    84.5 %, its upsert not faster with it.
  - Round 2's bare `COPY`, 6.4 % slower than its median.
  - Round 1's `changes/1000/hard`, 0.145 s, 43 % slower than its median, criterion's interval
    0.121–0.186 s, against 0.101 s and 0.098 s in rounds 2 and 3. Unexplained; that round started
    after the busiest quarter hour of the three, its fifteen-minute load 4.58.
- **The changes' runs are skewed.** In every round, criterion's estimate of the mean of
  `changes/1000/soft`'s ten runs, 0.128–0.144 s, lies above their median, 0.111–0.115 s: some runs
  took much longer than the rest. The figure is the median.
- The merge's ten runs did not fall into two plans: criterion's intervals were 6.29–6.41 s,
  6.32–6.50 s and 6.09–6.23 s. Its commit analyzes its staging before it publishes, so its plan
  does not wait on autovacuum.
- The figures are the efficient cores' server's. An unmeasured run of `bare-copy/1000000`, at
  `d8cb83c1`, with the server's container on every CPU took 0.55 s, against 0.79–0.86 s then and
  0.81–0.91 s here.
- The engine's SQLite destination took 2.74 s, 2.73 s and 12.45 s for the two appends and the
  merge ([its record](https://github.com/nurt-sh/nurt/blob/bbf19fcfa92a9e125fc8d7766afe386d56e2911d/docs/perf/sqlite.md)),
  in the engine's process on the performance cores at energy preference `performance`, where this
  record's server ran apart on the efficient cores at `balance_performance`. That record holds no
  change stream: nothing of SQLite's stands beside `changes/1000`.

## Reading the figures

The profiles below were taken at `d8cb83c1`, the engine at `d1ef9c1ca`, beside the figures before;
they were not taken again at `c48f2c1`.

Both appends miss the plan's bar of half of their bare `COPY`, at about a quarter and a fifth of it
(a quarter and a sixth before): the staging design alone holds an append near 40 % of it, by the
profile runs below, which were not measured, and `sqlgen`'s staging index takes it further below
that. The merge, at four fifths of its upsert, is no finding, since the plan makes one of a merge
under a third of its baseline. Where an append's time goes was read from the server: each case
was profiled over one to five runs with every statement's duration logged
(`log_min_duration_statement = 0` set on the bench server once it started, `perf record` of the
bench's process), runs taken for the profile and not measured; and each part of the staging was
timed alone on a server started as the bench's is, by a `COPY` from a file the server reads, also
outside the measured rounds.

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
  [ADR 0006](https://github.com/nurt-sh/nurt/blob/bbf19fcfa92a9e125fc8d7766afe386d56e2911d/docs/adr/0006-sql-and-file-connectors.md),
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
  matters more there than this bench shows. The bench now stands a latency in front of its
  server: see [Behind a network's latency](#behind-a-networks-latency).
- This was an open finding of the destination's: its CPU between statements, its catalog reads at
  every flush and commit, and two round trips a statement. Sending each statement in one round
  trip means binding without the parameter types the server infers, which the destination checks
  every value against, or keeping prepared statements across the schema changes the destination
  makes itself; reading the catalog less means knowing a table did not change without reading
  it. Since, [ADR 0008](../adr/0008-statements-kept-prepared-and-sent-in-flights.md) keeps the
  statements whose plan reads no statistics prepared on their connection, and sends a
  transaction's statements that do not read one another's answers at once: a cycle of a flush
  and a commit takes 12 round trips where it took 44. The catalog is still read at every flush and
  commit, the columns of a table and of its staging table in one query.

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
statement is what the engine's fix rewrote: see [Change streams](#change-streams).

## Change streams

The engine's fix of a change stream's commit, a computation of the change merge with no join of
the rows it computes (nurt-sh/nurt#6), is in the engine at its pin `bbf19fcfa`. Before it, at
`d1ef9c1ca`, `changes/1000/hard` took 22.201 s (22.174–22.228 s), 22.4 s of its profiled 22.5 s in
that one statement, which grew with the commit's changes. With the fix it took 0.101 s
(0.098–0.145 s), about a 220th of that.

`changes/1000/soft` took 0.114 s (0.111–0.115 s) against 0.311 s (0.289–0.312 s), of which its
profile put 0.19 s in the same statement's soft form. JIT was turned off in the destination's
sessions between the two runs too, and the change that turned it off found that JIT had made a
soft-delete merge several times slower; how much of soft's fall is the fix's is not measured
apart.

The changes' table is filled in bare, as the method says: these cases time a commit of a thousand
changes into a table of a million, not a change stream's first load, a million changes into an
empty table through the destination.

## Behind a network's latency

A round trip saved is worth its latency, which the bench's server, on the same machine, hardly
has. After the three rounds above, three rounds of the cases that commit often, or merge, reached
their server through the testkit's proxy: `NURT_BENCH_DELAY_US=0 just bench destination 0-3
'append/1000000/10000|changes/|merge/' 4-11`, the proxy's path with no hold and no timer, then
three of the same at `NURT_BENCH_DELAY_US=500`, each message held 500 µs each way. Each round
started as the rounds above did, once the one-minute load average had stayed under 1.0 for 30 s:
at 0.54, 0.73 and 0.70 with no hold and 0.95, 0.47 and 0.81 at 500 µs. They ended at 2.25, 2.50
and 2.26, and 1.84, 2.50 and 3.28.

- **The latency they ran under.** The runtime's timer has a millisecond's granularity: a hold ends
  no sooner than the end of the millisecond its delay falls in, so a round trip pays more than
  twice the delay. Before its cases each round timed 200 round trips of `SELECT 1` through the
  proxy: at 500 µs each way, 3.49–3.51 ms at the median and 4.47–4.50 ms at the 90th percentile;
  with no hold, 0.09–0.15 ms and 0.13–0.17 ms. So the rounds at 500 µs stand behind a network of
  about 3.5 ms a round trip, not 1 ms.

Each figure is the median of three rounds' and their range; the last column is the difference of
the medians at 500 µs and with no hold.

| Case | Directly | Through the proxy, no hold | At 500 µs each way | More at 500 µs |
|---|---|---|---|---|
| `append/1000000/10000` | 4.559 s (4.217–4.600 s) | 4.522 s (4.338–4.759 s) | 10.003 s (9.893–10.059 s) | 5.481 s |
| `merge/1000000` | 6.353 s (6.151–6.463 s) | 6.577 s (6.414–6.610 s) | 6.879 s (6.864–6.973 s) | 0.302 s |
| `changes/1000/hard` | 0.101 s (0.098–0.145 s) | 0.108 s (0.105–0.110 s) | 0.502 s (0.483–0.513 s) | 0.395 s |
| `changes/1000/soft` | 0.114 s (0.111–0.115 s) | 0.114 s (0.107–0.125 s) | 0.524 s (0.504–0.540 s) | 0.410 s |

- **The proxy's own cost.** With no hold, each case's median lies within its direct range but the
  merge's: 6.577 s against 6.353 s, about 3.5 % more, though the ranges overlap (6.414–6.610 s
  against 6.151–6.463 s). `changes/1000/hard` lies within its direct range only through that
  range's round 1, 0.145 s: its rounds through the proxy, 0.105–0.110 s, are each slower than its
  other two directly, 0.098 s and 0.101 s, about 7 ms more at the median. The three series are
  rounds of their own, one after another, so a difference smaller than a case's spread from round
  to round is not resolved: `append/1000000/10000`'s rounds with no hold took 4.338, 4.522 and
  4.759 s, one of three within ±3 % of their median. The proxy runs on the bench's runtime, on the
  performance cores: that append took 0.37 s of the bench's CPU a run directly, 0.50 s through
  the proxy with no hold and 1.25 s at 500 µs.
- **At 500 µs each way.**
  - `append/1000000/10000`, a hundred cycles of a flush and a commit, took 10.003 s against
    4.522 s with no hold: 5.48 s more, about 55 ms a cycle if all of it were the cycles'. ADR 0008
    counts 12 round trips a cycle, a flush 6 and a commit 6: at the median round trip, 42 ms a
    cycle and 4.2 s a run. The other 1.3 s holds the run's one opening, about 0.4 s by the changes
    below, and round trips slower than the median, 4.5 ms at the 90th percentile; the record does
    not split it further.
  - `merge/1000000` took 0.302 s more, 6.879 s against 6.577 s: one flush of 20 batches and one
    commit.
  - `changes/1000/hard` and `changes/1000/soft` took 0.395 s and 0.410 s more, 0.502 s and
    0.524 s against 0.108 s and 0.114 s: about 0.4 s for one flush and one commit, about four and
    a half times their time with no hold. The merge's 0.302 s is less, but its rounds with no hold
    spread 0.2 s, so the difference is not resolved.
- **Where the latency falls now: the opening.** A run is timed from its session's open, so its
  time holds the session's connecting, its opening and the table writer's, and the dial of the
  pool's connection at the first flush. ADR 0008 lowered the round trips of a flush and a commit,
  not of that path. The test that pins its counts
  ([`trips.rs`](../../crates/nurt-connector-postgres/tests/it/trips.rs)) counts a cycle after the
  first, where the pool's connection is already dialed, and finds 6 trips a flush and 6 a commit
  where a table merges, some 40 ms at 3.5 ms a round trip. The merge and the changes run one
  cycle, the first, and no test counts a change stream's. Were a flush and a commit of the changes
  near those counts, most of their 0.4 s would be the opening, where a load of few commits now
  pays its latency. This run does not count the opening's round trips. It is an open finding of
  the destination's, the next path to lower for latency.

## Loading at once

How loading scales when several tables, table writers or pipelines load at once, beside as many
bare `COPY`s at once. Each case appends the million rows of `append/1000000/once` in N shares at
once, N = 1, 2, 4 and 8, share `k` holding every N-th batch from the `k`-th, each pipeline
committing once. The bench's module doc holds the whole method; the rules that read the figures
were written before the first run, and are kept here as written.

### Method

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
- **The rig.** The bench server has a 6 GiB limit, and every run, those of the seven cases above
  too, loads beside a 10 ms sampler of the server's memory, a task of the bench's runtime reading
  the cgroup's files, and an idle admin connection on the run's database, which reads the WAL
  before and after. Their cost is not measured: by reasoning, the sampler takes well under 1 % of
  one core. These cases compare N > 1 only with N = 1 of the same rounds. Their figures and those
  of the seven cases above come from the same rounds; the figures before, in
  [Results](#results), were measured with no limit and no readings beside them.
- **When, and with what.** The plan was to run after ruling R92's order: engine round 3, the move
  of the engine's pin, the outcome of the staged index's design (R94), then 19c. The first run
  was taken before them, at the bench's commit `08302f8`, the engine at its pin `d1ef9c1ca`. These
  figures are of the run after the pin's move and 19c, at the bench's commit `c48f2c1`, the engine
  at its pin `bbf19fcfa`, with the staging index the bench printed for every destination case,
  still a B-tree by who staged each row: `CREATE INDEX … ON _nurt_staging__<table> USING btree
  (_nurt_pipeline, _nurt_epoch, _nurt_segment)`. Each rule is read with those.
- **Running.** `just bench destination 0-3 "" 4-11`, three rounds of every case, these after the
  seven above, the build done before them so it does not load the machine. The first run ran
  these cases and two of the seven alone:
  `just bench destination 0-3 'parallel/|bare-copy/|append/1000000/once' 4-11`.
- **Guard.** A run fails where the container's limit killed one of the server's processes since
  its case began. Timed, it also fails where the server held more than half its limit or the bench
  more than 2 GiB, which would mean the model of memory behind these cases is wrong, and the bench
  does not start where it cannot read the server's memory and limit. No run of the three rounds
  failed.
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

### Results

The machine above, 2026-12-05, the rounds of [Results](#results), with their loads: the bench at
commit `c48f2c1`, the engine at its pin `bbf19fcfa`; the Postgres server 18.7 as above, its
container limited to 6 GiB; governor `powersave` with energy preference `balance_performance` on
every CPU. In each round these cases ran last, after the merge, the upsert and the changes, on the
same server.

- **No round ran slow from some point on**, as the first run's round 3 did, which was kept as
  measured (ruling R106). Of these cases' 60 rounds, 11 fall outside ±3 % of their case's median,
  by 3.2–7.8 %, three each in rounds 1 and 2 and five in round 3. Round 3's are all slower:
  `parallel/tables/2` by 7.3 %, `parallel/pipelines/2` and `/4` by 4.3 % and 3.5 %, and
  `bare-copy/tables/4` and `/8` by 3.9 % and 5.2 %; it ended at the highest one-minute load of the
  three, 4.02, while its `parallel/writers/N` and `parallel/pipelines/8` held. The widest range of
  a destination case is `parallel/tables/8`'s, 9 % from its fastest round to its slowest.
- **The first run's controls ran slower, and this run does not reproduce that.** At `08302f8`,
  `append/1000000/once` took 3.493 s (3.468–3.554 s), with JIT already off, the limit and the
  readings in place. Here, on the same rig, it took 3.120 s (3.020–3.178 s), the ranges apart, so
  the rig does not account for that run's slower append; what did is not measured.

Each case's figure is the median of the three rounds' medians, with their range; its rows a second
are a million over that median; its share of its baseline is the baseline's time over its own
within a round, the median and range of the rounds; its scaling efficiency is its rows a second at
N over N times its rows a second at N = 1, from the medians, with the range of the rounds'.

| Case | Time a run | Rows a second | Share of its baseline | Scaling efficiency | Its baseline's |
|---|---|---|---|---|---|
| `append/1000000/once` | 3.120 s (3.020–3.178 s) | 321 k | 27 % (27–29 %) | | |
| `bare-copy/1000000` | 0.855 s (0.805–0.910 s) | 1.17 M | | | |
| `parallel/tables/1` | 3.187 s (3.144–3.250 s) | 314 k | 27 % (27–28 %) | | |
| `parallel/tables/2` | 2.388 s (2.371–2.563 s) | 419 k | 21 % (21–23 %) | 0.67 (0.63–0.67) | 0.81 |
| `parallel/tables/4` | 2.037 s (2.008–2.086 s) | 491 k | 16 % (16–17 %) | 0.39 (0.39–0.40) | 0.65 |
| `parallel/tables/8` | 1.995 s (1.850–2.022 s) | 501 k | 11 % (11–12 %) | 0.20 (0.20–0.22) | 0.49 |
| `parallel/writers/1` | 3.199 s (3.191–3.237 s) | 313 k | 28 % (28 %) | | |
| `parallel/writers/2` | 2.604 s (2.587–2.619 s) | 384 k | 21 % (20–21 %) | 0.61 (0.61–0.62) | 0.83 |
| `parallel/writers/4` | 2.128 s (2.066–2.161 s) | 470 k | 16 % (16–17 %) | 0.38 (0.37–0.39) | 0.64 |
| `parallel/writers/8` | 1.884 s (1.860–1.993 s) | 531 k | 12 % (12 %) | 0.21 (0.20–0.21) | 0.48 |
| `parallel/pipelines/1` | 3.272 s (3.247–3.273 s) | 306 k | 26 % (26–27 %) | | |
| `parallel/pipelines/2` | 2.322 s (2.296–2.422 s) | 431 k | 23 % (21–23 %) | 0.70 (0.68–0.71) | 0.81 |
| `parallel/pipelines/4` | 1.573 s (1.564–1.628 s) | 636 k | 21 % (21 %) | 0.52 (0.50–0.52) | 0.65 |
| `parallel/pipelines/8` | 1.632 s (1.625–1.743 s) | 613 k | 14 % (13–14 %) | 0.25 (0.23–0.25) | 0.49 |
| `bare-copy/tables/1` | 0.866 s (0.859–0.881 s) | 1.16 M | | | |
| `bare-copy/tables/2` | 0.534 s (0.492–0.545 s) | 1.87 M | | 0.81 (0.81–0.87) | |
| `bare-copy/tables/4` | 0.334 s (0.328–0.347 s) | 2.99 M | | 0.65 (0.63–0.65) | |
| `bare-copy/tables/8` | 0.221 s (0.220–0.232 s) | 4.53 M | | 0.49 (0.47–0.49) | |
| `bare-copy/one-table/1` | 0.893 s (0.879–0.904 s) | 1.12 M | | | |
| `bare-copy/one-table/2` | 0.538 s (0.529–0.539 s) | 1.86 M | | 0.83 (0.82–0.86) | |
| `bare-copy/one-table/4` | 0.350 s (0.339–0.371 s) | 2.86 M | | 0.64 (0.60–0.67) | |
| `bare-copy/one-table/8` | 0.233 s (0.231–0.235 s) | 4.29 M | | 0.48 (0.47–0.49) | |

**The parts of each run**, each the median of the three rounds' medians with their range; for
several pipelines the setup and the commit are the longest among them and the staging is their
span.

| Case | Setup | Staging | Commit |
|---|---|---|---|
| `parallel/tables/1` | 44 ms (43–46 ms) | 1.971 s (1.911–1.996 s) | 1.172 s (1.171–1.202 s) |
| `parallel/tables/2` | 56 ms (54–58 ms) | 1.155 s (1.148–1.253 s) | 1.175 s (1.148–1.241 s) |
| `parallel/tables/4` | 76 ms (73–78 ms) | 0.798 s (0.783–0.839 s) | 1.155 s (1.138–1.177 s) |
| `parallel/tables/8` | 126 ms (124–127 ms) | 0.611 s (0.608–0.670 s) | 1.120 s (1.115–1.137 s) |
| `parallel/writers/1` | 44 ms (44–47 ms) | 1.991 s (1.970–1.999 s) | 1.185 s (1.169–1.196 s) |
| `parallel/writers/2` | 51 ms (45–54 ms) | 1.353 s (1.327–1.362 s) | 1.172 s (1.172–1.179 s) |
| `parallel/writers/4` | 52 ms (46–52 ms) | 0.903 s (0.895–0.923 s) | 1.164 s (1.141–1.174 s) |
| `parallel/writers/8` | 52 ms (52–55 ms) | 0.694 s (0.684–0.728 s) | 1.120 s (1.113–1.123 s) |
| `parallel/pipelines/1` | 44 ms (43–45 ms) | 2.042 s (2.038–2.042 s) | 1.168 s (1.160–1.176 s) |
| `parallel/pipelines/2` | 84 ms (82–85 ms) | 1.174 s (1.170–1.206 s) | 1.062 s (1.060–1.078 s) |
| `parallel/pipelines/4` | 167 ms (160–170 ms) | 0.817 s (0.798–0.829 s) | 0.640 s (0.633–0.652 s) |
| `parallel/pipelines/8` | 322 ms (321–326 ms) | 0.712 s (0.707–0.731 s) | 0.768 s (0.759–0.813 s) |

**Memory, WAL and the bench's CPU.** The server's figure is the most anonymous and shared memory
its container held in any 10 ms sample of any run of the case; the WAL is a run's, the same in
every round; the CPU is the bench process's during a run, in ticks of 10 ms, the median and range
of the rounds; the resident set is the bench process's peak since the case began, the most of the
rounds.

| Case | Server's peak | WAL a run | Bench CPU a run | Bench's peak resident set |
|---|---|---|---|---|
| `append/1000000/once` | 0.37 GiB | 0.41 GiB | 0.17 s (0.17 s) | 0.13 GiB |
| `bare-copy/1000000` | 0.36 GiB | 0.11 GiB | 0.04 s (0.03–0.04 s) | 0.26 GiB |
| `parallel/tables/1`, `/2`, `/4`, `/8` | 0.84, 0.84, 0.84, 0.86 GiB | 0.41 GiB | 0.16, 0.17, 0.19, 0.22 s | 0.31, 0.33, 0.34, 0.37 GiB |
| `parallel/writers/1`, `/2`, `/4`, `/8` | 0.83, 0.85, 0.84, 0.86 GiB | 0.41 GiB | 0.16, 0.17, 0.17, 0.18 s | 0.32, 0.34, 0.40, 0.42 GiB |
| `parallel/pipelines/1`, `/2`, `/4`, `/8` | 0.84, 0.85, 0.85, 0.88 GiB | 0.41 GiB | 0.16, 0.17, 0.19, 0.22 s | 0.39, 0.39, 0.40, 0.40 GiB |
| `bare-copy/tables/1`, `/2`, `/4`, `/8` | 0.83, 0.83, 0.84, 0.85 GiB | 0.11 GiB | 0.04, 0.04, 0.05, 0.06 s | 0.44, 0.44, 0.40, 0.36 GiB |
| `bare-copy/one-table/1`, `/2`, `/4`, `/8` | 0.83, 0.83, 0.84, 0.85 GiB | 0.11 GiB | 0.04, 0.04, 0.05, 0.07 s | 0.53, 0.53, 0.47, 0.44 GiB |

- No case came near a limit. The server held at most 0.88 GiB of its 6 GiB, `parallel/pipelines/8`,
  against the 3 GiB at which a round stops, and 0.36 GiB at least. It never met its limit while a
  case ran, and nothing was killed. The bench process peaked at 0.53 GiB, against the 2 GiB at
  which a round stops. The model of memory the first run was planned on, about 1.3–1.5 GiB for the
  server and under 1 GiB for the bench, was an upper bound above what the cases held.
- **The server's peaks are about twice the first run's**, 0.83–0.88 GiB against 0.37–0.45 GiB, from
  the order of the cases, not from these cases themselves: the server is one a round, and here
  these cases ran after the merge, the upsert and the changes. Every case from the merge on held
  0.82 GiB or more, every case before it 0.38 GiB or less, which reads as the shared buffers those
  cases filled, of the server's 1 GB, staying held. The bench's peak resident set rose in the same
  rounds, to 0.31–0.53 GiB from the first run's 0.17–0.41 GiB.
- Every destination run wrote 0.41 GiB of WAL, and every bare run 0.11 GiB, at every N; no run
  saw a checkpoint.
- The bench's CPU is 0.16–0.23 s a run, each case's within 0.01 s over the rounds, against runs
  of 1.5 s or more, so its four workers did not bound any case.

### The rules, as written before the run

Each compares figures of the same rounds, at the same engine commit and staging index, a case's
figure the median of its rounds.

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

### The verdicts

All are read at the engine's pin `bbf19fcfa` and the B-tree staging index above, from the rounds
at `c48f2c1`; where a verdict differs from the first run's, at `d1ef9c1ca`, that run's figures
stand beside it.

- **Scaling efficiency.** Below the baselines' at every N:
  - at N = 4, `tables` 0.39 against 0.65, `writers` 0.38 against 0.64, `pipelines` 0.52 against
    0.65;
  - at N = 8, 0.20, 0.21 and 0.25 against 0.49, 0.48 and 0.49.

  That is as the rules expect, since a case's commit and setup do not scale.
- **The commit, independent of N: holds at N = 2 and 4, not at N = 8.**
  - At N = 8 the range of the commit's rounds is apart from N = 1's for both cases: `tables`
    1.115–1.137 s against 1.171–1.202 s, `writers` 1.113–1.123 s against 1.169–1.196 s. Every round
    at N = 8 is shorter than every round at N = 1, so no one round decides it. At N = 2 and 4 the
    ranges overlap.
  - The commit at N = 8 is shorter, not longer: by 52 ms and 65 ms at the median, 4–6 %. The
    medians fall a little with N: `tables` 1.172, 1.175, 1.155 and 1.120 s; `writers` 1.185, 1.172,
    1.164 and 1.120 s.
  - The first run called this rule inconclusive: every overlap there rested on its round 3, whose
    late load widened the ranges (R106). These rounds' commit ranges are at most 0.09 s wide, and
    they answer it.
  - By the rule, the commit is examined before any rule above is applied. That examination is
    owed: this record does not show what shortens the commit of eight table writers' rows. The
    verdicts below compare N = 4 with N = 1, or with N = 4, where the commit's ranges overlap; they
    are given with the examination open.
  - That a commit runs on one backend rests on the plan above, which has no `Gather`; that part
    holds.
- **Spreading one partition's writes (G2): passes.**
  - `parallel/writers/4` moves 470 k rows a second against `parallel/writers/1`'s 313 k, 1.50
    times, the ranges of their rounds apart (2.066–2.161 s against 3.191–3.237 s).
  - Within each round the ratio is 1.52, 1.55 and 1.48; the first run's median was 1.48.
  - The gain is the staging: 1.991 s at N = 1 against 0.903 s at N = 4, four table writers
    flushing into one staging table and its B-tree. The commit stays as long, 1.164 s against
    1.185 s, the ranges overlapping.
  - By the rule, the engine may be asked to spread a partition's writes (G2), with these figures,
    read at this pin and staging index, and the commit's examination owed. Filing is the owner's.
  - The destination's own split of a flush over several connections waits on the engine's answer.
- **Several pipelines as the documented fast way: not met.**
  - `parallel/pipelines/4` moves 636 k rows a second against `parallel/tables/4`'s 491 k, 1.29
    times, below the rule's 1.5. Their ranges are apart: 1.564–1.628 s against 2.008–2.086 s.
  - Within the rounds the ratio was 1.29, 1.28 and 1.28. The first run's rounds gave 1.52, 1.31 and
    1.04, its round 3 under load; these rounds give none near 1.5.
  - The user's guide does not document several pipelines as the way to load fast on these
    figures.
- **Profiling by wait events: no case needs it.**
  - At N = 4, staging scales:
    - `tables` 2.47 times (1.971 s over 0.798 s), against its baseline's 2.59;
    - `writers` 2.20 times (1.991 s over 0.903 s), against its baseline's 2.55;
    - `pipelines` 2.50 times (2.042 s over 0.817 s), against its baseline's 2.59.
  - None scales under half its baseline's figure.
  - Each baseline's figure is above 2, so the rig is not examined first.

### Reading the figures

**One pipeline is bounded by its commit.**
- A pipeline's commit publishes every table it staged in one transaction, on its session's one
  connection and one backend. It took 1.12–1.19 s of a million rows (the medians, 1.11–1.24 s over
  the rounds), whatever the number of tables or table writers, a little less at N = 8.
- Staging scales with them, from about 2.0 s at N = 1 to 0.61 s for `parallel/tables/8`. But the
  fastest round of one pipeline still took 1.850 s. The best median, `parallel/writers/8`, moved
  531 k rows a second: about 1.7 times `parallel/writers/1` and 45 % of a bare `COPY`.
- With staging free, a commit of 1.12–1.19 s and a setup of 0.04–0.13 s bound one pipeline near
  0.76–0.86 M rows a second at this pin and index.

**Several pipelines, each with its own commit, are bounded by their sessions opening in turn and,
from four to eight, by their commits at once.**
- Four pipelines' commits ran at once, the longest 0.640 s, about half of one pipeline's.
- `parallel/pipelines/4` moved 636 k rows a second: the best median of the cases, and above every
  case of one pipeline. Its round 2 took 1.564 s, 639 k rows a second, the best round of any case.
- Eight did no better: 613 k. Their setup, the longest among them, grew about 40 ms a pipeline,
  44, 84, 167 and 322 ms at N = 1, 2, 4 and 8, as their sessions open and create in turn under the
  schema's lock. Their longest commit grew too, from four's 0.640 s to 0.768 s, by about as much as
  the setup did.
- A pipeline is atomic only within itself, so this speed comes at the cost of one commit across the
  tables.

**The bound is the destination's, not the server's.** A bare `COPY` of the same rows into eight
tables at once, `bare-copy/tables/8`, took 0.221 s (0.220–0.232 s), 4.5 M rows a second, on the
same eight cores of the server: seven times the destination's best median, 636 k. So what holds
the destination near 0.6 M rows a second is its own work, its commit and its opening above all,
not the server's hardware.

**What this does not show:**
- **The engine's routing.** These cases drive the destination's API, so the engine's routing of
  writes to its writers (G1), which today sends streams of one partition each to every other
  writer, is not shown. The case that runs the engine's own runtime is Task 21b, owed.
- **N = 8.** It overstates what the engine gives on four cores, as the method says.
