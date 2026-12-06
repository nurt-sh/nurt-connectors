# The Postgres destination's performance

How fast the Postgres destination loads rows, beside Postgres doing the same work by hand, and
where its time goes. Every figure names the commit it was measured at.

## Abstract

The cases load a million rows of ten mixed columns into a Postgres 18 server on the same laptop,
`fsync` on. The rows are appended at one commit and at a commit every 10 000 rows, beside one
binary `COPY` of them; merged by key into a table of a million, beside `INSERT … ON CONFLICT` from
a staging table; and, as a thousand changes, committed into a change stream's table of a million,
which has no bare baseline. The million rows are also appended by one to eight tables, table
writers or pipelines at once, beside as many `COPY`s at once. The cases that commit often run
again behind a proxy that holds each message as a network would.

The figures are of the destination at commit `c48f2c1`, the engine at `bbf19fcfa`: the median of
three rounds.

| Case | Time a run | Share of its baseline | What it means |
|---|---|---|---|
| `append/1000000/once` | 3.120 s | 27 % of a bare `COPY` | Staging writes each row twice, deletes it once and indexes it on the way, so an append moves about a quarter of what `COPY` moves |
| `append/1000000/10000` | 4.559 s | 19 % | A hundred commits cost 1.4 s more than one: each cycle waits twice for the disk, about 6 ms a `COMMIT` by a profile of earlier code |
| `merge/1000000` | 6.353 s | 82 % of an upsert | A merge costs about what Postgres's own upsert costs |
| `changes/1000/hard`, `/soft` | 0.101 s, 0.114 s | | A thousand changes commit into a million rows in a tenth of a second |
| `parallel/pipelines/4` | 1.573 s | 21 % of four `COPY`s | Four pipelines at once move 636 k rows a second, the most of any case; one pipeline is bounded near 0.8 M by its one commit |
| `append/1000000/10000` behind 3.5 ms a round trip | 10.003 s | | The run pays 5.5 s more, at most 55 ms a cycle of a flush and a commit, whose 12 round trips are 42 ms of it |

Both appends miss the plan's bar of half a bare `COPY`; [Limits and open
questions](#limits-and-open-questions) says why, and what is open. The destination at main gives
every table it creates a replica identity, which the measured commit did not: no figure here
measures it ([Method](#method)).

## The system under test

What the destination does, as far as it bears on time. The
[guide](../connectors/postgres/destination.md) and the decision records hold the rest.

- **Staging by binary `COPY`.** A table writer buffers its batches and stages them at its flush,
  in one transaction on a connection of the destination's pool, which holds at most `writers`
  connections, eight by default. The flush locks the staging table, reads the table's owner
  record and the columns of the table and of its staging table, and checks every value against
  its column before a byte is sent. It then streams the rows by `COPY … FROM STDIN (FORMAT
  binary)` into the staging table beside the table, each row led by four fields: the pipeline,
  epoch, segment and generation that staged it. The encoder writes Arrow's arrays straight into
  Postgres's binary form, in messages of 1 MiB
  ([ADR 0005](../adr/0005-staging-by-binary-copy-through-stage-bulk.md)).
- **The staging table's index.** While a table appends, the engine's planner indexes its staging
  table by when its rows were staged, a B-tree of `(_nurt_epoch, _nurt_segment)`: every staged
  row is inserted into it, and a commit finds its rows by it. A dialect cannot choose its kind.
  The figures below were measured with a B-tree of `(_nurt_pipeline, _nurt_epoch,
  _nurt_segment)` ([Method](#method)). A keyed table and its staging are indexed by the key
  instead. A session makes a table's indexes once
  ([ADR 0004](../adr/0004-a-session-owns-one-connection-and-writers-share-a-pool.md)).
- **A commit's statements.** A commit is one transaction on the session's own connection, at
  `READ COMMITTED`, with `synchronous_commit` at least `on`. It reads the fence row and what the
  session staged, then each table's owner record and the columns of the table and its staging
  table, then publishes every table, writes the pipeline's state, forgets its segments and lands
  its receipt. What publishes a table depends on its write mode:
  - an append inserts the staged rows into the table by `INSERT … SELECT`, which finds them by
    the staging index, then deletes them from staging;
  - a merge deletes the table's rows of each key the commit holds, inserts each key's newest
    staged row, and deletes the staged rows;
  - a change stream's commit computes each changed key's row, in one statement that reads the
    table by key, its tombstones and the staged rows and joins nothing it computes with anything
    else it computes, and writes it into staging
    ([the engine's planner](https://github.com/nurt-sh/nurt/blob/48f716480661ca770b3518cb24734286aad13a2b/crates/nurt-connector/src/sqlgen/publish/changes.rs)).
    Where its deletes mark rows, a second statement computes the rows a truncate marks. The
    statements after them move rows.

  So every row is written twice and deleted once: the staging design of the engine's
  [ADR 0006](https://github.com/nurt-sh/nurt/blob/48f716480661ca770b3518cb24734286aad13a2b/docs/adr/0006-sql-and-file-connectors.md).
  A commit publishes all its tables in one transaction, on one connection and one backend.
- **Analyze.** A commit that staged rows into a table that merges runs `ANALYZE` on that table's
  staging, in its transaction, before it publishes, so Postgres plans the publish from the rows
  the commit staged ([ADR 0006](../adr/0006-a-merging-commit-analyzes-its-staging.md)). An
  append's staging is never analyzed: its publish reads the staged rows once, by the index. A
  change stream's statements after its computation read rows the computation wrote after the
  analysis.
- **Statements kept prepared, and sent in flights.** A connection keeps prepared the statements
  whose text is the same from one use to the next, whose plan reads no statistics and whose
  values are the destination's own, and runs them by name. A transaction's statements that do not
  read one another's answers are sent at once, in one round trip
  ([ADR 0008](../adr/0008-statements-kept-prepared-and-sent-in-flights.md)).
  - A flush whose batches share their columns takes six round trips: the pool's check of its idle
    connection; `START`; the lock with the owner and column reads; the `COPY`'s start; its data,
    its end and each segment's record; and `COMMIT`. Each further run of batches of other
    columns, staged by a `COPY` of its own, takes at least two more.
  - A commit that drops, swaps and abandons nothing takes six, however many tables it publishes:
    `START`; the commit made durable, the pipeline's lock, the fence row and what was staged;
    every table's owner and columns; the publish's statements prepared; the `ANALYZE` of what
    merges, the publish, the state, the segments forgotten and the receipt; and `COMMIT`. The
    `ANALYZE` rides in the publish's round trip.
  - An open takes 69 round trips on the connection it dials, past its login, its discard of what
    an older session staged included, for a pipeline that owns three tables.

  A test counts each through a proxy
  ([`trips.rs`](../../crates/nurt-connector-postgres/tests/it/trips.rs)). No test counts a
  table writer's open, or a change stream's flush and commit.
- **JIT off.** Each connection turns Postgres's JIT off
  ([Connections](../connectors/postgres/destination.md#connections)).
- **Replica identity.** Every table the destination creates is given `REPLICA IDENTITY FULL` in
  the transaction that creates it. At `wal_level = replica`, the image's default and the bench
  server's, that costs nothing. At `logical`, Postgres logs the whole old row of each row deleted
  from or updated in such a table: each staged row once more, as the commit that publishes it
  empties staging ([Publications](../connectors/postgres/destination.md#publications)). An open
  first reads the tables of the schema without an identity, in one query; where there are none,
  that read is all it does.

## Method

- **Code.** The figures of [Results](#results), [Loading at once](#loading-at-once) and
  [Behind a network's latency](#behind-a-networks-latency) are of the destination at `c48f2c1`,
  the engine at `bbf19fcfa`, measured on 2026-12-05. The profiles of
  [Where the time goes](#where-the-time-goes) are of `264aa99`, the engine at `d1ef9c1ca`, as that
  section says. The system above is main's. Against `c48f2c1`, main gives each table it creates
  its replica identity, and its opens, a session's and a table writer's, differ in what they read
  of identities and publications; its engine, at `48f716480`, differs from `bbf19fcfa` in giving
  tables an identity, in indexing a staging by epoch and segment rather than by who staged it,
  and in planning a commit's removal of what it published from staging apart from its publish,
  which main runs as a delete once every table is published. A flush and a commit send as many
  statements, in the same round trips, at both. Nothing here measures main's code.
- **Rows.** The engine's passthrough bench's ten mixed columns, three 64-bit integers, two floats,
  two short strings, a timestamp, a boolean and a 32-bit integer, named, typed and valued as the
  engine's fixtures make them and built through `nurt-testkit`, with the columns the engine adds
  to each row it hands a destination: `_nurt_load_epoch`, `_nurt_loaded_at`, and `_nurt_seq`
  where the table merges. Batches of 10 000 rows for the appends and 50 000 for the merge, each
  batch a segment, as in the engine's
  [SQLite record](https://github.com/nurt-sh/nurt/blob/48f716480661ca770b3518cb24734286aad13a2b/docs/perf/sqlite.md).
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
  appends, the creation of its table, its staging table, its index and the destination's catalog.
  A baseline from its transaction's start to its commit's answer, its client connected, its table
  made and its bytes encoded before its timer starts: the table's creation is milliseconds
  against seconds. The destination's `COPY` carries four more fields a row than the baselines'
  does. Both reach the server in the clear, as the same role, at the port its container publishes
  on the loopback; directly, except in [Behind a network's latency](#behind-a-networks-latency).
  A `pgbench` probe on this machine timed a statement's round trip at 0.026–0.045 ms through
  Docker's proxy of that port, and 0.012–0.018 ms to the container directly, so a cycle's 12
  round trips cost well under a millisecond here.
- **Preparation.** Each case's start is made once a round, then vacuumed and analyzed as the
  server's superuser (`VACUUM ANALYZE` of its database), and each run loads into a copy of it
  (`CREATE DATABASE … TEMPLATE … STRATEGY FILE_COPY`) after a `CHECKPOINT`. The merge's table is
  the destination's own merge of a million rows into an empty table, in one commit. The changes'
  table is created by the destination, which readies its staging table, its tombstones table and
  their key indexes; its million rows, those a merge of their inserts would leave, are copied in
  bare, since a change stream's first load is not what these cases measure. So the table a merge
  or the changes go into holds the statistics autovacuum would take of it, which the destination
  never takes itself, beside an empty staging table. Autovacuum runs as the server's defaults
  have it, on the copies too. The timed run prints this preparation beside the server's settings.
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
  on a named Docker volume on the host's disk, removed with the server after each round. Its
  container has a memory limit of 6 GiB.
- **Machine.** An Intel Core Ultra X7 358H, one thread a core: four performance cores (CPUs 0–3,
  up to 4.7–4.8 GHz), eight efficient cores (4–11, up to 3.7 GHz) and four low-power efficient
  cores (12–15, up to 3.3 GHz, without L3 cache); 31 GiB of memory; an XPG MARS 970 PLUS NVMe disk
  of 2 TB, encrypted by LUKS, with btrfs (`compress=zstd:3`) under Docker's data root and so under
  the server's volume; Linux 7.2.15 (Omarchy); Docker 29.9.2 (overlayfs, cgroup v2); rustc 1.98.1;
  mains power. Governor `powersave` with energy preference `balance_performance` on every CPU.
- **Running.** `just bench destination 0-3 "" 4-11`: the bench's process on the four performance
  cores, as the engine's records run, and the server's container on the eight efficient cores
  (`--cpuset-cpus 4-11`), the four low-power cores left to the rest of the machine. Release
  profile, `lto = "fat"`, `codegen-units = 1`. Criterion, ten samples of one run each after one
  warm-up run. Three rounds, each running every case, those of [Loading at once](#loading-at-once)
  after the others, on one server a round. A script outside the repository built the bench before
  them, and started each round once the one-minute load average had stayed under 1.0 for 30 s;
  no limit was raised. Every run loads beside the readings [Loading at once](#loading-at-once)
  names.
- **Load.** The one-, five- and fifteen-minute load averages were 0.57, 2.65 and 4.58; 0.61, 1.84
  and 2.89; and 0.80, 1.85 and 2.30 as the three rounds started, and the one-minute 3.04, 2.83 and
  4.02 as they ended. A load average counts the bench's own work, its server's among it, as it
  counts other work's, so this paper cannot tell them apart within a round.
- **Reading.** A case's figure in a round is the median of its ten timed runs, which the bench
  prints. Its figure here is the median of its three rounds' figures, with their range; its
  rounds within ±3 % are those within 3 % of that median; its rows a second are a million over
  that median. Its share of its baseline is its baseline's time over its own within a round: the
  median and range of the three rounds' shares.

## Results

The destination at `c48f2c1`, the engine at `bbf19fcfa`, the machine and server above,
2026-12-05.

| Case | Time a run | Rounds within ±3 % | Rows a second | Share of its baseline |
|---|---|---|---|---|
| `append/1000000/once` | 3.120 s (3.020–3.178 s) | 2 of 3 | 321 k | 27.4 % (26.7–28.6 %) |
| `append/1000000/10000` | 4.559 s (4.217–4.600 s) | 2 of 3 | 219 k | 19.1 % (18.8–19.8 %) |
| `bare-copy/1000000` | 0.855 s (0.805–0.910 s) | 1 of 3 | 1.17 M | |
| `merge/1000000` | 6.353 s (6.151–6.463 s) | 2 of 3 | 157 k | 82.1 % (81.0–84.5 %) |
| `bare-upsert/1000000` | 5.217 s (5.197–5.238 s) | 3 of 3 | 192 k | |
| `changes/1000/hard` | 0.101 s (0.098–0.145 s) | 2 of 3 | 9.9 k | None |
| `changes/1000/soft` | 0.114 s (0.111–0.115 s) | 3 of 3 | 8.8 k | None |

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
- **The merge plans alike from run to run.** Its ten runs did not fall into two plans: criterion's
  intervals were 6.29–6.41 s, 6.32–6.50 s and 6.09–6.23 s. Its commit analyzes its staging before
  it publishes, so its plan does not wait on autovacuum.
- **The server runs on the efficient cores.** An unmeasured run of `bare-copy/1000000` at
  `264aa99`, with the server's container on every CPU, took 0.55 s, against 0.81–0.91 s here.
- **Beside SQLite.** The engine's SQLite destination, whose commits empty a staging that holds
  only their rows, takes 1.74 s and 2.92 s for the two appends, and 8.48 s, in one round, for the
  merge at the code of `48f716480`
  ([its record](https://github.com/nurt-sh/nurt/blob/48f716480661ca770b3518cb24734286aad13a2b/docs/perf/sqlite.md)),
  in the engine's process on the performance cores, where this paper's server runs apart on the
  efficient cores, both at energy preference `balance_performance`. That record holds no change
  stream: nothing of SQLite's stands beside `changes/1000`.

## Where the time goes

The profiles were taken at `264aa99`, the engine at `d1ef9c1ca` (run as `d8cb83c`, a commit
outside main whose bench and destination are `264aa99`'s). Each case was profiled over one to
five runs with every statement's duration logged (`log_min_duration_statement = 0`, set on the
bench server once it started) and `perf record` of the bench's process. Each part of the staging
was also timed alone, by a `COPY` from a file the server reads, on a server started as the
bench's is ([Reproducing](#reproducing)). Those runs were for the profiles: none is among the
measured rounds.

That code prepared each statement for its one use, awaited each answer before it sent the next
statement, and ran with JIT on. The parts below are the server's work of statements main sends
alike; nothing that rests on round trips, on the CPU between statements or on JIT is taken from
those profiles.

### An append

**`append/1000000/once`, 3.09 s a run in its profile**, 3.120 s measured at `c48f2c1`.

| Part | A run | Whose |
|---|---|---|
| `COPY` of the million rows into the staging table | 1.77 s | |
| of which the bare `COPY` of the same rows (file `COPY`, 0.72–0.74 s) | 0.73 s | Postgres |
| of which the four staging fields (file `COPY` without the index, 0.87–0.92 s) | about 0.15 s | the staging design |
| of which the staging table's index by who staged its rows (file `COPY` with it, 1.68–1.83 s) | about 0.85 s | the engine's planner, `sqlgen` |
| `INSERT … SELECT` of the staged rows into the table | 0.87 s | the staging design, about 0.1 s of it the index's (file probe: 0.78–0.89 s with it, 0.73–0.74 s without) |
| `DELETE` of them from the staging table | 0.32 s | the staging design |
| Commits, the catalog, the table's creation | about 0.1 s | |
| The server waiting on the bench's process between statements | about 0.1 s | the destination |

- **The staging design holds an append near 40 % of a bare `COPY`.** A commit publishes what a
  table writer staged, in its own transaction, so every row is written twice and deleted once.
  Without the index and with nothing of the destination's own, the parts above still add to about
  2.1 s, about 40 % of the bare `COPY`. The staging index takes the append from there to about a
  quarter.
- **The publish's two statements are the faster form.** Copying the staged rows and deleting them
  in one statement (`WITH moved AS (DELETE … RETURNING …) INSERT … SELECT … FROM moved`) took
  1.38–1.49 s, against about 1.1 s for the two.
- **The server is what the `COPY` waits on.** The bench's process spent at most about 0.2 s of CPU
  a run (1.33 s over its whole profiled process, rows built and five runs), as much checking that
  each value is one the table stores (`storable`, a pass over every batch before anything is
  sent) as encoding it, 18 % of its samples each. The encoding runs while the server copies, and
  the same rows from a file take as long. At `c48f2c1` the bench took 0.17 s of CPU a run.

**`append/1000000/10000`** is a hundred cycles of a flush and a commit, each a transaction of
its own. On the bench's server, whose `synchronous_commit` is `on`, each `COMMIT` waits for its
WAL to reach the disk. A commit holds itself to that whatever the server's setting; a flush takes
the server's. In the profile at `264aa99`, a run's 204 `COMMIT`s took 1.24 s, about 6 ms each on
this disk. At `c48f2c1` the append took 1.44 s more than the one-commit append, about 14.5 ms more
a cycle, of which the cycle's two `COMMIT`s are about 12 ms. No profile of the measured code
splits the rest: the cycle's 12 round trips, the reads of each table's owner and columns at every
flush and commit, each publish's scan of the index, and the bench's CPU, 0.37 s a run against
0.17 s at one commit. A flush and a commit read the owner and columns again because a table can be
dropped and claimed by another pipeline, or widened, since its table writer opened.

### A merge

**`merge/1000000`, 6.34 s a run in its profile**, 6.353 s measured at `c48f2c1`.

| Part | A run |
|---|---|
| `COPY` of the million rows into the staging table | 2.58 s |
| `INSERT` of each key's newest staged row | 2.49 s |
| `DELETE` of the table's rows whose keys the commit holds | 0.45 s |
| `DELETE` of the staged rows | 0.34 s |
| `ANALYZE` of the staging table | 0.31 s |

Its baseline, `bare-upsert/1000000`, spends 4.35 s in `INSERT … ON CONFLICT` and 0.84 s in its
`COPY`. The merge's `COPY` into a staging table indexed by key, with four more fields a row,
takes three times the upsert's; its publish takes less than the upsert's `INSERT … ON CONFLICT`,
3.28 s against 4.35 s. The `ANALYZE`, 0.31 s, is what a plan that does not wait on autovacuum
costs.

### A change stream

`changes/1000/hard` and `changes/1000/soft` took 0.101 s and 0.114 s at `c48f2c1`: a session's
open, one flush of a thousand changes and one commit. No profile of that code was taken. Behind
round trips of about 3.5 ms, each took about 0.4 s more, four and a half times as long in all
([Behind a network's latency](#behind-a-networks-latency)): behind a network, a load of this size
costs mostly round trips. Where the computation's time goes, and how it grows with a
commit's changes and its table's rows, is not measured.

## Loading at once

How loading scales when several tables, table writers or pipelines load at once, beside as many
bare `COPY`s at once. Each case appends the million rows of `append/1000000/once` in N shares at
once, N = 1, 2, 4 and 8, share `k` holding every N-th batch from the `k`-th, each pipeline
committing once. The bench's module doc holds the whole method.

The figures are of the three rounds of [Results](#results), at `c48f2c1`, the engine at
`bbf19fcfa`. In each round these cases ran last, after the merge, the upsert and the changes, on
the same server. The staging index was the one the bench printed for every destination case:
`CREATE INDEX … ON _nurt_staging__<table> USING btree (_nurt_pipeline, _nurt_epoch,
_nurt_segment)`.

### The cases

| Case | What a run times | Baseline |
|---|---|---|
| `parallel/tables/N` | One session creates a table of each share and opens a table writer of each, in turn; each table writer writes and flushes on a task of its own, all at once; one commit | `bare-copy/tables/N` |
| `parallel/writers/N` | The same into one table: a table writer of each share | `bare-copy/one-table/N` |
| `parallel/pipelines/N` | N pipelines at once, each with its own destination, session, table and table writer, none waiting for another | `bare-copy/tables/N` |
| `bare-copy/tables/N` | N clients, each one transaction with one binary `COPY` of its share into a plain table of its own, all at once, connected and their tables made before the timer | |
| `bare-copy/one-table/N` | The same into one plain table | |

- **What they show, and do not.** The destination is driven through its API with the concurrency
  the engine gives it, a task a table writer, so these cases measure the destination and
  Postgres. They do not show how the engine routes writes to its writers. The engine sends the
  writes of the partition at place `p` to table `t` through writer `(p + t) mod W`, so a stream
  `i` of one partition writes through writer `2i mod W`; W = 4 on the four performance cores, so
  `parallel/tables/4` measures what the engine gives once streams take a writer each. At N = 8 the
  cases overstate what the engine gives on four cores either way: with W = 4 it flushes at most
  four table writers at once, and a stream of eight partitions shares four table writers, so
  `parallel/tables/8` and `parallel/writers/8` are what it gives only where a pipeline sets its
  writers to eight or the host has eight cores. The bench's runtime, which checks and encodes
  each flush's rows, has four workers on the performance cores, where the engine's runtime in
  process has two there.
- **Readings.** Each case prints its setup, staging and commit apart. For several pipelines the
  setup and the commit are each the longest among them, and the staging is the span from the
  first pipeline's end of setup to the last one's last flush; the parts overlap. Each table
  writer's first flush dials its pooled connection inside the staging, where the bare clients
  connect before their time. Every case prints the WAL and checkpoints of a run, the bench's CPU
  time, the most anonymous and shared memory the server's container held, its memory events, and
  the bench process's peak resident set. Each destination case prints its staging table's
  indexes.
- **The rig.** Every run, those of [Results](#results) too, loads beside a 10 ms sampler of the
  server's memory, a task of the bench's runtime reading the cgroup's files, and an idle admin
  connection on the run's database, which reads the WAL before and after. Their cost is not
  measured: by reasoning, the sampler takes well under 1 % of one core. These cases compare N > 1
  only with N = 1 of the same rounds.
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

### Figures

Each case's figure is the median of the three rounds' medians, with their range; its rows a
second are a million over that median; its share of its baseline is the baseline's time over its
own within a round, the median and range of the rounds; its scaling efficiency is its rows a
second at N over N times its rows a second at N = 1, from the medians, with the range of the
rounds'.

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

Of these cases' 60 rounds, 11 fall outside ±3 % of their case's median, by 3.2–7.8 %: three each
in rounds 1 and 2, and five in round 3, all slower: `parallel/tables/2` by 7.3 %,
`parallel/pipelines/2` and `/4` by 4.3 % and 3.5 %, and `bare-copy/tables/4` and `/8` by 3.9 % and
5.2 %. Round 3 ended at the highest one-minute load of the three, 4.02, while its
`parallel/writers/N` and `parallel/pipelines/8` held. The widest range of a destination case is
`parallel/tables/8`'s, 9 % from its fastest round to its slowest.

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

- **No case came near a limit.** The server held at most 0.88 GiB of its 6 GiB,
  `parallel/pipelines/8`, against the 3 GiB at which a round stops, and 0.36 GiB at least. It
  never met its limit while a case ran, and nothing was killed. The bench process peaked at
  0.53 GiB, against the 2 GiB at which a round stops. The model of memory the guard rests on,
  about 1.3–1.5 GiB for the server and under 1 GiB for the bench, bounds what the cases held from
  above.
- **The server's peak follows the order of the cases.** Every case from the merge on held 0.82 GiB
  or more, every case before it 0.38 GiB or less, which reads as the shared buffers those cases
  filled, of the server's 1 GB, staying held: the server is one a round, and these cases ran after
  the merge, the upsert and the changes.
- Every destination run wrote 0.41 GiB of WAL, and every bare run 0.11 GiB, at every N; no run
  saw a checkpoint.
- The bench's CPU is 0.16–0.23 s a run, each case's within 0.01 s over the rounds, against runs
  of 1.5 s or more, so its four workers did not bound any case.

### The rules

Written before any of these cases ran, and read here as written. Each compares figures of the
same rounds, at the same engine commit and staging index, a case's figure the median of its
rounds.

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

All are read at the engine's `bbf19fcfa` and the B-tree staging index above, from the rounds at
`c48f2c1`.

- **Scaling efficiency is below the baselines' at every N.**
  - At N = 4, `tables` 0.39 against 0.65, `writers` 0.38 against 0.64, `pipelines` 0.52 against
    0.65.
  - At N = 8, 0.20, 0.21 and 0.25 against 0.49, 0.48 and 0.49.

  That is as the rules expect, since a case's commit and setup do not scale.
- **The commit is independent of N at N = 2 and 4, not at N = 8.**
  - At N = 8 the range of the commit's rounds is apart from N = 1's for both cases: `tables`
    1.115–1.137 s against 1.171–1.202 s, `writers` 1.113–1.123 s against 1.169–1.196 s. Every round
    at N = 8 is shorter than every round at N = 1, so no one round decides it. At N = 2 and 4 the
    ranges overlap.
  - The commit at N = 8 is shorter, not longer: by 52 ms and 65 ms at the median, 4–6 %. The
    medians fall a little with N: `tables` 1.172, 1.175, 1.155 and 1.120 s; `writers` 1.185, 1.172,
    1.164 and 1.120 s.
  - By the rule, the commit is examined before any rule above is applied. That examination is
    open: this paper does not show what shortens the commit of eight table writers' rows. The
    verdicts below compare N = 4 with N = 1, or with N = 4, where the commit's ranges overlap; they
    are given with the examination open.
  - That a commit runs on one backend rests on the plan above, which has no `Gather`; that part
    holds.
- **Spreading one partition's writes passes.**
  - `parallel/writers/4` moves 470 k rows a second against `parallel/writers/1`'s 313 k, 1.50
    times, the ranges of their rounds apart (2.066–2.161 s against 3.191–3.237 s).
  - Within each round the ratio is 1.52, 1.55 and 1.48.
  - The gain is the staging: 1.991 s at N = 1 against 0.903 s at N = 4, four table writers
    flushing into one staging table and its B-tree. The commit stays as long, 1.164 s against
    1.185 s, the ranges overlapping.
  - By the rule, the engine may be asked to spread a partition's writes over several writers, with
    these figures, read at this engine commit and staging index, and the commit's examination
    open. The destination's own split of a flush over several connections waits on the engine's
    answer.
- **Several pipelines as the documented fast way: not met.**
  - `parallel/pipelines/4` moves 636 k rows a second against `parallel/tables/4`'s 491 k, 1.29
    times, below the rule's 1.5. Their ranges are apart: 1.564–1.628 s against 2.008–2.086 s.
  - Within the rounds the ratio was 1.29, 1.28 and 1.28, none near 1.5.
  - The user's guide does not document several pipelines as the way to load fast.
- **Profiling by wait events: no case needs it.**
  - At N = 4, staging scales:
    - `tables` 2.47 times (1.971 s over 0.798 s), against its baseline's 2.59;
    - `writers` 2.20 times (1.991 s over 0.903 s), against its baseline's 2.55;
    - `pipelines` 2.50 times (2.042 s over 0.817 s), against its baseline's 2.59.
  - None scales under half its baseline's figure.
  - Each baseline's figure is above 2, so the rig is not examined first.

### What bounds loading at once

**One pipeline is bounded by its commit.**
- A pipeline's commit publishes every table it staged in one transaction, on its session's one
  connection and one backend. It took 1.12–1.19 s of a million rows at the median, 1.11–1.24 s
  over the rounds, whatever the number of tables or table writers, a little less at N = 8.
- Staging scales with them, from about 2.0 s at N = 1 to 0.61 s for `parallel/tables/8`. But the
  fastest round of one pipeline still took 1.850 s. The best median, `parallel/writers/8`, moved
  531 k rows a second: about 1.7 times `parallel/writers/1` and 45 % of a bare `COPY`.
- With staging free, a commit of 1.12–1.19 s and a setup of 0.04–0.13 s would bound one pipeline
  near 0.76–0.86 M rows a second.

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

## Behind a network's latency

A round trip saved is worth its latency, which the bench's server, on the same machine, hardly
has. After the three rounds of [Results](#results), at the same commit, `c48f2c1`, three rounds
of the cases that commit often, or merge, reached their server through the testkit's proxy with
no hold, the proxy's path with no timer, then three more with each message held 500 µs each way
([Reproducing](#reproducing)). Each round started as the rounds of [Results](#results) did: at a
one-minute load average of 0.54, 0.73 and 0.70 with no hold, and 0.95, 0.47 and 0.81 at 500 µs.
They ended at 2.25, 2.50 and 2.26, and 1.84, 2.50 and 3.28.

**The latency they ran under.** The runtime's timer has a millisecond's granularity: a hold ends
no sooner than the end of the millisecond its delay falls in, so a round trip pays more than twice
the delay. Before its cases each round timed 200 round trips of `SELECT 1` through the proxy: at
500 µs each way, 3.49–3.51 ms at the median and 4.47–4.50 ms at the 90th percentile; with no
hold, 0.09–0.15 ms and 0.13–0.17 ms. So the rounds at 500 µs stand behind a network of about
3.5 ms a round trip, not 1 ms.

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
- **A cycle of a flush and a commit.** `append/1000000/10000`, a hundred cycles, took 10.003 s
  at 500 µs against 4.522 s with no hold: 5.48 s more, about 55 ms a cycle if all of it were the
  cycles'. A cycle takes 12 round trips, a flush 6 and a commit 6: at the median round trip,
  42 ms a cycle and 4.2 s a run. The other 1.3 s holds the run's one opening, about 0.4 s by the
  changes below, and round trips slower than the median, 4.5 ms at the 90th percentile; this
  paper does not split it further.
- **One flush and one commit.** `merge/1000000` took 0.302 s more, 6.879 s against 6.577 s: one
  flush of 20 batches and one commit. `changes/1000/hard` and `changes/1000/soft` took 0.395 s and
  0.410 s more, 0.502 s and 0.524 s against 0.108 s and 0.114 s: about 0.4 s for one flush and one
  commit, about four and a half times their time with no hold. The merge's 0.302 s is less, but
  its rounds with no hold spread 0.2 s, so the difference is not resolved.
- **The opening.** A run is timed from its session's open, so its time holds the session's
  connecting, its opening and the table writer's, and the dial of the pool's connection at the
  first flush. A merging commit takes the same six round trips as an appending one; were the
  changes' flush and commit near those twelve, about 42 ms, most of their 0.4 s would be the
  opening, where a load of few commits pays its latency. These runs did not count the opening's
  round trips. At main, a test counts an open's: 69, on the connection it dials,
  past its login ([The system under test](#the-system-under-test)). No test counts a table
  writer's open, or a change stream's flush and commit.

## Limits and open questions

- **An append moves about a quarter of a bare `COPY`, under the plan's bar of half.** The
  [plan](../superpowers/plans/2026-12-03-repository-and-postgres-destination.md) makes an append
  under half of its bare `COPY`, or a merge under a third of its baseline, a finding. Both appends
  are findings, at 27 % and 19 %; the merge, at 82 %, is none. Two things hold an append down, by
  [An append](#an-append):
  - **The staging design**, the engine's: every row written twice and deleted once, which alone
    holds an append near 40 % of the bare `COPY`.
  - **The staging index of an appending table**, which the engine's planner makes. It is a B-tree
    of `(_nurt_pipeline, _nurt_epoch, _nurt_segment)`, made by `SqlPlanner::staged_index`
    (`crates/nurt-connector/src/sqlgen/tables.rs`) through the default of
    `SqlDialect::create_index` (`crates/nurt-connector/src/sqlgen.rs`), which renders every index
    the planner makes and names no kind. A dialect that overrode it would change them all, so
    choosing this index's kind needs a hook of its own. Timed apart, the index about doubles the
    staging's `COPY` and adds about 0.1 s to the publish's `INSERT … SELECT` (the table of
    [An append](#an-append)); the `DELETE` that empties staging took 0.29–0.34 s with it and
    0.31 s without. With a BRIN index of the same columns in its place, the staging's `COPY` took
    0.96–0.99 s at one commit, but vacuum alone summarizes a BRIN index's pages, so a commit's scan
    reads every page staged since; the append that commits every
    10 000 rows, which the B-tree serves by finding a commit's rows among those earlier commits
    deleted, was not measured with it. The engine's SQLite record shows the same kind of cost,
    its one-commit append a third slower with the index. Open: measure the many-commit append, and
    a staging table holding dead rows, under each kind of index or none, before choosing; a hook
    of the dialect's for the staging index's kind would let each destination take its own.
- **Staging is logged.** A destination run wrote 0.41 GiB of WAL, a bare `COPY` of the same rows
  0.11 GiB ([Loading at once](#loading-at-once)). Unlogged staging would write less, but the
  engine's planner writes the staging table's `CREATE TABLE`
  ([ADR 0005](../adr/0005-staging-by-binary-copy-through-stage-bulk.md)).
- **An open's round trips.** Behind a network, a load of few commits pays mostly its opening. A
  session's open takes 69 round trips at main; how to send fewer, and what a table writer's open
  takes, are open.
- **No current breakdown of the many-commit append or of a change stream.** The profiles are of
  code that prepared each statement for its one use, awaited each answer, and ran with JIT on.
  Where the many-commit append's time goes beyond its `COMMIT`s, and where a change stream's
  commit spends its time and how that grows with its changes and its table, are not measured.
  Nor is a change stream's first load, a million changes into an empty table.
- **The commit of eight table writers is shorter than that of one.** The commit rule asks for
  that to be examined before the other rules are read; this paper does not show what shortens it.
- **One partition's writes through one writer.** The engine writes a partition's rows for a table
  through one writer: on its own production path, four partitions through four writers, the most
  one partition spread over four could reach, move 0.98 times what one partition moves
  ([the engine's ADR 0004](https://github.com/nurt-sh/nurt/blob/48f716480661ca770b3518cb24734286aad13a2b/docs/adr/0004-engine-core.md)).
  Into this destination, four table writers of one table moved 1.50 times the rows of one, which
  passes this paper's rule for asking the engine to spread them.
- **Several pipelines are not the documented way to load fast.** Four pipelines moved 1.29 times
  the rows of four tables in one pipeline, under the rule's 1.5.
- **What the cases do not show.** How the engine routes a run's streams to its writers, which a
  case loading through the engine's own runtime would show; and, at N = 8, what the engine gives
  on four cores.
- **Unexplained rounds.** Round 3's first four cases of [Results](#results) ran 3.2–7.5 % faster
  than their medians, and round 1's `changes/1000/hard` 43 % slower.
- **Main is not measured.** The figures are of `c48f2c1`. Main gives each table it creates
  `REPLICA IDENTITY FULL`, which costs nothing at the bench server's `wal_level`, and its opens
  read what bears on identities and publications otherwise; its engine is `48f716480`, which
  indexes a staging by epoch and segment and plans a commit's clear of its staging apart. No
  figure here is of that code.

## Reproducing

The cases, timed, each round on a machine whose one-minute load average is at most 1.0, which the
recipe checks (`NURT_BENCH_LOAD_LIMIT` raises the limit, and the record names it):

```sh
just bench destination 0-3 "" 4-11
```

Run three times. The bench runs on CPUs 0–3 and its server on 4–11, and the record of each run,
with its commit, machine, load and governors, is written to
`target/bench/destination-<commit>.txt`.

The cases that commit often, or merge, through the proxy with no hold and then at 500 µs each
way, three rounds each:

```sh
NURT_BENCH_DELAY_US=0 just bench destination 0-3 'append/1000000/10000|changes/|merge/' 4-11
NURT_BENCH_DELAY_US=500 just bench destination 0-3 'append/1000000/10000|changes/|merge/' 4-11
```

Each case once, as a test, against the tests' shared server, each printing its readings and
`parallel/tables/1` its plans of the publish, which nextest shows with `--no-capture`:

```sh
just bench-check postgres --no-capture
```

The round trips of a flush, a commit and an open:

```sh
just test postgres -- trips::
```

### The probes of staging

The parts of an append's staging in [An append](#an-append) and in
[Limits and open questions](#limits-and-open-questions) were timed on a server started as the
bench's is, with the same image, settings and CPUs and its data on a volume of its own. The rows
are made in SQL with the bench's values, a million of them as one epoch of 100 segments of
10 000 rows, and written once to two binary files, the table's columns alone and with the four
staging fields before them. As the server's superuser:

```sql
\set ON_ERROR_STOP on
CREATE TABLE src AS SELECT id::bigint AS id, id * 7 AS a, id * 13 AS b, id * 0.5::float8 AS x, id * 1.25::float8 AS y,
  'user-' || lpad(id::text, 8, '0') AS name, 'city-' || lpad(id::text, 8, '0') AS city,
  to_timestamp(1790000000) + make_interval(secs => id / 1e6) AS at, id % 3 = 0 AS flag, (id % 1000)::int AS n,
  1::bigint AS _nurt_load_epoch, to_timestamp(1790000000) AS _nurt_loaded_at
  FROM generate_series(0::bigint, 999999) AS id;
COPY src TO '/tmp/plain.bin' (FORMAT binary);
COPY (SELECT 'bench'::text, 2::bigint, 1000 + id / 10000, NULL::bigint, * FROM src ORDER BY id) TO '/tmp/staged.bin' (FORMAT binary);
```

The plain table's `COPY` is `COPY events FROM '/tmp/plain.bin' (FORMAT binary)`. Each variant of
staging runs as `psql -v index=btree -v move=false -f index.sql`, `index` left out for none or
`brin` for a BRIN index, and `move=true` for the one statement; its tables are made again and a
`CHECKPOINT` taken before its `COPY`. The variants are the staging table with a B-tree, a BRIN
index or none, publishing by `INSERT … SELECT` and `DELETE`, and with a B-tree or a BRIN index,
publishing by the one statement. Each ran three times, and the plain `COPY` and the staging
without an index and with the B-tree, publishing by `INSERT … SELECT` and `DELETE`, three times
more; each range is of every run of its part.

```sql
\set ON_ERROR_STOP on
\set cols '"id" bigint, "a" bigint, "b" bigint, "x" double precision, "y" double precision, "name" text, "city" text, "at" timestamp with time zone, "flag" boolean, "n" integer, "_nurt_load_epoch" bigint, "_nurt_loaded_at" timestamp with time zone'
\set names '"id", "a", "b", "x", "y", "name", "city", "at", "flag", "n", "_nurt_load_epoch", "_nurt_loaded_at"'
\set rows '"_nurt_pipeline" = \'bench\' AND "_nurt_epoch" = 2 AND ("_nurt_segment" BETWEEN 1000 AND 1099) AND "_nurt_generation" IS NULL'
DROP TABLE IF EXISTS events, staging;
CREATE TABLE events (:cols);
CREATE TABLE staging ("_nurt_pipeline" text NOT NULL, "_nurt_epoch" bigint NOT NULL, "_nurt_segment" bigint NOT NULL, "_nurt_generation" bigint, :cols);
\if :{?index}
CREATE INDEX staged ON staging USING :index ("_nurt_pipeline", "_nurt_epoch", "_nurt_segment");
\endif
CHECKPOINT;
\echo :index copy
\timing on
COPY staging FROM '/tmp/staged.bin' (FORMAT binary);
\if :move
\echo move
WITH moved AS (DELETE FROM staging WHERE :rows RETURNING :names) INSERT INTO events (:names) SELECT :names FROM moved;
\else
\echo insert
INSERT INTO events (:names) SELECT :names FROM staging WHERE :rows;
\echo delete
DELETE FROM staging WHERE :rows;
\endif
\timing off
```
