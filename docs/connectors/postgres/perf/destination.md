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

The figures are of the destination at `8c14879`, the engine at `48f716480`, whose commits empty
a staging that holds only their rows: the median of two rounds ([Method](#method)).

| Case | Time a run | Share of its baseline | What it means |
|---|---|---|---|
| `append/1000000/once` | 2.675 s | 35 % of a bare `COPY` | Staging writes each row twice and indexes it on the way, and the commit empties the staging rather than delete each row, so an append moves about a third of what `COPY` moves |
| `append/1000000/10000` | 4.369 s | 21 % | A hundred commits cost 1.7 s more than one: each cycle waits twice for the disk |
| `merge/1000000` | 6.530 s | 85 % of an upsert | A merge costs about 1.2 times what Postgres's own upsert costs |
| `changes/1000/hard`, `/soft` | 0.100 s, 0.125 s | | A thousand changes commit into a million rows in a tenth of a second |
| `parallel/pipelines/4` | 1.437 s | 25 % of four `COPY`s | Four pipelines at once move 696 k rows a second, about the most of any case; one pipeline is bounded near 0.8–1.1 M by its one commit |
| `append/1000000/10000` behind 3.5 ms a round trip | 11.042 s | | The run pays 6.8 s more than with no hold, 64 ms more a cycle of a flush and a commit, whose 14 round trips are 49 ms of it at the median round trip |

Both appends miss the plan's bar of half a bare `COPY`; [Limits and open
questions](#limits-and-open-questions) says why, and what is open.

## The system under test

What the destination does, as far as it bears on time. The
[guide](../destination.md) and the decision records hold the rest.

- **Staging by binary `COPY`.** A table writer buffers its batches and stages them at its flush,
  in one transaction on a connection of the destination's pool, which holds at most `writers`
  connections, eight by default. The flush locks the staging table, reads the table's owner
  record and the columns of the table and of its staging table, and checks every value against
  its column before a byte is sent. It then streams the rows by `COPY … FROM STDIN (FORMAT
  binary)` into the staging table beside the table, each row led by four fields: the pipeline,
  epoch, segment and generation that staged it. The encoder writes Arrow's arrays straight into
  Postgres's binary form, in messages of 1 MiB
  ([ADR 0005](../../../adr/0005-staging-by-binary-copy-through-stage-bulk.md)).
- **The staging table's index.** While a table appends, the engine's planner indexes its staging
  table by when its rows were staged, a B-tree of `(_nurt_epoch, _nurt_segment)`,
  `_nurt_segment__…`: every staged row is inserted into it, and a commit that deletes from
  staging finds its rows by it. A dialect cannot choose its kind. A keyed table and its staging
  are indexed by the key instead. A session makes a table's indexes once
  ([ADR 0004](../../../adr/0004-a-session-owns-one-connection-and-writers-share-a-pool.md)). An open
  drops from its pipeline's stagings the destination's index by pipeline, epoch and segment,
  `_nurt_staged__…`, where one carries it. The figures of
  [Loading at once](#loading-at-once) and
  [Behind a network's latency](#behind-a-networks-latency) were measured with that index in its
  place ([Method](#method)).
- **A commit's statements.** A commit is one transaction on the session's own connection, at
  `READ COMMITTED`, with `synchronous_commit` at least `on`. It reads the fence row and what the
  session staged, then each table's owner record and the columns of the table and its staging
  table, then publishes every table, clears each staging, writes the pipeline's state, forgets
  its segments and lands its receipt. What publishes a table depends on its write mode:
  - an append inserts the staged rows into the table by `INSERT … SELECT`, and the commit checks
    the rows it inserted against those its segments recorded. Where the commit staged 10 000
    rows or more of the table and the catalog records no other segment of it, the insert reads
    the staging by a sequential scan, in the order its rows were staged: the publish's round
    trip turns index and bitmap scans off for the transaction before it and back after it.
    Otherwise it finds them by the staging index;
  - a merge deletes the table's rows of each key the commit holds and inserts each key's newest
    staged row;
  - a change stream's commit computes each changed key's row, in one statement that reads the
    table by key, its tombstones and the staged rows and joins nothing it computes with anything
    else it computes, and writes it into staging
    ([the engine's planner](https://github.com/nurt-sh/nurt/blob/b8a28d621083dc58fad38b5cf68392ce63c98656/crates/nurt-connector/src/sqlgen/publish/changes.rs)).
    Where its deletes mark rows, a second statement computes the rows a truncate marks. The
    statements after them move rows.

  So every row is written twice: the staging design of the engine's
  [ADR 0006](https://github.com/nurt-sh/nurt/blob/b8a28d621083dc58fad38b5cf68392ce63c98656/docs/adr/0006-sql-and-file-connectors.md).
  A commit publishes all its tables in one transaction, on one connection and one backend.
- **A commit's clear.** Once every table is published, the commit clears each staging of what it
  published, in the order of its table's name
  ([ADR 0009](../../../adr/0009-a-commit-empties-a-staging-that-holds-only-its-rows.md)). A staging
  whose records name fewer than 10 000 of the commit's rows, or that the catalog records another
  segment of, as one staged after the commit, is deleted from: a delete a generation, by the
  staging index or the key, each checked against its records, which leaves each row dead for
  autovacuum. Otherwise the commit takes, in a savepoint, a lock of the staging against every
  other session that fails rather than waits, reads the catalog again under it and, for a keyed
  table, counts the whole staging against its records, then empties it by `TRUNCATE`, which
  gives the table a new file. A lock another session holds, as a flush in flight or an
  autovacuum does, makes the commit roll back to its savepoint and delete. Every commit of the
  cases of [Results](#results) clears as the bench counted: each commit of the appends and the
  merge empties its staging, and each change stream's commit, of a thousand rows, deletes.
- **Analyze.** A commit that staged rows into a table that merges runs `ANALYZE` on that table's
  staging, in its transaction, before it publishes, so Postgres plans the publish from the rows
  the commit staged ([ADR 0006](../../../adr/0006-a-merging-commit-analyzes-its-staging.md)). An
  append's staging is never analyzed: its publish reads the staged rows once, by a scan of a
  staging that holds only them, by the index otherwise. A change stream's statements after its
  computation read rows the computation wrote after the analysis.
- **Statements kept prepared, and sent in flights.** A connection keeps prepared the statements
  whose text is the same from one use to the next, whose plan reads no statistics and whose
  values are the destination's own, and runs them by name. A transaction's statements that do not
  read one another's answers are sent at once, in one round trip
  ([ADR 0008](../../../adr/0008-statements-kept-prepared-and-sent-in-flights.md)).
  - A flush whose batches share their columns takes six round trips: the pool's check of its idle
    connection; `START`; the lock with the owner and column reads; the `COPY`'s start; its data,
    its end and each segment's record; and `COMMIT`. Each further run of batches of other
    columns, staged by a `COPY` of its own, takes at least two more.
  - A commit that drops, swaps and abandons nothing, and empties no staging, takes six, however
    many tables it publishes: `START`; the commit made durable, the pipeline's lock, the fence row
    and what was staged; every table's owner and columns; the publish's statements and the
    deletes from staging prepared; the `ANALYZE` of what merges, the publish, the read of each
    appending table's insert triggers, the deletes, the state, the segments forgotten and the
    receipt; and `COMMIT`. The `ANALYZE` rides in the publish's round trip.
  - One that empties a staging takes eight: its publish's round trip reads instead whether the
    catalog records another segment of the table, then a round trip takes the savepoint and the
    lock and reads under it, and the next empties the staging, releases the savepoint, writes the
    state, forgets and lands. Each further staging it empties takes one more.
  - An open takes 50 round trips on the connection it dials, past its login, its discard of what
    an older session staged included, for a pipeline that owns three tables, in a schema whose
    catalog stands, of which it creates nothing.

  A test counts each through a proxy
  ([`trips.rs`](../../../../crates/nurt-connector-postgres/tests/it/destination/trips.rs)). No
  test counts a table writer's open, or a change stream's flush and commit.
- **JIT off.** Each connection turns Postgres's JIT off
  ([Connections](../destination.md#connections)).
- **Replica identity.** Every table the destination creates is given `REPLICA IDENTITY FULL` in
  the transaction that creates it. At `wal_level = replica`, the image's default and the bench
  server's, that costs nothing. At `logical`, Postgres logs the whole old row of each row deleted
  from or updated in such a table: each staged row once more, as a commit that deletes it from
  staging rather than empty the staging publishes it
  ([Publications](../destination.md#publications)). An open first reads the
  tables of the schema without an identity, and the staged indexes it drops, in one round trip;
  where there are none, that read is all it does.

## Method

- **Code.** Every figure of [Results](#results), [Loading at once](#loading-at-once) and
  [Behind a network's latency](#behind-a-networks-latency), and the profiles of
  [Where the time goes](#where-the-time-goes), are of the destination at `8c14879`, tagged
  `perf/postgres-destination-2026-12-07`, the engine at `48f716480`, measured on 2026-12-07,
  and hold for that commit. It is outside main, whose destination differs from it, on the paths
  the cases run, by:
  - the refactors and tests merged as `c744a4c`, with which a flush and a commit take the round
    trips, statements and parses `trips.rs` counts at both;
  - a refusal of a staging's lock other than another session's lock, which deleted at `8c14879`
    and ends the commit at main; no measured run met one;
  - `bytea_output` set to `hex` among the settings each connection sends at once as it opens;
  - an open, and a `check`, read what stands of the catalog, its tables and their index, and
    what the role may do to each of its tables, in one round trip, where `8c14879` read each
    name in a round trip of its own;
  - the check of a batch's values before it is sent adds each value's bytes to its row's and
    compares them with the row's limit before it judges the value, where `8c14879` judged the
    value first: the same steps in another order;
  - the engine it pins, `b8a28d621`, whose planner plans these differently from `48f716480`'s:
    - an open, and a `check`, create none of what stands of the catalog, where `48f716480`'s
      planned its seven statements again at each, the six tables' `CREATE TABLE IF NOT EXISTS`
      and the index's `CREATE INDEX IF NOT EXISTS` on the segments' table, which waited for
      every flush and commit of the schema writing it;
    - an append's deciding read under its staging's lock sums the rows its segments' records
      name besides, in the same read of the table's records, and deletes where they are not
      what the commit read;
    - an open's read of the indexes to retire answers each one's table too, in the same round
      trip;
    - a table's columns are counted against Postgres's limit of a table's where it is created
      or gains a column, in the planner, before anything is sent;
  - with the open's two above, an open takes 50 round trips, 41 statements and 17 parses at main,
    where the measured runs' took 69, 46 and 23.

  A few side probes name the
  older commit they ran at, `264aa99`: a `COPY` from a file, which no code of the destination's
  touches, and a profile of the bench's CPU.
- **Rows.** The engine's passthrough bench's ten mixed columns, three 64-bit integers, two floats,
  two short strings, a timestamp, a boolean and a 32-bit integer, named, typed and valued as the
  engine's fixtures make them and built through `nurt-testkit`, with the columns the engine adds
  to each row it hands a destination: `_nurt_load_epoch`, `_nurt_loaded_at`, and `_nurt_seq`
  where the table merges. Batches of 10 000 rows for the appends and 50 000 for the merge, each
  batch a segment, as in the engine's
  [SQLite record](https://github.com/nurt-sh/nurt/blob/b8a28d621083dc58fad38b5cf68392ce63c98656/docs/perf/sqlite.md).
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
  Docker's proxy of that port, and 0.012–0.018 ms to the container directly, so a cycle's 14
  round trips, six of its flush and eight of a commit that empties, cost well under a millisecond
  here.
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
- **Running.** `just bench postgres destination 0-3 "" 4-11`: the bench's process on the four
  performance cores, as the engine's records run, and the server's container on the eight
  efficient cores (`--cpuset-cpus 4-11`), the four low-power cores left to the rest of the
  machine. Release profile, `lto = "fat"`, `codegen-units = 1`. Criterion, ten samples of one run
  each after one warm-up run. Each round runs every case, those of
  [Loading at once](#loading-at-once) after the others, on one server a round. A script outside
  the repository built the bench before them, and started each round once the one-minute load
  average had stayed under 1.0 for 30 s; no limit was raised. Every figure here is of two rounds,
  by the owner's call; those of [Behind a network's latency](#behind-a-networks-latency) ran
  apart, as that section says. Every run loads beside the readings
  [Loading at once](#loading-at-once) names.
- **Load.** The one-, five- and fifteen-minute load averages were 0.74, 1.23 and 2.03, and 0.83,
  1.90 and 2.46, as the two rounds of [Results](#results) started, and the one-minute 3.06 and
  3.65 as they ended. A load average counts the bench's own work, its server's among it, as it
  counts other work's, so this paper cannot tell them apart within a round.
- **Reading.** A case's figure in a round is the median of its ten timed runs, which the bench
  prints. Its figure here is the median of its rounds' figures, with their range; its rounds
  within ±3 % are those within 3 % of that median; its rows a second are a million over that
  median. Its share of its baseline is its baseline's time over its own within a round: the
  median and range of the rounds' shares. Of two rounds, the median is their mean.

## Results

The destination at `8c14879`, the engine at `48f716480`, the machine and server above,
2026-12-07, two rounds.

| Case | Time a run | Rounds within ±3 % | Rows a second | Share of its baseline |
|---|---|---|---|---|
| `append/1000000/once` | 2.675 s (2.655–2.694 s) | 2 of 2 | 374 k | 34.7 % (33.2–36.3 %) |
| `append/1000000/10000` | 4.369 s (4.365–4.373 s) | 2 of 2 | 229 k | 21.3 % (20.1–22.4 %) |
| `bare-copy/1000000` | 0.929 s (0.881–0.977 s) | 0 of 2 | 1.08 M | |
| `merge/1000000` | 6.530 s (6.522–6.537 s) | 2 of 2 | 153 k | 84.9 % (84.7–85.2 %) |
| `bare-upsert/1000000` | 5.547 s (5.535–5.558 s) | 2 of 2 | 180 k | |
| `changes/1000/hard` | 0.100 s (0.098–0.102 s) | 2 of 2 | 10.0 k | None |
| `changes/1000/soft` | 0.125 s (0.124–0.126 s) | 2 of 2 | 8.0 k | None |

**The parts of a run**, as the bench prints them, each the median of the two rounds' medians
with their range: the setup, from the session's open to its table writer's, the writes and
flushes, and the commits, each from its call to its answer. Where the case commits a hundred
times, the staging and the commits are the sums of its cycles' parts.

| Case | Setup | Staging | Commit |
|---|---|---|---|
| `append/1000000/once` | 54 ms (52–56 ms) | 1.747 s (1.730–1.764 s) | 0.863 s (0.840–0.886 s) |
| `append/1000000/10000` | 54 ms (51–56 ms) | 2.650 s (2.630–2.669 s) | 1.662 s (1.638–1.685 s) |
| `merge/1000000` | 35 ms (34–35 ms) | 2.934 s (2.921–2.946 s) | 3.576 s (3.571–3.581 s) |
| `changes/1000/hard` | 34 ms (33–34 ms) | 22 ms (20–23 ms) | 44 ms (43–44 ms) |
| `changes/1000/soft` | 44 ms (42–45 ms) | 27 ms (26–27 ms) | 56 ms (55–57 ms) |

**How each run's commits cleared their stagings**, counted by the bench a run: every commit of
both appends and of the merge emptied its staging, in every timed run of both rounds, the
hundred of `append/1000000/10000` among them; each change stream's commit deleted, its thousand
rows under the 10 000 a commit empties from.

**The WAL of a run**: 0.35 GiB for `append/1000000/once`, 0.36 GiB for
`append/1000000/10000`, 0.48 GiB for the merge, 0.11 GiB for the bare `COPY` and 0.43 GiB for
the upsert, the same in both rounds; no run saw a checkpoint.

- **Two rounds fall outside ±3 %** of their case's median, the bare `COPY`'s: 0.977 s and
  0.881 s, 5.2 % either side. Its baseline's spread moves the appends' shares with it.
- **Some runs take much longer than the rest.** Criterion's estimate of the mean of the ten runs
  lies above their median for `append/1000000/once`, 2.870 s and 2.763 s against 2.694 s and
  2.655 s, and for `changes/1000/soft`, 0.163 s and 0.144 s against 0.126 s and 0.124 s. The
  figure is the median.
- **The merge plans alike from run to run.** Its ten runs did not fall into two plans:
  criterion's intervals were 6.46–6.70 s and 6.48–6.60 s. Its commit analyzes its staging before
  it publishes, so its plan does not wait on autovacuum.
- **The server runs on the efficient cores.** An unmeasured run of `bare-copy/1000000` at
  `264aa99`, with the server's container on every CPU, took 0.55 s, against 0.81–0.91 s here.
- **Beside SQLite.** The engine's SQLite destination, whose commits empty a staging that holds
  only their rows, takes 1.74 s and 2.92 s for the two appends, and 8.48 s, in one round, for the
  merge at the code of `48f716480`
  ([its record](https://github.com/nurt-sh/nurt/blob/b8a28d621083dc58fad38b5cf68392ce63c98656/docs/perf/sqlite.md)),
  in the engine's process on the performance cores, where this paper's server runs apart on the
  efficient cores, both at energy preference `balance_performance`. That record holds no change
  stream: nothing of SQLite's stands beside `changes/1000`.

## Where the time goes

The profiles were taken at `8c14879`, the engine at `48f716480`, on 2026-12-07: one bench run of
each case, its warm-up and its ten timed runs, started as a round is, with every statement's
duration logged (`log_min_duration_statement = 0`, set on the bench server once it started).
Each figure below is the median over the profile's eleven runs, of the time the server took
for the statements named; the bench's own checks after each run are left out. Those runs were
for the profiles: none is among the measured rounds. The parts of the staging marked as a file
`COPY` were timed alone at `264aa99`,
by a `COPY` from a file the server reads, on a server started as the bench's is
([Reproducing](#reproducing)); they are Postgres's work on the same rows, which no code of the
destination's changes.

### An append

**`append/1000000/once`, 2.568 s a run in its profile**, 2.675 s measured.

| Part | A run | Whose |
|---|---|---|
| `COPY` of the million rows into the staging table | 1.569 s | |
| of which the bare `COPY` of the same rows (file `COPY`, 0.72–0.74 s) | 0.73 s | Postgres |
| of which the four staging fields (file `COPY` without an index, 0.87–0.92 s) | about 0.15 s | the staging design |
| of which the staging table's index by epoch and segment (the profile's `COPY` less the file `COPY` without an index) | about 0.67 s | the engine's planner, `sqlgen` |
| `INSERT … SELECT` of the staged rows into the table, by a sequential scan | 0.875 s | the staging design |
| `TRUNCATE` of the staging table, its lock and the read under it | about 1 ms | |
| Six `COMMIT`s, the catalog, the table's creation | about 0.06 s | |
| Preparing and binding statements | 0.02 s | the destination |

- **The staging design holds an append near half of a bare `COPY`.** A commit publishes what a
  table writer staged, in its own transaction, so every row is written twice; a commit alone in
  its staging empties it rather than delete each row. Without the index and with nothing of the
  destination's own, the parts above still add to about 1.8 s, about half of the bare `COPY`'s
  0.93 s. The staging index takes the append from there to about a third.
- **Two of the profile's eleven inserts took nearly twice as long as the rest**, 1.50 s and
  1.53 s against 0.76–0.96 s. The case's figure is a median, and criterion's mean of its runs
  lies above it ([Results](#results)); this paper does not show what slows those runs.
- **The server is what the `COPY` waits on.** The bench's process took 0.19–0.20 s of CPU a
  run. A profile of its CPU at `264aa99`, by `perf record`, found it as busy checking that each
  value is one the table stores (`storable`, a pass over every batch before anything is sent) as
  encoding it, 18 % of its samples each; the encoding runs while the server copies, and the same
  rows from a file take as long.

**`append/1000000/10000`** is a hundred cycles of a flush and a commit, each a transaction of
its own. On the bench's server, whose `synchronous_commit` is `on`, each `COMMIT` waits for its
WAL to reach the disk. A commit holds itself to that whatever the server's setting; a flush takes
the server's. In its profile, 3.997 s a run, a run's 204 `COMMIT`s took 1.217 s, about 6 ms
each on this disk, against 46 ms for the one-commit append's six. The hundred `COPY`s took
1.564 s, as long as the one; the hundred inserts 0.620 s, less than the one's 0.875 s; and each
cycle's emptying, its lock, the reads under it and the settings around the insert about 0.7 ms,
71 ms a run. In the profiles it took 1.43 s more than the one-commit append, 3.997 s against
2.568 s, about 14 ms a cycle: the `COMMIT`s are 1.17 s of it; the server's other statements
about 0.04 s less in all, the hundred inserts' 0.26 s less against the cycles' catalog reads,
emptyings and settings; and about 0.3 s lies between the server's statements, in each cycle's
14 round trips and the bench's CPU, 0.41 s a run against 0.20 s at one commit. Measured, the
two cases are 1.69 s apart ([Results](#results)). A flush and a commit read the owner and
columns again because a table can be dropped and claimed by another pipeline, or widened, since
its table writer opened.

### A merge

**`merge/1000000`, 6.416 s a run in its profile**, 6.530 s measured.

| Part | A run |
|---|---|
| `COPY` of the million rows into the staging table | 2.729 s |
| `INSERT` of each key's newest staged row | 2.662 s |
| `DELETE` of the table's rows whose keys the commit holds | 0.398 s |
| `ANALYZE` of the staging table | 0.338 s |
| The count of the staging under its lock | 0.045 s |
| `TRUNCATE` of the staging table | 0.6 ms |

Its baseline, `bare-upsert/1000000`, spent 4.35 s in `INSERT … ON CONFLICT` and 0.84 s in its
`COPY` in a profile at `264aa99`: Postgres's own statements, which no code of the destination's
changes. The merge's `COPY` into a staging table indexed by key, with four more fields a row,
takes about three times the upsert's; its publish takes less than the upsert's
`INSERT … ON CONFLICT`, 3.06 s against 4.35 s. The `ANALYZE` is what a plan that does not wait
on autovacuum costs. The count is what emptying a keyed staging costs: it reads the whole
staging under the lock, so that a row deleted from staging behind the destination is found
before the staging is emptied; a flush of the table waits for it. In the merge's own commits it
took 45 ms (42–46 ms) in the profile. Timed alone on a server started as the bench's, on a
million staged rows of the merge's shape held in shared buffers, it took 30.9–31.1 ms under the
lock in three runs, by a parallel scan of two workers and the leader. It does not run where the
catalog records another segment of the table: its scan is then never executed, and the read
takes 0.18 ms.

### A change stream

`changes/1000/hard` and `changes/1000/soft` took 0.100 s and 0.125 s: a session's open, one flush
of a thousand changes and one commit, which took 44 ms and 56 ms of it. Their commits delete
from staging: a thousand rows are under the 10 000 a commit empties from. Behind round trips of
about 3.5 ms, each took about 0.41 s more, about five times as long in all, three quarters of it
in the opening ([Behind a network's latency](#behind-a-networks-latency)): behind a network, a
load of this size costs mostly round trips. Where the computation's time goes, and how it grows
with a commit's changes and its table's rows, is not measured.

## Loading at once

How loading scales when several tables, table writers or pipelines load at once, beside as many
bare `COPY`s at once. Each case appends the million rows of `append/1000000/once` in N shares at
once, N = 1, 2, 4 and 8, share `k` holding every N-th batch from the `k`-th, each pipeline
committing once. The bench's module doc holds the whole method.

The figures are of the two rounds of [Results](#results), at `8c14879`, the engine at
`48f716480`. In each round these cases ran last, after the merge, the upsert and the changes, on
the same server. The staging index was the one the bench printed for every destination case:
`CREATE INDEX … ON _nurt_staging__<table> USING btree (_nurt_epoch, _nurt_segment)`.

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
  does not start where it cannot read the server's memory and limit. No run of the two rounds
  failed.
- **Clears.** Each destination case prints how each run's commit cleared each of its stagings.
  An autovacuum of a staging its flush had just filled refused the commit's lock, so the commit
  deleted from that staging instead, in 4 of 10 runs of `parallel/tables/2` in each round, 2 and
  2 of `parallel/writers/1`, 2 and 4 of `parallel/writers/2`, 4 and 2 of
  `parallel/pipelines/1`, 1 and 1 of `parallel/pipelines/2` and 1 and 0 of
  `parallel/pipelines/4`; every other run of these cases emptied every staging. A commit that
  deletes takes about 0.3 s more for a million rows, so those cases' commits spread with it.
- **The publish's plan.** Run once as a test, `parallel/tables/1` prints Postgres's plans of its
  commit's publish, the destination's `INSERT … SELECT` from staging: with index scans on, as a
  commit that finds a later segment staged plans it, and with index and bitmap scans off, as a
  commit alone in its staging plans it, beside the `SELECT` alone; it fails where the publish
  plans a `Gather`. Captured once, at `8c14879`, on the test server of Postgres 18, 2026-12-07,
  `COSTS OFF`. With index scans on, a bitmap scan of the staging index, the staging table being
  never analyzed:

  ```text
  Insert on events_0
    ->  Bitmap Heap Scan on _nurt_staging__events_0
          Recheck Cond: ((_nurt_epoch = 1) AND (_nurt_segment >= 1000) AND (_nurt_segment <= 1099))
          Filter: ((_nurt_generation IS NULL) AND (_nurt_pipeline = 'bench'::text))
          ->  Bitmap Index Scan on _nurt_segment___nurt_staging__events_0
                Index Cond: ((_nurt_epoch = 1) AND (_nurt_segment >= 1000) AND (_nurt_segment <= 1099))
  ```

  With them off, as `parallel/tables/1`'s commit, alone in its staging, plans it, the `SELECT`
  alone plans two parallel workers, and the publish none:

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

Each case's figure is the median of the two rounds' medians, their mean, with their range; its
rows a second are a million over that median; its share of its baseline is the baseline's time
over its own within a round, the median and range of the rounds; its scaling efficiency is its
rows a second at N over N times its rows a second at N = 1, from the medians, with the range of
the rounds'.

| Case | Time a run | Rows a second | Share of its baseline | Scaling efficiency | Its baseline's |
|---|---|---|---|---|---|
| `append/1000000/once` | 2.675 s (2.655–2.694 s) | 374 k | 35 % (33–36 %) | | |
| `bare-copy/1000000` | 0.929 s (0.881–0.977 s) | 1.08 M | | | |
| `parallel/tables/1` | 2.709 s (2.700–2.718 s) | 369 k | 34 % (33–35 %) | | |
| `parallel/tables/2` | 2.218 s (2.160–2.276 s) | 451 k | 23 % (23–24 %) | 0.61 (0.59–0.63) | 0.90 |
| `parallel/tables/4` | 1.862 s (1.829–1.896 s) | 537 k | 19 % (18–20 %) | 0.36 (0.36–0.37) | 0.66 |
| `parallel/tables/8` | 1.883 s (1.729–2.038 s) | 531 k | 13 % (12–14 %) | 0.18 (0.17–0.20) | 0.48 |
| `parallel/writers/1` | 2.813 s (2.672–2.954 s) | 355 k | 32 % (31–33 %) | | |
| `parallel/writers/2` | 2.373 s (2.295–2.451 s) | 421 k | 24 % (24 %) | 0.59 (0.55–0.64) | 0.79 |
| `parallel/writers/4` | 1.919 s (1.877–1.961 s) | 521 k | 21 % (19–23 %) | 0.37 (0.34–0.39) | 0.56 |
| `parallel/writers/8` | 1.780 s (1.667–1.894 s) | 562 k | 19 % (18–20 %) | 0.20 (0.18–0.22) | 0.33 |
| `parallel/pipelines/1` | 2.921 s (2.865–2.977 s) | 342 k | 32 % (32 %) | | |
| `parallel/pipelines/2` | 2.007 s (1.981–2.033 s) | 498 k | 26 % (25–26 %) | 0.73 (0.70–0.75) | 0.90 |
| `parallel/pipelines/4` | 1.437 s (1.382–1.491 s) | 696 k | 25 % (24–25 %) | 0.51 (0.50–0.52) | 0.66 |
| `parallel/pipelines/8` | 1.429 s (1.376–1.482 s) | 700 k | 17 % (17 %) | 0.26 (0.25–0.26) | 0.48 |
| `bare-copy/tables/1` | 0.928 s (0.905–0.952 s) | 1.08 M | | | |
| `bare-copy/tables/2` | 0.517 s (0.511–0.522 s) | 1.94 M | | 0.90 (0.88–0.91) | |
| `bare-copy/tables/4` | 0.352 s (0.346–0.358 s) | 2.84 M | | 0.66 (0.65–0.66) | |
| `bare-copy/tables/8` | 0.244 s (0.241–0.247 s) | 4.10 M | | 0.48 (0.47–0.48) | |
| `bare-copy/one-table/1` | 0.896 s (0.891–0.902 s) | 1.12 M | | | |
| `bare-copy/one-table/2` | 0.566 s (0.545–0.586 s) | 1.77 M | | 0.79 (0.76–0.83) | |
| `bare-copy/one-table/4` | 0.399 s (0.366–0.431 s) | 2.51 M | | 0.56 (0.52–0.61) | |
| `bare-copy/one-table/8` | 0.339 s (0.337–0.341 s) | 2.95 M | | 0.33 (0.33) | |

Of these cases' 40 rounds, 16 fall outside ±3 % of their case's median, both rounds of eight
cases, by 3.3–8.2 %: `parallel/tables/8`, `parallel/writers/1`, `/2` and `/8`,
`parallel/pipelines/4` and `/8`, and `bare-copy/one-table/2` and `/4`. Three of them,
`parallel/writers/1` and `/2` and `parallel/pipelines/4`, are cases whose runs autovacuum's
fallback reached (see Clears above). The widest range of a destination case is
`parallel/tables/8`'s, 18 % from its fastest round to its slowest.

**The parts of each run**, each the median of the two rounds' medians with their range; for
several pipelines the setup and the commit are the longest among them and the staging is their
span.

| Case | Setup | Staging | Commit |
|---|---|---|---|
| `parallel/tables/1` | 51 ms (49–54 ms) | 1.730 s (1.718–1.741 s) | 0.854 s (0.842–0.866 s) |
| `parallel/tables/2` | 60 ms (57–63 ms) | 1.094 s (1.081–1.107 s) | 1.008 s (0.840–1.175 s) |
| `parallel/tables/4` | 84 ms (81–88 ms) | 0.766 s (0.757–0.776 s) | 1.012 s (0.958–1.066 s) |
| `parallel/tables/8` | 133 ms (132–134 ms) | 0.722 s (0.617–0.827 s) | 0.980 s (0.964–0.995 s) |
| `parallel/writers/1` | 49 ms (49 ms) | 1.760 s (1.759–1.762 s) | 1.047 s (0.900–1.195 s) |
| `parallel/writers/2` | 55 ms (54–56 ms) | 1.148 s (1.142–1.154 s) | 1.124 s (1.027–1.222 s) |
| `parallel/writers/4` | 50 ms (50 ms) | 0.838 s (0.805–0.871 s) | 0.993 s (0.947–1.039 s) |
| `parallel/writers/8` | 62 ms (58–67 ms) | 0.783 s (0.716–0.851 s) | 0.823 s (0.819–0.826 s) |
| `parallel/pipelines/1` | 47 ms (47–48 ms) | 1.773 s (1.749–1.797 s) | 1.175 s (1.138–1.212 s) |
| `parallel/pipelines/2` | 84 ms (81–88 ms) | 1.122 s (1.088–1.156 s) | 0.779 s (0.765–0.793 s) |
| `parallel/pipelines/4` | 162 ms (162 ms) | 0.775 s (0.766–0.785 s) | 0.479 s (0.470–0.488 s) |
| `parallel/pipelines/8` | 305 ms (296–314 ms) | 0.735 s (0.727–0.743 s) | 0.548 s (0.489–0.606 s) |

**Memory, WAL and the bench's CPU.** The server's figure is the most anonymous and shared memory
its container held in any 10 ms sample of any run of the case; the WAL is a run's, the same in
every round; the CPU is the bench process's during a run, in ticks of 10 ms, the median of the
rounds; the resident set is the bench process's peak since the case began, the most of the
rounds.

| Case | Server's peak | WAL a run | Bench CPU a run | Bench's peak resident set |
|---|---|---|---|---|
| `append/1000000/once` | 0.37 GiB | 0.35 GiB | 0.20 s | 0.13 GiB |
| `bare-copy/1000000` | 0.36 GiB | 0.11 GiB | 0.05 s | 0.26 GiB |
| `parallel/tables/1`, `/2`, `/4`, `/8` | 0.81, 0.82, 0.82, 0.84 GiB | 0.35 GiB | 0.18, 0.18, 0.20, 0.23 s | 0.31, 0.34, 0.35, 0.36 GiB |
| `parallel/writers/1`, `/2`, `/4`, `/8` | 0.82, 0.83, 0.82, 0.84 GiB | 0.35 GiB | 0.18, 0.18, 0.18, 0.19 s | 0.32, 0.34, 0.39, 0.42 GiB |
| `parallel/pipelines/1`, `/2`, `/4`, `/8` | 0.82, 0.83, 0.84, 0.86 GiB | 0.35 GiB | 0.18, 0.19, 0.20, 0.22 s | 0.42, 0.42, 0.42, 0.42 GiB |
| `bare-copy/tables/1`, `/2`, `/4`, `/8` | 0.81, 0.81, 0.82, 0.83 GiB | 0.11 GiB | 0.05, 0.05, 0.05, 0.06 s | 0.43, 0.41, 0.36, 0.35 GiB |
| `bare-copy/one-table/1`, `/2`, `/4`, `/8` | 0.81, 0.81, 0.82, 0.83 GiB | 0.11 GiB | 0.05, 0.05, 0.06, 0.07 s | 0.56, 0.51, 0.49, 0.46 GiB |

- **No case came near a limit.** The server held at most 0.86 GiB of its 6 GiB,
  `parallel/pipelines/8`, against the 3 GiB at which a round stops, and 0.36 GiB at least. It
  never met its limit while a case ran, and nothing was killed. The bench process peaked at
  0.56 GiB, against the 2 GiB at which a round stops. The model of memory the guard rests on,
  about 1.3–1.5 GiB for the server and under 1 GiB for the bench, bounds what the cases held from
  above.
- **The server's peak follows the order of the cases.** Every case from the merge on held 0.81 GiB
  or more, every case before it 0.37 GiB or less, which reads as the shared buffers those cases
  filled, of the server's 1 GB, staying held: the server is one a round, and these cases ran after
  the merge, the upsert and the changes.
- Every destination run wrote 0.35 GiB of WAL, and every bare run 0.11 GiB, at every N; no run
  saw a checkpoint.
- The bench's CPU is 0.17–0.23 s a run, each case's within 0.02 s over the rounds, against runs
  of 1.3 s or more, so its four workers did not bound any case.

### The rules

Written before any of these cases ran, and read here as written, on two rounds by the owner's
call. Each compares figures of the same rounds, at the same engine commit and staging index, a
case's figure the median of its rounds.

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

All are read at the engine's `48f716480` and the staging index by epoch and segment above, from
the two rounds at `8c14879`.

- **Scaling efficiency is below the baselines' at every N.**
  - At N = 4, `tables` 0.36 against 0.66, `writers` 0.37 against 0.56, `pipelines` 0.51 against
    0.66.
  - At N = 8, 0.18, 0.20 and 0.26 against 0.48, 0.33 and 0.48.

  That is as the rules expect, since a case's commit and setup do not scale.
- **The commit is not independent of N.**
  - `parallel/tables/N`'s commit at N = 4 and 8 has the range of its rounds apart from N = 1's,
    and longer: 0.958–1.066 s and 0.964–0.995 s against 0.842–0.866 s. At N = 2 its rounds,
    0.840 s and 1.175 s, straddle N = 1's, the slower one a round in which an autovacuum took
    the emptying from 4 of its 10 runs.
  - `parallel/writers/N`'s commit at N = 8 has its range apart from N = 1's, and shorter:
    0.819–0.826 s against 0.900–1.195 s, N = 1's range spread by the autovacuum's fallback in 2
    of 10 runs of each round. At N = 2 and 4 the ranges overlap.
  - By the rule, the commit is examined before any rule above is applied. A commit of N tables
    empties N stagings, each in a round trip of its own with its lock, the read under it and its
    `TRUNCATE`, where a commit of one table into N table writers' staging empties one: that is the
    difference between the two cases' commits at N = 4 and 8, about 0.13–0.16 s against
    `parallel/tables/1`. The round trips are well under a millisecond each here, so most of it is
    the server's; this paper does not split it further. Why `parallel/writers/8`'s commit is
    shorter than `/1`'s beyond the fallback is open. The verdicts below are given with the
    examination open.
  - That a commit runs on one backend rests on the plan above, which has no `Gather`; that part
    holds.
- **Spreading one partition's writes passes.**
  - `parallel/writers/4` moves 521 k rows a second against `parallel/writers/1`'s 355 k, 1.47
    times, the ranges of their rounds apart (1.877–1.961 s against 2.672–2.954 s).
  - Within each round the ratio is 1.57 and 1.36.
  - The gain is the staging: 1.760 s at N = 1 against 0.838 s at N = 4, four table writers
    flushing into one staging table and its B-tree. The commit stays about as long, 0.993 s
    against 1.047 s, the ranges overlapping.
  - By the rule, the engine may be asked to spread a partition's writes over several writers, with
    these figures, read at this engine commit and staging index, and the commit's examination
    open. The destination's own split of a flush over several connections waits on the engine's
    answer.
- **Several pipelines as the documented fast way: not met.**
  - `parallel/pipelines/4` moves 696 k rows a second against `parallel/tables/4`'s 537 k, 1.30
    times, below the rule's 1.5. Their ranges are apart: 1.382–1.491 s against 1.829–1.896 s.
  - Within the rounds the ratio was 1.23 and 1.37, neither near 1.5.
  - The user's guide does not document several pipelines as the way to load fast.
- **Profiling by wait events: no case needs it.**
  - At N = 4, staging scales:
    - `tables` 2.26 times (1.730 s over 0.766 s), against its baseline's 2.64;
    - `writers` 2.10 times (1.760 s over 0.838 s), against its baseline's 2.25;
    - `pipelines` 2.29 times (1.773 s over 0.775 s), against its baseline's 2.64.
  - None scales under half its baseline's figure.
  - Each baseline's figure is above 2, so the rig is not examined first.

### What bounds loading at once

**One pipeline is bounded by its commit.**
- A pipeline's commit publishes every table it staged in one transaction, on its session's one
  connection and one backend. It took 0.82–1.18 s of a million rows at the median, 0.82–1.22 s
  over the rounds, whatever the number of tables or table writers: 0.85 s where it empties one
  staging, more where it empties several or an autovacuum makes it delete.
- Staging scales with them, from about 1.75 s at N = 1 to 0.72–0.78 s at N = 8. But the fastest
  round of one pipeline still took 1.667 s, `parallel/writers/8`'s, whose median, 562 k rows a
  second, is the best of one pipeline: about 1.6 times `parallel/writers/1` and half a bare
  `COPY`.
- With staging free, a commit of 0.82–1.18 s and a setup of 0.05–0.13 s would bound one pipeline
  near 0.76–1.15 M rows a second.

**Several pipelines, each with its own commit, are bounded by their sessions opening in turn and,
from four to eight, by their commits at once.**
- Four pipelines' commits ran at once, the longest 0.479 s, about half of one pipeline's.
- `parallel/pipelines/4` and `/8` moved 696 k and 700 k rows a second, the best medians of the
  cases, above every case of one pipeline. Round 2 of `/8` took 1.376 s, 727 k rows a second, the
  best round of any case.
- Eight did hardly better than four. Their setup, the longest among them, grew about 40 ms a
  pipeline, 47, 84, 162 and 305 ms at N = 1, 2, 4 and 8, as their sessions open and create in
  turn under the schema's lock. Their longest commit grew too, from four's 0.479 s to 0.548 s.
- A pipeline is atomic only within itself, so this speed comes at the cost of one commit across the
  tables.

**The bound is the destination's, not the server's.** A bare `COPY` of the same rows into eight
tables at once, `bare-copy/tables/8`, took 0.244 s (0.241–0.247 s), 4.1 M rows a second, on the
same eight cores of the server: about six times the destination's best median, 700 k. So what
holds the destination near 0.7 M rows a second is its own work, its commit and its opening above
all, not the server's hardware.

## Behind a network's latency

A round trip saved is worth its latency, which the bench's server, on the same machine, hardly
has. At `8c14879`, on 2026-12-07, two rounds of the cases that commit often, or merge, reached
their server through the testkit's proxy with no hold, the proxy's path with no timer, and two
more with each message held 500 µs each way ([Reproducing](#reproducing)): round 1 with no hold
then at 500 µs, round 2 the other way. Each run started once the one-minute load had held under
1.0 for 30 s: at a one-minute load average of 0.95 and 0.63 with no hold, and 0.62 and 1.23 at
500 µs, the last read as its record began, after the check. They ended at 1.46–2.80. A run of
round 2 at 500 µs that a build of mine overlapped was run again, and its second run is the one
here; the two differed by under 2 %.

**The latency they ran under.** The runtime's timer has a millisecond's granularity: a hold ends
no sooner than the end of the millisecond its delay falls in, so a round trip pays more than twice
the delay. Before its cases each run timed 200 round trips of `SELECT 1` through the proxy: at
500 µs each way, 3.51–3.53 ms at the median and 4.40–4.53 ms at the 90th percentile; with no
hold, 0.09–0.17 ms and 0.10–0.18 ms. So the runs at 500 µs stand behind a network of about
3.5 ms a round trip, not 1 ms.

Each figure is the median of two rounds' medians, their mean, and their range; the directly
column is that of [Results](#results), whose rounds ran earlier the same night; the last column
is the difference of the medians at 500 µs and with no hold.

| Case | Directly | Through the proxy, no hold | At 500 µs each way | More at 500 µs |
|---|---|---|---|---|
| `append/1000000/10000` | 4.369 s (4.365–4.373 s) | 4.224 s (3.988–4.459 s) | 11.042 s (11.016–11.068 s) | 6.818 s |
| `merge/1000000` | 6.530 s (6.522–6.537 s) | 6.177 s (6.066–6.287 s) | 6.694 s (6.676–6.711 s) | 0.517 s |
| `changes/1000/hard` | 0.100 s (0.098–0.102 s) | 0.101 s (0.092–0.109 s) | 0.512 s (0.510–0.513 s) | 0.411 s |
| `changes/1000/soft` | 0.125 s (0.124–0.126 s) | 0.112 s (0.100–0.124 s) | 0.534 s (0.531–0.537 s) | 0.422 s |

**The parts at 500 µs and with no hold**, the means of the two rounds: the setup, from the
session's open to its table writer's, its creation of the table included where it appends; the
staging; and the commits.

| Case | Setup | Staging | Commit |
|---|---|---|---|
| `append/1000000/10000`, no hold | 57 ms | 2.533 s | 1.608 s |
| `append/1000000/10000`, 500 µs | 451 ms | 5.344 s | 5.241 s |
| `merge/1000000`, no hold | 36 ms | 2.793 s | 3.374 s |
| `merge/1000000`, 500 µs | 333 ms | 2.917 s | 3.443 s |
| `changes/1000/hard`, no hold | 36 ms | 22 ms | 42 ms |
| `changes/1000/hard`, 500 µs | 342 ms | 91 ms | 77 ms |

- **The proxy's own cost is not resolved.** With no hold, `append/1000000/10000` and the merge ran
  faster than directly, 4.224 s and 6.177 s against 4.369 s and 6.530 s, in rounds hours apart
  from those of [Results](#results). A difference smaller than a case's spread from one series
  to another is not resolved. The proxy runs on the bench's runtime, on the performance cores:
  that append took 0.41 s of the bench's CPU a run directly, 0.53–0.54 s through the proxy with
  no hold and 1.42 s at 500 µs.
- **A cycle of a flush and a commit.** `append/1000000/10000`, a hundred cycles, took 11.042 s at
  500 µs against 4.224 s with no hold: 6.82 s more. Its flushes took 28 ms more a cycle and its
  commits 36 ms more: a flush takes 6 round trips and a commit that empties its staging 8, 21 ms
  and 28 ms at the median round trip, the rest round trips slower than the median, 4.5 ms at the
  90th percentile, and what each hold's millisecond timer adds. The opening took 0.39 s more.
- **One flush and one commit.** `merge/1000000` took 0.517 s more, 6.694 s against 6.177 s: its
  opening 0.30 s more, its flush of 20 batches 0.12 s, its commit 0.07 s. `changes/1000/hard` and
  `changes/1000/soft` took 0.411 s and 0.422 s more, about five times their time with no hold:
  of `/hard`'s, 0.31 s is the opening, 69 ms the flush and 35 ms the commit.
- **The opening.** A run is timed from its session's open, so its time holds the session's
  connecting, its opening and the table writer's, and the dial of the pool's connection at the
  first flush. Behind 3.5 ms a round trip it took 0.30–0.31 s more for a table that stands, and
  0.39 s for one the run creates, against 0.10 s more for a change stream's flush and commit
  together: a load of few commits pays its latency in its opening. A test counts a session's
  open on the connection it dials, past its login: 69 round trips at the measured commit, and 50
  at main, which creates nothing of a catalog that stands ([Method](#method),
  [The system under test](#the-system-under-test)). No test counts a table writer's open, or a
  change stream's flush and commit.

## Limits and open questions

- **An append moves a third of a bare `COPY` or less, under the plan's bar of half.** The
  [plan](../../../superpowers/plans/2026-12-03-repository-and-postgres-destination.md) makes an append
  under half of its bare `COPY`, or a merge under a third of its baseline, a finding. Both appends
  are findings, at 35 % and 21 %; the merge, at 85 %, is none. Two things hold an append down,
  by [An append](#an-append):
  - **The staging design**, the engine's: every row written twice, which alone holds an append
    near half of the bare `COPY`.
  - **The staging index of an appending table**, which the engine's planner makes: a B-tree of
    `(_nurt_epoch, _nurt_segment)`, made by `SqlPlanner::staged_index`
    (`crates/nurt-connector/src/sqlgen/tables.rs`) through the default of
    `SqlDialect::create_index` (`crates/nurt-connector/src/sqlgen.rs`). It costs about 0.67 s of
    the staging's `COPY` of a million rows ([An append](#an-append)). The engine chose its
    columns once a commit empties a staging that holds only its rows: what reads it are the
    insert and the delete of a commit that finds a later segment staged, which a load that
    commits every 10 000 rows meets where its table writer flushes segments queued past a
    commit, or that staged fewer than 10 000 rows of the table. A dialect still cannot choose
    its kind, since `create_index` renders every index the planner makes and names none.
- **Staging is logged.** A one-commit append wrote 0.35 GiB of WAL, a bare `COPY` of the same
  rows 0.11 GiB ([Results](#results)). Unlogged staging would write less,
  but the engine's planner writes the staging table's `CREATE TABLE`
  ([ADR 0005](../../../adr/0005-staging-by-binary-copy-through-stage-bulk.md)).
- **An open's round trips.** Behind a network, a load of few commits pays mostly its opening. A
  session's open takes 50 round trips at main; how to send fewer, and what a table writer's open
  takes, are open.
- **No breakdown of a change stream.** Where a change stream's commit spends its time, and how
  that grows with its changes and its table, are not measured. Nor is a change stream's first
  load, a million changes into an empty table.
- **A many-commit load that stages ahead.** Every commit of the cases empties its staging, since
  each flushes and then commits. A load whose table writer flushes segments queued past a commit
  deletes at those commits instead, through the index, and leaves dead rows that later commits'
  reads cross until autovacuum. The next commit alone in that staging, its last among them,
  reads it by a sequential scan, which reads those dead rows too, where the index would pass
  them by. No case measures it.
- **The sequential read's margin is thin.** An append's publish reads a staging that holds only
  its rows in their order because a rule fixed before the figures kept it: its commit fell 51 ms
  against the 50 ms asked, in two rounds whose shift from one to the other was about as large
  as that ([ADR 0009](../../../adr/0009-a-commit-empties-a-staging-that-holds-only-its-rows.md)).
- **A commit's length with N.** The commit of N tables grows with the stagings it empties, and
  that of eight table writers in one table is shorter than that of one. The commit rule asks for
  both to be examined before the other rules are read; this paper names the round trips of the
  first, not the rest of what it costs, nor what shortens the second.
- **One partition's writes through one writer.** The engine writes a partition's rows for a table
  through one writer: on its own production path, four partitions through four writers, the most
  one partition spread over four could reach, move 0.98 times what one partition moves
  ([the engine's ADR 0004](https://github.com/nurt-sh/nurt/blob/b8a28d621083dc58fad38b5cf68392ce63c98656/docs/adr/0004-engine-core.md)).
  Into this destination, four table writers of one table moved 1.47 times the rows of one, which
  passes this paper's rule for asking the engine to spread them.
- **Several pipelines are not the documented way to load fast.** Four pipelines moved 1.30 times
  the rows of four tables in one pipeline, under the rule's 1.5.
- **What the cases do not show.** How the engine routes a run's streams to its writers, which a
  case loading through the engine's own runtime would show; and, at N = 8, what the engine gives
  on four cores.
- **Two rounds.** Every figure here rests on two rounds, by the owner's call, where the paper's
  rules ask three, and its rules are read on two. Eight cases of
  [Loading at once](#loading-at-once) and the bare `COPY` have their two rounds more than 3 %
  either side of their median.
- **An autovacuum takes the emptying from some commits.** An autovacuum of a staging the flush
  just filled holds a lock the commit's lock does not wait for, so the commit deletes instead:
  it stays correct, and costs the speed-up alone, its commit as long as a delete's. The lock
  never waits, so an autovacuum, which gives way only to a lock request that has waited
  `deadlock_timeout`, never gives way to it
  ([ADR 0009](../../../adr/0009-a-commit-empties-a-staging-that-holds-only-its-rows.md)). In the two
  rounds of [Results](#results) it did so in none of the runs of the appends or the merge, but
  in up to four runs of ten of `parallel/writers/1` and `/2`, `parallel/tables/2` and
  `parallel/pipelines/1`, `/2` and `/4`, which the bench counts and names. A staging's
  insert-driven vacuum gains little, since a commit empties or deletes what it holds; whether
  to turn it off, which needs a hook of the engine's dialect, is open.

## Reproducing

The cases, timed, each round on a machine whose one-minute load average is at most 1.0, which the
recipe checks (`NURT_BENCH_LOAD_LIMIT` raises the limit, and the record names it):

```sh
just bench postgres destination 0-3 "" 4-11
```

Run three times. The bench runs on CPUs 0–3 and its server on 4–11, and the record of each run,
with its commit, machine, load and governors, is written to
`target/bench/nurt-connector-postgres-destination-<commit>.txt`.

The cases that commit often, or merge, through the proxy with no hold and then at 500 µs each
way, two rounds each, as here:

```sh
NURT_POSTGRES_BENCH_DELAY_US=0 just bench postgres destination 0-3 'append/1000000/10000|changes/|merge/' 4-11
NURT_POSTGRES_BENCH_DELAY_US=500 just bench postgres destination 0-3 'append/1000000/10000|changes/|merge/' 4-11
```

Each case once, as a test, against the tests' shared server, each printing its readings and
`parallel/tables/1` its plans of the publish, which nextest shows with `--no-capture`:

```sh
just bench-check postgres --no-capture
```

The round trips of a flush, a commit and an open:

```sh
just test postgres -- destination::trips::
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
