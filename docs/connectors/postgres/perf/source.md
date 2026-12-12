# The Postgres source's performance

How fast the Postgres source reads a table, beside Postgres sending the same rows by hand, at
its defaults and at the other values of the knobs its rules weigh. Every figure names the commit
it was measured at.

## Abstract

The cases read a table of 2,200,000 rows of ten mixed columns, 246 MiB, from a Postgres 18 server
on the same laptop, from its shared buffers: whole, in one partition, and in the ranges of its key
a plan splits it in, each beside the same statements run bare by `tokio-postgres`. The cases
sweep the batch size, the readers and the range size one at a time, around the defaults.

The figures are of the source at `91901feb`, the engine at `646d751d2`: the mean of two rounds,
the second running the cases in reverse ([Method](#method)).

| Case | Time a run | Share of its baseline | What it means |
|---|---|---|---|
| `whole/65536` | 1.548 s | 99.9 % of a bare `COPY` | Read whole, by one connection, the source moves 1.42 M rows a second, as many as Postgres sends bare |
| `ranges/32MiB/2/65536` | 0.844 s | 97.2 % | Two connections reading the table's eight ranges move 2.61 M, 2.5–3 % behind their baseline in both rounds |
| `ranges/32MiB/4/65536`, the defaults | 0.493 s | 92.1 % | Four connections move 4.46 M, 3.1 times whole, their two rounds 11.7 % apart; 0.444 s and 4.95 M in two rounds more |
| `ranges/32MiB/8/65536` | 0.467 s | 54.7 % | Eight connections move no more than four: the source keeps 1.9 CPUs busy at both, on a runtime of two workers, while bare `COPY` at eight takes 0.256 s |

No default moves: `batch_rows` stays 65,536, `readers` 4 and the range size 32 MiB. A ranged
case's time follows its place in its round, by up to 23 % of its figure, far more than the 3 % and
5 % the rules for the batch size and the readers weigh; [The rules](#the-rules) give the numbers.

## The system under test

What the source does, as far as it bears on time. The [guide](../source.md#reading-a-table) holds
the rest.

- **A plan.** From empty state, the source reads the histogram `ANALYZE` keeps of the key's
  leading column and splits the table into one range for each 32 MiB of it, as `pg_table_size`
  counts it, at most 32 ([ranges of a key](../source.md#ranges-of-a-key)). The plan is a
  transaction of its own, before any read; it took 6.7–8.0 ms here.
- **A read.** Each partition is read in one `REPEATABLE READ` transaction on one of the source's
  connections, of which at most `readers` are open at once: the pool's check of its idle
  connection, the table's lock, the check of the catalog, the timeouts it lifts, the range's
  bounds, and `COPY (SELECT …) TO STDOUT (FORMAT binary)` in the key's order, which Postgres
  plans as an index scan of the key, `Index Scan using events_pkey on events`. The source decodes
  the rows into Arrow batches of at most `batch_rows` rows as they come, pushes each as it fills,
  and checkpoints at the key of each batch's last row as it pushes the next.
- **The engine's side.** In its process, the engine reads at most 16 partitions at once, each
  into a channel of 16 events, held to the limits an in-process read is held to: frames of
  27.99 MiB and batches of at most 1,048,576 rows. The source's pool decides how many of them read
  at once.
- **The runtime.** The source decodes on the engine's runtime, which the engine's CLI builds in a
  process of its own with half the CPUs that process may use as workers, two at least: two workers
  on the bench's four CPUs.

## Method

- **Code.** Every figure is of the source at `91901feb`, the engine at `646d751d2`, measured on
  2026-12-12. Main differs from `91901feb` by docs, comments, an example, and recipes and a
  workflow's comment no case runs.
- **The table.** 2,200,000 rows of the engine's passthrough bench's ten mixed columns, three 64-bit
  integers, two floats, two short strings, a timestamp, a boolean and a 32-bit integer, named,
  typed and valued as the engine's fixtures make them, built through `nurt-testkit` as the
  [destination's bench](destination.md#method) builds its rows. They are
  copied in by binary `COPY` in the key's order, keyed by `id` once filled, then frozen, analysed
  and checkpointed as the server's superuser, once a round: 258,080,768 bytes as `pg_table_size`
  counts it, 246.12 MiB, 246.03 MiB of it its main fork, its key's index 47.15 MiB, 101 bounds in
  the histogram of `id`. It splits in 16, 8 and 4 ranges at 16, 32 and 64 MiB. The server's 1 GB
  of shared buffers holds the table and its index, so once a case's first run has read them,
  every run reads from memory. Each round makes and analyses its table afresh, and its plans
  split it at the bounds of that round's histogram: at 16 MiB, its reads sent 45 batches a run in
  round 1 and 44 in round 2.
- **Cases.**

  | Case | What a run times | Baseline |
  |---|---|---|
  | `whole/<batch_rows>` | The source reads the table as one partition, `whole:<tag>`, split by a range size larger than any table, at that batch size | `bare-whole` |
  | `ranges/<MiB>MiB/<readers>/<batch_rows>` | The source reads the ranges a plan at that range size splits the table in, with that many readers, at that batch size | `bare-ranges/<MiB>MiB/<readers>` |
  | `bare-whole` | The statements the source sends for `whole`, from `bench::statements`, run bare by one `tokio-postgres` client: `BEGIN`, the `COPY`, its messages drained and let go of, `COMMIT` | |
  | `bare-ranges/<MiB>MiB/<readers>` | The statements of each range, run so by as many clients as the source has readers, each taking the next range free, all at once | |

  The batch sizes 8,192, 16,384 and 65,536 are swept in `whole` and in `ranges/32MiB/4`; the
  readers 2, 4 and 8 in `ranges/32MiB/*/65536`; the range sizes 16, 32 and 64 MiB in
  `ranges/*/4/65536`. The source splits a table by the range size the case names through the
  bench's factory, `bench::source_factory` in
  [`src/bench.rs`](../../../../crates/nurt-connector-postgres/src/bench.rs); the source's own is
  32 MiB.
- **Timing.** A source case from its first read's start to its last read's end, every batch taken:
  each read's wait for a slot of the engine's and for a connection, its check, transaction, lock
  and check of the catalog, its timeouts, bounds and `COPY`, the decoding, the pushes and the
  checkpoints, its `COMMIT`, and the copy of each batch's first row the checks read. The
  connection, the discovery and the plan are outside it; the pool's connections past the first
  are dialed in criterion's warm-up run. A baseline from its first `BEGIN` to its last
  `COMMIT`'s answer, its clients connected and set as a session the source dials is set before
  its time. Both reach the server in the clear, as the same role, at the port its container
  publishes on the loopback. The bench drives the source as the engine drives it in its process,
  through its engine-facing calls, each partition on a task of its own; each event is taken as
  it comes and let go of.
- **Checks.** After each run, none of it timed: a source case's batches hold every row once, each
  batch of a read but its last the batch size, a checkpoint after each batch but a read's last,
  and each batch's first row the values the fixtures make for its id; the source holds exactly the
  connections it reads with; every plan of a range size names the partitions the first named, and
  so do its baseline's statements; a baseline's `COPY`s send one message a row and one for each
  read's trailer, every run the same bytes as its first, and the bytes of their rows those of one
  `COPY` of the whole table. The
  [bench's module doc](../../../../crates/nurt-connector-postgres/benches/source.rs) holds the
  whole of them. No run of any round failed one.
- **Server.** The testkit's bench server: Postgres 18.7 (Debian 18.7-1.pgdg13+5), the `postgres`
  image of major 18 by its digest
  `sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328`, with `fsync=on`,
  `synchronous_commit=on`, `shared_buffers=1GB`, `work_mem=4MB`,
  `max_parallel_workers_per_gather=2` and `jit=on` as the server's settings, its data on a named
  Docker volume on the host's disk, removed with the server after each round. Its container has a
  memory limit of 6 GiB.
- **Machine.** An Intel Core Ultra X7 358H, one thread a core: four performance cores (CPUs 0–3,
  up to 4.7–4.8 GHz), eight efficient cores (4–11, up to 3.7 GHz) and four low-power efficient
  cores (12–15, up to 3.3 GHz, without L3 cache); 31 GiB of memory; an NVMe disk of 2 TB, encrypted
  by LUKS, with btrfs under Docker's data root; Linux 7.2.15 (Omarchy); Docker 29.9.2; rustc
  1.98.1; mains power. Governor `powersave` with energy preference `balance_performance` on every
  CPU, which each round's record prints for the twelve CPUs of the bench and its server.
- **Running.** `just bench postgres source 0-3 "" 4-11`: the bench's process on the four
  performance cores and the server's container on the eight efficient cores, the four low-power
  cores left to the rest of the machine. Release profile, `lto = "fat"`, `codegen-units = 1`. Criterion, ten samples
  of one run each after one warm-up run; one server a round. A script outside the repository
  built the bench once, at `91901feb`, and started each round once, for 30 s sampled every 5 s,
  the one-minute load average had stayed at or under 0.90, the laptop had been on mains and every
  CPU's energy preference had been `balance_performance`, and checked the last two again as the
  round ended; no limit was raised.
- **Rounds.** Four, on 2026-12-12, one after another:
  - round 1, every case in its order;
  - round 2, every case in reverse, `NURT_POSTGRES_BENCH_SOURCE_ORDER=reverse`;
  - rounds 3 and 4, forward and then reverse, the cases of the defaults the rules named in rounds
    1 and 2 beside those of the defaults, `NURT_POSTGRES_BENCH_SOURCE_DEFAULTS=8192,8,32` and the
    filter `^snapshot/(whole/(8192|65536)|bare-whole|ranges/32MiB/4/65536|bare-ranges/32MiB/(4|8)|ranges/32MiB/8/8192)$`,
    seven cases ([What the rules gave](#what-the-rules-gave)).

  A round run before them on the laptop's battery, at energy preference `balance_power`, is not
  among the figures: a round at another energy preference is comparable neither with these nor
  with the destination's paper, measured on mains at `balance_performance`.
- **Load.** The one-, five- and fifteen-minute load averages as the four rounds started were 0.51,
  22.59 and 60.42; 0.66, 9.04 and 43.78; 0.65, 4.61 and 32.91; and 0.60, 2.49 and 24.33: the
  longer averages still fell from work that ended before round 1. The one-minute averages were
  4.62, 3.03, 3.26 and 2.48 as they ended. A load average counts the bench's own work, its
  server's among it, as it counts other work's.
- **Reading.** A case's figure in a round is criterion's median of its ten timed runs, the mean
  of the 5th and the 6th, which the bench prints. Its figure here is the mean of its two rounds'
  figures, with their range; its rows a second are 2,200,000 over that mean. Its share of its
  baseline is the baseline's mean over its own, with the range of its share within each round.

## Results

The source at `91901feb`, the engine at `646d751d2`, the machine and server above, 2026-12-12,
rounds 1 and 2.

| Case | Round 1 | Round 2 | Mean | Range of the rounds | Rows a second | Share of its baseline |
|---|---|---|---|---|---|---|
| `whole/8192` | 1.542 s | 1.579 s | 1.560 s | 0.037 s (2.4 %) | 1.41 M | 99.1 % (97.1–101.2 %) |
| `whole/16384` | 1.546 s | 1.571 s | 1.558 s | 0.025 s (1.6 %) | 1.41 M | 99.3 % (97.6–101.0 %) |
| `whole/65536` | 1.551 s | 1.546 s | 1.548 s | 0.005 s (0.3 %) | 1.42 M | 99.9 % (99.2–100.6 %) |
| `bare-whole` | 1.561 s | 1.533 s | 1.547 s | 0.028 s (1.8 %) | 1.42 M | |
| `ranges/32MiB/4/8192` | 425.0 ms | 514.5 ms | 469.8 ms | 89.6 ms (19.1 %) | 4.68 M | 96.7 % (86.6–108.9 %) |
| `ranges/32MiB/4/16384` | 445.2 ms | 515.8 ms | 480.5 ms | 70.6 ms (14.7 %) | 4.58 M | 94.5 % (86.4–104.0 %) |
| `ranges/32MiB/4/65536` | 464.2 ms | 522.0 ms | 493.1 ms | 57.8 ms (11.7 %) | 4.46 M | 92.1 % (85.4–99.7 %) |
| `bare-ranges/32MiB/4` | 462.9 ms | 445.6 ms | 454.3 ms | 17.3 ms (3.8 %) | 4.84 M | |
| `ranges/32MiB/2/65536` | 843.6 ms | 845.1 ms | 844.3 ms | 1.5 ms (0.2 %) | 2.61 M | 97.2 % (97.0–97.5 %) |
| `bare-ranges/32MiB/2` | 822.2 ms | 819.9 ms | 821.1 ms | 2.3 ms (0.3 %) | 2.68 M | |
| `ranges/32MiB/8/65536` | 469.8 ms | 465.2 ms | 467.5 ms | 4.6 ms (1.0 %) | 4.71 M | 54.7 % (52.4–56.8 %) |
| `bare-ranges/32MiB/8` | 267.0 ms | 244.0 ms | 255.5 ms | 23.0 ms (9.0 %) | 8.61 M | |
| `ranges/16MiB/4/65536` | 531.6 ms | 445.6 ms | 488.6 ms | 86.0 ms (17.6 %) | 4.50 M | 90.0 % (85.1–95.9 %) |
| `bare-ranges/16MiB/4` | 452.3 ms | 427.1 ms | 439.7 ms | 25.2 ms (5.7 %) | 5.00 M | |
| `ranges/64MiB/4/65536` | 507.5 ms | 404.5 ms | 456.0 ms | 103.0 ms (22.6 %) | 4.82 M | 89.4 % (84.8–95.1 %) |
| `bare-ranges/64MiB/4` | 430.2 ms | 384.9 ms | 407.5 ms | 45.3 ms (11.1 %) | 5.40 M | |

The cases ran in the table's order in round 1 and in its reverse in round 2: `whole/8192` 1st and
16th, `ranges/32MiB/4/65536` 7th and 10th, `ranges/64MiB/4/65536` 15th and 2nd.

**The readings of a run**, as the bench prints them, of round 1 and round 2: the longest and the
shortest read of a partition, each from when it took its slot to its end, its wait for a
connection among it, the longest lasting as long as the run within 0.2 ms in every case; the
batches and checkpoints a run sent; the bench process's CPU a run; and that CPU a second of the
run, the CPUs it kept busy.

| Case | Longest read | Shortest read | Batches, checkpoints | CPU a run | CPUs busy |
|---|---|---|---|---|---|
| `whole/8192` | the run | the run | 269, 268 | 0.94, 0.96 s | 0.61, 0.61 |
| `whole/16384` | the run | the run | 135, 134 | 0.91, 0.92 s | 0.59, 0.59 |
| `whole/65536` | the run | the run | 34, 33 | 0.90, 0.91 s | 0.58, 0.59 |
| `bare-whole` | | | | 0.30, 0.29 s | 0.19, 0.19 |
| `ranges/32MiB/4/8192` | the run | 204.0, 238.8 ms | 272–273, 264–265 | 0.81, 0.98 s | 1.91, 1.90 |
| `ranges/32MiB/4/16384` | the run | 211.9, 242.1 ms | 138, 130 | 0.85, 0.99 s | 1.91, 1.92 |
| `ranges/32MiB/4/65536` | the run | 220.4, 244.3 ms | 38, 30 | 0.89, 1.00 s | 1.92, 1.92 |
| `bare-ranges/32MiB/4` | | | | 0.30, 0.31 s | 0.65, 0.68 |
| `ranges/32MiB/2/65536` | the run | 201.0, 194.3 ms | 38, 30 | 0.98, 0.94 s | 1.16, 1.11 |
| `bare-ranges/32MiB/2` | | | | 0.29, 0.29 s | 0.35, 0.35 |
| `ranges/32MiB/8/65536` | the run | 343.7, 323.8 ms | 38, 30 | 0.91, 0.90 s | 1.93, 1.92 |
| `bare-ranges/32MiB/8` | | | | 0.32, 0.26 s | 1.20, 1.07 |
| `ranges/16MiB/4/65536` | the run | 129.4, 101.8 ms | 45 and 44, 29 and 28 | 1.00, 0.83 s | 1.89, 1.86 |
| `bare-ranges/16MiB/4` | | | | 0.33, 0.28 s | 0.72, 0.66 |
| `ranges/64MiB/4/65536` | the run | 506.2, 396.7 ms | 36, 32 | 0.99, 0.78 s | 1.94, 1.93 |
| `bare-ranges/64MiB/4` | | | | 0.32, 0.28 s | 0.74, 0.73 |

- **Memory.** The server's container held at most 0.35–0.42 GiB of anonymous and shared memory in
  any 10 ms sample of a case, the most at eight readers, of its 6 GiB; the bench process's peak
  resident set was at most 0.30 GiB. Nothing was killed.
- **Batches.** Every batch of a read but its last held the case's batch size, and the largest
  batch of every case held it: no limit but `batch_rows` bounded a batch.

## What holds in every round

- **Read whole, the source moves as many rows as a bare `COPY`.** Its share of its baseline was
  97.1–101.2 % within each of rounds 1 and 2, at every batch size, and 96.2–97.6 % within rounds 3
  and 4 ([What the rules gave](#what-the-rules-gave)), against a baseline whose own rounds were
  1.8 % and 3.8 % apart. Its three batch sizes' means lie within 0.8 % of one another. It keeps
  0.58–0.63 CPUs busy.
- **At two readers the source is 2.5–3 % behind its baseline, in both rounds alike**: 97.5 % and
  97.0 % of its rate, the source's two rounds 0.2 % apart and its baseline's 0.3 %. **At four, it
  keeps up with its baseline within the rounds' spread**: its five cases' shares within a round
  run from 84.8 % to 108.9 %, the source ahead of its baseline in round 1 where it ran before it,
  and the defaults' case read 99.7 % and 85.4 % in rounds 1 and 2, 100.0 % and 90.6 % in rounds 3
  and 4.
- **At eight readers the source reaches about 54 % of its baseline**: 56.8 % and 52.4 % at 65,536
  rows a batch, 54.3 % and 52.6 % at 8,192. It keeps 1.91–1.93 CPUs busy there, as it keeps
  1.86–1.94 at four: its CPU a run, 0.77–1.00 s, over its two workers is 0.39–0.50 s, about its
  runs' time at four and at eight readers. The bare clients at eight keep 1.01–1.20 CPUs busy and
  take 212–267 ms. A range's read at eight readers took 292–359 ms at the shortest, against
  194–201 ms at two. Eight readers on four CPUs meet the limit of a runtime of two workers, as the
  CPU readings show; no reading here names more of what holds them there.

## The rules

### As they were fixed before the rounds

The bench's module doc held these rules before any case ran, for the source on the engine's own
runtime as its CLI builds it on the bench's CPUs, two workers on four, each read on two rounds,
the second in reverse, each case's figure the mean of its two rounds':

- `batch_rows`: the default is the smallest of 8,192, 16,384 and 65,536 within 3 % of the best
  rows a second in `whole` and within 3 % of the best in `ranges/32MiB/4`.
- `readers`: the default is the smallest of 2, 4 and 8 within 5 % of the best rows a second in
  `ranges/32MiB/*/65536`.
- `RANGE_BYTES`: of 16, 32 and 64 MiB, 32 MiB stays unless a candidate moves at least 5 % more
  rows a second than 32 MiB with the ranges of their rounds apart, the candidate's slowest round
  faster than 32 MiB's fastest.
- `MAX_RANGES` is not measured: on one table its effect on speed is the count of ranges, which the
  range-size sweep traces, and it bounds state and the engine's partitions, which no speed figure
  moves.
- Where two or more rules move defaults, `whole` and `ranges` run at the new defaults beside the
  old, two rounds more; the new defaults stand where neither case is slower than at the old beyond
  the ranges of their rounds, and otherwise only the rule of the largest gain moves its default.

### What the rules gave

Read on rounds 1 and 2, the rules as fixed moved two defaults:

- **`batch_rows` to 8,192.** In `whole` the best is 65,536, 1,420.7 k rows a second, and every size
  is within 3 % of it: 8,192 at 99.23 %, 16,384 at 99.36 %. In `ranges/32MiB/4` the best is 8,192,
  4,683.2 k: 16,384 is at 97.76 %, within, and 65,536 at 95.26 %, outside. The smallest within 3 %
  in both is 8,192.
- **`readers` to 8.** The best is 8 readers, 4,706.0 k rows a second: 4 readers are at 94.80 %,
  outside 5 % by 0.2 points, and 2 at 55.37 %.
- **`RANGE_BYTES` stays 32 MiB.** 16 MiB moves 0.92 % more rows a second than 32 MiB, under 5 %.
  64 MiB moves 8.13 % more, but its slowest round, 507.5 ms, is not faster than 32 MiB's fastest,
  464.2 ms.

Two rules moved, so rounds 3 and 4 ran the defaults they named, `8192,8,32`, beside the defaults:

| Case | Round 3 | Round 4 | Mean | Range of the rounds | Rows a second | Share of its baseline |
|---|---|---|---|---|---|---|
| `whole/8192`, named | 1.554 s | 1.518 s | 1.536 s | 0.036 s (2.3 %) | 1.43 M | 96.9 % (96.2–97.6 %) |
| `whole/65536`, the default | 1.554 s | 1.506 s | 1.530 s | 0.048 s (3.1 %) | 1.44 M | 97.3 % (97.0–97.6 %) |
| `bare-whole` | 1.517 s | 1.461 s | 1.489 s | 0.056 s (3.8 %) | 1.48 M | |
| `ranges/32MiB/4/65536`, the defaults | 444.4 ms | 444.0 ms | 444.2 ms | 0.5 ms (0.1 %) | 4.95 M | 95.3 % (90.6–100.0 %) |
| `bare-ranges/32MiB/4` | 444.4 ms | 402.0 ms | 423.2 ms | 42.4 ms (10.0 %) | 5.20 M | |
| `bare-ranges/32MiB/8` | 266.9 ms | 212.1 ms | 239.5 ms | 54.8 ms (22.9 %) | 9.19 M | |
| `ranges/32MiB/8/8192`, named | 491.2 ms | 403.1 ms | 447.1 ms | 88.1 ms (19.7 %) | 4.92 M | 53.6 % (52.6–54.3 %) |

At the named defaults `whole` moved 0.39 % fewer rows a second and `ranges` 0.66 % fewer, neither
slower beyond the ranges of their rounds: the fastest round at the named defaults, 1.518 s and
403.1 ms, is not slower than the slowest at the old, 1.554 s and 444.4 ms. By the rules as fixed,
the named defaults stood.

### Why no default moved

The gaps that moved both rules follow a case's place in its round, not the knob.

- **The source's cases at four readers slow as each round runs.** In round 1, in their order, 5th
  to 7th, 13th and 15th: 425.0, 445.2 and 464.2 ms, then 531.6 and 507.5 ms. In round 2, reversed,
  2nd and 4th, then 10th to 12th: 404.5 and 445.6 ms, then 522.0, 515.8 and 514.5 ms.
- **Cases that ran mid-round in both orders repeat within 1 %.** `ranges/32MiB/2/65536`, 9th and
  8th, 843.6 and 845.1 ms; `ranges/32MiB/8/65536`, 11th and 6th, 469.8 and 465.2 ms; and
  `ranges/32MiB/4/65536` in rounds 3 and 4, 4th of 7 both ways, 444.4 and 444.0 ms.
- **A case that ran last and then first moved by 18 %.** `ranges/32MiB/8/8192` took 491.2 ms
  7th of 7 and 403.1 ms 1st. The ranged baselines ran faster where they ran earlier:
  `bare-ranges/64MiB/4` 430.2 ms 16th and 384.9 ms 1st, `bare-ranges/16MiB/4` 452.3 ms 14th and
  427.1 ms 3rd, `bare-ranges/32MiB/8` 267.0 ms 12th and 244.0 ms 5th, and 266.9 ms 6th and
  212.1 ms 2nd in rounds 3 and 4. `bare-whole` did not: 1.561 s 4th and 1.533 s 13th.

So:

- **The `batch_rows` gap is round 1's order alone.** There the three batch sizes ran 425.0, 445.2
  and 464.2 ms in their running order. In round 2, run the other way, they lie within 1.5 %,
  514.5, 515.8 and 522.0 ms, and `whole` is flat across them.
- **Four readers missed their band by 0.2 points because their round-2 run came late**, 10th of
  16: 522.0 ms against 464.2 ms 7th in round 1. In rounds 3 and 4, 4th both ways, they took 444.4
  and 444.0 ms, 4,953 k rows a second, more than eight readers' 4,706 k in rounds 1 and 2.
- **64 MiB's 8 % is the same effect**: 507.5 ms 15th in round 1 and 404.5 ms 2nd in round 2. Of
  the three rules, only `RANGE_BYTES`' asked the ranges of the rounds apart, and that clause is
  what kept 32 MiB.

This paper names no cause of the drift within a round: nothing here measured one.

### The rules as they stand

Each knob's rule asks what `RANGE_BYTES`' asks: no candidate moves a default unless the ranges
of their rounds are apart, the candidate's slowest round faster than the default's fastest. The
bench's module doc states them:

- `batch_rows`: of 8,192, 16,384 and 65,536, 65,536 stays unless a candidate is within 3 % of the
  best rows a second both in `whole` and in `ranges/32MiB/4`, its slowest round faster than
  65,536's fastest in one of them at least; the smallest such candidate is then the default.
- `readers`: of 2, 4 and 8, 4 stays unless a candidate is within 5 % of the best rows a second in
  `ranges/32MiB/*/65536`, its slowest round faster than 4's fastest; the smallest such candidate is
  then the default.
- `RANGE_BYTES` and `MAX_RANGES`, and the rule for two or more moved defaults, as above.

Read on rounds 1 and 2, they move nothing:

- **`batch_rows` stays 65,536.** In `ranges/32MiB/4`, 8,192's slowest round, 514.5 ms, and
  16,384's, 515.8 ms, are not faster than 65,536's fastest, 464.2 ms; in `whole`, 1.579 s and
  1.571 s against 1.546 s.
- **`readers` stays 4.** Eight readers' slowest round, 469.8 ms, is not faster than four's
  fastest, 464.2 ms; two readers are not within 5 %.
- **`RANGE_BYTES` stays 32 MiB**, as above.

No two rules move, so the rule for two or more moved defaults does not apply; rounds 3 and 4 stand
as measured.

## Limits and open questions

- **Two rounds, and a drift wider than the rules' bands.** A ranged case's two rounds lie up to
  23 % apart, with its place in its round, against bands of 3 % and 5 %. Under the rules as they
  stand, a knob whose gain is smaller than that spread is not resolved by two rounds, and what
  moves a case with its place in a round is not measured.
- **What holds a ranged read at four and eight readers.** The source keeps its two workers busy
  there, and eight readers move no more rows than four; no profile of its CPU was taken, and a
  read on a runtime of more workers, as a host process with more CPUs builds, is not measured.
- **One table.** Ten mixed columns, a 64-bit key and 2.2 million rows, read from shared buffers.
  A read from disk, wide or text-heavy rows, a key of another type, a table read whole for want of
  a key, a view, and a read by a cursor column are not measured.
- **The source alone.** The bench drives the source as the engine does in its process, to the
  engine's channel; no case reads through a whole pipeline into a destination, or from a source
  spawned or reached over the network, whose frames cross a pipe or TLS.
- **`MAX_RANGES`**, as its rule says, is not measured.

## Reproducing

Each round on a machine whose one-minute load average is at most 1.0, which the recipe checks
(`NURT_BENCH_LOAD_LIMIT` raises the limit, and the record names it), the second of each pair in
reverse:

```sh
just bench postgres source 0-3 "" 4-11
NURT_POSTGRES_BENCH_SOURCE_ORDER=reverse just bench postgres source 0-3 "" 4-11
```

The bench runs on CPUs 0–3 and its server on 4–11, and the record of each run, with its commit,
machine, load and governors, is written to
`target/bench/nurt-connector-postgres-source-<commit>.txt`, which the next run at the same commit
writes over: copy each away before the next.

The defaults the rules named in rounds 1 and 2 beside the defaults, as in rounds 3 and 4:

```sh
filter='^snapshot/(whole/(8192|65536)|bare-whole|ranges/32MiB/4/65536|bare-ranges/32MiB/(4|8)|ranges/32MiB/8/8192)$'
NURT_POSTGRES_BENCH_SOURCE_DEFAULTS=8192,8,32 just bench postgres source 0-3 "$filter" 4-11
NURT_POSTGRES_BENCH_SOURCE_DEFAULTS=8192,8,32 NURT_POSTGRES_BENCH_SOURCE_ORDER=reverse just bench postgres source 0-3 "$filter" 4-11
```

Each case once, as a test, against the tests' shared server, on a table of a twentieth of the rows,
with the two the set `8192,2,16` adds, each printing its readings, which nextest shows with
`--no-capture`:

```sh
just bench-check postgres --no-capture
```
