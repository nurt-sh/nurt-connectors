# ADR 0009: A commit empties a staging that holds only its rows

Status: accepted, 2026-12-06.

## Context

A commit publishes what flushes staged, then removes it from staging. Deleting a million staged
rows by the staging predicate took 0.29–0.34 s of a commit of about 1.2 s, wrote each row to the
WAL again, at `wal_level = logical` whole, and left the rows dead for autovacuum
([the record](../connectors/postgres/perf/destination.md)). Postgres's `TRUNCATE` removes a table's rows in
a time of its own whatever they are, by giving the table a new file. It commits and rolls back
with its transaction, changes no index, and takes an `ACCESS EXCLUSIVE` lock.

Emptying is right only where the staging holds no row a later commit publishes. The engine's
planner, from `48f716480` on, plans the clear apart from the
publish (`SqlPlanner::clear`):

- `others`, whether the catalog records a segment of the table outside the commit's and those it
  abandons;
- `lock`, the dialect's lock that fails rather than waits (`SqlDialect::lock_alone`);
- `deciding`, the same read under the lock, which for an appending table also sums the rows the
  records of the commit's and abandoned segments name, against the rows the commit read of them,
  and for a keyed table counts the staging, as a whole and in the commit's segments, against
  their records;
- `empty`, the dialect's emptying (`SqlDialect::empty_table`);
- `delete`, a delete a generation, each checked against its records (`Clear::removed`).

It rests on a duty every destination keeps: each staged row is recorded in the transaction that
stages it. A staging the catalog records nothing else of, read under a lock no flush stages past,
holds only the commit's rows and rows nothing publishes. An append's publish states the rows it
inserts (`Publish::appends`), which a destination checks: that count covers the rows of an
appending staging the commit read, so where it is not checked the staging is deleted from. A
flush of one of the commit's own segments that commits between the commit's read of their
records and its lock is caught by `deciding`, which finds other rows recorded of them than the
commit read: the staging is deleted from, and the delete, checked against what the commit read,
refuses the commit. The engine flushes a segment before the commit that publishes it, so no load
meets that; the emptying does not rest on it.

Three facts of Postgres's shape how a destination may run this:

- a refused statement, as a `LOCK … NOWAIT` another session's lock refuses (`55P03`), aborts the
  transaction until a rollback to a savepoint taken before it;
- at `REPEATABLE READ` every statement of a transaction reads the snapshot its first statement
  took, so a read under the lock would miss a flush that committed after that, and emptying would
  remove that flush's rows;
- a flight prepares what it sends before it sends any of it
  ([ADR 0008](0008-statements-kept-prepared-and-sent-in-flights.md)), and an aborted transaction
  refuses a preparation as it refuses a statement.

## Decision

**The dialect empties with `TRUNCATE` and locks with `LOCK TABLE … IN ACCESS EXCLUSIVE MODE
NOWAIT`.**

**A commit clears each staging once it has published every table, and empties the ones that hold
only its rows.** For each staging, in the order of its table's name:

1. It deletes, decided before the publish is sent, where the staging's records name fewer than
   `EMPTIES_FROM` rows, 10,000, or where its table's count went unchecked in a flight sent before,
   as a commit that abandons segments sends its publish before it reads them.
2. Otherwise it reads `others` in the publish's flight, beside the read of whether the table's
   trigger or rule may change what its insert counts; where `others` answers 1, or the count was
   not checked, it deletes.
3. Otherwise, in a flight that ends there, it takes a savepoint, the lock, and reads `deciding`
   in a statement of its own, so on a snapshot taken once the lock was granted: 0 empties, at the
   head of the next flight, with the savepoint released; 1 deletes; 2 refuses the commit as
   `Internal`.
4. A lock another session holds, which refuses the lock with `55P03`, a `deciding` that answers
   1, or a refused emptying, as of a role without `TRUNCATE`, rolls back to the savepoint, which
   lets go of the lock, in a round trip of its own, then deletes: the commit never waits to
   empty. Any other refusal of the lock, as a cancel's or a permission's, ends the commit, as
   every other refusal in a commit does.
5. Every delete is checked against its records. The segments are forgotten after every clear.

Every transaction of the destination's runs at `READ COMMITTED`, whatever the database's
default, which emptying rests on; a test pins it, and another shows what a clear at
`REPEATABLE READ` would empty.

**The threshold.** `TRUNCATE` costs its own whatever the rows, and a `DELETE` a row each. The
rule, fixed before the figures: `EMPTIES_FROM` is the smallest of 100, 1,000 and 10,000 rows at
which the clear and its `COMMIT` took less by `TRUNCATE` than by `DELETE` in all three of three
interleaved rounds, on a server started as the bench's. A probe of the clear's statements, each
timed by `psql` in the server's container on a staging holding one append's rows alone, ran two
rounds on 2026-12-06, the third left out by the owner's call: the clear and its `COMMIT` took
2.3–2.4 ms by `DELETE` against 5.1–6.4 ms by emptying at 100 rows, 2.8–3.1 ms against 4.2–6.1 ms
at 1,000, and 6.5–7.5 ms against 4.0–4.2 ms at 10,000. `EMPTIES_FROM` is 10,000. The probe's
`deciding` of an append was `others` read again, as the engine planned it at `48f716480`; the
engine's sums the rows of the commit's segments' records besides, in the same read of the table's
records, which the probe did not time. The probe sent
its statements over the server's socket: behind a network, an emptying's two round trips more
than a delete's move the size at which it takes less upward.

**An append's publish reads a staging that holds only its rows in their order.** Where an
append's commit staged `EMPTIES_FROM` rows or more of a table, its publish's flight runs, before
the insert, a statement that turns index and bitmap scans off for the transaction where `others`,
read within it, answers 0, and turns both back after the insert. The insert then reads the
staging by a sequential scan, in the order its rows were staged, rather than through the index.
It takes no lock: a flush that stages between the read and the insert costs the insert time,
never a row, since the insert keeps its predicate. The insert is prepared for its one use, so
it is planned under the settings each commit gives it, and no plan cached by an earlier commit
outlives them; a test of one session's commits, alone, alone with their emptying refused, and
with a segment staged after them, reads each insert's own scans of the staging and finds each
alone in order and each beside a later segment by the index. The rule, fixed before the
figures: keep it
only where `append/1000000/once`'s commit falls by 0.05 s or more against the code without it,
the ranges of the rounds apart, and `append/1000000/10000` does not regress past its range. Two
interleaved rounds, by the owner's call, on 2026-12-07: the commit took 781 and 823 ms against
828 and 879 ms, 51 ms less at the mean, the ranges 5 ms apart; `append/1000000/10000` took 3.903
and 4.391 s against 3.870 and 4.392 s. It passes, narrowly.

**The refusal a commit tells is the one that ended its transaction.** A refusal a rollback to a
savepoint recovered from is forgotten, so a `55000` after a refused lock is told by the statement
it refused, as the guide's publications section says.

## Consequences

- A commit alone in its staging, the only commit of a load that commits once, its last, and each
  commit of a load that commits after each flush with nothing staged ahead, empties it. On the
  bench, this change, run as `8c14879` ahead of its rebase onto `c744a4c`, against its own first
  commit, the destination at the engine's `48f716480` before the rest of the change, in two
  interleaved rounds by the owner's call on 2026-12-07:
  - the commit of a million rows into one table, `parallel/tables/1`, took 0.842 and 0.866 s
    against 1.185 and 1.302 s;
  - the one-commit append took 2.675 s against 2.917 s;
  - the merge took 6.530 s against 6.963 s;
  - an append's WAL was 0.35 GiB against 0.41 GiB;
  - the append that commits every 10 000 rows took 4.369 s against 4.276 s, within its range,
    4.138–4.414 s.
  The rules fixed before the figures (that commit falls by 0.2 s or more, the ranges apart, and
  neither that append nor the merge regresses past its range) all hold.
- A load that commits as it goes flushes the segments queued before each commit, so its other
  commits find a later segment recorded and delete. Their rows stay dead until a vacuum, and the
  next commit alone in that staging reads them in its sequential scan, where an index scan would
  pass them by; no bench case measures it.
- Once a commit holds a staging's lock, a flush of its table waits for the commit to end: the
  emptying, the segments forgotten, the state and the receipt, milliseconds; for a keyed table
  also `deciding`'s count, a scan of the whole staging under the lock: 45 ms (42–46 ms) in the
  bench's merge of a million rows, in a profile of its commits; 30.9–31.1 ms in three runs for a
  million staged rows of the merge's shape held in shared buffers, timed alone on a server
  started as the bench's on 2026-12-06; and 0.18 ms where another segment is recorded, its scan
  never executed. A flush of another table does not wait, and a flush that holds the staging
  when the commit asks for the lock makes the commit delete.
- An autovacuum or a manual `VACUUM` of a staging, or a session reading it, refuses the lock, so
  that commit deletes. Each refusal costs the delete the emptying would have saved, never a wait,
  and the commit stays correct. An autovacuum gives way only to a lock request that has waited
  `deadlock_timeout`, which a lock that never waits does not; a bounded wait past
  `deadlock_timeout` was weighed for the identity migration and not taken, and the lock here
  keeps to never waiting. On the bench, an autovacuum of a staging its flush had just filled took
  the emptying from up to 4 of 10 runs of the cases that load at once, `parallel/writers/1` and
  `/2`, `parallel/tables/2` and `parallel/pipelines/1`, `/2` and `/4`, and from no run of the
  appends or the merge.
- An emptying commit takes two round trips more than one that deletes, one more for each further
  staging it empties, and one that falls back one more for its rollback; a test pins the first.
- Under a publication of truncates, an emptying sends subscribers a `TRUNCATE` of the staging
  table, in place of a delete of each row it published; an emptying needs no replica identity and
  logs no row.
- The bench counts how each run's commits cleared their stagings, emptied or why they deleted, so
  a round whose clears fell back is read apart.

## Alternatives

- **Delete once the commit is known to have landed.** It moves the delete out of the commit, but
  not out of the load, and a commit sent again publishes from staging, so the rows would have to
  outlive the answer. Rejected for now.
- **Empty at any size.** Below about 10,000 rows a `DELETE` of the rows takes less than a
  `TRUNCATE`, whose new file, catalog rows and WAL cost the same whatever the rows.
- **Wait for the lock.** A commit would wait behind every flush of the table, every autovacuum and
  every reader, and add an edge to the order of locks every session keeps (ADR 0004).
- **Read the table's triggers where its table writer opens.** A trigger can be made at any time;
  read in the commit's flight, once the insert holds the table, the read is what the insert met.

## Open questions

- **Insert-driven autovacuum of a staging.** A staging fills by inserts and is emptied or
  deleted from by the commit that publishes it, so the vacuum its inserts trigger gains little
  and can take the emptying from that commit. Turning it off per staging table, with the
  `autovacuum_vacuum_insert_threshold = -1` storage parameter, needs a hook of the engine's
  dialect, since the engine's planner writes the staging's `CREATE TABLE`. Whether to, and what
  autoanalyze of a staging should do, is open.
- **The threshold behind a network.** `EMPTIES_FROM` was measured over the server's socket; an
  emptying's two round trips more than a delete's raise the size at which it pays where each
  round trip costs a millisecond or more.
