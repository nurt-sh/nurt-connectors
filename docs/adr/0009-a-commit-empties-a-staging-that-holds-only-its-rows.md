# ADR 0009: A commit empties a staging that holds only its rows

Status: accepted, 2026-12-06.

## Context

A commit publishes what flushes staged, then removes it from staging. Deleting a million staged
rows by the staging predicate took 0.29–0.34 s of a commit of about 1.2 s, wrote each row to the
WAL again, at `wal_level = logical` whole, and left the rows dead for autovacuum
([the record](../perf/postgres-destination.md)). Postgres's `TRUNCATE` removes a table's rows in
a time of its own whatever they are, by giving the table a new file. It commits and rolls back
with its transaction, changes no index, and takes an `ACCESS EXCLUSIVE` lock.

Emptying is right only where the staging holds no row a later commit publishes. The engine's
planner, from the commit this destination pins, `48f716480`, plans the clear apart from the
publish (`SqlPlanner::clear`):

- `others`, whether the catalog records a segment of the table outside the commit's and those it
  abandons;
- `lock`, the dialect's lock that fails rather than waits (`SqlDialect::lock_alone`);
- `deciding`, the same read under the lock, which for a keyed table also counts the staging, as
  a whole and in the commit's segments, against their records;
- `empty`, the dialect's emptying (`SqlDialect::empty_table`);
- `delete`, a delete a generation, each checked against its records (`Clear::removed`).

It rests on a duty every destination keeps: each staged row is recorded in the transaction that
stages it. A staging the catalog records nothing else of, read under a lock no flush stages past,
holds only the commit's rows and rows nothing publishes. An append's publish states the rows it
inserts (`Publish::appends`), which a destination checks: that count covers an appending
staging's emptying, so where it is not checked the staging is deleted from. It covers it as far
as the engine's contract holds, that a segment's flush ends before the commit that publishes it:
a flush of one of the commit's own segments that committed between its insert and its lock would
be emptied unchecked, where a delete would have refused it.

Three facts of Postgres's shape how a destination may run this:

- a refused statement, as a `LOCK … NOWAIT` another session's lock refuses (`55P03`), aborts the
  transaction until a rollback to a savepoint taken before it;
- at `REPEATABLE READ` every statement of a transaction reads the snapshot its first statement
  took, so a read under the lock would miss a flush that committed after that, and emptying would
  remove that flush's rows;
- a flight prepares what it sends before it sends any of it ([ADR 0008](0008-statements-kept-prepared-and-sent-in-flights.md)),
  and an aborted transaction refuses a preparation as it refuses a statement.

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
at 1,000, and 6.5–7.5 ms against 4.0–4.2 ms at 10,000. `EMPTIES_FROM` is 10,000. The probe sent
its statements over the server's socket: behind a network, an emptying's two round trips more
than a delete's move the size at which it takes less upward.

**The refusal a commit tells is the one that ended its transaction.** A refusal a rollback to a
savepoint recovered from is forgotten, so a `55000` after a refused lock is told by the statement
it refused, as the guide's publications section says.

## Consequences

- A commit alone in its staging, the only commit of a load that commits once, its last, and each
  commit of a load that commits after each flush with nothing staged ahead, empties it. BENCH_FIGURES
- A load that commits as it goes flushes the segments queued before each commit, so its other
  commits find a later segment recorded and delete, as before.
- Once a commit holds a staging's lock, a flush of its table waits for the commit to end: the
  emptying, the segments forgotten, the state and the receipt, milliseconds; for a keyed table
  also `deciding`'s count, a scan of the whole staging under the lock. COUNT_FIGURES A flush of
  another table does not wait, and a flush that holds the staging when the commit asks for the
  lock makes the commit delete.
- An autovacuum or a manual `VACUUM` of a staging, or a session reading it, refuses the lock, so
  that commit deletes. Each refusal costs the delete the emptying would have saved, never a wait.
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
