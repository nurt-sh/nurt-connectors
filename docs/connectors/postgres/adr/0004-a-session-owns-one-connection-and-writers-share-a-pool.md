# ADR 0004: A session owns one connection, and table writers share a pool

Status: accepted, 2026-12-04.

## Context

The engine opens a destination session for each attempt of a run, calls its schema changes and
commits one at a time, through `&mut self`, and calls its table writers at once, up to the
`max_parallel_writers` the destination declares. Two sessions of one pipeline may overlap, a
newer one fencing an older one that has not yet ended, and pipelines may share a schema. A
Postgres connection runs one transaction at a time, and a `COPY` holds its connection until it
ends.

Postgres takes locks a destination has to order. A transaction that creates a table creates its
row type, and two that create one name at once fail on the catalog's unique index rather than
wait. `CREATE INDEX IF NOT EXISTS` takes a `SHARE` lock on its table even where the index exists,
which waits for every transaction writing the table. A commit locks its pipeline's fence row
`FOR UPDATE`, then the tables it publishes into and the catalog's, while a newer session's open
that creates the catalog locks its tables, then that fence row.

## Decision

**A session owns one connection,** dialed when it opens and kept for its life. Its open, schema
changes, table writers' readying, discard and commits each run as one transaction on it, at
`READ COMMITTED`. Where it is lost, every later call fails as `Transient`, and the engine's next
attempt opens a new session.

**Table writers share a pool** of at most `writers` connections, the destination's
`max_parallel_writers`, which every session of the destination draws from, dialing a connection
when first needed. A flush takes one, stages in one transaction, and gives it back; so the
engine's writers stage at once, and no more connections than it may use are ever open.

**A connection comes back only where its holder says so.** A pooled connection that is dropped,
as one is where the flush holding it is cancelled, is ended, since nothing says what it left half
done: a transaction left open on it would be committed by the next holder's `COMMIT`. `release`
returns it to the pool only after a `COMMIT` its server answered, which takes the proof of that
answer: the answer says the connection answers and is outside any transaction, whether the
transaction committed or rolled back, so nothing more is asked of it. An idle connection is
checked within the connect timeout before it is handed out again. A connection's statements kept
prepared, by their text, go back to the pool and come out again with it, and end with it.

**Locks are taken in one order:** a pipeline's lock, then its schema's, then the fence row, then
tables. The two locks are advisory locks held to the transaction's end, of
`sh.nurt.postgres:pipeline/<pipeline>/<schema>` and of `sh.nurt.postgres/<schema>`.

- Every transaction of a pipeline's session but a flush takes the pipeline's lock first: open,
  schema changes, readying a table writer, discard and every commit. So a pipeline's sessions
  reach its fence row one at a time, and a commit cannot wait for a newer open that waits for
  it.
- Every transaction that changes a schema takes the schema's lock next: open and `check`, which
  create the catalog where it is missing, schema changes, readying a table writer, discard, and a
  commit that drops a table or swaps a generation in. So two never create one name at once.
  A commit that publishes and changes no schema does not take it, so pipelines that share a
  schema commit at once.
- A flush takes neither. It locks its staging table `ROW EXCLUSIVE` before it reads the table's
  columns, so a schema change in flight commits first, and checks the table's owner record, so
  a table dropped and claimed by another pipeline since its writer opened is refused.

**A session indexes a table once.** The indexes a commit finds rows by, of the staging by who
staged them and of a keyed table by its key, are created by the first table writer of a table, a
generation of it and its merge key in a session, and not by the later ones, which would wait on
the flushes of those before. A commit that drops a table, or swaps a generation in as it, makes
the session forget it. The rest of readying a table creates only what is missing, so on a table
already readied it waits on no flush.

**A commit is one transaction on the session's connection,** with `synchronous_commit` at least
`on`: the pipeline's lock, the schema's where it drops or swaps, the fence row, then publishing,
the pipeline's state and its receipt. The receipt is returned only once Postgres answers the
`COMMIT`.

## Consequences

- A destination holds a connection for each open session and at most `writers` more; the
  server's `max_connections` must leave room for them.
- A flush that fails, or is cancelled, stages nothing: its transaction rolls back, and its
  batches stay with its table writer, which stages them again when the flush is retried. A
  flush whose `COMMIT` had no answer leaves whether it staged unknown, so every later flush of
  its writer fails as `Transient`, and the next attempt's session discards what the epoch
  staged.
- The first writer of a table in a session can still wait on an older, fenced session's flush of
  it, up to the lock timeout, and then fails as `Transient`.
- Schema changes serialize within a schema, and a pipeline's own sessions serialize their
  transactions; flushes and plain commits of different pipelines run at once.
