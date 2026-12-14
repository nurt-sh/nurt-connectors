# ADR 0015: One slot, held at the least of its streams

Status: accepted, 2026-12-15.

## Context

A Postgres source reads each table of its publication as a change stream. The engine's contract
is per partition: each is told its own cursor and, where it keeps a position, stands at exactly
that cursor
([the engine's ADR 0030](https://github.com/nurt-sh/nurt/blob/70e8eec8cd2bfd256c598263575386738cf699c3/docs/adr/0030-acknowledged-positions.md)).
A Postgres slot keeps one position for every table it carries. Three ways fit them:

- **A slot a table** keeps each stream's position exact, but costs the source database a
  walsender and a full decode of its log for each table, and Postgres allows ten slots and ten
  senders by default.
- **One slot and a table of positions** keeps them exact on one sender and one decode, but writes
  to the source database, which the source never does, and a read replica cannot hold it.
- **One slot, shared,** costs one sender and one decode, and keeps one position: where its streams
  are told different cursors, it can stand at the least, never ahead of any stream and behind
  some.

Exactly-once rests on a position never standing ahead of what the engine told: the source then
never serves past rows the destination holds. A shared slot keeps that only where it never passes
a stream that has not joined it: from a stream's first snapshot until its `changes` partition
reads from the slot, the slot's position stays at or before the stream's start, through crashes of
the connector and of the run. So the source must know every stream's start before it reports
anything, which rests on the order the engine plans and tells in.

At the commit this repository pins, the engine plans every selected stream of an attempt, and
waits for every plan, before it tells any stream a cursor, on a first attempt and on every retry:
telling happens only in its coordinator, which starts once planning has returned. Over the wire
it is the same, one connection carrying every stream's plan, each answered before any tell. A
stream's later plans, of its next phase or the periodic re-plan of a following run
([the engine's ADR 0031](https://github.com/nurt-sh/nurt/blob/70e8eec8cd2bfd256c598263575386738cf699c3/docs/adr/0031-continuous-runs.md)),
come after other streams were told, but add no stream; a stream added to the pipeline joins in a
new run, planned with all the others before any tell. No attempt boundary reaches a source, and a
served connector's process outlives a failed attempt. A served connector hears a tell only of a
cursor it sent, so a process started again is never told an earlier one's.

Three things of the engine at that commit do not fit a shared slot:

- A lost connector is started again for whatever call comes next: a plan, a read or a tell of an
  attempt still alive. Lost while no read is in flight, a fresh process can hear the plans and
  tells of some streams and not of others, and would move the slot past a stream it never heard
  of.
- A following run reads at most `resources.partitions − 1` unbounded partitions at once, and each
  change stream's `changes` partition is one. A phase begun after the attempt's start is not
  admitted, so a stream beyond the places waits, planned and unread, holding the slot back, until
  the next re-plan fails the run, a minute later by default.
- The contract's "stands at exactly the cursor it was told" does not hold of a slot across a
  crash, or across any restart on 15 and 16, after which it stands behind the cursor last told
  ([ADR 0014](0014-a-change-stream-resumes-at-its-last-transactions-end.md)).

## Decision

**A source configuration has one logical slot, which its change streams share and which serves
that pipeline alone.** The configuration names it. Every change stream of the source reads from
it through one hub: one replication session, which decodes for every stream and hands each its
own table's changes through a queue bounded in bytes. No other pipeline reads the slot, as its
tells would move the slot past this one's streams.

**The hub reports to Postgres the least it holds, and nothing on its own.** It holds the slot,
for each stream:

- at the stream's start, its first pair's point
  ([ADR 0013](0013-a-snapshot-row-is-sequenced-at-its-consistent-point.md)), from the stream's
  first plan of an attempt, while it reads its snapshot or is planned and not yet reading its
  `changes` partition;
- then at the cursor its changes read from, and at each cursor it is told.

It reports the least of every planned stream's start and every joined stream's told cursor,
never below what it last reported and never above anything a stream was told. It reports only
from a tell, so only once the engine has planned every stream of the attempt; a tell for a stream
this process never planned moves nothing. It rebuilds what it holds from each attempt's plans, as
nothing tells it that an attempt began.

**A stream joining below where the session reads** restarts the session from the least
subscriber's cursor, and each subscriber is handed a transaction only where its `commit_lsn` is
at or past the subscriber's own cursor.

**It rests on three things of the engine, and on the contract saying what holds.**

- Every stream of an attempt is planned before any is told.
- A lost source is started again only by `check` and `discover`, the calls an attempt begins
  with: a plan, a read or a tell on a spent connection fails `connector_lost`, transient, so the
  attempt fails, and the next one plans every stream on the new process before telling any.
- A run that follows its source admits, at its start, each stream read as changes to one
  followed place, so a pipeline of more change streams than `resources.partitions − 1` is
  refused before anything is read, `partitions_too_few`.
- The contract says a position is never ahead of what was told, and exact while the source runs.

The engine at the commit this repository pins holds the first. The second and the third, and that
wording of the contract, are changes to the engine, made there, and the change streams are built
on a pin that has them.

**No slot is kept for a stream until it joins.** A slot of its own from a stream's snapshot until
it joins the shared one would cost a slot and a sender, and a decode of the log, for as long as
it lives, and a drop at the join, which a crash between could leave an orphan of. The engine's
order makes it needless.

## Consequences

- A source costs its database one walsender and one decode of the log, whatever its streams.
- A stream's kept position is the least told of the source's streams: never ahead of it, and
  behind it where another stream was told less. The slot keeps the WAL from there on, so a stream
  in its snapshot holds back the whole source's WAL from its start for as long as its snapshot
  reads, and a slow stream holds back the others'.
- `acknowledged` of a stream answers where the slot stands, which telling another stream moves.
  `S-ACK` certifies one stream alone on its slot, where its position is exact.
- After a crash on any major, or any restart on 15 and 16, the slot stands behind the cursor last
  told, never ahead; each read starts at its own cursor and replays nothing
  ([ADR 0014](0014-a-change-stream-resumes-at-its-last-transactions-end.md)).
- A following pipeline reads at most `resources.partitions − 1` change streams, 15 by default,
  and one of more is refused at its start.
- A stream whose queue is full holds the hub, and so every stream of the source: head-of-line
  blocking across the tables of one pipeline, accepted because they share one destination.
- A slot of the configured name is the pipeline's, whoever made it
  ([ADR 0013](0013-a-snapshot-row-is-sequenced-at-its-consistent-point.md)), and a second
  pipeline reading it would move it past rows the first has not landed.
