# ADR 0014: A change stream resumes at its last transaction's end, checked against the slot it holds

Status: accepted, 2026-12-15.

## Context

The engine tells a change source a cursor once the commit holding the rows before it has landed.
The source's position outside the engine moves only then, and exactly to that cursor, and a read
from before the last told cursor is refused as transient
([the engine's ADR 0030](https://github.com/nurt-sh/nurt/blob/70e8eec8cd2bfd256c598263575386738cf699c3/docs/adr/0030-acknowledged-positions.md)).
For the Postgres source, that position is a logical slot's `confirmed_flush_lsn`, which standby
feedback sets.

The slot was measured on Postgres 15 to 19, with commits interleaved from several connections.

**Exact positions.** Feedback of an LSN sets `confirmed_flush_lsn` to exactly that LSN. A stream
started at L sends a transaction if and only if its commit record starts at or after L, and sends
it whole. So:

- told a transaction's `end_lsn`, the slot resumes with exactly the next one, in 145 of 145
  reconnections, started from the slot's position or at that LSN given;
- told its `commit_lsn`, the slot sends that transaction again, in 25 of 25;
- told a keepalive's `wal_end` once every transaction before it was delivered, the slot resumes
  with the first transaction after that keepalive, and loses none, in 25 of 25.

Feedback below the slot's position is ignored.

**Durability.** Postgres keeps a told position in memory, and writes the slot to disk only when
its restart LSN or catalog xmin moves, or, from 17, at a clean shutdown, as Postgres's own source
shows major by major. On 15 and 18, after an immediate stop, with or without a `CHECKPOINT` after the
tell, the slot came back where it was last written, ten told transactions behind; after a clean
restart it came back there on 15, and at the told position on 18. So after a crash on any major,
or any restart on 15 and 16, the slot stands behind the cursor last told, never ahead of it.

**Starting elsewhere than the slot's position.**

- A stream started before the slot's position starts at the slot's position, silently, and the
  transactions between are lost; only the server's log says so.
- A stream started beyond the server's WAL is accepted, and waits.
- An inactive slot can be moved between a check and a start, by `pg_replication_slot_advance` or
  by another session taking it, as happened on every major. A slot a session holds cannot be
  moved by anyone else: an advance and a second start are both refused.

**Timelines.** A promotion moves a server to a new timeline, and a permanent logical slot
survives it: a slot made on timeline 1 survived two promotions, and a stream started at its
position on timeline 3 delivered every row in commit order across both switches. `TIMELINE_HISTORY`
of the current timeline answers on a `replication=database` session, for a role with the
`REPLICATION` attribute and no superuser, through the crate's gated session
([ADR 0012](0012-the-cdc-source-replicates-through-pgwire-replication.md)). Its file lists every
ancestor timeline with the position it switched at, an entry a line with a blank line between
two, and a third field of text the server writes, which a recovery target's name, chosen by
someone, can fill. Timeline 1 has no history, and asking for it fails, `58P01`.

Postgres 19 prints LSNs zero-padded (`0/02B7BB50`), in its history as elsewhere, where 15 to 18
print `0/2B7BB50`.

## Decision

**A `changes` partition's cursor is the `end_lsn` of the last transaction wholly delivered, with
its timeline:** the timeline of the session that read it, as its `IDENTIFY_SYSTEM` names it.

**`committed` tells that position and waits until the slot shows it.** The hub passes the least
told cursor ([ADR 0015](0015-one-slot-held-at-the-least-of-its-streams.md)) to the crate's
`update_applied_lsn`, which sends it at once. `committed` returns once `pg_replication_slots`
shows that position, read on a connection of its own, which is also how `acknowledged` reads it.

**A read checks its cursor twice.**

1. **Before `START_REPLICATION`,** on the gated session. A cursor on the server's current timeline
   past `IDENTIFY_SYSTEM`'s `xlogpos` is refused as one the source cannot have issued,
   [`cursor_unissued`](https://github.com/nurt-sh/nurt/blob/70e8eec8cd2bfd256c598263575386738cf699c3/crates/nurt-connector/src/error.rs).
   A cursor on another timeline is taken only where the current timeline's history names that
   timeline as an ancestor, and only at or before the position it switched at; one past it, or
   on a timeline the history does not name, is refused alike. The source asks for the history of
   the current timeline alone, which names every ancestor, and never on timeline 1, which has
   none; it reads positions padded or not, and never quotes an entry's third field. What Postgres
   does with a start on an ancestor timeline past its switch is not known, and the source never
   makes one.
2. **After it, while its session holds the slot:**
   - the session reports its backend pid before the start;
   - once started, the read confirms on another connection that the slot's `active_pid` is that
     pid;
   - it refuses as transient where `confirmed_flush_lsn` is above the requested start, before it
     tells anything.

   A slot so held cannot move but by the session's own feedback.

The same checks hold every session that starts on the slot, the hub's session that reports a tell
while none streams among them.

**Every read starts at its cursor, given explicitly, never at the slot's position.** A slot that
a restart left behind then replays nothing.

**Every read sets the crate's `ack_lsn` to the position the hub holds the slot at,** never to its
requested start. A read from above the slot's position therefore moves nothing.

**LSNs are compared as numbers,** read with or without the padding.

**On a slot with nothing to deliver, the hub may tell a keepalive's `wal_end`** once every
transaction before that keepalive is delivered and committed.

## Consequences

- A resumed read neither repeats nor skips a transaction; a stream that joins below the hub's
  position drops its own transactions at or before its cursor.
- Two racing reads of one slot converge: the one that holds the slot reads, and the other finds it
  active and retries.
- A read can never start past rows it was not told were landed, even where another process moved
  the slot while no read held it.
- A stream carried across a promotion, by a slot the promoted server holds, resumes from a cursor
  of the old timeline at or before the switch. A cursor the old primary was told past the switch,
  of WAL the promoted server never had, is refused, never read past a gap.
- `acknowledged` reads what the server holds in memory. After a crash on any major, or any restart
  on 15 and 16, the slot stands behind the cursor last told until the next `committed` moves it,
  and keeps that WAL meanwhile. It never stands ahead, so nothing is lost: exactly-once rests on
  "never ahead", which holds across a restart, while "exactly at the cursor told", which the
  engine's contract states, holds while the server runs. Certification restarts no server, and
  finds the position exact.
