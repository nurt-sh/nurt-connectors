# ADR 0013: A snapshot row is sequenced at its slot's consistent point

Status: accepted, 2026-12-15.

## Context

The Postgres source reads a change stream's table as a snapshot and then as its changes, and the
destination's sequence guard must make the two exact together: a change the snapshot already
holds is dropped, and every change it lacks is applied. The guard is strict: a row applies only
if its sequence is greater than the stored row's
([the engine's ADR 0023](https://github.com/nurt-sh/nurt/blob/70e8eec8cd2bfd256c598263575386738cf699c3/docs/adr/0023-change-streams.md)).
Sequences are 16 bytes, compared bytewise.

A logical slot created with `CREATE_REPLICATION_SLOT … LOGICAL pgoutput (SNAPSHOT 'export')`
returns a consistent point P and the name of a snapshot, which other sessions import with
`SET TRANSACTION SNAPSHOT` for as long as the creating session issues no other command. The pair
was measured on Postgres 15 to 19, made beside a live slot that streamed throughout, while writers
committed from several connections, some of them pausing between a transaction's changes. Across
255 pairs and 556,372 transactions committed within 256 KiB of their P:

- a transaction is in the snapshot if and only if its commit record starts before P;
- the slot's stream from P holds exactly the others;
- no transaction is partly visible.

P is always the end of a running-xacts record, where logical decoding becomes consistent, so no
commit ends at P. A commit can start at P: 50 did, and each was outside the snapshot and in the
stream.

Begin's `final_lsn` equals Commit's `commit_lsn` on every transaction, and it is known before the
transaction's first change arrives.

Creating a slot beside a streaming one disturbs it not at all: its walsender, its position and
its stream went on, and it delivered each of 317,930 committed transactions once, in commit
order. Another session can stream a permanent slot while the session that created it still holds
its snapshot exported.

The creation waits for every transaction holding an xid until it ends, prepared ones included,
in any database of the server, as the running-xacts record it waits on is the server's: on every
major from 15 to 19, an idle transaction holding an xid in another database delayed a creation
until it ended, and so did a prepared one, while one holding a snapshot and no xid did not. The
wait blocks nothing else, and the client hears nothing while it lasts:

- `lock_timeout` on the creating session ends a wait on one transaction at its limit, cleanly,
  `55P03`, for a holder in another database as in its own, on every major. It bounds each lock
  wait, which a busy server can begin late, not the creation as a whole;
- on 15 and 18, `statement_timeout` did not bound it;
- on 15 and 18, cancelling the creating walsender ended it cleanly, `57014`;
- on 15 and 18, a client that dropped its connection instead left a permanent slot persisted and
  inactive once the wait ended, as Postgres persists the slot before it answers.

`pg_blocking_pids` of the waiting walsender names the holder, in whichever database it is, as a
superuser reads it; a prepared transaction has no backend, and shows as 0.

## Decision

**A change's sequence is its transaction's `commit_lsn`, then its ordinal from 1.** The
`commit_lsn` is Begin's `final_lsn`, as a big-endian u64; the ordinal is the change's place in
the transaction, counted from 1, as a big-endian u64.

**A snapshot row's sequence is the consistent point, then 0.** P is the `consistent_point`
`CREATE_REPLICATION_SLOT` returned with the snapshot the row was read under. The strict guard then
drops every change of a transaction committed before P and applies every change of one committed
at or after it, the one committed at P among them. Ordinals from 0 would drop the first change of
a transaction committed at P.

**The pair comes from creating a slot with an exported snapshot.**

- A stream planned from empty state takes the pair the source holds, or makes one: by creating
  the slot with an export, where it does not exist and the configuration says to create it, or
  else by a temporary slot created beside it.
- A pair is held, its creating session issuing no other command, for as long as a stream reads
  its snapshot under it, and is then let go; a temporary slot goes with its session.
- A snapshot partition read on after its pair is gone takes a fresh pair, and its checkpoints
  then name the new point.
- The slot may stream on a session of its own meanwhile.

**A permanent slot of the configured name is adopted, never dropped.** Whoever made it, a
creation of the connector's that was abandoned or an operator, it is the pipeline's slot, behind
the checks every start makes, the hub's reporting session's among them: that it is a logical slot
of `pgoutput` on the source's database, neither temporary nor two-phase, not lost and held by no
session, and that it stands where a read may start
([ADR 0014](0014-a-change-stream-resumes-at-its-last-transactions-end.md)). A pair taken beside
it starts every stream at or after the slot's position, so adopting it loses nothing, where
dropping it would cost a fresh snapshot; and nothing a slot holds records who made it.

**A creation that waits is bounded twice, both times by the configuration's `timeouts.lock`, and
never abandoned.**

- The creating session sets `lock_timeout` to it in its startup options. The server then ends a
  wait on one open transaction at that limit, leaving no slot, even where the connector is gone.
- The creating session reports its backend pid before the command, and past the same limit for
  the whole creation the connector cancels that backend from another connection. This covers what
  `lock_timeout` does not: a creation that waits on several transactions in turn, or whose wait
  began late.
- Either way, the error is transient, `slot_creation_waiting`, and names what the creation waited
  for: the blocking backend's pid, from `pg_blocking_pids`, or a prepared transaction by its age,
  from `pg_prepared_xacts`, never by its `gid`, which is text someone else chose.
- A connection waiting in `CREATE_REPLICATION_SLOT` is never dropped.

## Consequences

- Snapshot rows and changes need no other ordering than their sequences: a partition read under
  one snapshot and a change stream from P land exactly, whatever order they arrive in. A
  partition resumed under a fresh pair lands exactly too: its rows carry the later point, and the
  stream's changes start from its first.
- A change's sequence is complete at its transaction's Begin, so a large transaction is staged
  with its sequences as it arrives.
- A long-running or prepared transaction anywhere on the server, in any database, delays a
  snapshot, by `timeouts.lock` at most. The delay is reported with what caused it. A creation the
  limits end leaves no slot; one that ends after the connector was killed while it waited leaves
  the permanent slot it made, which the next start adopts.
- The configured name is the pipeline's slot, whoever made it, so it must name a slot no other
  pipeline reads ([ADR 0015](0015-one-slot-held-at-the-least-of-its-streams.md)).
- The rule rests on Postgres reaching consistency only at a running-xacts record, which holds
  from 15 to 19. A test of the boundary on every major the source supports holds it there.
