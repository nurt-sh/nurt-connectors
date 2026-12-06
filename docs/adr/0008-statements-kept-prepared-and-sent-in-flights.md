# ADR 0008: Statements kept prepared on their connection, and sent in flights

Status: accepted, 2026-12-05.

## Context

**What a small commit cost.** A load of many small commits pays for each commit the round trips
of its flush and of its commit, whatever their rows. On the cycle of ten thousand rows a commit,
the destination sent 25 statements in 44 round trips:

- every statement but `START` and `COMMIT` was prepared for its one use, a round trip and a parse
  before each run;
- each statement awaited its answer before the next was sent.

At a round trip of 1 ms that is about 44 ms a commit, and 4.4 s a million rows in 10k-row commits,
beside about 5 s of work. A network makes it the larger part.

**Why the planner's statistics matter here.** A statement prepared once and run by name may be
planned once, without its values. Under Postgres's `plan_cache_mode = auto`, it may switch to a
generic plan from its sixth run on. That is free for a statement whose plan reads no
statistics. It is wrong for one that must be planned with the statistics of what the commit staged
([ADR 0006](0006-a-merging-commit-analyzes-its-staging.md)).

**What a prepared statement holds.** A prepared statement also holds the types the server
inferred for its values. The destination checks each value against those types before it sends
anything, so a value that does not fit is refused as `Internal` and never sent.

Every SQL destination over a protocol with prepared statements, and a server it talks to across a
network, meets the same choices.

## Decision

The destination sorts its statements into two classes.

- **Class S, kept prepared on its connection, by its text.** A statement is class S where its text
  is the same from one use to the next, its plan reads no statistics, and its values are the
  destination's own: names, epochs, segments, counts, the receipt.
  - It is prepared at its first use on the connection and run by name after.
  - Class S is:
    - the reads of the destination's catalog and of the server's;
    - the advisory locks and the staging table's `LOCK`;
    - the `COPY` of a table's staging;
    - the writes of the catalog: segment records, `forget` and `land`.
- **Class P, prepared for each use.** Everything else is prepared for each use, as before:
  - a commit's publish, which `ANALYZE` must precede;
  - its state records, whose keys and values are the source's;
  - every change of a schema.

**The cache.**

- Each connection keeps at most 256 statements, whichever was used longest ago let go first.
- A pooled connection keeps its own while idle, and they end with it.
- No text holds a value, and none is logged.

**Invalidation.** A kept statement binds only the destination's own values. So the server can
refuse it only where it no longer stands as it was prepared. Those refusals are:

- its rows' types changed (`0A000`), or a value no longer fits the type it was bound as (class
  `22`, `42804`): an operator altered a column of the catalog during a run;
- it is gone (`26000`): something let go of it on the server, as `DEALLOCATE` or `DISCARD ALL`
  does on its session, or a pooler moved the session to a server connection that never prepared
  it.

What follows:

1. Such a refusal of a kept statement is Transient `statement_stale`.
2. The connection lets go of every statement it keeps.
3. It raises a generation that every connection of the destination shares: the session's and
   each pooled one's.
4. A connection whose statements are older than the generation lets them go before it uses one.
   The change costs one try, not one try a connection.
5. The next try prepares each statement again. A value the new types refuse is then refused
   before it is sent, as `Internal`, as it would be on a fresh connection, never as the data's.

Other refusals:

- A kept statement whose types refuse a value is prepared again before it is refused.
- A `COPY`'s refusals are never stale: its data is the rows'.
- A drop, a widen or a table made again under the same name is found by name at each run.

**A dropped call.** The driver names a statement when it sends the Parse, but only returns it once
the server answers. So a call dropped in between leaves the statement on the server, with no
handle to close it by.

- A connection notes each preparation while it is unanswered.
- After such a drop, the next transaction on the connection first sends `DEALLOCATE ALL` and lets
  go of every statement it keeps.
- The driver numbers statements across the process, so no name is prepared twice.
- `DEALLOCATE ALL` also lets go of the driver's own statements. tokio-postgres prepares a lookup
  of a type (`typeinfo`, `typeinfo_enum`, `typeinfo_composite`) the first time its connection
  meets one that is not built in. It keeps the lookup for the client's life, and
  `clear_type_cache` does not reset it.
  - So on that connection, a later preparation that meets a type that is not built in would run
    a lookup the server no longer holds, and fail with `26000`, for as long as the connection
    lives.
  - No statement the destination prepares meets such a type. Its values are texts, integers and
    bytes, its columns are those of its catalog and the server's, and rows go by `COPY`, whose
    preparation has no value or column. A test holds a flush's and a commit's connections to the
    statements they keep, which a lookup would add to.
  - Were a statement to meet one, a connection a dropped call left unsettled would have to be
    ended in place of `DEALLOCATE ALL`.

**Flights.** A transaction's statements that do not read one another's answers are sent at once:
each is written before any answer is awaited.

- A flight is one round trip.
- The server runs its statements in the order sent. An in-order join of the connector's own keeps
  that order: `join_all` and `tokio::join!` do not.
- Every value of a flight is bound before any of its statements is sent.
- Statements not kept prepared are prepared first, in a flight of their own, each text once.
- The answer to each is read before the flight ends.
- The first error in the order sent is the one told, as that statement's own. The statements after
  it meet the transaction it aborted.
- `COMMIT` is never in a flight.
- Nothing that locks or changes a table is sent in the flight of the owner read that authorises
  it. The flush's `LOCK` comes first by design.
- Abandoned segments, swaps and drops stay sequential.
- A statement a commit recovers from in a savepoint ends its flight: a staging's lock, with the
  read under it, since nothing after a refused statement runs until the rollback. The rollback is
  sent alone, since a flight prepares what it sends before it sends anything, which the aborted
  transaction refuses ([ADR 0009](0009-a-commit-empties-a-staging-that-holds-only-its-rows.md)).

Kept statements and flights take the cycle from 44 round trips to 12: a flush 6, a commit 6. A
test pins those counts through a counting proxy.

## Consequences

- **A pooler in transaction mode is still not supported, and now for one more reason.** Kept
  statements outlive a transaction, so one could run on a server connection that never prepared
  it, or where another client's statement holds its name.
  - PgBouncer's `max_prepared_statements` follows prepared statements across server connections,
    but not the rest of the session.
  - A pooler in session mode keeps both.
- **Generic plans are measured, not assumed.** Postgres 15, 18 and 19 switched every class-S
  statement to a generic plan from its sixth run on. Each plans with the same nodes as its custom
  plan, and a test holds every statement a flush and a commit keep to that.
- **A new statement is class P by default.** It is prepared for each use unless it is put in class
  S on purpose: a statement that binds a source's value, or reads statistics, must stay class P.
- **An outside `ALTER` of the catalog costs one attempt.** That is one attempt for the change,
  not one a connection.
- **A merging commit's `ANALYZE` is sent as a simple query** in the flight before the publish. Its
  statements are prepared before it runs, and planned when they are bound, after it.

## Alternatives

- **Typed statements without server state** (`query_typed`). The types would be learned once and
  kept on the client, and nothing would be held on the server, so nothing could go stale. It
  saves the round trips of the prepares, but no parse, and `COPY` has no typed form.
- **A cache of every statement.** It would hand class P a plan made before its `ANALYZE`, from
  statistics that say nothing of what the commit staged.
- **Values in a statement's text.** Rejected outright: a statement's text never holds a value.
- **`plan_cache_mode = force_custom_plan`.** It would keep only the saving of the parse. It is not
  needed, since the generic plans plan alike.
