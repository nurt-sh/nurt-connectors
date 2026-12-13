# ADR 0006: A merging commit analyzes its staging before it publishes

Status: accepted, 2026-12-05.

## Context

A commit publishes what flushes staged: for a table that merges, by key or keeping history, one
statement reads the staging table and replaces or deletes the rows of the table it matches. The
rows were staged in earlier transactions, so the planner meets the staging table with whatever
statistics it holds. A table the load has just created has none; a table an earlier load used
has those of that load, taken by autovacuum whenever its thresholds and its naptime came round.

Without statistics for the rows just staged, Postgres takes the staging table for a handful of
rows and plans the merge as a nested loop that reads staging whole for each row it replaces. At
a million rows the merge went quadratic: the commit that should take seconds did not finish.
Which plan a commit got depended on whether autovacuum had passed between the flush and the
commit, so the same load was fast on one run and unusable on the next. Every SQL destination
whose staging is an ordinary table under a cost-based planner meets this.

## Decision

**A commit that staged rows into a table that merges runs `ANALYZE` on that table's staging
table, inside the commit's transaction, before it publishes anything.** Each staging table is
analyzed once, however many tables read it: a child table's publish reads its root's staging
too. A table that only appends is not analyzed, as it reads its staged rows once whatever the
planner takes them for.

Only staging the pipeline owns, and that has columns, is analyzed. `ANALYZE` locks what it
reads, so a commit locks no staging of another pipeline's table. The publish that follows
refuses the rest, a table another pipeline owns or a staging table with no columns, as one
dropped by hand, before anything is published: every staging a commit publishes from is
analyzed.

The reason is a plan that does not depend on autovacuum: the statistics the publish is planned
from are those of the rows the commit publishes, taken by the commit itself, at the moment it
needs them.

## Consequences

- `ANALYZE` takes a `SHARE UPDATE EXCLUSIVE` lock on the staging table, which conflicts with
  itself. A manual `VACUUM` or `ANALYZE` of the same staging table, or an autovacuum run to
  prevent transaction ID wraparound, which yields to no lock request, makes the commit wait for
  it, up to `timeouts.lock`; the commit then fails as `lock_timeout`, which is `Transient`, and
  the engine retries it in a new attempt. An ordinary autovacuum cancels itself to give way. The
  lock does not block the flush's `ROW EXCLUSIVE`, so staging goes on while a commit waits.
- The cost is a scan of the staging table's sample for each staging table of a merging commit,
  small beside the load that staged it. A commit of a table that does not merge pays nothing.
- The guide says all of this to the operator, who is the only one who can avoid the conflict, by
  not running a manual `VACUUM` over a pipeline's staging tables.

## Alternatives

- **Leave it to autovacuum.** Free, and wrong: it is a plan that depends on a background
  process's timing, with no bound, and the one a commit most needs, right after a flush, is the
  one autovacuum has not yet had a reason to build. Lowering its thresholds per staging table
  would need the destination to set storage parameters on tables whose `CREATE` the engine's
  planner writes, and would still leave the timing to it.
- **Analyze in the flush.** The statistics would exist before the commit, but a flush stages
  part of a segment, and a table writer's many flushes would each pay for a statistics pass over
  rows the next flush changes. A flush that takes only `ROW EXCLUSIVE`, so that table writers
  stage at once, would take a lock that conflicts with itself in each. Analyzing once, at the
  commit, which is where the rows are read, is the cheaper place.
