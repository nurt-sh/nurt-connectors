# ADR 0005: Staging by binary `COPY`, planned by `stage_bulk`

Status: accepted, 2026-12-04.

## Context

Staging is the destination's hot path: every row a load commits is staged first, by a table
writer's flush, into the staging table beside its table. The engine's SQL planner, `sqlgen`, plans
everything else a SQL destination runs, and staging must keep what its plan of a stage checks:
that the table writer stages into a table its pipeline owns, by the owner's witness; that no
column of the batch takes a staging column's name; and, for a change stream, the batch as
`staged_batch` returns it, its flags checked. A stage is then recorded as the planner says, so a
commit finds its segments.

`sqlgen` planned staging as a one-row `INSERT`, and kept those checks inside that plan. Postgres
loads rows fastest by `COPY … FROM STDIN (FORMAT binary)`, which takes each value in its binary
form and plans nothing per row.

Calling the `INSERT`'s plan for its checks and discarding its statement would have staged by
`COPY` with the engine as it stood. It is the kind of workaround this repository does not make:
a gap in the engine is fixed in the engine.

## Decision

**The engine plans a bulk stage.** `SqlPlanner::stage_bulk` answers where a segment's rows of
some columns are staged, without a statement: the staging table, every column a staged row
holds, the staging columns first, and the values of the staging columns every row repeats, the
pipeline, epoch, segment and generation. It refuses what the one-row stage refuses, and the
one-row stage is planned through it, so the two cannot drift apart. The engine's ADR 0006
records it for every SQL destination.

**The destination stages by binary `COPY` into those columns.** A flush is one transaction on a
connection of the destination's pool:

1. It takes the staging table's `ROW EXCLUSIVE` lock first, then checks the table's owner record
   and reads the table's and the staging table's columns: a schema change, a drop of the table
   or another pipeline's claim of its name commits before the flush reads them, or waits for the
   flush to end. A staging table that is gone is refused as a table no pipeline owns.
2. For each buffered batch it takes `staged_batch`, asks `stage_bulk` where it goes, and takes
   each column's type from what the catalog says the column is declared as, not from the
   batch's type, so a value lands in the column that holds it. Every value of every batch is then
   checked against its column, and a value Postgres would round, cut, read as another or refuse
   is refused, naming its column and its row, before a byte is sent.
3. Each run of batches of the same columns is one `COPY`. The destination writes the staging
   columns' values as their binary fields itself, text, then 64-bit integers, the generation
   null for the table itself, and each row's values from the Arrow arrays straight into the
   binary form Postgres reads, with no row objects between, sent in messages of 1 MiB.
4. It records each batch's segment as the planner says, and commits.

`COPY` statements name their table and columns with the dialect's quoting, and carry no value:
every value travels as `COPY` data, never as text in a statement.

## Consequences

- A flush stages all of its batches or none. A value the destination can judge is refused before
  `COPY` starts; one only Postgres can judge is refused inside the flush's transaction, as a
  `Data` error coded `value_refused`, and nothing is staged.
- A flush holds its batches, at most one message of `COPY` data and one slice of rows beyond
  them, whatever the batches' size.
- The binary encoder is the one the read-back's decoder mirrors, and both are tested against
  Postgres's own reading of every type the table declares.
- Staging tables are ordinary tables, so a load's rows reach Postgres's write-ahead log twice,
  staged and published. Unlogged staging would halve that, but `sqlgen` writes the staging
  table's `CREATE TABLE` itself; it waits on a change to the engine.
