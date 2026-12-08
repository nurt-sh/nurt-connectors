# ADR 0010: Key ranges carry their bounds

Status: accepted, 2026-12-08.

## Context

The Postgres source reads a table with a primary key, and no cursor column, in partitions the
engine reads in parallel, each a range of the key's leading column. Four facts of the engine, at
the commit this repository pins, shape how:

- the engine plans a stream read in full once an attempt, before any of its partitions reads,
  from the stream's committed state. That state is empty exactly where no position of the stream's
  full read has landed, as at a new full read, which always starts from empty state;
- state records only partitions that sealed a position: a checkpoint, or the end of a read that
  pushed rows. A resumed full read's state may name some of its plan's partitions and not
  others;
- a bounded partition whose read ends on pushed rows is done; one whose read ends at a checkpoint
  is left at that cursor, and a full read completes once every partition's read has ended,
  whatever position each was left at;
- an id holds at most 256 bytes of printable text, a cursor at most what whoever takes the read
  takes, 4 KiB at the least, and the partitions an attempt's streams read at once at most
  `MAX_PLAN_PARTITIONS`, 16,384.

And three of Postgres's:

- `pg_stats` keeps a histogram of each column `ANALYZE` read, whose bounds part its values into
  buckets of about as many rows each; it moves each time a table is analysed, by autovacuum or by
  hand;
- `COPY` takes no parameters: `COPY (SELECT … WHERE k > $1)` is refused as it is bound;
- a statement can read a value of any type from its text only by naming the type, or through a
  type the statement already names. The table's own row type is one: `json_populate_record`
  reads each field of a JSON object through its column's input function.

## Decision

**A partition's rows are a function of its id alone.** A range's id carries its bounds,
`r:<low>:<high>`: each the leading column's text, its type's output, which its input reads back,
with each byte that is not printable ASCII, and `%` and `:`, written `%` and two upper-case hex
digits; an open end is empty. An id is parsed back only where writing its range gives the id
again, so a range has one id. A bound that is empty text is none an id holds, since its id could
not tell it from an open end.

**Statistics decide a plan from empty state, and never one from state.**

- A plan from empty state splits the table afresh: one range for each `RANGE_BYTES`, 32 MiB, of
  the table's `pg_table_size`, its leaf partitions' summed for a partitioned table, at most
  `MAX_RANGES`, 32. The split points are bounds of the leading column's histogram, evenly among
  them, never its first or last, ranked in Postgres by the column's own type, with one of each
  run of bounds equal by it. A table never analysed, one of less than two ranges' bytes, or one
  whose histogram parts nothing, is one partition, `whole`.
- A plan from state names the ranges its ids carry, and covers each stretch of the key they leave
  out with one range of its own: before the first, between two that do not meet, after the last.
  Postgres ranks every bound, by the column's own type, so two ranges meet where the bound of one
  equals the other's by the type, whatever their texts. The gaps of a resumed plan are the
  stretches of ranges no position landed for, whose rows nothing committed. Statistics that moved
  since change nothing: the same state plans the same ranges.
- A state that names a partition no plan of the table names, `whole` beside ranges, ranges that
  overlap, or a gap whose bounds no id holds, is refused, `partition_invalid`, before any read:
  reading around it could land rows twice.

**A split point too long for an id is left out.** Each bound a split takes is at most half an id's
room, 126 bytes escaped, so that any two make an id, and so does every gap between them. A point
past that is left out, and its neighbours take its rows; a table whose points are all left out is
one partition, `whole`.

**A table read by its key is read in its key's order and checkpointed.** Each partition, `whole`
or a range, reads its rows ordered by the key, and checkpoints at the key of the last row of each
batch as it pushes the next, so its last batch goes with no checkpoint after it, and the engine
records it done. A read of no row sends nothing. A key whose cursor passes the limit of whoever
takes the read has its checkpoint passed over, never cut: the next, or the read's end, stands for
it. A read resumed past a key reads the key's columns' row comparison past it, within its range;
a key of another count of columns, one its columns' types do not read, or one outside the range,
is `cursor_invalid` before any row.

**Bounds reach a `COPY` as a setting.** In the read's transaction, after it lifts its timeouts,
`SELECT pg_catalog.set_config('nurt.bounds', $1, true)` binds one JSON object of the bounds' texts.
The `COPY` reads it once, in a materialized common table expression that populates the table's
row type from each bound's object over one row of the table, and compares each bound as a row:
`(k1, k2) > (SELECT …)` past a key, `(k1) >= (…) AND (k1) < (…)` within a range, which the planner
takes as index conditions.

- The row of the table, not a null, is the base the record is populated over: over a null, each
  column a bound does not name goes through its type's input as a null, and a domain that holds no
  nulls refuses it, whatever column of the table it types. A table that holds no row reads no
  bound, and no row.
- A `jsonb` column, or one of a domain over it, is read by a cast of its text to `jsonb`, not
  through the row: populated from JSON, a `jsonb` field holds the JSON value it is given, so its
  text would land as a JSON string, and the value `null` as no value at all.
- A plan's bounds, and a resumed key's check, are statements of their own, not a `COPY`: their
  texts are bound as parameters in text, each the text of an array, typed by the column through
  `CASE WHEN false THEN ARRAY[(SELECT k FROM t LIMIT 0)] ELSE $n END`, so each is read by its
  type's input, and a text the type refuses is the server's refusal of a value. An array keeps a
  domain's own type, where Postgres would read a parameter of the column's type alone as the
  type the domain is over, and never check the domain's constraints. Each bound is taken from the
  array by its subscript, since `unnest` in a `FROM` spreads a composite's fields.

**A table keyed by an array is read whole**, as a table with no key is: its key's text would be
bound as an element of an array of the column's type, and an array of arrays is one array of more
dimensions, whose elements are no arrays.

**Each range is read as a whole table is read.** Its read is one `REPEATABLE READ` transaction
that locks the table and refuses it where `check` would, before any row. A plan locks and checks
it too. Its rows are as of its own snapshot, not one the table's ranges share.

## Consequences

- The verification of the binding, run on Postgres 15 and 19 before it was built, found two
  cases a null base fails: a `jsonb` key, sent as a JSON string and read back as one, none of its
  rows exactly; and any table holding a column of a domain that refuses nulls, refused with
  `23502`. Both are read as above, and the round trip of every key type is a test of the
  statement a read runs, on every major.
- Every read of a range, or past a key, reads one row of its table more, which a table's first
  row's TOASTed values make costlier.
- A resumed read never reads a row twice or misses one whose key is unchanged; a row whose key
  changes while the ranges are read may be read in both its ranges, or in neither.
- A database of many large tables plans up to 32 ranges each, so an attempt reads at most 512
  such tables at once before the engine's 16,384 partitions refuse its plan, `plan_invalid`.
- A table that `ANALYZE` never reached is read whole, by one connection, however large it is.
