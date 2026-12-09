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

And four of Postgres's:

- `pg_stats` keeps a histogram of each column `ANALYZE` read, whose bounds part its values into
  buckets of about as many rows each; it moves each time a table is analysed, by autovacuum or by
  hand. Autovacuum analyses each partition of a partitioned table, and never the partitioned table
  itself, whose own histogram, of all its rows, only an `ANALYZE` of it keeps;
- `COPY` takes no parameters: `COPY (SELECT … WHERE k > $1)` is refused as it is bound;
- a statement can read a value of any type from its text only by naming the type, or through a
  type the statement already names. The table's own row type is one: `json_populate_record`
  reads each field of a JSON object through its column's input function;
- a bare operator is found through the session's `search_path`, which the source's sessions set
  to `pg_catalog` alone, while an `ORDER BY` and an index order by the type's own default btree
  ordering: a `citext` key's `k > v` there is `text`'s `>`, through `citext`'s cast to `text`,
  which tells `A` from `a`, while its order and its index hold them equal.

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
  `MAX_RANGES`, 32. The split points are bounds of the leading column's histogram at equal
  shares of its buckets, never its first or last, ranked in Postgres by the column's own type,
  each run of bounds equal by it one bound that carries the run's buckets. A table never
  analysed, one of less than two ranges' bytes, one whose histogram parts nothing, or one whose
  key's type refuses a bound of its histogram, as a domain's constraint added `NOT VALID` refuses
  a value `ANALYZE` read before, is one partition, `whole`.
- A partitioned table with no histogram of its own is split by its leaf partitions' histograms,
  their bounds ranked together. Each bucket weighs its leaf's bytes, shared among the leaf's
  buckets, and the points are the bounds where the weight below them reaches each of as many
  equal shares of the whole as there are ranges. A leaf with no histogram weighs nothing: points
  only balance the ranges, and the ranges cover the key whatever their points.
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
it. A read resumed past a key reads the rows past it in the key's order, within its range;
a key of another count of columns, one its columns' types do not read, or one outside the range,
is `cursor_invalid` before any row.

**Bounds reach a `COPY` as a setting.** In the read's transaction, after it lifts its timeouts,
`SELECT pg_catalog.set_config('nurt.bounds', $1, true)` binds one JSON object of the bounds' texts.
The `COPY` reads it once, in a materialized common table expression that populates the table's
row type from each bound's object.

**Bounds are compared by the operators of the key's own ordering.** Discovery reads, for each
column of the key, the default btree operator class of its type, as Postgres takes it for an
`ORDER BY` and an index, and of its family the operators of strategies 1 (`<`), 3 (`=`), 4 (`>=`)
and 5 (`>`), each one's schema and name from `pg_operator`; ADR 0011 says how. A read names each
`OPERATOR("x".>)`, the schema quoted, so a `citext` key is compared by `citext`'s operators, in the
order its index and its `ORDER BY` hold. Within a range it reads `(k1) OPERATOR("x".>=) (SELECT …)
AND (k1) OPERATOR("x".<) (SELECT …)`. Past a key whose columns' `>` are one operator name of one
schema, it reads a row comparison, `(k1, k2) OPERATOR("x".>) (SELECT …)`; past one whose columns'
are not, as an `integer` and a `citext` are, which one row comparison cannot name, it reads the
key column by column, `k1 OPERATOR(a.>=) v1 AND (k1 OPERATOR(a.>) v1 OR (k1 OPERATOR(a.=) v1 AND
(k2 OPERATOR(b.>) v2)))`, each `v` a `(SELECT …)` of the bound. Probed with `EXPLAIN` on 15 and 19,
the planner takes the range's bounds, a row comparison and the leading `>=` of a key read column
by column as index conditions, and filters the rest, which only the rows of the leading column's
bound reach; reading such a key whole would read it unsplit. A key a column of which takes no
class whose operators a statement can name is read whole.

**What a statement splices, and what it never does.** A read's statements, and a plan's, hold the
catalog's identifiers, each quoted: the schema, the table, the columns and an operator's schema.
They hold an operator's name as the catalog holds it, where no quoting is: one that holds a
character an operator's name may not, or more than 63 bytes, is no operator a read names, and its
key is read whole. They never hold a bound's value, a type's name or text a host chose: values
reach a statement as the setting, or as parameters.

- A record is populated over a null of the row type, `json_populate_record(NULL::s.t, …)`, which
  reads no row of the table, where no column of the table is of a domain. Over a null, each
  column a bound does not name goes through its type's input as a null, and a domain may refuse
  it, as one that holds no nulls does, whatever column of the table it types. So a table with a
  column of a domain, its declared type before it is resolved, is populated over a row of its
  own: its first by its key, `… FROM s.t AS nurt_row ORDER BY nurt_row.k LIMIT 1`, which the key's
  index finds, each column of the key named with the row's alias, which no output of the
  expression can take. Such a table that holds no row reads no bound, and no row.
- A read takes the base from the table's columns as its own check reads them, under the lock it
  holds until it ends, not as the source found them: a column retyped to a domain over its type
  or from one, or a column of a domain added, since the source connected, moves the base of the
  reads after it, and neither `check` nor a read refuses it.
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

- A null base would refuse every bounded read of a table holding a column of a domain that
  refuses nulls, `23502`: so such a table takes a row of its own as its base.
- A `jsonb` field populated from JSON holds the JSON value it is given, whatever the base, so a
  `jsonb` key's text would come back a JSON string, none of its rows exactly: so a `jsonb` key is
  cast from its text.
- The round trip of every key type, over each base a table may take, `citext` and a key of an
  `integer` and a `citext` among them, is a test of the statement a read runs, on every major.
- An operator of a key's ordering moved to another schema after the source connected, alone or
  with its extension, which no lock of the table holds off, refuses each bounded read of the table
  as `stream_changed`, before any row, until the source connects again: the server finds no
  operator where the read, or its check of where it resumes, names it, or the read's check finds
  the column's type moved with its extension.
- A read of a range, or past a key, of a table with a column of a domain reads one row of the
  table more, by its key's index: each of its values stored out of line is fetched, a column the
  stream excludes among them, and the expression holds a record of it for each bound. A table of
  no such column reads none.
- A split point is a value of the key, taken from the table's statistics, and an id carries it:
  so does everything that names a partition by its id, the stream's state, the engine's events
  and reports, the logs, and the message of a `partition_invalid` refusal. The stream's state
  holds keys of rows too: each partition a read leaves at a checkpoint, `whole` or a range,
  split or not, is kept at the key of the last row it pushed past. A table keyed by values that
  are secret shows some of them in both.
- A resumed read never reads a row twice or misses one whose key is unchanged; a row whose key
  changes while the ranges are read may be read in both its ranges, or in neither.
- A database of many large tables plans up to 32 ranges each, so an attempt reads at most 512
  such tables at once before the engine's 16,384 partitions refuse its plan, `plan_invalid`.
- A table that `ANALYZE` never reached, or a partitioned table none of whose leaves it reached,
  is read whole, by one connection, in its key's order, however large it is.
