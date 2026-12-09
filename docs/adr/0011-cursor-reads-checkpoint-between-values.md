# ADR 0011: Cursor reads checkpoint between values

Status: accepted, 2026-12-09.

## Context

The Postgres source reads a table its configuration gives a cursor column incrementally: each read
reads the rows past the value the last read ended at. Four facts of the engine, at the commit this
repository pins, shape how:

- the engine does not tell a read its run's mode. An incremental run plans each stream from the
  state it holds, and so does a full run that resumes a full read state records; only a new full
  read plans from empty state;
- a bounded partition whose read pushes rows with no checkpoint after them is done, and is never
  read again, in an incremental run as in a full one. A read that ends at a checkpoint leaves its
  partition at that cursor, and a read that pushes nothing records nothing: the partition keeps
  the cursor its read started from;
- a following run plans its streams again every 60 seconds, by default, and reads each partition
  whose read ended again from its committed cursor;
- a cursor holds at most what whoever takes the read takes, 4 KiB at the least.

And four of Postgres's:

- values a type holds equal may print apart: `numeric`'s `1.0` and `1.00`, `citext`'s `A` and `a`,
  the strings a nondeterministic collation holds equal, one instant written in two zones;
- a bare operator is found through the session's `search_path`, and the source's sessions set it
  to `pg_catalog` alone. There, `c > v` of two `citext`s, whose operators are of the schema the
  extension is in, is `text`'s `>` through `citext`'s implicit cast to `text`, which tells `A`
  from `a`, while `ORDER BY c` orders by `citext`'s own default btree ordering, which does not:
  probed on 18, `EXPLAIN` shows `((ct.c)::text > 'a'::text)`, and `c IS DISTINCT FROM lead(c)`
  marks `A` and `a` apart;
- `COPY` takes no parameters ([ADR 0010](0010-key-ranges-carry-their-bounds.md));
- `c > v` never holds of a null `c`.

## Decision

**A table with a cursor column is one partition, `cursor`,** keyed or not, which every plan of it
names, from empty state and from state, and which is never split by ranges: a resumed read starts
past one value, and the ranges of a key are no order of the cursor's. A state that names another
partition, as `whole` or a range a run before the configuration named the cursor left, is
`partition_invalid` before anything is read: the engine plans the next read from that state, and
reading the table from its start beside it could land rows twice. Resetting the stream starts it
over. The stream offers `full` and `incremental`, and both read the same way: a read from no
cursor reads the table from its start.

**It is read in the cursor's order and then the key's,** `ORDER BY "s"."t"."c", "s"."t"."k"`, each
column named with its relation, as ADR 0010's reads name a key's: a bare name in an `ORDER BY` is
taken for an output of the `SELECT` first.

**It checkpoints only between values, by the type's own equality.** The read selects, hidden,
whether each row is the last of its value,

```sql
("s"."t"."c" OPERATOR("x".=) pg_catalog.lead("s"."t"."c")
    OVER (ORDER BY "s"."t"."c", "s"."t"."k")) IS NOT TRUE
```

true where the next row's value differs from the row's, or no row follows. Of each batch it
decodes, the read pushes the rows up to the last row so marked, then checkpoints at that row's
value; it holds the rows after it, and pushes them before the next batch's. A batch that holds no
marked row has the rows held before it pushed, with no checkpoint after them, and is held in turn:
rows are held a batch at most, and a run of equal values longer than a batch is pushed in pieces,
checkpointed once it ends. The last row a read reads is marked, so a read that reads a row ends at
a checkpoint at the last value it read, and the partition stays there for the next read. A read
past the last value reads nothing and sends nothing, and the engine keeps the partition where it
was. A full read of the stream ends at a checkpoint too, as a stream read both ways must.

**Its operators are named with their schema.** The read compares and marks values by the `=` and
`>` of the default btree ordering of the column's type, resolved through its domains, which also
orders them, each named `OPERATOR("x".>)` with the schema discovery reads from the catalog as the
source connects. A type that holds no ordering of its own, as an enum, an array, a composite, a
range and `varchar`, which Postgres orders by an operator class of another type, takes
`pg_catalog`'s. A type whose ordering compares by operators not named `=` and `>`, or of two
schemas, is refused as the source connects, `cursor_unordered`: the source never splices an
operator's name it did not write.

**A resumed read binds its value as ADR 0010's reads bind a key:** the value's text is set as the
transaction's `nurt.bounds`, and the `COPY` reads it back through the table's row type,
`("s"."t"."c") OPERATOR("x".>) (SELECT ("nurt_bounds"."from")."c" FROM "nurt_bounds")`, by the
column's own input function, no type name spliced. Before the `COPY` the
read runs the bound alone, so a value the column's type does not read is `cursor_invalid` before
any row. The rows of the bound are populated over a null of the row type where no column of the
table is of a domain, and otherwise over a row of the table: its first by its key, or, a table
with no key, by its cursor column, which that column's index finds. Every row of a table passes its
columns' input functions, so any row serves. On a table with no key and no index on the cursor
column, that row costs a scan of the whole table and a sort for its first row, once for each read
that resumes past a value.

**A value too long for a cursor is refused,** `limit_exceeded`, naming the table and the column,
before the rows it would checkpoint after are pushed. A key whose cursor is too long has its
checkpoint passed over, since the read's end, which never checkpoints, stands for it; a read by a
cursor column must end at a checkpoint, or its partition is done for good.

**What a read by a cursor column assumes.** A value only grows: a row committed with a value at or
below the last checkpoint, as a transaction that took its value before another committed a greater
one, is never read, and a row whose value changes to a greater one is read again. The column holds
no null, since `c > v` never reads one. The column wants an index, ordered as the read orders, as on
`(c)` or `(c, k)`: without one each read scans the table and sorts it.

**A null is refused where a read finds it, not where the catalog says one may stand.** A view's
columns never hold `NOT NULL`, as the catalog states them, so a cursor that had to be declared to
hold no nulls could never be a view's. The source takes a cursor column that may hold nulls as it
connects, and each read of one asks, in its own snapshot, after its lock and its check of the table
and before its `COPY`, `EXISTS (SELECT 1 FROM s.t WHERE s.t.c IS NULL)`: over the whole table, not
past the value it resumes from alone, since a null is past no value, and its row would be passed
over by every read. One that holds a null is refused, `Data` coded `cursor_null`, naming the table
and the column, with the ways out: make the column `NOT NULL`, fill its nulls, or name another
cursor column. A column declared to hold none is not asked: the read's check of the table refuses
one made nullable since, as `check` does.

**Each read is read as a whole table is read** (ADR 0010): one `REPEATABLE READ` transaction that
locks the table and refuses it where `check` would, before any row, with the session's timeouts
lifted for it.

## Consequences

- Rows sharing a value are never split across a resume, read twice or passed over. The round trip
  of `numeric`, `citext` and a domain over it, a nondeterministic collation, `timestamptz`, `date`,
  an enum and a domain, over each base a table may take, is a test of the statement a read runs,
  on every major; a resume from every checkpoint of each is a test through the facade.
- A run of equal values longer than a batch is checkpointed only once it ends, so a failure in it
  reads all of it again, and the read holds up to a batch of its rows meanwhile.
- The stream's state holds the last value read, and so do the engine's events and reports and the
  logs that name the cursor: a table whose cursor values are secret shows the last of them.
- A cursor column of an extension's type whose extension moves to another schema after the source
  connected fails each read, as its operators are no longer where the source found them, until the
  source connects again.
- The cursor's text counts toward a batch's bytes, which hold it, and not toward a row's, which the
  engine takes without it.
- A table whose cursor column has no index is scanned and sorted whole by every read, and one
  whose cursor column may hold nulls is scanned once more by each read's question, whose cost
  `docs/perf` measures; with an index on the column, the question reads the index.
- A null that comes into a cursor column stops every read of its table until the null goes: none
  is ever passed over in silence.
