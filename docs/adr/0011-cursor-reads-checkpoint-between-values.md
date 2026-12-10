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
  marks `A` and `a` apart. A window's peers, and a sort, are judged by the type's own default
  btree ordering, whatever the `search_path`;
- `COPY` takes no parameters ([ADR 0010](0010-key-ranges-carry-their-bounds.md));
- `c > v` never holds of a null `c`.

## Decision

**A table with a cursor column is one partition, `cursor:<tag>:<column>`,** keyed or not, which
carries the tag of the column's ordering, as ADR 0010 spells it, and the column's name, escaped as
a range's bound is. Every plan of it names that partition, from empty state and from state, and
never splits it by ranges: a resumed read starts past one value, and the ranges of a key are no
order of the cursor's. A state that names another partition is `partition_invalid` before
anything is read. One of `whole` or a range a run before the configuration named the cursor
left, or the partition of another cursor column, whose last value would be read as one of the new
column's, is refused naming the partition the table is read in. The partition of the same column
written under another ordering, its type, typmod or collation changed since, whose last value
would be read under the new one, as a `timestamp` retyped to `timestamptz` reads its text as UTC,
is refused naming the column's type and collation as they stand now (ADR 0010). The engine
plans the next read from that state, and reading the table from its start beside it, or past a
value of another column or ordering, could land rows twice or pass them over. Resetting the stream
starts it over. Within one connected source, a read's check refuses the column retyped or given
another collation, `stream_changed`, as `check` does. The stream offers
`full` and `incremental`, and both read the same way: a read from no cursor reads the table from
its start.

**It is read in the cursor's order and then the key's,** `ORDER BY "s"."t"."c", "s"."t"."k"`, each
column named with its relation, as ADR 0010's reads name a key's: a bare name in an `ORDER BY` is
taken for an output of the `SELECT` first.

**It checkpoints only between values, by the type's own equality.** The read selects, hidden,
the rank of each row's value among the values it reads,

```sql
pg_catalog.dense_rank() OVER (ORDER BY "s"."t"."c")
```

which rows of one value share, by the ordering's own equality, in whatever order they come: the
mark is a function of the value alone, so no order of the rows of a run, as a sort above the
window could give them, moves a checkpoint into a run, and it names no operator. A run ends where
the next row's rank differs from the row's, or the read ends. Of each batch it decodes, the read
pushes the rows up to the last row the next row shows ends its run, then checkpoints at that row's
value; it holds the rows after it, whose run the next batch, or the read's end, shows ended, and
pushes them before the next batch's. A batch in which no run ends has the rows held before it
pushed, with no checkpoint after them where its first rank is theirs, and is held in turn: rows are
held a batch at most, and a run of equal values longer than a batch is pushed in pieces,
checkpointed once it ends. The read's end ends the run of the rows it holds, which it pushes with
a checkpoint at their value after them, so a read that reads a row ends at a checkpoint at the last
value it read, and the partition stays there for the next read. A read past the last value reads
nothing and sends nothing, and the engine keeps the partition where it was. A full read of the
stream ends at a checkpoint too, as a stream read both ways must.

**It sorts its rows once.** The read sorts its rows in a subquery, `nurt_sorted`, by the cursor
column and then the key, which selects each expression the read selects and each column it orders
by; it ranks the rows over that subquery, by its cursor column, and orders them by the same columns
again, whose order the subquery's serves whole. Probed on 15 and 19, the plan is one sort under the
window, or, with an index on `(c, k)`, an index-only scan and no sort. A window beside the read's
own `ORDER BY c, k` sorted by `c` for the window and then each run by `k` above it, an
incremental sort, on both majors, which 15 kept even with the index. The rank holds whatever order
a run's rows come in; a server test holds the plan to one sort at most and none incremental.

**Its operators are the ordering's, by strategy, named with their schema.** Discovery reads, for
the column's type resolved through its domains, the default btree operator class Postgres's
`GetDefaultOpClass` takes for it: the type's own; or, where it holds none, as an enum, an array, a
composite, a range and `varchar` do not, of the types it is binary-coercible to, the polymorphic
type it is a kind of among them, the single class whose type is preferred in the type's own
category, or else the only class there is. Where two tie, it takes none, as Postgres orders no
such type. Of that class's family it reads the operators of
strategies 1 (`<`), 3 (`=`), 4 (`>=`) and 5 (`>`), each one's schema and name from `pg_operator`,
never "the operator named `>` in the schema the class is in". A read past a value compares by the
strategy 5 operator, `OPERATOR("x".>)`. A cursor whose type takes no class whose operators a
statement can name, as one of no default btree ordering, is refused as the source connects,
`cursor_unordered`, and that is said first. So is a cursor of a type the source does not order
(ADR 0010), naming why:

- `jsonb`, anywhere in its type, which compares its strings by the database's default
  collation, whatever the column's;
- `citext` of a column of another collation than the database's default, in whatever schema its
  extension is in, `pg_catalog` among them, which lower-cases its strings by that default,
  whatever the column's;
- `money`, whose order is its value's, but whose text, which a resumed value carries, follows the
  server's `lc_monetary` (ADR 0010);
- a collation inside its type, as of a range over `text` or a composite holding a `text`, never
  the column's own;
- a type whose own definition orders it, which can change under its name: a composite, an enum,
  and a range, a multirange or another type outside `pg_catalog` but `citext`, collatable or not;
- a type of `pg_catalog`'s own internals, as `pg_node_tree` and the planner's statistics, whose
  form is the server's own;
- a type of `pg_catalog` the source does not know the order of, as a range or another type a
  later major adds, until its lists name it.

What orders such a type is none the tag of its partition's id holds, or its text is none a
stream's state holds as it reads back, so a value carried to a database whose collations order
otherwise, past a change of the type under its name, or to a server of another `lc_monetary`,
would be read past in another order, or as another value. A `text[]` takes the column's own
collation, which the tag holds, and is ordered, and so is a `citext` of the database's default
collation, whose folding and order the tag then holds both.

**What a statement splices, and what it never does.** A read's statements hold the catalog's
identifiers, each quoted: the schema, the table and the columns, and an operator's schema. They
hold an operator's name as the catalog holds it, in `OPERATOR("x".>)`, where no quoting is: one
that holds a character an operator's name may not, or `--` or `/*`, which would start a comment
there and which `CREATE OPERATOR` refuses, or more than 63 bytes, is no operator a read names.
They never hold a value, a type's name or text a host chose.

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

**A value too long for a cursor is passed over, but at the read's end.** A value whose cursor
passes what whoever takes the read takes has its checkpoint passed over where the read goes on, as
a key's is: the checkpoint of a later run stands for the rows before it. Only the read's last
checkpoint must fit, since a read by a cursor column must end at a checkpoint, or its partition is
done for good; one too long is refused, `limit_exceeded`, naming the table and the column and no
value, before the rows it would checkpoint after are pushed. So one historic value over the limit
no longer fails every full read of its table; one the read ends at still does, until a later
value follows it.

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
cursor column. Whether a read asks is decided from the column as the read's check finds it under
the lock, in its own snapshot, as the base of its bounds is: a column that holds no nulls there,
as its catalog says and with no unvalidated constraint, is not asked, and one made nullable since
the source connected is refused by that check, as `check` refuses it, before any row.

**Each read is read as a whole table is read** (ADR 0010): one `REPEATABLE READ` transaction that
locks the table and refuses it where `check` would, before any row, with the session's timeouts
lifted for it.

## Consequences

- Rows sharing a value are never split across a resume, read twice or passed over. The round trip
  of `numeric`, `citext` and a domain over it, a nondeterministic collation, `timestamptz`, `date`,
  `int4range` and a domain, over each base a table may take, is a test of the statement a read runs,
  on every major; a resume from every checkpoint of each is a test through the facade.
- A run of equal values longer than a batch is checkpointed only once it ends, so a failure in it
  reads all of it again, and the read holds up to a batch of its rows meanwhile.
- The stream's state holds the last value read, and so do the engine's events and reports and the
  logs that name the cursor: a table whose cursor values are secret shows the last of them.
- An operator of a cursor's ordering moved to another schema after the source connected refuses
  each read past a value as `stream_changed`, before any row, until the source connects again. No
  lock of the table holds the move off: probed on 15 and 19, `ALTER EXTENSION citext SET SCHEMA`
  ends at once while a transaction holds the table's `ACCESS SHARE` lock, whose next statement
  naming `OPERATOR(public.>)` is refused, 42883. The server refuses the read's `COPY` past the
  value so; the read rolls its transaction back, reads the orderings of the key's columns and the
  cursor's again in a fresh one, and calls it a change only where one stands otherwise, naming the
  column. Any other 42883, as of a function a domain calls, dropped, stands as the server's own
  refusal, and the null question and a cursor value's check, which name no operator of an
  ordering, map none. An extension moved with its type is a retype, which the read's check
  refuses first.
- An operator moved away and another of the same name and argument types made in its old schema
  is used without a word, and where it orders otherwise, rows are lost. The lock holds no
  operator, and the read's check reads the catalog in its snapshot while the parser reads the
  latest, so only a check as the statement is parsed would close it. It takes a role with
  `CREATE` on that schema acting on purpose: an accepted risk.
- A cursor column retyped or given another collation between runs, even in a way that keeps its
  order, as `integer` to `bigint`, is refused at the plan of the state the old one left: reset the
  stream after such a change, so a new full read reads the table from its start.
- A `citext` cursor whose extension comes to lower-case or compare otherwise, in a later version
  of it, keeps its tag, which holds the type's schema and name alone (ADR 0010): a read resumed
  past a value written before reads past it in the new order. This is an accepted risk: reset the
  stream after an upgrade of the extension that changes how it compares.
- A cursor's collation whose provider comes to order otherwise under the same fields, as after an
  upgrade of ICU or of the C library, or `ALTER COLLATION … REFRESH VERSION`, or after a move to a
  server whose C library or ICU orders otherwise, as from glibc to musl, or to another version of
  glibc, which Postgres never warns of, keeps its tag, which digests no version (ADR 0010): a read
  resumed past a value written before reads past it in the new order, and may pass rows over or
  read them twice. This is an accepted risk: reset the stream after such an upgrade or move.
- The cursor's text counts toward a batch's bytes, which hold it, and not toward a row's, which the
  engine takes without it.
- A table whose cursor column has no index is scanned and sorted whole by every read, and one
  whose cursor column may hold nulls is scanned once more by each read's question; with an index
  on the column, the question reads the index.
- A null that comes into a cursor column stops every read of its table until the null goes: none
  is ever passed over in silence.
