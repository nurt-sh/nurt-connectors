# The Postgres source

`sh.nurt.postgres` offers the tables of a PostgreSQL database as streams: each table, partitioned
table, view and materialized view a read can read whole, named by its schema and its name. It
discovers them as it connects, in one snapshot of the database's catalog, and offers what it
found then.

The source discovers, checks, and [reads each table whole](#reading-a-table), in one transaction
a table. The connector's binary serves the destination alone, so the source is reached as a
library, through `nurt_connector_postgres::PostgresSource`.

It supports Postgres 15 to 19, as the PostgreSQL project builds them, on Linux and macOS.

## Setting up

### The database

The database must store text as UTF-8, and the server must accept TLS, as for
[the destination](destination.md#the-database).

### The role

The source needs a role that logs in, connects to the database, uses each schema it reads and
selects from each table, and nothing more:

```sql
CREATE ROLE nurt_reader LOGIN PASSWORD 'a password of its own';
GRANT CONNECT ON DATABASE shop TO nurt_reader;
GRANT USAGE ON SCHEMA sales TO nurt_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA sales TO nurt_reader;
```

- **Nothing is written** to the database. Every session the source opens is read only, and its
  bare names reach the system's catalog alone.
- **A table made later** takes a grant of its own, or a default the schema's owner sets for
  every table it makes: `ALTER DEFAULT PRIVILEGES IN SCHEMA sales GRANT SELECT ON TABLES TO
  nurt_reader`.
- **`SELECT` on some columns** of a table is not `SELECT` on the table: such a table is not
  found.
- **`CONNECT`** is every role's by default; the grant matters where it was revoked from `PUBLIC`.
  `PUBLIC` holds `USAGE` on the schema `public` by default.
- **Row-level security** would let a read hold only the rows a policy lets the role see, and say
  nothing of the rest. A table row-level security binds the role on is not found; the source's
  sessions set `row_security` off, so a read a policy added later would filter is refused
  (`42501`), never cut. A role with `BYPASSRLS`, or a table's owner where the table does not
  `FORCE` its row-level security, reads such a table whole.
- **A view** runs its query with its owner's privileges, or with the role's where it is
  `security_invoker`: a view whose query the role may not run is not found, though the role may
  select from the view. That is one whose owner, or the role where the view is
  `security_invoker`, may not select from a table the view reads, or which row security binds on
  one.

A test of this repository runs the block above on a database whose `PUBLIC` holds no grant, and
checks that the source refuses an entry of `tables` for `sales.orders` before the last grant, and
connects and checks after it.

### What `check` verifies

`check` succeeds where every table the source found as it connected still stands as it found it,
and a read can still read it whole. It dials the server as the source's sessions do, which checks
TLS, the login and the database's encoding, then in one snapshot of the catalog:

- each table still exists under its name, or `stream_changed`;
- each column the source found still bears its name and its type, and holds no nulls where it
  held none, and the primary key is the same, or `stream_changed`, whether or not `tables` names
  the column. A column added since, which a read of the columns found never meets, or one made
  `NOT NULL`, passes;
- the role may still use each table's schema and select from each table, and row-level security
  does not bind it, or `permission_denied`, with the `GRANT` that is missing where one mends it;
- the server still runs each view's query, each materialized view still holds data, and no table
  became a partition, or `stream_changed`, saying why. A view's query refused for a reason a
  retry mends, as [a refused discovery](#refused-discoveries) lists them, fails `check` as
  transient.

The source reads each table as it found it as it connected, whatever attempt of a run reads it,
so `stream_changed` after the source connected is a `Config` error: connect the source again, as
a new run of its pipeline does, to read the table as it stands. A read of a table refuses what
`check` refuses of it, in the same words, before it reads a row
([refused reads](#refused-reads)). The codes of a `tables` entry,
as `column_missing` and `cursor_nullable`, are those of a connection alone. A table made since
the source connected changes nothing `check` says.

## Configuration

A pipeline document gives the configuration as the source's `config`. Secrets are references the
host resolves, never the secret itself:

```yaml
source:
  connector: sh.nurt.postgres
  config:
    host: db.example.internal
    database: shop
    user: nurt_reader
    password: "${secret:pg_password}"
    schemas: [sales]
    tables:
      sales:
        orders: { cursor: updated_at, as_text: [total] }
```

The connection's fields are [the destination's](destination.md#the-connection), with the same
defaults and refusals. Beside them:

| Field | Default | What it is |
|---|---|---|
| `schemas` | every schema but the system's | The schemas whose tables are discovered, each named as the catalog keeps it |
| `tables` | none | Settings of tables, by schema and then by table, each named as the catalog keeps it |
| `tables.<schema>.<table>.cursor` | none | The column the table is to be read incrementally by: it must hold no nulls, and be of a type Postgres orders. The source checks it as it connects; no read reads by it yet, so the table is read in full alone |
| `tables.<schema>.<table>.as_text` | none | The columns read as their exact text, whatever their type ([types](types.md#reading-a-table)) |
| `readers` | `4` | The most connections reading at once |
| `batch_rows` | `65536` | The most rows a batch holds, from 1 to 1,048,576, the engine's limit |

`schemas` lists at least one schema, and none of the system's: one whose name starts with `pg_`,
or `information_schema`.

A name is matched exactly, as the catalog keeps it: `Orders` is not `orders`, and a table named
`a.b` is the entry `a.b` under its schema, not a schema `a`.

## Discovery

The source finds, in the schemas `schemas` lists or in every schema but those whose names start
with `pg_` and `information_schema`:

- each table, partitioned table, view and materialized view a read can read whole: the role may
  use its schema and select from it, row-level security does not bind the role on it, it holds
  data, as a materialized view never refreshed does not, and, a view, the server runs its query;
- each one's columns, in the table's order, each landing as its type's row of
  [the type table](types.md#reading-a-table) says, or as its text where `as_text` lists it;
- each one's primary key, its columns in the key's own order, those it only includes left out,
  where the key is valid: one added to a partitioned table `ONLY` is not, until each partition
  has its index, and rows may repeat it until then. A unique index is no primary key, and a
  view and a materialized view have none.

It leaves out a partition, which its partitioned table is read with, as one stream holding every
partition's rows; a relation whose name starts with `_nurt_`, in any case, the prefix the engine
keeps for a destination's own tables, `nurt_connector::RESERVED_PREFIX`; and a sequence, an
index, a foreign table and another session's temporary table. A table is read alone, without the
tables that inherit from it, so its rows are its own and its primary key holds over them: each
table that inherits from it is a stream of its own.

Each is a stream named by its schema and its name, the schema its namespace, ordered by schema
and then name as their bytes order them. Every stream is read in full, and in full alone, a table
`tables` gives a cursor among them: no read yet reads past a cursor value, and a run that asks to
read a stream incrementally is refused as it starts, as the engine's `read_mode_unsupported`. A
stream can be read again from any of its cursors, and checkpoints where its read chooses.

A column lands nullable unless the catalog says it holds no nulls: one declared `NOT NULL`, or a
primary key's. A not-null constraint added `NOT VALID`, which Postgres 18 and later allow, leaves
rows with nulls standing, so its column lands nullable until the constraint is validated. A view's
columns, and a materialized view's, always land nullable, as the catalog states them, so neither
can have a cursor. A domain's own `NOT NULL` is not counted, since a column of the domain can still
read null.

### How large a catalog may be

A catalog is bounded twice. It holds at most 65,536 streams, which the source checks as it
connects. And its bytes on the wire, where a host reaches the source served, are at most the
catalog's limit, `catalog_bytes`: 4 MiB by default, and lower where the engine's memory budget
lowers it, which the host checks as it discovers. A stream's spec grows with its columns, so a
catalog of many wide tables may pass the first bound and fail the second, after the source
connected: list fewer schemas in `schemas`.

### Refused discoveries

A discovery is refused as the source connects, as a `Config` error naming the schema, the table
or the column, each quoted as the SDK quotes a name, as `"public"."orders"`; a `GRANT` the error
gives names them as SQL does, to run as it stands:

| Code | Where |
|---|---|
| `schema_missing` | `schemas` lists a schema that does not exist |
| `permission_denied` | `schemas` lists a schema the role may not use, with the `GRANT` that is missing |
| `table_missing` | An entry of `tables` finds no stream: the table does not exist, is no table, view or materialized view of a schema discovery reads, or is one discovery leaves out, and the message says why |
| `column_missing` | An entry's `cursor` or `as_text` names a column its table does not have |
| `cursor_nullable` | An entry's `cursor` may hold nulls, whose rows a read past a cursor value would never reach |
| `cursor_unordered` | An entry's `cursor` is of a type Postgres does not order, as `json`, `xml` and `point`, or an array or a composite holding one, are not |
| `stream_name_invalid` | A table's name, or its schema's, holds a character no stream's name may, one that acts on a terminal, or reorders or hides text: rename the table, or revoke the role's `SELECT` on it |
| `limit_exceeded` | More tables than a catalog holds, 65,536: list fewer schemas in `schemas` |

The source runs each view for no row as it discovers, and leaves out a view the server refuses to
run for a reason of the view's own: a missing privilege, a value its query cannot compute, a
table its query names that is gone, a feature the server does not support. It logs a warning
naming the view and the class of the refusal's `SQLSTATE`, and a `tables` entry naming the view
is `table_missing`, with the server's reason. A refusal a retry mends fails the connection as
transient instead, naming the view: a lock not had in time, a statement past its timeout, a
server out of resources, a deadlock or a serialization failure, and a connection lost, whether
the source's own, one ended by the server's administrator, or one the view's query opens to a
foreign server.

The source reads the catalog in one snapshot, which still holds a relation dropped after it
began. A table, a view or a schema dropped so, before discovery reads the relations, fails the
connection as `stream_changed`, transient, naming the relation; so does a view dropped before
discovery runs it, and a table or its cursor column dropped before discovery orders by the
cursor. Connecting again reads the catalog as it stands. A partition, a materialized view that
holds no data, or a relation whose name starts with `_nurt_`, dropped so, is left out as it
would be anyway. A schema that `schemas` lists, dropped so, is `schema_missing`, as connecting
again would find it. A relation dropped after discovery read it is in the catalog as found, and
`check` then says `stream_changed`, a `Config` error (above).

The configuration's own refusals come before any connection, each a `Config` error:

| Code | Where |
|---|---|
| The connection's | As [the destination's](destination.md#refused-configurations) |
| `limit_exceeded` | `batch_rows` past the engine's limit |
| `schemas_empty` | `schemas` lists no schema |
| `schema_reserved` | `schemas` lists a schema of the system's |
| `name_invalid` | `schemas` or `tables` names something by a name that holds a NUL, which no Postgres name does |

`limit_exceeded`, in both tables, is the SDK's code, `nurt_connector`'s, of a size or a count
past a limit, which every connector refuses alike with, and its error carries the limit and what
passed it: `batch_rows` itself, or the catalog's streams, which the error names by `schemas`, the
setting that narrows them.

## Reading a table

A plan of a stream names one partition, `whole`, which ends. Its read reads the table whole, from
its start, and pushes the rows with no checkpoint, so the engine records the partition done as
the read ends; a read of a table with no row pushes nothing and records nothing. A read cut short,
by a stop or a fault, leaves no position behind: the next read of the partition reads the table
from its start again. A table that `tables` gives a cursor is read so too, whole: no read yet
starts past a cursor value, or past a key, so its stream offers a full read alone.

A read is one transaction, `REPEATABLE READ` and read only, on one of the source's connections, of
which at most `readers` are open at once. In turn, it:

1. locks the relation in `ACCESS SHARE` mode, before anything takes the transaction's snapshot: a
   table alone, `ONLY`, a partitioned table with its partitions, and a view with the relations its
   query reads. Postgres locks no materialized view, which is read without a lock, and with the
   relation each of its rows comes from (below);
2. reads the catalog, and refuses the relation where `check` would refuse it, in `check`'s words,
   before any row: one that no longer stands as the source found it, or that the role may no
   longer read whole. Binary `COPY` carries no types, so a column retyped since the source
   connected is refused, never read as its old type;
3. lifts, for the transaction alone, the session's timeouts that a read's length is no reason to
   end it at: `timeouts.statement`, of its `COPY`; `timeouts.idle_in_transaction`, of a
   transaction left idle while the engine takes rows the server has sent them all of; and, on
   Postgres 17 and later, `transaction_timeout`, of a whole transaction, which a role or a
   database may set and earlier majors do not have. Then it runs
   `COPY (SELECT …) TO STDOUT (FORMAT binary)`: the text of the key's columns and of the
   cursor's, each its type's own output, a materialized view's `tableoid`, then each column the
   stream does not exclude, as
   [the type table](types.md#reading-a-table) reads it. A table is read without the tables that
   inherit from it, and an excluded column is never read;
4. decodes the rows into batches as they come, pushing each as it fills without the key's and
   the cursor's text, which name a refused row, and the `tableoid`. A read that read no row then
   asks which relation the table's name finds now, and the transaction ends as the rows do,
   before the last batch is pushed.

A materialized view dropped or changed after the read's check, which no lock holds off, is
refused, `stream_changed`, before any row is pushed. Not made again, its `COPY` finds no relation
by its name as it starts, and the read says it is gone, as `check` then says. Refreshed `WITH NO
DATA`, its `COPY` finds it holds none, and the read says so, as `check` then says. Made again
without a column the read selects, made a view, which has no `tableoid`, or with the column
renamed, its `COPY` finds no such column, and the read says a column it selects is gone from the
relation its name finds. Made again under its name with every column the read selects, its `COPY`
reads the new view. Postgres 17 and later make its rows for any snapshot to see: a row of another
relation than the source found is refused before any is pushed, never decoded as the types the
source found. Before 17 its rows are none the read's snapshot holds, and a view made again with
no row has none on any major: the read, having read no row, finds the name naming another
relation than the source found, and refuses it so too, never reporting the view empty.

While a read runs, it holds its `ACCESS SHARE` lock, as `pg_dump` holds its own: each change of
the relation that takes a stronger one, as `ALTER TABLE` and `DROP TABLE` do, waits until the
read's rows are read, and so do the statements that queue behind such a change. A schema renamed
after the read's check and before its `COPY`, which no lock of the table holds off, fails the read
as `schema_missing`, and the next read as `check` does.

A batch holds at most `batch_rows` rows, or the fewer the engine takes in a batch, by its rows or
by its values, a value a column. It ends before a row that would take its values past half a
frame, the engine's `frame_bytes`: 64 MiB by default, and less where a host lowers it, to 4 MiB
at the least. The read counts a value as [the type table says](types.md#values-a-read-refuses),
and leaves out what Arrow keeps beside the values, as a bitmap of nulls, which half a frame leaves
room for, so the engine takes each batch whole. A row may take a frame of values less what a
frame keeps beside them, 64 KiB and 768 bytes a column, so every row the read takes the engine
takes too; a larger one is refused as the read meets it, `limit_exceeded`, naming its column and
its key. The key's and the cursor's text, which the read selects and never pushes, count toward
the batch, which holds them, and not toward the row, which the engine takes without them.

### Refused reads

Each refusal of a read names its table, quoted as the SDK quotes a name, as `"public"."orders"`,
and quotes no value but the key of a refused row.

| Code | Kind | Where |
|---|---|---|
| `stream_changed` | `Config` | The table no longer stands as the source found it, or a read could no longer read it whole, as [`check`](#what-check-verifies) says; or a materialized view was dropped as the read ran, whether or not another was made under its name, emptied, or lost a column the read selects |
| `permission_denied` | `Config` | The role may no longer use the table's schema, or select from it, with the `GRANT` that mends it; or row-level security binds the role on it since the source connected, which would have the read hold only the rows a policy lets the role see |
| `value_unrepresentable` | `Data` | A value the column's type holds and its logical type does not, as an infinite date, [on the types page](types.md#values-a-read-refuses): list the column in `as_text` |
| `limit_exceeded` | `Data` | A row whose values take more than a frame less 64 KiB and 768 bytes a column, the key's and the cursor's text left out, which is never cut |
| `cursor_invalid` | `Data` | A cursor no read of the partition sends: a table read whole starts from its start |
| `partition_invalid` | `Data` | A partition no plan of the stream names |
| `schema_missing` | `Config` | The table's schema was renamed after the read's check and before its `COPY` |

A refusal a retry mends is `Transient`, with [the destination's codes](destination.md#errors): a
lock not had within `timeouts.lock`, as where a change of the table holds a stronger lock, is
`lock_timeout`; a transaction past a `transaction_timeout` a role or a database sets, which the
read lifts only once it has its lock and has read the catalog, is `transaction_timeout`; and a
connection lost is `connection_lost`.
