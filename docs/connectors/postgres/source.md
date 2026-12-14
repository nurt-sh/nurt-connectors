# The Postgres source

`sh.nurt.postgres` offers the tables of a PostgreSQL database as streams: each table, partitioned
table, view and materialized view a read can read whole, named by its schema and its name. It
discovers them as it connects, in one snapshot of the database's catalog, and offers what it
found then.

The source discovers, checks, and [reads each table](#reading-a-table): whole, or, a table with a
primary key, in ranges of its key read in parallel, each in a transaction of its own; and a table
its configuration gives a cursor column incrementally, each read past the last value the one
before it read. The connector's binary serves the source beside the destination, so a host places
it as it places the destination ([Placement](#placement)), and a program embeds it as
`nurt_connector_postgres::PostgresSource`. Every error it returns is in [errors](#errors), with
its code and what to do.

It supports Postgres 15 to 19, as the PostgreSQL project builds them, on Linux and macOS. The
example [`postgres/query`](../../../examples/postgres/query) reads a table into SQLite with it,
incrementally by its cursor column, through `nurt` and the shipped binary.

## Setting up

### The database

The database must store text as UTF-8, and the server must accept TLS, as for
[the destination](destination.md#the-database).

The source writes nothing, so it reads a hot standby as it reads a primary, each read in a
snapshot of what the standby has replayed. A standby cancels a read that holds up its replay for
longer than `max_standby_streaming_delay`, as where the primary takes a lock the read's conflicts
with, or removes rows the read's snapshot holds, which `hot_standby_feedback` prevents: the read
fails as `serialization_failed`, which the engine retries ([errors](#errors)).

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
- each column the source found still bears its name, its type, as its domains resolve it, and
  its collation, and holds no nulls where it held none, and the primary key is the same, or
  `stream_changed`, whether or not `tables` names the column. A collation is compared by what it
  is, its provider, whether it is deterministic, its `LC_COLLATE` and `LC_CTYPE`, its locale and
  its ICU rules, never by its name. A column added since, which a read of the columns found never
  meets, one made `NOT NULL`, one retyped to a domain over its type, or from one, and one whose
  collation was renamed, pass. A column of the key or the cursor, which a read orders by, is
  refused where the source's classing of its order changes, as where a key's composite type gains
  a collatable attribute; a key of a composite, read whole, passes another attribute. Any other
  column is refused only where how its values are read changes, as where its composite type gains
  an array below its top, and passes where it gains or loses another attribute;
- the role may still use each table's schema and select from each table, and row-level security
  does not bind it, or `permission_denied`, its hint the `GRANT` that is missing where one mends
  it, or else `BYPASSRLS`;
- the server still runs each view's query, each materialized view still holds data, and no table
  became a partition, or `stream_changed`, saying why. A view's query refused for a reason a
  retry mends, as [a refused discovery](#refused-discoveries) lists them, fails `check` as
  transient.

The source reads each table as it found it as it connected, whatever attempt of a run reads it,
so `stream_changed` after the source connected is a `Config` error, whose hint says to connect
the source again, as a new run of its pipeline does, to read the table as it stands. A read of a
table refuses what `check` refuses of it, in the same words and hint, before it reads a row
([refused reads](#refused-reads)). The codes of a `tables` entry,
as `column_missing` and `cursor_unordered`, are those of a connection alone. A table made since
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
defaults and refusals: `host`, `port`, `database`, `user` and `password`, or `dsn` in their place;
`tls.mode`, `tls.ca`, `tls.client_cert` and `tls.client_key`; `login.channel_binding`,
`login.allow_md5` and `login.allow_cleartext`; `timeouts.connect`, `timeouts.statement`,
`timeouts.lock`, `timeouts.idle_in_transaction` and `timeouts.silence`; and `allow_plaintext`.
A read waits at most `timeouts.lock` for its table's lock, and then lifts `timeouts.statement`
and `timeouts.idle_in_transaction` for its own transaction ([reading a table](#reading-a-table)).
None of those ends a read whose network went silent: its connection does, at both ends, as each
of [the destination's](destination.md#connections) does, so the read fails as `connection_lost`
within `timeouts.silence` of the silence, two minutes by default, and its backend, with its
snapshot and its lock, is gone within that and five seconds, whether it was sending rows,
waiting on a lock or computing a view's rows. Beside them:

| Field | Default | What it is |
|---|---|---|
| `schemas` | every schema but the system's | The schemas whose tables are discovered, each named as the catalog keeps it: at least one, and none of the system's |
| `tables` | none | Settings of tables, by schema and then by table, each named as the catalog keeps it. An entry is refused as the source connects where it finds no stream, `table_missing`, even one of no setting, `orders: {}` |
| `tables.<schema>.<table>.cursor` | none | The column the table is read incrementally by, [in full and past the last value read](#a-cursor-column): it must be of a type Postgres orders, by a default btree ordering whose operators a statement can name, which the source checks as it connects, and may be declared to hold nulls, as a view's column always is, though a read refuses a null it finds in it |
| `tables.<schema>.<table>.as_text` | none | The columns read as their exact text, whatever their type ([types](types.md#reading-a-table)) |
| `readers` | `4` | The most connections reading at once, from 1 to 65,535: of tables, and of the ranges of a table's key, which the engine reads in parallel |
| `batch_rows` | `65536` | The most rows a batch holds, from 1 to 1,048,576, the engine's limit |

A schema of the system's is one whose name starts with `pg_`, or `information_schema`. A field
the configuration does not have, or a value of the wrong kind or out of its type's range, as
`readers: 0` or `batch_rows: 0`, is refused as the SDK refuses it, `config_invalid`, naming the
field and never its value. A `batch_rows` past 1,048,576 is `limit_exceeded`, carrying the limit
and what passed it. The other refusals of a configuration are in [errors](#errors).

How fast a table is read at the defaults of `readers` and `batch_rows`, and of its
[range size](#ranges-of-a-key), and at other values of each, beside Postgres sending the same
rows bare, is in the [performance paper](perf/source.md).

A name is matched exactly, as the catalog keeps it: `Orders` is not `orders`, and a table named
`a.b` is the entry `a.b` under its schema, not a schema `a`. The host reads each text value of a
configuration, as a name in `schemas`, a `cursor` or `as_text`, for secret references, so a name
there that holds `${` is written with its `$` doubled, `$${`, which the host reads back as `${`; a
schema or a table named as a key of `tables` is written as it is.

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
and then name as their bytes order them. A pipeline selects it by both, a dot between, as
`sales.orders`. A destination lands it in a table named by its schema and its name joined by
`__`, as the engine names a stream of a namespace's table, and as [the destination's
guide](destination.md#what-it-keeps-in-the-database) says: `sales__orders`, which a query names
unquoted. Every stream is read in full, and one whose table `tables` gives a cursor column is
read incrementally too: a run that asks to read any other stream incrementally is refused as it
starts, as the engine's `read_mode_unsupported`. A stream can be read again from any of its
cursors, and checkpoints where its read chooses.

A column lands nullable unless the catalog says it holds no nulls: one declared `NOT NULL`, or a
primary key's. A not-null constraint added `NOT VALID`, which Postgres 18 and later allow, leaves
rows with nulls standing, so its column lands nullable until the constraint is validated. A view's
columns, and a materialized view's, always land nullable, as the catalog states them, and either
may still be a cursor column, whose reads ask for a null in it
([a cursor column](#a-cursor-column)). A domain's own `NOT NULL` is not counted, since a column of
the domain can still read null.

### How large a catalog may be

A catalog is bounded twice. It holds at most 65,536 streams, which the source checks as it
connects. And its bytes on the wire, where a host reaches the source served, are at most the
catalog's limit, `catalog_bytes`: 4 MiB by default, and lower where the engine's memory budget
lowers it, which the host checks as it discovers. A stream's spec grows with its columns, so a
catalog of many wide tables may pass the first bound and fail the second, after the source
connected: list fewer schemas in `schemas`.

### Refused discoveries

A discovery is refused as the source connects, as a `Config` error, or an `Auth` error coded
`permission_denied` for what the role may not do, naming the schema, the table or the column,
each quoted as the SDK quotes a name, as `"public"."orders"`. Where the user can mend it, its hint
says how, apart from its message; a `GRANT` the hint gives names the schema or the table as SQL
does, and leaves the role, a part of the credentials, for the user to name: it ends `TO <role>`,
the SDK's placeholder. Each code but
`cursor_unordered` is the SDK's, `nurt_connector`'s, which every connector refuses with alike:

| Code | Where |
|---|---|
| `schema_missing` | `schemas` lists a schema that does not exist |
| `permission_denied` | `schemas` lists a schema the role may not use; its hint: the `GRANT` that is missing |
| `table_missing` | An entry of `tables` finds no stream: the table does not exist, is no table, view or materialized view of a schema discovery reads, or is one discovery leaves out, and the message says why |
| `column_missing` | An entry's `cursor` or `as_text` names a column its table does not have |
| `cursor_unordered` | An entry's `cursor` is of a type Postgres does not order, as `json`, `xml` and `point`, or an array or a composite holding one, are not: one of no default btree ordering, or of one whose operators no statement can name. Or it is of a type the source does not order ([ranges of a key](#ranges-of-a-key)), and the message says why: `jsonb`, which compares its strings by the database's default collation; `citext` of another collation than the default, which that default lower-cases; `money`, whose text follows the server's `lc_monetary`; a collation inside its type, as of a range over `text` or a composite holding a `text`; a type whose own definition orders it, as a composite, an enum, and a range or another type outside `pg_catalog` but `citext`; a type of `pg_catalog`'s internals, as `pg_node_tree`; or a type of `pg_catalog` the source does not know the order of, as a range a later major adds. Its hint: name a column of a type with a default btree ordering, or, of one the source does not order, of another type |
| `stream_name_invalid` | A table's name, or its schema's, holds a character no stream's name may, one that acts on a terminal, or reorders or hides text, refused as the SDK refuses such a name, `table "public"."left\u{202e}right": no stream takes its name: stream name contains "\u{202e}", which is not allowed`, the name's refusal its cause; its hint: rename it, or revoke the role's `SELECT` on it |
| `partition_id_invalid` | An entry's `cursor` whose name, escaped in its partition's id, takes the id past the SDK's 256 bytes, `limits::MAX_PARTITION_ID_BYTES`, which only a name longer than 63 bytes does, on a server built to allow one, refused as the SDK refuses a partition no id takes, carrying that limit in process; over the wire, whose protocol names no limit of a partition id's bytes, the error comes without it; its hint: name a cursor column of a shorter name |
| `limit_exceeded` | More tables than a catalog holds, 65,536; its hint: list fewer schemas in `schemas` |

The source runs each view for no row as it discovers, and leaves out a view the server refuses to
run for a reason of the view's own: a missing privilege, a value its query cannot compute, a
table its query names that is gone, a feature the server does not support, or a write, which the
source's read-only transaction refuses. It logs a warning naming the view and the class of the
refusal's `SQLSTATE`, and a `tables` entry naming the view is `table_missing`, with the server's
reason. A refusal a retry mends fails the connection as transient instead, naming the view: a
lock not had in time, a statement past its timeout, a server out of resources, a deadlock or a
serialization failure, and a connection lost, whether the source's own, one ended by the
server's administrator, or one the view's query opens to a foreign server. A view whose query
writes only as it reads a row, as one that takes a sequence's next value does, runs for no row
and is found: each read of it is refused, `view_writes` ([refused reads](#refused-reads)).

The source reads the catalog in one snapshot, which still holds a relation dropped after it
began. A table, a view or a schema dropped so, before discovery reads the relations, fails the
connection as `stream_changed`, transient, naming the relation; so does a view dropped before
discovery runs it, and a table or its cursor column dropped before discovery orders by the
cursor. Connecting again reads the catalog as it stands. A partition, a materialized view that
holds no data, or a relation whose name starts with `_nurt_`, dropped so, is left out as it
would be anyway. A schema that `schemas` lists, dropped so, is `schema_missing`, as connecting
again would find it. A relation dropped after discovery read it is in the catalog as found, and
`check` then says `stream_changed`, a `Config` error (above).

The configuration's own refusals come before any connection, each a `Config` error, as
[errors](#errors) lists them.

## Reading a table

A plan of a stream names partitions that each end, which the engine reads in parallel, at most
`readers` of them at once, and a read of no row pushes nothing and records nothing.

- **A table read by its cursor column:** a table, a view or a materialized view that `tables`
  gives a cursor column, keyed or not, is one partition, `cursor:<tag>:<column>`, read in that
  column's order and then its key's, and checkpointed only between rows of different values,
  after the last row it reads among them, so the next read reads past the last value this one read
  ([a cursor column](#a-cursor-column)).
- **A table read whole:** any other table with no primary key, a view, a materialized view, a table
  a column of whose key is an array, one a column of whose key is of a type whose ordering's
  operators no statement can name, and one a column of whose key is of a type the source does not
  order ([below](#ranges-of-a-key)), as `jsonb`, an enum or a composite, is one partition,
  `whole`. Its read reads the relation from its start, in no order, and pushes the rows with no
  checkpoint, so the engine records the partition done as the read ends. A read cut short, by a
  stop or a fault, leaves no position behind: the next read of the partition reads the relation
  from its start again. A key's array would be bound as an element of an array of its type, which
  Postgres reads as one array of more dimensions.
- **A table read by its key:** any other table with a primary key is read in
  [ranges of its key](#ranges-of-a-key), or as one partition, `whole:<tag>`, where it is not split.
  Each partition's read reads its rows in the key's order, and checkpoints at the key of the last
  row of each batch it pushes, as it pushes the next: the last batch goes with no checkpoint
  after it, so the engine records the partition done, and a read cut short resumes past the last
  key the engine committed.

A read is one transaction, `REPEATABLE READ` and read only, on one of the source's connections, of
which at most `readers` are open at once. In turn, it:

1. locks the relation in `ACCESS SHARE` mode, before anything takes the transaction's snapshot: a
   table alone, `ONLY`, a partitioned table with its partitions, and a view with the relations its
   query reads. Postgres locks no materialized view, which is read without a lock, and with the
   relation each of its rows comes from (below);
2. reads the catalog, and refuses the relation where `check` would refuse it, in `check`'s words,
   before any row: one that no longer stands as the source found it, or that the role may no
   longer read whole. Binary `COPY` carries no types, so a column retyped since the source
   connected to another type, as its domains resolve it, is refused, never read as its old type;
3. lifts, for the transaction alone, the session's timeouts that a read's length is no reason to
   end it at: `timeouts.statement`, of its `COPY`; `timeouts.idle_in_transaction`, of a
   transaction left idle while the engine takes rows the server has sent them all of; and, on
   Postgres 17 and later, `transaction_timeout`, of a whole transaction, which a role or a
   database may set and earlier majors do not have. A read by a cursor column whose column may
   hold nulls then asks whether it holds one ([a cursor column](#a-cursor-column)). A read of a
   range, or one resumed past a key or a cursor value, then sets its bounds
   ([below](#ranges-of-a-key)), and one resumed past a cursor value reads its bound alone. Then it
   runs `COPY (SELECT …) TO STDOUT (FORMAT binary)`: the text of the key's columns and of the
   cursor's, each its type's own output, the rank of each row's cursor value among those it
   reads, where it reads by the cursor column, a materialized view's `tableoid`, then each column
   the stream does not exclude, as
   [the type table](types.md#reading-a-table) reads it, in the key's order where it reads by the
   key, and in the cursor's and then the key's where it reads by the cursor. A table is read
   without the tables that inherit from it, and an excluded column is never read, but in the one
   row a bounded read of a table with a column of a domain reads for its bounds
   ([below](#ranges-of-a-key)), and the cursor column, by which a read reads whether or not the
   stream excludes it;
4. decodes the rows into batches as they come, pushing each as it fills without the key's text,
   which names a refused row, the cursor's text, the rank of the row's cursor value, and the
   `tableoid`. A read that read no row then asks which relation the table's name finds now, and
   the transaction ends as the rows do, before the last batch is pushed.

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
its key, or, of a table with no key, its column alone. The key's and the cursor's text, which the
read selects and never pushes, count toward the batch, which holds them, and not toward the row,
which the engine takes without them.

### Ranges of a key

A partition's rows are a function of its id alone
([ADR 0010](adr/0010-key-ranges-carry-their-bounds.md)). A range is a stretch of the key's
leading column, from its low bound, inclusive, to its high bound, exclusive, either of which may
be open, and its id carries both after the tag of the key's ordering: `r:<tag>:<low>:<high>`,
each bound the column's text, its type's output, with each byte that is not printable ASCII, the
space among them, and `%` and `:`, written `%` and two upper-case hex digits, as `%20` for a
space, and an open end empty, as `r:0b951a851022f304:1000:2000` and `r:0b951a851022f304::1000`
for a key `k` of `integer`.

**Each id carries the tag of its ordering.** A key's bound, or a cursor's value, means something
only under the ordering of the columns it was written under: their types as their domains resolve
them, their typmods and their collations. So the id of every partition a table is read in by an
ordering carries its tag, 16 hex digits after the id's kind: `r:<tag>:…`, the whole of a table read
by its key, `whole:<tag>`, and `cursor:<tag>:<column>`. The tag is FNV-1a 64 of what the catalog
holds of each column: its name, its type's schema, name and typmod, and what its collation is, its
provider, whether it is deterministic, its locale, `LC_COLLATE` and `LC_CTYPE` for libc's alone,
and its ICU rules, read for the database's default collation from the database, never the
collation's name nor text the server renders, as
[ADR 0010](adr/0010-key-ranges-carry-their-bounds.md) lists the fields. Two databases whose
default is defined by the same fields give a column of it one tag: an ICU or builtin database's
default is the named collation of its locale, whatever libc locale the database has beside it. A
stream's state written before a column was renamed, retyped or given another collation names
partitions no plan of the table names, and is refused, `partition_invalid`, before any read, its
hint to reset the stream, so a new full read reads the table from its start. So is a retype that
keeps the order, as `integer` to `bigint` or `varchar(10)` to `varchar(20)`; a state carried to a
database whose default collation is defined by other fields, of a key or a cursor of the default
collation, though some order alike: a libc locale spelled
otherwise, as `en_US.utf8` and `en_US.UTF-8`, and a collation of code-point order named otherwise,
as libc's `C` and `POSIX`, `ucs_basic` and `pg_c_utf8`; a state of a `ucs_basic` column carried
across an upgrade that made the collation another provider's, as from Postgres 15 to 19; a state of
an ICU collation, or of an ICU database's default, whose locale Postgres 15 stored in another form
than a language tag, as `en_US`, carried by a dump into 16 or later, which stores the tag, `en-US`;
and a state written before ids carried their tag. That holds of every key and cursor the source
orders, since it orders one only by what the tag holds: a key of a type whose order hangs on
anything else, as `jsonb`'s on the database's default collation, or a `citext`'s of another
collation on the default's lower-casing, is read whole, and a cursor of one is refused (below).
The refusal names the columns as they stand now, but where the table is now read another way, as
by a cursor column renamed, or whole, its key retyped to a type the source does not order: it
then names the partition the table is read in, or says no plan names the partition the state
holds. A source that stays connected refuses the change at each read and at `check`,
`stream_changed`.

A collation's provider may come to order otherwise under the same fields: an upgrade of ICU or of
the C library, which Postgres warns of as a mismatch of the collation's version, or
`ALTER COLLATION … REFRESH VERSION` after one; or a move to a server whose C library or ICU orders
otherwise, as from an image built on glibc to one built on musl, or to another version of glibc,
which Postgres never warns of, since a database restored there records that server's version. The
tag holds no version, so the source cannot tell: a state written before such a change is read
after it under the new order, and rows of a key or a cursor of that collation may be read twice or
passed over. Reset the stream after such an upgrade or move.

A split point is a value of the key, taken from the table's statistics, and the ids of the
ranges it bounds carry it, as does everything that names a partition by its id: the stream's
state, which the destination stores, the engine's events and reports, and the logs; a
`partition_invalid` refusal quotes no id the state holds but `whole`, and names any other by its
kind, a range's as "a range of its key". The stream's state holds keys of rows too: each
partition a read leaves at a checkpoint, the whole of a table or a range, split or not, is kept
at the key of the last row it pushed past. A table keyed by values that are secret, as a table of
sessions keyed by their tokens, shows some of them in both.

A plan from empty state, which is where no position of the stream's full read has landed, as at
the start of every new full read, splits the table afresh. It reads the histogram `ANALYZE` keeps
of the key's leading column, in `pg_stats`, and splits the table into one range for each 32 MiB
of it, as `pg_table_size` counts it, its partitions' for a partitioned table, at most 32, at
bounds of the histogram at equal shares of its buckets, in the column's order. A table never
analysed has no histogram, and is one partition, `whole:<tag>`, read by one connection whatever its
size: autovacuum analyses a table once enough of it has changed, and `ANALYZE` analyses it at
once. So is a table of 32 MiB or less: the ranges a split reads a table in are its bytes divided
by 32 MiB, 33,554,432 bytes, rounded up, and at most 32, so a table of 32 MiB and a byte is read
in two ranges, and one of 1 GiB or more in 32. So too is a table whose histogram parts nothing, as
one of fewer than three bounds, since a split takes neither the first bound nor the last. An id
holds at most 256 bytes, so a bound longer than 118 of them, escaped, is none a split takes, and
its neighbours take its rows.

A partitioned table's own histogram, of all its rows, is kept by an `ANALYZE` of the partitioned
table alone, which autovacuum never runs, though it analyses each partition. Where it has none, the
split reads the histogram of each leaf partition that has one, the bounds of all of them ordered
together by the column's type. Each bucket of a leaf's histogram weighs as much as the leaf's
bytes, shared among its buckets, and the split takes as points the bounds where the weight below
them reaches each of as many equal shares of the whole as it reads ranges. A leaf with no
histogram, as one never analysed, weighs nothing, and so does one the role may not select from,
whose statistics `pg_stats` does not show: [the role's](#the-role) `GRANT SELECT ON ALL TABLES IN
SCHEMA` covers the leaves its schema holds as it runs. A leaf made later, as a table partitioned by
time makes one for each month, needs the default privileges the role's section gives a table made
later, or its newest leaves, often its largest, weigh nothing; and a leaf in another schema takes
a grant of its own. Points only balance the ranges, which cover the key whatever points they part
it at.

A plan from state that is not empty, as of a full read a later attempt resumes, names the ranges
its state's ids carry, and covers each stretch of the key they leave out with a range of its own:
it never splits again from statistics, which may have moved since. Postgres orders the bounds,
by the column's own type. A state that names a partition no plan of the table names, its whole
beside ranges, ranges that overlap, or a stretch between two whose bounds no id holds, is
refused, `partition_invalid`, before any read, its hint to reset the stream, so a new full read
splits it again. A plan that splits the table, or names the ranges its state holds, takes the
table's lock and reads its catalog as a read does, and refuses it where `check` would; the plan of
a table read whole, by its cursor column, or as the single partition `whole:<tag>` its state names,
reads nothing of the server, and its read refuses what `check` would.

**When a table is not split**, or is split unevenly:

- **Its leading key column has no histogram**, as where `ANALYZE` keeps every value of it among
  its most common values instead, about 100 of them at the default statistics target: a key such
  as `(tenant_id, id)` of few tenants is read whole.
- **Common values skew it.** Ranges part the leading column alone, and its histogram leaves its
  most common values out, so a tenant that holds most of the rows lies in one range, however
  large: the ranges hold about as many rows each of the rest.
- **It was never analysed**, nor, of a partitioned table, any of its leaves: run `ANALYZE` on
  it.
- **The role may select from none of its analysed leaves**, of a partitioned table with no
  histogram of its own: grant it `SELECT` on them.
- **Its key's type refuses a bound of its histogram**, as where a domain's constraint was added
  `NOT VALID` over rows that break it, and `ANALYZE` took one of those rows' values: it is read
  whole.
- **A column of its key is an array**: it is read whole, as a table with no key is.
- **A column of its key is of a type the source does not order**: it is read whole, by no
  ordering, as `whole`. The source orders a key by a type only where it knows all that orders it,
  which the tag of an id then holds. That is so where every type of the column's type, through its
  domains, arrays, ranges, multiranges and composites, is one of these:
  - a collatable type of `pg_catalog` at the top that the list names, `text`, `varchar`, `bpchar`
    and `name`, which the column's collation orders;
  - `citext` at the top of a column of the database's default collation, in whatever schema its
    extension is in, `pg_catalog` among them: it lower-cases its strings by the database's
    default, whatever the column's, and orders them by the column's, which the tag holds both of
    only where they are one;
  - a range of `pg_catalog` the source's list names, `daterange`, `int4range`, `int8range`,
    `numrange`, `tsrange` and `tstzrange`, or a multirange of one, as `int4multirange`: each
    compares its subtype, a type of the list below, by that subtype's default btree ordering,
    under no collation;
  - a type of `pg_catalog` whose order hangs on its values alone, which the source's list names:
    `bit`, `bool`, `bytea`, `char`, `cidr`, `date`, `float4`, `float8`, `inet`, `int2`, `int4`,
    `int8`, `interval`, `macaddr`, `macaddr8`, `numeric`, `oid`, `oid8`, `pg_lsn`,
    `tid`, `time`, `timestamp`, `timestamptz`, `timetz`, `tsquery`, `tsvector`, `uuid`, `varbit`
    and `xid8`.

  Any other is read whole: `jsonb`, anywhere in the type, which compares its strings by the
  database's default collation, whatever the column's; `citext` of another collation, as `citext
  COLLATE "C"`, which that default lower-cases; `money`, whose text follows the server's
  `lc_monetary` ([types](types.md#reading-a-table)); a collatable type below a range, a multirange
  or a composite, as a range over `text`, which a collation inside the type orders; a composite, an
  enum, and a range or another type outside `pg_catalog` but `citext`, collatable or not, whose
  definition orders it and can change under its name; `pg_catalog`'s internal collatable types, as
  `pg_node_tree`; and a type of `pg_catalog` the lists do not name, as a range or another type a
  later major adds.
  Reading whole costs a read in parallel, never a row. `citext`'s own comparison is its extension's
  code: a later version of the extension that compares otherwise orders a key of it otherwise under
  the same tag, so reset the stream after such an upgrade.
- **A split point is too long for an id**, over 118 bytes escaped: its neighbours take its rows,
  and a table whose every point is so is read whole.
- **An attempt reads more than about 512 split tables.** The engine reads at most 16,384
  partitions of an attempt's streams at once, and a table is split into up to 32 ranges: a plan
  of more is refused, `plan_invalid`. Read the tables in more pipelines, of fewer streams each.

A table split into one range, `whole:<tag>`, is still read in its key's order, by one connection,
and checkpointed: the server reads it by its key's index, or sorts it, where the planner finds that
cheaper.

A read of a range reads the rows whose leading key column lies within it, and a read resumed past
a key the rows whose key is greater, in the key's order. It compares them by the operators of the
default btree ordering of each key column's type, which discovery takes from the catalog as a
cursor's are ([below](#a-cursor-column)), each named with its schema, so a `citext` key is
compared as its index orders it: past a key whose columns' `>` are one operator, as a row,
`(k1, k2) OPERATOR("pg_catalog".>) (…)`, and past one whose are not, as an `integer` and a
`citext`, column by column, `k1 >= v1 AND (k1 > v1 OR (k1 = v1 AND k2 > v2))`, each operator its
column's own. A range's bounds, a row comparison and the leading `k1 >= v1` are conditions of the
key's index; the rest of a key compared column by column is a filter, which only the rows of the
leading column's value reach. A statement holds
the catalog's names, each quoted, and an operator's name as the catalog holds it, a name only of
the characters an operator's name may hold; it never holds a value, which reaches it as its
bounds or as a parameter. A key of a column whose ordering's operators a statement cannot name is
read whole.

A `COPY` takes no parameters, so the read sets its bounds, a JSON object of each value's text, as
`nurt.bounds` for its transaction alone, and the `COPY` reads them back once, each by its column's
type: through the table's row type, populated by each type's input function. The row type is
populated over a null of it, which reads no row of the table, where no column of the table is of a
domain. A domain's input may refuse the null each column a bound does not name is read as, so a
table with a column of a domain is populated over a row of its own: its first by its key, which the
key's index finds, each of its values stored out of line fetched, a column the stream excludes among
them, once for each bounded read. A read finds which columns are of a domain as the table stands
under its lock, so a domain added since the source connected, or retyped away, takes the base it
needs.

A key a read resumes past is refused before any row, `cursor_invalid`, where it is of another
count of columns than the key, or its columns' types do not read it, or it lies outside the range.
A key too long for the cursors whoever takes the read takes, 4 KiB at the least, has its
checkpoint passed over, never cut: the next checkpoint, or the read's end, stands for it. A
checkpoint is at any row's key, so where the key's type comes to refuse some of the table's keys,
as a domain's constraint added `NOT VALID` refuses the rows that break it, a read resumed past
one is refused, `cursor_invalid`, and the table is read again only after a reset of the stream.

Each range is read in a transaction of its own, which takes the table's lock while that range is
read and checks the table as a read does, so its rows are as of its own snapshot, not one the
table's ranges share, whatever is written while it reads. A row that stands, its key unchanged,
while the ranges are read is read once, as its range's snapshot holds it, before an update of it
or after; one whose key changes meanwhile may be read in both its ranges, or in neither; one
inserted meanwhile is read where its range is read after the insert, and not where before; and
one deleted meanwhile is read where its range was read before the delete, and not where after. A
read resumed past a key reads the rows past it as the table stands when it resumes.

### A cursor column

A table that `tables` gives a cursor column, a table, a view or a materialized view, keyed or not,
is one partition, `cursor:<tag>:<column>`, which carries the tag of the column's ordering and its
name, escaped as a range's bound is, as `cursor:a32f806a3b9d03cd:updated_at` for a `timestamptz`
column, which every plan of it names, never split
([ADR 0011](adr/0011-cursor-reads-checkpoint-between-values.md)). Its stream offers `full`
and `incremental`, and reads the same way in both: a read from no cursor reads the table from its
start, and a read from a cursor reads the rows whose value is past it. The engine starts a new full
read of the stream from no cursor, and an incremental run from where the last read left the
partition.

A read reads its rows in the cursor column's order, by the column's type, and then the key's, and
checkpoints only between rows of different values: after the last row of a value in each batch,
at that value, the text its type prints. Rows of one value, which Postgres's own equality of the
type finds, as `numeric`'s `1.0` and `1.00`, `citext`'s `A` and `a`, the strings a nondeterministic
collation holds equal, or one instant written in two zones, are never split by a checkpoint, so a
read resumed past a value never reads one of them again, and never passes one over. The read
tells the rows of one value by the rank Postgres gives each row's value among those it reads,
`dense_rank() OVER (ORDER BY c)`, which equal values share whatever order their rows come in. The
rows after the last row of a value are held, and pushed with the next batch's; a run of one value
longer than a batch is pushed a batch at a time with no checkpoint between, and checkpointed once
it ends, so a read cut short in it reads all of it again. The read's end ends the last run it
holds, so every read that reads a row ends at a checkpoint at the last value it read, and the next
read reads past it. A read that finds no row past its value sends nothing, and the partition stays
where it was.

The read compares values by the operators of the default btree ordering of the column's type, its
domains resolved, the ordering by which it also orders them: discovery takes them from the catalog
by their part in the ordering, `<`, `=`, `>=` and `>`, each with its schema and its name, as the
source connects, and a read names each with its schema, `OPERATOR("public".>)` for a `citext` of
the schema `public`. A bare `>` in the source's sessions, whose `search_path` is `pg_catalog`
alone, would compare `citext` as `text`, which tells `A` from `a`.
A read resumed past a value sets it as its bounds, as a read of a range does
([above](#ranges-of-a-key)), and reads it alone before its `COPY`: a value the column's type does
not read is refused, `cursor_invalid`, before any row. A table with a column of a domain takes its
first row by its key as the bounds' base, which the key's index finds, or, with no key, its first
by the cursor column: without an index on that column, that row costs a scan of the whole table
and a sort, once for each read resumed past a value.

What every read by a cursor column assumes:

- **Values only grow.** A row committed with a value at or below the last value read, as one whose
  transaction took its value before another committed a greater one, is never read; a row whose
  value changes to a greater one is read again, as its new version.
- **The column holds no nulls,** which a read past a value never reads. A column that holds none
  as the read finds it, under its lock, `NOT NULL` with its constraint validated, is taken at its
  word, and a read of a table whose column `check` finds made nullable since the source connected
  is refused, `stream_changed`, before any row, as `check` refuses it. A column that may hold
  nulls, as every column of a view may, is asked, by each read in its own snapshot before its
  `COPY`, whether it holds a null anywhere in the table, before the value the read resumes past
  or after it; one that does is refused, `cursor_null`, before any row, its hint to make the
  column `NOT NULL`, fill its nulls, or name another cursor column. Without an index on the
  column, the question reads the whole table, once for each read.
- **The column wants an index** ordered as the read orders, on `(c)` or on `(c, k)` for a key `k`:
  without one each read scans the whole table and sorts it. The read sorts its rows once, in a
  subquery ranked over, and with an index on `(c, k)` sorts none.

The stream's state holds the last value read, as do the engine's events and reports and the logs
that name the cursor. A value whose cursor passes what whoever takes the read takes, 4 KiB at the
least, has its checkpoint passed over, as a key's is, where the read goes on: a later value's
checkpoint stands for the rows before it. The value a read ends at must fit, since a read by a
cursor column must end at a checkpoint; one that does not is refused, `limit_exceeded`, naming the
table and the column, before the rows it would follow are pushed. A state that names another
partition than the table's `cursor:<tag>:<column>` is refused, `partition_invalid`, before any
read: `whole` or a range a read left before `tables` gave the table its cursor, or the partition
of the cursor column `tables` gave it before, whose last value is none of the new column's, naming
the partition the table is read in; that of the same column retyped or given another collation
since, naming the column's type and collation as they stand. Reset the stream, so it is read again
from its start.

An operator of a cursor's ordering, or of a key's, moved to another schema after the source
connected, which the read's lock of the table does not hold off, refuses each read whose statement
names it, past a value or a key or within a range, `stream_changed`, before any row, until the
source connects again: where the server says it finds no such operator, the read reads the
ordering again in a fresh transaction, and says the table changed only where an operator moved,
naming the column. An operator moved away and another of the same name made in its old schema is
read by without a word.

### Refused reads

Each refusal of a read, or of a plan, names its table, quoted as the SDK quotes a name, as
`"public"."orders"`, and quotes no value but the key of a refused row, and the id of a partition
no plan names. `permission_denied`, `value_unrepresentable`, `limit_exceeded`, `cursor_invalid`,
`schema_missing` and `value_refused` are the SDK's codes, `nurt_connector`'s; the rest are the
source's own. Where the user can mend a refusal, its hint says how.

| Code | Kind | Where |
|---|---|---|
| `stream_changed` | `Config` | The table no longer stands as the source found it, or a read could no longer read it whole, as [`check`](#what-check-verifies) says; or a materialized view was dropped as the read ran, whether or not another was made under its name, emptied, or lost a column the read selects; or a column was retyped or given another collation; or an operator of a key's or a cursor's ordering moved to another schema since the source connected, as the catalog, read again, says. Its hint: connect the source again |
| `permission_denied` | `Auth` | The role may no longer use the table's schema, or select from it, its hint the `GRANT` that mends it; or row-level security binds the role on it since the source connected, which would have the read hold only the rows a policy lets the role see, its hint to give the role `BYPASSRLS` or turn the table's row-level security off |
| `value_unrepresentable` | `Data` | A value the column's type holds and its logical type does not, as an infinite date, [on the types page](types.md#values-a-read-refuses); its hint: list the column in `as_text` |
| `limit_exceeded` | `Data` | A row whose values take more than a frame less 64 KiB and 768 bytes a column, the key's and the cursor's text left out, which is never cut; or a cursor value a read ends at whose cursor passes the limit of whoever takes the read, naming the cursor column |
| `cursor_invalid` | `Data` | A cursor no read of the partition sends: a table read whole starts from its start; one read by its key starts there, or past a key of its key's columns that their types read, within the partition's range; one read by its cursor column starts there, or past a value its column's type reads |
| `cursor_null` | `Data` | The cursor column of a table read by it holds a null, which a read past a value never reads; its hint: make the column `NOT NULL`, fill its nulls, or name another cursor column |
| `partition_invalid` | `Data` | A partition no plan of the stream names; at a plan, a state that names one, or ranges that overlap, or a partition other than `cursor:<tag>:<column>` of a table read by its cursor column, as of another cursor column, naming the partition it is read in; or one written under another ordering of its columns, a column renamed, retyped or given another collation since, naming them as they stand. A state's, or one of another ordering, hints to reset the stream |
| `schema_missing` | `Config` | The table's schema was renamed after the read's check and before its `COPY` |
| `value_refused` | `Data` | The server could not compute a value of a row the read reads, as of a view whose query divides by zero for it: a data exception, told by its `SQLSTATE` and the name of its condition, as `22012 division_by_zero`, since the server's words may quote a value |
| `view_writes` | `Config` | The table is a view whose query writes, or takes a sequence's next value, which the read's read-only transaction refuses, `25006`, in the server's words, as `cannot execute nextval() in a read-only transaction`; every read would meet it again. Its hint: read a table, or a view whose query only reads |

A refusal a retry mends is `Transient`, with the SDK's codes of a connection, which
[errors](#errors) lists: a lock not had within `timeouts.lock`, as where a change of the table
holds a stronger lock, is `lock_timeout`; a transaction past a `transaction_timeout` a role or a
database sets, which the read lifts only once it has its lock and has read the catalog, is
`transaction_timeout`; and a connection lost is `connection_lost`.

## Types

Each column is read as its Postgres type's row of [the read table](types.md#reading-a-table)
says, its domains resolved, or as its exact text where its table's `as_text` lists it. A value is
read as itself or refused: one the column's type holds and the type it is read as does not, as an
infinite date, is refused, `value_unrepresentable`, naming its column and its row's key, as
[values a read refuses](types.md#values-a-read-refuses) lists them.

## Errors

An error's kind tells the engine what to do, and its code tells an operator what happened. Where
the operator can mend it, its hint says how, apart from its message. A message names the schema,
the table or the column it is about, each quoted as the SDK quotes a name, as
`"public"."orders"`, and quotes no value but the key of a refused row and the id of a partition no
plan names: no error, nor its hint, holds a secret or any part of a connection string. Postgres's
own message is kept only where its class names schema objects and conditions, and any other is
described by its `SQLSTATE` and the name of its condition, as on [the destination's
page](destination.md#errors); a refused login is told by its `SQLSTATE` and condition alone,
since the server words it with the role or the database.

A `Transient` error is one a retry mends: the engine retries the run in a new attempt while its
retry policy allows, each partition read again from the cursor the engine committed. Every other
kind, `Config`, `Auth`, `Data`, `Unsupported` and `Internal`, ends the run. A code marked SDK is
`nurt_connector`'s, which every connector refuses alike with, given by the source itself or by
the SDK on its behalf, as it decodes a stored cursor or sends a batch; the rest are the source's
own, those of its configuration and its connection among them, which it shares with
[the destination](destination.md#errors). The protocol's codes and the host's, as
`connector_lost` or `deadline_exceeded`, are the same for every connector, and
[the engine lists them](https://github.com/nurt-sh/nurt/blob/70e8eec8cd2bfd256c598263575386738cf699c3/crates/nurt-connector/src/codes/protocol.rs):
this table leaves them out. The codes are grouped by what they concern: the configuration, the
connection, the catalog, a read, and the server's refusals a retry mends. A code met in more than
one place, as `limit_exceeded`, stands once, and its row says each place. One row carries no
code: an `Internal` error.

| Code | Kind | What it means | What to do |
|---|---|---|---|
| `config_invalid` (SDK) | `Config` | A field the configuration does not have, or a value of the wrong kind or out of its type's range, as `readers: 0` or `batch_rows: 0` | Mend the field the message names ([configuration](#configuration)) |
| `connection_missing` | `Config` | Neither `dsn` nor `host` is given, or neither names a user | Give `host` and `user`, or a `dsn` that names both |
| `connection_ambiguous` | `Config` | A `dsn` beside a field of the connection; a `dsn` whose `sslmode` is weaker than `tls.mode`; `tls.ca` with `tls.mode` `require`; TLS material, or `login.channel_binding` `require`, with `tls.mode` `disable` | Give one of the `dsn` and the fields; drop the `sslmode`; use `verify-ca` or `verify-full`; or drop the TLS material or the channel binding. The hint says which, but of TLS material or `login.channel_binding` `require` with `tls.mode` `disable`, which carry none |
| `dsn_invalid` | `Config` | A `dsn` that is not a URL, or not a `postgres://` or `postgresql://` one; that has a fragment, no host, a database whose name holds a slash, or escapes that are not UTF-8; or that holds a parameter other than one `sslmode`, or an `sslmode` Postgres does not know | Write it as [the connection](destination.md#the-connection) says |
| `plaintext_refused` | `Config` | `tls.mode` `disable` without `allow_plaintext` | Give the server a certificate; or, for a server on a network you trust alone, set `allow_plaintext` |
| `tls_ca_missing` | `Config` | `tls.mode` `verify-ca` without `tls.ca` | Set `tls.ca`, or use `verify-full` |
| `client_identity_incomplete` | `Config` | `tls.client_cert` without `tls.client_key`, or the reverse | Give both |
| `tls_material_invalid` | `Config` | TLS material that is not PEM of the kind its field holds | Give its PEM text, or a `${file:…}` reference to it |
| `schemas_empty` | `Config` | `schemas` lists no schema | List one, or leave `schemas` out to read every schema but the system's |
| `schema_reserved` | `Config` | `schemas` lists a schema of the system's | Leave it out: discovery reads none |
| `name_invalid` | `Config` | `schemas` or `tables` names something by a name that holds a NUL, which no Postgres name does | Name it as the catalog keeps it |
| `connection_lost` (SDK) | `Transient` | The server could not be reached, or not within `timeouts.connect`, or the connection ended: lost, its backend terminated, or the server shutting down or starting | Where it lasts, check the host, the port and the network between |
| `too_many_connections` (SDK) | `Transient` | The server holds as many connections as it allows | Lower `readers`, or raise the server's `max_connections` |
| `tls_unavailable` (SDK) | `Config` | The server offers no TLS where the configuration requires it | Turn the server's `ssl` on |
| `tls_untrusted` (SDK) | `Config` | The server's certificate does not verify: against the roots it is checked against, or, under `verify-full`, for the host name dialled | Name the roots that sign it in `tls.ca`, and reach the server by a name its certificate holds |
| `tls_handshake_failed` (SDK) | `Config` | The server ended the TLS handshake: it refused the client's certificate, or shares no protocol version with the connector | Present a certificate the server's CA signs |
| `login_method_refused` (SDK) | `Auth` | The server asked for an MD5 login, or for the password in the clear, which `login` does not allow | Store the role's password as `SCRAM-SHA-256`, or allow the method by name |
| `login_failed` (SDK) | `Auth` | The server refused the login, told by its `SQLSTATE` and condition alone, as `28P01 invalid_password`: a wrong password, no line of `pg_hba.conf` that admits it, a login by certificate without the certificate; or the server asked for a password the configuration lacks | Check the role, its password and the server's `pg_hba.conf` |
| `database_missing` (SDK) | `Config` | The database does not exist | Name one that does |
| `server_encoding_unsupported` (SDK) | `Config` | The database stores text in an encoding other than UTF-8 | Read a database that stores UTF-8 |
| `search_path_overridden` | `Config` | The session's bare names reach a schema other than `pg_catalog`, which the source's sessions set, as behind a pooler in transaction mode | Connect directly, or through a pooler in session mode |
| `permission_denied` (SDK) | `Auth` | The role may not do what the source needs: log in, lacking `CONNECT` on the database; use a schema `schemas` lists; or, since the source connected, use a table's schema, select from the table, or read it past the row-level security that binds it | The `GRANT` its hint gives, which ends `TO <role>` for you to name the role; for row-level security, `BYPASSRLS` or the table's security turned off ([the role](#the-role)). At a login the hint says in words to grant `CONNECT` on the database; a statement the server itself refuses, `42501`, carries no hint |
| `schema_missing` (SDK) | `Config` | A schema `schemas` lists does not exist; or a table's schema was renamed after a read's check and before its `COPY` | Name the schema as the catalog keeps it; for a schema renamed, connect the source again |
| `table_missing` (SDK) | `Config` | An entry of `tables` finds no stream, and the message says why ([refused discoveries](#refused-discoveries)) | Name a table discovery finds, or give the role what discovery needs of it |
| `column_missing` (SDK) | `Config` | An entry's `cursor` or `as_text` names a column its table does not have | Name the column as the catalog keeps it |
| `cursor_unordered` | `Config` | An entry's `cursor` is of a type Postgres does not order, or the source does not ([refused discoveries](#refused-discoveries)) | Name a column of a type with a default btree ordering, or of another type |
| `stream_name_invalid` (SDK) | `Config` | A table's name, or its schema's, holds a character no stream's name may | Rename it, or revoke the role's `SELECT` on it |
| `partition_id_invalid` (SDK) | `Config` | An entry's `cursor` whose name takes its partition's id past 256 bytes | Name a cursor column of a shorter name |
| `stream_changed` | `Config`; `Transient` as the source connects | A table no longer stands as the source found it, or a read could no longer read it whole ([what `check` verifies](#what-check-verifies), [refused reads](#refused-reads)); or, as the source connects, a relation dropped while discovery read the catalog | Connect the source again, as a new run of its pipeline does; the engine retries one that is `Transient` |
| `cursor_invalid` (SDK) | `Data` | A cursor the stream cannot resume from, as a stream's state may carry: one in the source's format that does not decode, which the SDK refuses quoting nothing of it, its message the kind of fault and where in the cursor; or one no read of the partition sends: any, of a table read whole; a key of another count of columns than the key, one its columns' types do not read, or one outside the partition's range; a cursor value its column's type does not read | Reset the stream, so a new full read reads the table from its start |
| `cursor_null` | `Data` | The cursor column holds a null, which no read past a value reads | Make the column `NOT NULL`, fill its nulls, or name another cursor column |
| `partition_invalid` | `Data` | A stream's state names a partition no plan of the table names, or ranges that overlap; or one written under another ordering of its key or its cursor, a column renamed, retyped or given another collation since | Reset the stream, so a new full read reads the table from its start |
| `cursor_version` (SDK) | `Config` | A stream's state holds a cursor in another format than the source reads | Reset the stream, so a new full read reads the table from its start |
| `unknown_stream` (SDK) | `Config` | A read or a plan of a stream the source's catalog does not hold, which only a fault of the engine's asks for | Report it, with the run's report |
| `value_unrepresentable` (SDK) | `Data` | A value the column's type holds and the type it is read as does not, as an infinite date ([types](#types)) | List the column in its table's `as_text` |
| `value_refused` (SDK) | `Data` | The server could not compute a value of a row a read reads, as of a view whose query divides by zero for it: a data exception, told by its `SQLSTATE` and condition; or a value past a limit of the server's own, `54000 program_limit_exceeded`, in the server's words | Mend the view's query, or leave its stream out of the pipeline |
| `view_writes` | `Config` | A read of a view whose query writes, or takes a sequence's next value, which the read's read-only transaction refuses, `25006`, in the server's words: every read would meet it again | Read a table, or a view whose query only reads; or leave the view's stream out of the pipeline |
| `limit_exceeded` (SDK) | `Config`; `Data` as a read meets it | As the source connects: `batch_rows` past 1,048,576, or more tables than a catalog holds, 65,536. As it reads: a row larger than a frame less 64 KiB and 768 bytes a column, or a cursor value a read ends at past the cursors whoever takes the read takes. Its error carries the limit and what passed it | Lower `batch_rows`; list fewer schemas in `schemas`; leave a row's largest columns out with the stream's `exclude`; name a cursor column of shorter values |
| `unsendable_type` (SDK) | `Unsupported` | A batch of a type the engine's protocol cannot carry, as a dictionary of dictionaries, which the SDK refuses before it sends it: the source reads each column as a type of [the read table](types.md#reading-a-table), none of which is one | Report it, with the run's report |
| `unencodable_batch` (SDK) | `Internal` | A batch the SDK could not encode, to send it to the engine from a spawned or a remote source | Report it, with the run's report |
| `barrier_unrequested` (SDK) | `Internal` | A checkpoint answering a barrier the engine never asked for, which the SDK refuses: the source answers no barrier, so only a fault of the source's gives it | Report it, with the run's report |
| `lock_timeout` (SDK) | `Transient` | A lock not had within `timeouts.lock`, as where a change of the table holds a stronger one | Raise `timeouts.lock`, or change tables apart from reads |
| `statement_timeout` (SDK) | `Transient` | A statement past `timeouts.statement`, which a read lifts for its own transaction, or one cancelled, as `pg_cancel_backend` cancels it | Raise `timeouts.statement` |
| `transaction_timeout` (SDK) | `Transient` | A transaction past the `transaction_timeout` a role or a database sets, on Postgres 17 and later, which a read lifts only once it has its lock and has read the catalog | Raise the role's or the database's `transaction_timeout`, or unset it |
| `serialization_failed` (SDK) | `Transient` | The server cancelled a statement to let another go on, as a standby does whose replay conflicts with a read | On a standby, set `hot_standby_feedback`, or raise `max_standby_streaming_delay` |
| `deadlock` (SDK) | `Transient` | The server aborted the transaction to break a deadlock | Nothing: the retry mends it |
| `disk_full` (SDK) | `Transient` | The server's disk is full, as the temporary files a sort spills can fill it | Free the server's disk |
| `out_of_resources` (SDK) | `Transient` | The server is out of memory, out of the shared memory it keeps locks in, or past another limit it is configured with | Lower `readers`, or give the server more |
| `transaction_aborted` | `Transient` | A statement sent into a transaction an earlier error aborted, where the driver lost that error | Nothing: the retry mends it |
| None | `Internal` | A refusal of the server's that no code names, as `XX000 internal_error`; the driver's own failure, as a login whose messages are not the protocol's; or the source's own internal error: a bug, or a change behind the source that no other kind tells | Read the message, which names the `SQLSTATE` where the server refused, and report the rest |

The engine refuses what a pipeline asks of the source in codes of its own: a stream read
incrementally whose table `tables` gives no cursor column, `read_mode_unsupported`, as the run
starts, and a plan of more partitions than an attempt reads at once, `plan_invalid`.

## Placement

The source runs wherever the engine places a connector, as [the
destination](destination.md#placement) does, from the same binary, `nurt-connector-postgres`:
in process, compiled into the embedding program; spawned, where on Linux the host spawns it in its
sandbox, and it reaches the server only with the network grant: `access: { network: true }` on
the source, which the host allows with `--allow-network` or `Host::allow_network`, and which
shares the host's whole network namespace with it, as the destination's page says; trusted,
spawned with the host's own access, where the host trusts its binaries; and remote, its binary
listening over mutual TLS.

## Certification

The source is certified in process, spawned and listening, the binary it is certified through
the shipped one. The database it is certified on holds five tables: three with a primary key, the
largest analysed, 85,000 rows of 352 bytes of text in about 33 MiB of pages, which a plan reads
in two ranges of its key; one read by its cursor column; and one with no key, which no read
checkpoints; read in batches of 1,000 rows, so each partition of a table read by its key
checkpoints before its end.

In process, each source clause holds the engine's default of what the source sends at once,
64 MiB. Over the wire it holds twice that, `Target::clause_memory` (`nurt certify
--clause-memory 128`): `K-SOURCE` loads the whole source twice and renders both loads, and the
default leaves a few percent beside these tables. A table of ranges of more than about half the
clause memory, a source whose rows render as more than about all of it, or one of more than
100,000 rows for each 64 MiB of it, the most rows `K-SOURCE` loads, wants more: over the wire,
twice that.

Every source clause passes but two, which do not apply:

- `S-BARRIER`, as no stream checkpoints on demand: a read checkpoints where it chooses, after each
  batch of a table read by its key and between values of a cursor column, and answers no barrier.
- `S-ACK`, as the source does not tell where it stands: it keeps no position of its own outside
  the engine, which reads each partition from the cursor it committed.

`S-STOP` passes noted `unfollowed`: no stream plans a partition that never ends, so the clause
has no following read to stop as it waits for data, and checks that each read asked to stop ends
promptly and cleanly. The source's own tests stop a read while it waits for a connection and
while it reads.

Over the wire, `K-SOURCE` passes, the source killed where it is spawned and its connections cut
where it listens, at random points of a load, the engine converging on the rows a load never
killed publishes; and every protocol clause passes but `P-ROLE`, which does not apply, as the
binary serves the destination too.

## Loads and faults

Beside certification, the source's tests run it in pipelines, through the engine's own facade,
into the destination and into the engine's reference SQLite destination, and hold each table a
run leaves to the source's, and run its calls under faults of their own:

- **Each read mode into each write mode it feeds.** A table read in ranges of its key and one
  read by its cursor column, read in full twice, rows updated, deleted and added between, into
  `append`, `replace`, `merge` and `history`; the cursor's table read incrementally into
  `append`, `merge` and `history`, each row landing once and a merge holding its latest version;
  a full read between incremental ones, which reads every row again, the incremental read after
  it reading the rows added and updated since and none the full read read; a run that follows
  the table past the engine's next plan of it, every 60 s, landing the rows added while it runs
  in a commit after that plan; and a table of 200,000 rows that fill 46 MiB of pages, which a
  plan splits by their bytes into two ranges, read in full.
- **Every type through both roles.** A column of each row of [the read
  table](types.md#reading-a-table), at the edges of its type, read by the source and loaded by
  the destination, equals the original in Postgres, compared on the text of each value; a value of
  each kind a read refuses fails its run with the code that table gives, and no attempt tries it
  again. A row too large for a frame, `limit_exceeded`, is the read's own refusal, tested by the
  source's reads.
- **Reads through faults.** That table of 200,000 rows, in its two ranges, appended while a
  fault falls on a read held unfinished at its `COPY`, from its prepare to its `COMMIT`, after a
  commit of rows already read, of either range: the read's backend ended by
  `pg_terminate_backend`, the shipped binary serving the source killed where it is spawned, the
  server restarted, and the read's connections cut on the client's side, as a network fails,
  while its client waits inside its `COPY` past its first 4 MiB. The run after each, or the
  engine's next attempt, resumes from what the engine committed, and the table holds every row
  once, none missing, none twice; each backend a cut left in its transaction is gone within
  30 seconds, and with it its snapshot and its lock. The same table read through a network that
  delays each message ten milliseconds each way lands every row once in one attempt, no timeout
  firing that the configuration leaves at its default. A read of a view whose query waits at a row
  for a lock, cancelled there by `pg_cancel_backend`, fails as `statement_timeout`, and the next
  attempt lands every row once.
- **Plans and discovery through faults.** A plan from empty state whose connection is cut as it
  reads the histogram of the key and as it ranks the histogram's bounds, and a `connect` whose
  connection is cut as discovery reads the relations, each fail as `connection_lost`, and the next
  plan names the same ranges, and the next `connect` finds the table.
- **A writer beside the reads.** Rows inserted, updated and deleted, and keys moved from one range
  into the other, committed while reads of two ranges and a read by a cursor column run, and
  between a read and its resumption: each range is read as of its own snapshot, a row that stood
  once, a key moved into the range read after in both, one moved into the range read before in
  neither; a range resumed past a key reads the rows past it as the table stands; and a read by a
  cursor column past its last value reads a row whose value grew past it again, and never a row
  committed below it.
- **A soak.** A table a writer grows, followed by its cursor column for as long as `just soak`
  runs, an hour each night: the source holds no more connections than its readers; once the
  writer stops, the run lands its last row with the engine's next plan of the stream, within four
  minutes, and the table it lands then holds each of the writer's rows once.
