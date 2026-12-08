# The Postgres source

`sh.nurt.postgres` offers the tables of a PostgreSQL database as streams: each table, partitioned
table, view and materialized view a read can read whole, named by its schema and its name. It
discovers them as it connects, in one snapshot of the database's catalog, and offers what it
found then.

The source discovers and checks; it reads no table yet. A read of a stream is refused as
`Unsupported`, and the connector's binary serves the destination alone, so the source is
reached as a library, through `nurt_connector_postgres::PostgresSource`.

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
a new run of its pipeline does, to read the table as it stands. The codes of a `tables` entry,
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
| `tables.<schema>.<table>.cursor` | none | The column the table is read in the order of, and read incrementally by: it must hold no nulls, and be of a type Postgres orders |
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
and then name as their bytes order them. Every stream can be read in full, and one whose table
`tables` gives a cursor can be read incrementally too. A stream can be read again from any of its
cursors, and checkpoints where its read chooses.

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
