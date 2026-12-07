# The Postgres source

`sh.nurt.postgres` offers the tables of a PostgreSQL database as streams: each table, partitioned
table, view and materialized view the role may read, named by its schema and its name. It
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

A test of this repository runs the block above on a database whose `PUBLIC` holds no grant, and
checks that the source refuses an entry of `tables` for `sales.orders` before the last grant, and
connects and checks after it.

### What `check` verifies

`check` succeeds where every table the source found as it connected still stands as it found it.
It dials the server as the source's sessions do, which checks TLS, the login and the database's
encoding, then in one snapshot of the catalog:

- each table still exists, under the same name, with the same columns of the same types, the same
  primary key, and a cursor column that still holds no nulls and is still ordered, or
  `stream_changed`, which a new attempt, discovering again, mends;
- the role may still use each table's schema and select from each table, or `permission_denied`,
  with the `GRANT` that is missing.

A table made since the source connected changes nothing `check` says.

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

A name is matched exactly, as the catalog keeps it: `Orders` is not `orders`, and a table named
`a.b` is the entry `a.b` under its schema, not a schema `a`.

## Discovery

The source finds, in the schemas `schemas` lists or in every schema but those whose names start
with `pg_` and `information_schema`:

- each table, partitioned table, view and materialized view the role may select from, in a schema
  the role may use. A partition is read with its partitioned table, which is one stream; a
  sequence, an index, a foreign table and another session's temporary table are not found;
- each one's columns, in the table's order, each landing as its type's row of
  [the type table](types.md#reading-a-table) says, or as its text where `as_text` lists it;
- each one's primary key, its columns in the key's own order, those it only includes left out.
  A view and a materialized view have none.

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

### Refused discoveries

A discovery is refused as the source connects, as a `Config` error naming the schema, the table
or the column:

| Code | Where |
|---|---|
| `schema_missing` | `schemas` lists a schema that does not exist |
| `permission_denied` | `schemas` lists a schema the role may not use, with the `GRANT` that is missing |
| `table_missing` | An entry of `tables` finds no table: it does not exist, is a partition, lies in a schema `schemas` does not list, or the role may not select from it or use its schema |
| `column_missing` | An entry's `cursor` or `as_text` names a column its table does not have |
| `cursor_nullable` | An entry's `cursor` may hold nulls, whose rows a read past a cursor value would never reach |
| `cursor_unordered` | An entry's `cursor` is of a type Postgres does not order, as `json`, `xml` and `point`, or an array or a composite holding one, are not |
| `stream_name_invalid` | A table's name, or its schema's, holds a character no stream's name may, one that acts on a terminal, or reorders or hides text: rename the table, or revoke the role's `SELECT` on it |
| `limit_exceeded` | More tables than a catalog holds, 65,536: list fewer schemas in `schemas` |

The configuration's own refusals come before any connection: the connection's, as the
destination's, and a `batch_rows` past the engine's limit, `limit_exceeded`. A table, or its
cursor column, dropped while the source reads the catalog fails the connection as
`stream_changed`, which is transient: a new attempt discovers again.
