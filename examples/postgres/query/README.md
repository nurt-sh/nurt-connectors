# Postgres query

A Postgres table read into SQLite by the `nurt` command line, incrementally by the table's cursor
column: each run reads only the rows changed since the run before it, and merges them into SQLite
by the table's primary key. The table is the example's own, `public.nurt_example_orders`, whose
`updated_at` each insert and each update sets.

| File | What it is |
|---|---|
| [`nurt.yaml`](nurt.yaml) | The pipeline, the document `nurt` runs: `read: incremental`, `write: merge` |
| [`compose.yaml`](compose.yaml) | The Postgres it reads, in a container |
| [`orders.sql`](orders.sql) | The table it reads, made afresh with 1,000 orders |

## Before you start

You need `nurt`, the reference connectors and this repository's Postgres connector installed, as
[the examples' index](../../README.md#before-you-start) shows, a container runtime with
`compose`, Docker's or Podman's, and `sqlite3` to look at what SQLite holds. On Linux `nurt` runs
each connector's binary in its sandbox, which needs bubblewrap.

## Running it

From the repository's root, start the server and name it by the connection string compose's
settings make: its user, password and database are throwaway values of this example's own. Then
make the table, and the directory SQLite's database lies in, `data`, beside the document:

```console
$ cd examples/postgres/query
$ docker compose up --detach --wait
$ export POSTGRES_QUERY_DSN=postgres://shop:example-password@127.0.0.1:54330/shop
$ docker compose exec -T postgres psql -q -v ON_ERROR_STOP=1 -U shop -d shop < orders.sql
$ rm -rf data
$ mkdir -m 700 data
$ nurt check nurt.yaml --allow-network --allow-write data --allow-env POSTGRES_QUERY_DSN
✓ postgres-query  postgres → sqlite · 1 stream: public.nurt_example_orders
```

- **`orders.sql` drops the table `public.nurt_example_orders`, where the database holds one, and
  makes it again**, with 1,000 orders placed a day ago; it touches no other table.
- **`rm -rf data` removes what an earlier session left**: SQLite's database holds the pipeline's
  cursor, which would stand past every value of the table made afresh, so a first run would read
  nothing. `mkdir -m 700` makes the directory for its user alone: the SQLite destination refuses
  one its group or others may write, which a plain `mkdir` makes under a umask such as `0002`.
- **`--allow-write data` is taken from where the command runs**, here beside the document: the
  document's `access: { write: [data] }` is taken from the document's directory, wherever `nurt`
  runs, and `--allow-write` lets a document grant what lies beneath the root it names.

The first run reads from no cursor, so it reads the whole table, and merges its 1,000 rows into
a table it makes in SQLite. Then ten orders are placed and five shipped, each statement setting
the `updated_at` of its rows to its own time, past every value read before; the next run reads
the fifteen changed, and the one after finds nothing new:

```console
$ nurt run nurt.yaml --allow-network --allow-write data --allow-env POSTGRES_QUERY_DSN
✓ Succeeded  postgres-query
  1,000 rows · 93.84 KiB · 1 commit · 0.1s · 11.3k rows/s

  STREAM                       ROWS    BYTES       COMMITS
  public.nurt_example_orders   1,000   93.84 KiB   1
$ docker compose exec postgres psql -q -U shop -d shop \
    -c "INSERT INTO public.nurt_example_orders (id, customer, total) SELECT i, 'customer ' || i % 100, i * 1.25 FROM generate_series(1001, 1010) AS i" \
    -c "UPDATE public.nurt_example_orders SET status = 'shipped', updated_at = now() WHERE id <= 5"
$ nurt run nurt.yaml --allow-network --allow-write data --allow-env POSTGRES_QUERY_DSN
✓ Succeeded  postgres-query
  15 rows · 1.47 KiB · 1 commit · 0s · 344 rows/s

  STREAM                       ROWS   BYTES      COMMITS
  public.nurt_example_orders   15     1.47 KiB   1
$ nurt run nurt.yaml --allow-network --allow-write data --allow-env POSTGRES_QUERY_DSN
✓ Succeeded  postgres-query
  0 rows · 0 B · 1 commit · 0s
$ sqlite3 data/orders.db "SELECT count(*), count(*) FILTER (WHERE status = 'shipped') FROM public__nurt_example_orders"
1010|5
$ sqlite3 data/orders.db "SELECT id, status, _nurt_load_epoch FROM public__nurt_example_orders WHERE id IN (5, 6) ORDER BY id"
5|shipped|2
6|placed|1
```

- **The changes** are two statements, each a transaction of its own that sets its rows'
  `updated_at` to its own time: the ten placed share one value, and the five shipped another.
- **The second run** reads the rows past the first run's last value, the fifteen changed, and
  merges them by `id`, the primary key the source found: the ten new orders are added, and the
  five shipped replace their old rows. SQLite holds 1,010 orders, 5 of them shipped.
- **The third** finds no row past the last value the second read, and commits no row.
- **Each row carries the epoch of the load that wrote it**, `_nurt_load_epoch`: the shipped order
  5 is the second run's, at epoch 2, and order 6, which nothing changed, is still the first run's,
  at epoch 1.

Your bytes, times and rates will differ.

To read the table in full again, reset the stream's position: the next run reads from no cursor,
the whole table again, and merges every row by its key into the table SQLite holds, which stays
there throughout. Only the destination is placed for a reset, so it needs only the grant of
`data`:

```console
$ nurt state reset nurt.yaml public.nurt_example_orders --allow-write data
✓ Reset  at epoch 4

  RESET    NAME
  stream   public.nurt_example_orders
$ nurt run nurt.yaml --allow-network --allow-write data --allow-env POSTGRES_QUERY_DSN
✓ Succeeded  postgres-query
  1,010 rows · 94.78 KiB · 1 commit · 0.1s · 19.0k rows/s

  STREAM                       ROWS    BYTES       COMMITS
  public.nurt_example_orders   1,010   94.78 KiB   1
$ docker compose down --volumes
```

`--tables` drops the stream's table too, and with it every row, so the next run makes the table
afresh: a row deleted in Postgres, which no incremental read sees, is gone from SQLite too, but
no table is there until that run commits. `docker compose down --volumes` removes the server and
what it holds. `nurt run` exits 0 once every row is committed; the engine's
[command line reference](https://github.com/nurt-sh/nurt/blob/70e8eec8cd2bfd256c598263575386738cf699c3/docs/cli.md#exit-codes)
has its other exit codes.

### The cursor column

`tables: { public: { nurt_example_orders: { cursor: updated_at } } }` gives the table its cursor
column, which the source checks Postgres orders as it connects. A read by it reads the rows in
`updated_at`'s order, then `id`'s, and the next read reads past the last value this one read.
Rows of one `updated_at` share a cursor value, and no checkpoint falls between them, so a read cut
short reads them all again, never some of them. What a read by a cursor column assumes, as
[the source's guide](../../../docs/connectors/postgres/source.md#a-cursor-column) says:

- **Every change sets it.** `DEFAULT now()` sets `updated_at` on an insert alone: an update that
  leaves it as it was is never read. Every writer of the table must set it, as the `UPDATE` above
  does, or a `BEFORE UPDATE` trigger can set it for them.
- **Values only grow.** A row committed with a value at or below the last one read is never read:
  a change whose transaction takes `now()` before another commits a later value, and commits after
  that value is read, is passed over.
- **The column holds no nulls**, which no read past a value reads: `updated_at` is `NOT NULL`.
- **An index** on `(updated_at, id)` spares each read a scan and a sort of the whole table, which
  `orders.sql` makes.

An incremental read sees rows added and changed, never rows deleted: a reset with `--tables`
drops those.

### What SQLite holds

The table lands as `public__nurt_example_orders`, its schema and its name joined by `__`, beside
the destination's own tables, each named with the prefix `_nurt_`, its staging among them. Each
row carries the epoch of the load that wrote it and when that load started, `_nurt_load_epoch`
and `_nurt_loaded_at`, and its sequence, `_nurt_seq`, by which a merge keeps the newest row read
for a key. A reset of the stream's position leaves its rows as they are, until the next run
merges every row again, each then at that run's epoch.

### The connection and the role

The connection string is a secret, so the document never holds it: its `dsn` is the reference
`${env:POSTGRES_QUERY_DSN}`, which `nurt` resolves from the only variable `--allow-env` allows by
name, and no error, log line or report of the connector shows it.

The server compose starts has no certificate and listens on this machine's loopback alone, so the
document connects in the clear, with `tls: { mode: disable }`, which the connector refuses unless
`allow_plaintext: true` says so too. Against any other server, leave `tls` out: its default,
`verify-full`, checks the server's certificate against the system's roots and its host name.

The container's user owns the database, which `orders.sql` and the changes need to make and
change the table; `psql` reaches the server inside its container. The source itself writes
nothing: on a database of your own, give its role `CONNECT` on the database, `USAGE` on the
schema `public` and `SELECT` on the table, and nothing more, as
[the guide's role](../../../docs/connectors/postgres/source.md#the-role) shows, with what `check`
verifies of it.

### The sandbox

`nurt` spawns each connector's binary in its sandbox on Linux, where a connector reaches only what
its document's `access` asks for and the command line allows. The source asks for the network,
which `--allow-network` allows: the sandbox then shares this machine's whole network with it,
every interface and service it reaches, as the guide says; where that is too much, place the
source remotely. The destination asks to write `data`, which `--allow-write` allows. Each connector
starts in the document's directory, so the destination's `path: data/orders.db` names the file its
grant holds. macOS has no sandbox: there, pass `--trust-binaries` too, which runs the connectors
with your own access:

```sh
nurt run nurt.yaml --allow-network --allow-write data --allow-env POSTGRES_QUERY_DSN --trust-binaries
```

## How it is tested

The examples' harness runs the console blocks above as one session, each `nurt` command as it is
written, against a Postgres the repository's testkit starts, and holds what each command prints
to what the blocks show, its bytes, times and rates aside. The [examples'
index](../../README.md#how-they-are-tested) says how.
