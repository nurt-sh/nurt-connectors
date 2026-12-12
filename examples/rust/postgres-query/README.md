# Postgres query, in Rust

A Postgres table read into SQLite: first in full, replacing SQLite's table, then incrementally,
each read reading only the rows changed since the read before it, by the table's cursor column,
and merging them into SQLite by the table's primary key. The table is the example's own,
`public.nurt_example_orders`, whose `updated_at` each insert and each update sets:

| Read | Mode | What it does |
|---|---|---|
| Full, into `replace` | `read: full`, `write: replace` | Reads every row, fills a new generation of SQLite's table with them, and swaps it in whole at the commit |
| Incremental, into `merge` | `read: incremental`, `write: merge` | Reads the rows whose `updated_at` is past the last value read, and keeps one row a key in SQLite, the newest read for it |

| File | What it is |
|---|---|
| [`nurt.yaml`](nurt.yaml) | The incremental pipeline, as a document `nurt run` reads |
| [`src/main.rs`](src/main.rs) | A program that makes the table, reads it in full, changes it, then runs the document twice, both connectors compiled in, and counts what SQLite holds after each read |
| [`compose.yaml`](compose.yaml) | The Postgres it reads, in a container |
| [`tests/it/main.rs`](tests/it/main.rs) | Its test |

## Running it

Start the server from the repository's root, with Docker's `compose` or Podman's:

```sh
docker compose --file examples/rust/postgres-query/compose.yaml up --detach --wait
```

Then run the program from `examples/rust`. It writes the SQLite database the document names,
`/tmp/postgres-query/orders.db`, in a directory only you may write, which `mkdir -m 700` makes:
the SQLite destination refuses a directory its group or others may write, which a plain
`mkdir` makes under a umask such as `0002`. It names the server by the connection string
compose's settings make: its user, password and database are throwaway values of this example's
own. The first run builds the connector, nurt and their dependencies, which `-q` keeps quiet:

```console
$ cd examples/rust
$ mkdir -m 700 -p /tmp/postgres-query
$ export POSTGRES_QUERY_DSN=postgres://shop:example-password@127.0.0.1:54330/shop
$ cargo run -q -p postgres-query
Full read, replacing: Succeeded, committed 1000 rows
SQLite holds 1000 orders, 0 shipped
Postgres: 10 orders placed, 5 shipped
Incremental read, merging: Succeeded, committed 15 rows
SQLite holds 1010 orders, 5 shipped
Incremental read, merging: Succeeded, nothing new since the last read
SQLite holds 1010 orders, 5 shipped
```

**The program drops the table `public.nurt_example_orders`, where the database holds one, and
makes it again**, with 1,000 orders placed a day ago; it touches no other table. Then:

- **The full read** reads every row from the start of the table, fills a new generation of
  SQLite's `public__nurt_example_orders` with them, and swaps it in at its commit. Its cursor
  ends at the last `updated_at` it read.
- **The changes**, between the reads, place ten orders in one statement and ship five in
  another, each statement setting the `updated_at` of its rows to its own time, past every value
  read before: the ten placed share one value, and the five shipped another.
- **The first incremental read** reads the rows past the full read's last value, the fifteen
  changed, and merges them by `id`, the primary key the source found: the ten new orders are
  added, and the five shipped replace their old rows. SQLite holds 1,010 orders.
- **The second** finds no row past the last value the first read, and commits nothing.

Run it again and it prints the same: it makes the table afresh, and its full read starts the
cursor again and replaces what SQLite holds. From `examples/rust`,
`docker compose --file postgres-query/compose.yaml down` removes the server and what it holds.

The program exits 0 once its reads succeed and it has counted what SQLite holds after each, and
1, printing the error, where `POSTGRES_QUERY_DSN` is not set, the pipeline cannot be built or a
read fails. No error it prints holds a part of the connection string: the server's refusal of
the program's own connection is told by its `SQLSTATE` alone, since the server's words may name
the role or the database.

### The cursor column

`tables: { public: { nurt_example_orders: { cursor: updated_at } } }` gives the table its cursor
column, which the source checks Postgres orders as it connects. A read by it reads the rows in
`updated_at`'s order, then `id`'s, and the next read reads past the last value this one read.
Rows of one `updated_at` share a cursor value, and no checkpoint falls between them, so a read cut
short reads them all again, never some of them. What a read by a cursor column assumes, as
[the source's guide](../../../docs/connectors/postgres/source.md#a-cursor-column) says:

- **Every change sets it.** `DEFAULT now()` sets `updated_at` on an insert alone: an update that
  leaves it as it was is never read. Every writer of the table must set it, as `SHIPPED` in
  [`src/main.rs`](src/main.rs) does, or a `BEFORE UPDATE` trigger can set it for them.
- **Values only grow.** A row committed with a value at or below the last one read is never read:
  a change whose transaction takes `now()` before another commits a later value, and commits after
  that value is read, is passed over.
- **The column holds no nulls**, which no read past a value reads: `updated_at` is `NOT NULL`.
- **An index** on `(updated_at, id)` spares each read a scan and a sort of the whole table, which
  the program makes.

An incremental read sees rows added and changed, never rows deleted: a full read, replacing
SQLite's table, drops those.

### What SQLite holds

The table lands as `public__nurt_example_orders`, its schema and its name joined by `__`, beside
the destination's own tables, each named with the prefix `_nurt_`, its staging among them. Each
row carries the epoch of the load that wrote it and when that load started, `_nurt_load_epoch`
and `_nurt_loaded_at`; a row the merge wrote carries its sequence too, `_nurt_seq`, by which a
merge keeps the newest row read for a key, and a row of the full read's, which the merge has not
touched since, carries none. This shows the shipped orders, each written by the first
incremental read, at a later epoch than the full read's:

```sh
sqlite3 /tmp/postgres-query/orders.db \
  'SELECT id, status, _nurt_load_epoch FROM public__nurt_example_orders WHERE id <= 5'
```

### The connection and the role

The connection string is a secret, so the document never holds it: its `dsn` is the reference
`${env:POSTGRES_QUERY_DSN}`, which the host resolves from the only variable it allows by name, and
no error, log line or report of the connector shows it.

The server compose starts has no certificate and listens on this machine's loopback alone, so the
document connects in the clear, with `tls: { mode: disable }`, which the connector refuses unless
`allow_plaintext: true` says so too. Against any other server, leave `tls` out: its default,
`verify-full`, checks the server's certificate against the system's roots and its host name. The
program's own connection, which makes and changes the table, uses no TLS at all: it is for the
server compose starts alone. A deployment has no such connection, and sets the document's `tls`.

The container's user owns the database, which the program needs to make and change the table.
The source itself writes nothing: on a database of your own, give its role `CONNECT` on the
database, `USAGE` on the schema `public` and `SELECT` on the table, and nothing more, as
[the guide's role](../../../docs/connectors/postgres/source.md#the-role) shows, with what `check`
verifies of it.

### As its own binary, from the command line

[`nurt.yaml`](nurt.yaml) is the program's incremental pipeline. `nurt run` spawns the connectors'
binaries, in the sandbox on Linux, and grants the source the network it asks for, with
`access: { network: true }`, and the destination the directory it writes in, with
`access: { write: [/tmp/postgres-query] }`. Install `nurt` and the reference connectors as the
engine's README
[shows](https://github.com/nurt-sh/nurt/blob/646d751d20540140b6e3c90752f3e46d1d0bab1c/README.md#from-the-command-line),
then build the source's binary from the repository's root and put it beside them:

```sh
cargo build --release -p nurt-connector-postgres
cp target/release/nurt-connector-postgres "${XDG_DATA_HOME:-$HOME/.local/share}/nurt/connectors/"
```

From `examples/rust`, with the server started, the table made by a run of the program, the
directory made and the variable exported as above:

```sh
nurt run postgres-query/nurt.yaml \
  --allow-network --writable /tmp/postgres-query --allow-env POSTGRES_QUERY_DSN
```

Each run reads the rows changed since the last, and its first, from no cursor, reads the whole
table. A document reads its streams as it says: to read the table in full and replace SQLite's,
as the program's first read does, run a copy of it that says `read: full` and `write: replace`.

The network grant shares the host's whole network namespace with the source's sandbox, every
interface and service it reaches, as the guide says; where that is too much, place the source
remotely. macOS has no sandbox: pass `--trust-binaries` there, in place of `--writable`, which
runs the connectors with your own access.

## Its test

[`tests/it/main.rs`](tests/it/main.rs) runs the program twice against a Postgres the repository's
testkit starts in a container, on a database of its own, and a SQLite database in a directory of
its own, and checks that each run prints what the console block above shows. It checks that the
console block's connection string reaches the server compose starts, and that the directory it
makes is where the document writes, for its user alone; that a run without a connection string
exits 1; and that a run whose login the server refuses exits 1 naming its `SQLSTATE` and no part
of the connection. No assertion of it prints what the program wrote to its error output, nor a
connection string. Where no container can start, the tests that need a server return early,
unless `NURT_REQUIRE_POSTGRES=1` makes them fail. `just examples`, from the repository's root, runs
them with the other checks of the examples' workspace.
