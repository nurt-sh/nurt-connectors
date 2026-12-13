# Postgres load

The reference generator's rows loaded into Postgres by the `nurt` command line, four times, once
in each write mode the destination offers, each stream into a table of its own. The generator
makes the same 1,000 rows of `id`, `value` and `name` for each of four streams, every value
derived from its seed:

| Stream and table | Write mode | What a load does to the table |
|---|---|---|
| `appended` | `append` | Adds every row it reads |
| `replaced` | `replace` | Fills a new generation of the table and swaps it in whole at the commit |
| `merged` | `merge`, keyed by `id` | Keeps one row a key: the newest row read for it |
| `versioned` | `history`, keyed by `id` | Keeps every version of each key, closing a key's current one where a changed one begins |

| File | What it is |
|---|---|
| [`nurt.yaml`](nurt.yaml) | The pipeline, the document `nurt` runs |
| [`compose.yaml`](compose.yaml) | The Postgres it loads into, in a container |
| [`counts.sql`](counts.sql) | What each table holds after a load |

## Before you start

You need `nurt`, the reference connectors and this repository's Postgres connector installed, as
[the examples' index](../../README.md#before-you-start) shows, and a container runtime with
`compose`, Docker's or Podman's. On Linux `nurt` runs each connector's binary in its sandbox,
which needs bubblewrap.

## Running it

From the repository's root, start the server and name it by the connection string compose's
settings make: its user, password and database are throwaway values of this example's own.
`nurt check` then builds the pipeline, placing and checking both connectors, and moves no data:

```console
$ cd examples/postgres/load
$ docker compose up --detach --wait
$ export POSTGRES_LOAD_DSN=postgres://loader:example-password@127.0.0.1:54329/loads
$ nurt check nurt.yaml --allow-network --allow-env POSTGRES_LOAD_DSN
✓ postgres-load  generator → postgres · 4 streams: appended, replaced,
  merged, versioned
```

Then load, and count what each table holds:

```console
$ nurt run nurt.yaml --allow-network --allow-env POSTGRES_LOAD_DSN
✓ Succeeded  postgres-load
  4,000 rows · 203.69 KiB · 1 commit · 794.7ms · 5.0k rows/s

  STREAM      ROWS    BYTES       COMMITS
  appended    1,000   28.40 KiB   1
  merged      1,000   47.93 KiB   1
  replaced    1,000   28.40 KiB   1
  versioned   1,000   98.96 KiB   1
$ docker compose exec -T postgres psql -qtA -v ON_ERROR_STOP=1 -U loader -d loads < counts.sql
appended|1000
replaced|1000
merged|1000
versioned|1000|1000
```

Each run reads every stream in full and commits its 4,000 rows; your bytes, time and rate will
differ. Run it again, and each write mode does what it says with the same rows read a second
time:

```console
$ nurt run nurt.yaml --allow-network --allow-env POSTGRES_LOAD_DSN
✓ Succeeded  postgres-load
  4,000 rows · 203.69 KiB · 1 commit · 537.2ms · 7.4k rows/s

  STREAM      ROWS    BYTES       COMMITS
  appended    1,000   28.40 KiB   1
  merged      1,000   47.93 KiB   1
  replaced    1,000   28.40 KiB   1
  versioned   1,000   98.96 KiB   1
$ docker compose exec -T postgres psql -qtA -v ON_ERROR_STOP=1 -U loader -d loads < counts.sql
appended|2000
replaced|1000
merged|1000
versioned|1000|1000
$ docker compose down --volumes
```

- **Append** adds them again: the table holds each row twice.
- **Replace** fills a new generation with them and swaps it in, so the table holds them once.
- **Merge** finds each key held and keeps one row of it, the newest.
- **History** finds each key's current version equal to the row read, and opens no new one. A
  row whose values changed would close its key's current version and open another.

`docker compose down --volumes` removes the server and what it holds, so the next session starts
from empty tables. `nurt run` exits 0 once every row is committed; the engine's
[command line reference](https://github.com/nurt-sh/nurt/blob/b8a28d621083dc58fad38b5cf68392ce63c98656/docs/cli.md#exit-codes)
has its other exit codes.

### What the database holds

Beside the four tables, the destination keeps its own, each named with the prefix `_nurt_`,
which no pipeline's table may take: its catalog, `_nurt_epochs`, `_nurt_state`, `_nurt_tables`,
`_nurt_owners`, `_nurt_generations` and `_nurt_segments`, and beside each table its staging,
such as `_nurt_staging__appended`. Each table's rows carry the epoch of the load that wrote them
and when it did, `_nurt_load_epoch` and `_nurt_loaded_at`; `merged` and `versioned` also carry
each row's sequence, and `versioned` each version's `_nurt_valid_from`, `_nurt_valid_to`,
`_nurt_is_current` and `_nurt_row_hash`. The [user's guide](../../../docs/connectors/postgres)
says what each is.

### The connection

The connection string is a secret, so the document never holds it: its `dsn` is the reference
`${env:POSTGRES_LOAD_DSN}`, which `nurt` resolves from the only variable `--allow-env` allows by
name, and no error, log line or report shows it.

The server compose starts has no certificate and listens on this machine's loopback alone, so the
document connects in the clear, with `tls: { mode: disable }`, which the connector refuses unless
`allow_plaintext: true` says so too. Against any other server, leave `tls` out: its default,
`verify-full`, checks the server's certificate against the system's roots and its host name, and
`tls.ca` names other roots to trust. The [user's guide](../../../docs/connectors/postgres) has every
field.

The container's user owns the database it loads into. On a database of your own, give the
destination's role only what the guide's setup grants it.

### The sandbox

`nurt` spawns each connector's binary in its sandbox on Linux, where a connector reaches only what
its document's `access` asks for and the command line allows. The destination asks for the
network with `access: { network: true }`, which `--allow-network` allows: the sandbox then shares
this machine's whole network with it, every interface and service it reaches, as the guide says;
where that is too much, place the destination remotely. macOS has no sandbox: there, pass
`--trust-binaries` too, which runs the connectors with your own access:

```sh
nurt run nurt.yaml --allow-network --allow-env POSTGRES_LOAD_DSN --trust-binaries
```

## How it is tested

The examples' harness runs the console blocks above as one session, each `nurt` command as it is
written, against a Postgres the repository's testkit starts, and holds what each command prints
to what the blocks show, its bytes, times and rates aside. The [examples'
index](../../README.md#how-they-are-tested) says how.
