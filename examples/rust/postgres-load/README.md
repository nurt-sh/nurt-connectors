# Postgres load, in Rust

The reference generator's rows loaded into Postgres four times, once in each write mode the
destination offers, each stream into a table of its own. The generator makes the same 1,000 rows
of `id`, `value` and `name` for each of four streams, every value derived from its seed:

| Stream and table | Write mode | What a load does to the table |
|---|---|---|
| `appended` | `append` | Adds every row it reads |
| `replaced` | `replace` | Fills a new generation of the table and swaps it in whole at the commit |
| `merged` | `merge`, keyed by `id` | Keeps one row a key: the newest row read for it |
| `versioned` | `history`, keyed by `id` | Keeps every version of each key, closing a key's current one where a changed one begins |

| File | What it is |
|---|---|
| [`nurt.yaml`](nurt.yaml) | The pipeline, as a document `nurt run` reads |
| [`src/main.rs`](src/main.rs) | A program that runs that document with both connectors compiled in, then counts each table's rows |
| [`compose.yaml`](compose.yaml) | The Postgres it loads into, in a container |
| [`tests/it/main.rs`](tests/it/main.rs) | Its test |

## Running it

Start the server from the repository's root, with Docker's `compose` or Podman's:

```sh
docker compose --file examples/rust/postgres-load/compose.yaml up --detach --wait
```

Then run the program twice from `examples/rust`, naming the server by the connection string
compose's settings make. The first run builds the connector, nurt and their dependencies, which
`-q` keeps quiet:

```console
$ cd examples/rust
$ export POSTGRES_LOAD_DSN=postgres://loader:example-password@127.0.0.1:54329/loads
$ cargo run -q -p postgres-load
Succeeded: committed 4000 rows
appended: 1000 rows
replaced: 1000 rows
merged: 1000 rows
versioned: 1000 rows, 1000 current
$ cargo run -q -p postgres-load
Succeeded: committed 4000 rows
appended: 2000 rows
replaced: 1000 rows
merged: 1000 rows
versioned: 1000 rows, 1000 current
```

Each run reads every stream in full and commits its 4,000 rows. The second reads the same rows
again, and each write mode does what it says with them:

- **Append** adds them again: the table holds each row twice.
- **Replace** fills a new generation with them and swaps it in, so the table holds them once.
- **Merge** finds each key held and keeps one row of it, the newest.
- **History** finds each key's current version equal to the row read, and opens no new one. A
  row whose values changed would close its key's current version and open another.

From `examples/rust`, `docker compose --file postgres-load/compose.yaml down` removes the server
and what it holds.

The program exits 0 once its run succeeds and it has counted the tables, and 1, printing the
error, where `POSTGRES_LOAD_DSN` is not set, the pipeline cannot be built or its run fails.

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
`${env:POSTGRES_LOAD_DSN}`, which the host resolves from the only variable it allows by name, and
no error, log line or report shows it.

The server compose starts has no certificate and listens on this machine's loopback alone, so the
document connects in the clear, with `tls: { mode: disable }`, which the connector refuses unless
`allow_plaintext: true` says so too. Against any other server, leave `tls` out: its default,
`verify-full`, checks the server's certificate against the system's roots and its host name, and
`tls.ca` names other roots to trust. The [user's guide](../../../docs/connectors/postgres) has every
field.

The container's user owns the database it loads into. On a database of your own, give the
destination's role only what the guide's setup grants it.

### As its own binary, from the command line

[`nurt.yaml`](nurt.yaml) is the program's pipeline. `nurt run` spawns the connectors' binaries,
in the sandbox on Linux, and grants the destination the network it asks for with
`access: { network: true }`. Install `nurt` and the reference connectors as the engine's README
[shows](https://github.com/nurt-sh/nurt/blob/68d0e7ef2012f494df2096afa3df667ccd079808/README.md#from-the-command-line),
then build the destination's binary from the repository's root and put it beside them:

```sh
cargo build --release -p nurt-connector-postgres
cp target/release/nurt-connector-postgres "${XDG_DATA_HOME:-$HOME/.local/share}/nurt/connectors/"
```

From `examples/rust`, with the server started and the variable exported as above:

```sh
nurt run postgres-load/nurt.yaml --allow-network --allow-env POSTGRES_LOAD_DSN
```

The network grant shares the host's whole network namespace with the destination's sandbox,
every interface and service it reaches, as the guide says; where that is too much, place the
destination remotely. macOS has no sandbox: pass `--trust-binaries` there, which runs the
connectors with your own access.

## Its test

[`tests/it/main.rs`](tests/it/main.rs) runs the program twice against a Postgres the repository's
testkit starts in a container, on a database of its own whose role holds only what the guide
grants, and checks that it prints what the console block above shows. It checks that the
console block's connection string reaches the server compose starts, and that a run without one
exits 1. Where no container can start, the test that needs a server returns early, unless
`NURT_REQUIRE_POSTGRES=1` makes it fail. `just examples`, from the repository's root, runs it with
the other checks of the examples' workspace.
