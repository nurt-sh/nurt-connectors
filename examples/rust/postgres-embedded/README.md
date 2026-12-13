# Postgres, embedded in a Rust program

The engine embedded in a program, with the reference generator and this repository's Postgres
destination compiled in: the program runs its pipeline, the generator's rows loaded into Postgres
once in each write mode, each stream into a table of its own, then counts what each table holds.
It is the way to run a pipeline from Rust; [the CLI examples](../../README.md) show the way an
operator runs one, with `nurt` and each connector's shipped binary.

| File | What it is |
|---|---|
| [`src/main.rs`](src/main.rs) | The program: both connectors compiled in, the document run through the engine's facade, and each table's rows counted after |
| [`nurt.yaml`](nurt.yaml) | The pipeline, a document `nurt run` would run as it is |
| [`compose.yaml`](compose.yaml) | The Postgres it loads into, in a container |
| [`tests/it/main.rs`](tests/it/main.rs) | Its test |

What it shows that a CLI example does not:

- **Connectors compiled in.** `Host::new().source::<GeneratorSource>().destination::<PostgresDestination>()`
  places both in the program's own process, trusted, with its own access: no binary, no sandbox.
  The document's `access: { network: true }` asks for nothing the program lacks, so the program
  runs the document unchanged.
- **The host's policy in code.** `.allow_env([..])` is what `--allow-env` is on the command line:
  the destination's `${env:POSTGRES_EMBEDDED_DSN}` resolves from that variable alone.
- **The run read in code.** `pipeline.start().await` gives the run's `Outcome`: its `Report`,
  whose status and rows the program prints, and the error that ended it, if one did.
- **A program's dependencies.** The engine's facade from git at the commit this repository's
  `Cargo.toml` names, which `examples/rust/Cargo.toml` names again, and the connector by path.

A program reads its document from text here, `Pipeline::from_text`, which has no directory, so a
relative path in its `access` is refused; and a compiled-in connector's relative path in its
configuration, as the SQLite destination's database, names a file of the program's working
directory, not of the document's. This document names neither.

## Running it

It needs Rust 1.98 or newer, a C compiler and a container runtime with `compose`, Docker's or
Podman's. Start the server from the repository's root:

```sh
docker compose --file examples/rust/postgres-embedded/compose.yaml up --detach --wait
```

Then run the program twice from `examples/rust`, naming the server by the connection string
compose's settings make: its user, password and database are throwaway values of this example's
own. The first run builds the connector, nurt and their dependencies, which `-q` keeps quiet:

```console
$ cd examples/rust
$ export POSTGRES_EMBEDDED_DSN=postgres://embedder:example-password@127.0.0.1:54331/embedded
$ cargo run -q -p postgres-embedded
Succeeded: committed 4000 rows
appended: 1000 rows
replaced: 1000 rows
merged: 1000 rows
versioned: 1000 rows, 1000 current
$ cargo run -q -p postgres-embedded
Succeeded: committed 4000 rows
appended: 2000 rows
replaced: 1000 rows
merged: 1000 rows
versioned: 1000 rows, 1000 current
```

Each run reads every stream in full and commits its 4,000 rows. The second reads the same rows
again: append adds them again, replace swaps in a new generation that holds them once, merge keeps
one row a key, and history opens no new version of a key whose row did not change, as
[the CLI load example](../../postgres/load) says of each.

The workspace builds into the repository's `target` directory: run from elsewhere, with
`--manifest-path`, Cargo does not read `examples/rust/.cargo/config.toml` and builds it all again
in `examples/rust/target`. From `examples/rust`,
`docker compose --file postgres-embedded/compose.yaml down --volumes` removes the server and what
it holds.

The program exits 0 once its run succeeds and it has counted the tables, and 1, printing the
error, where `POSTGRES_EMBEDDED_DSN` is not set, the pipeline cannot be built or its run fails.

### The connection

The connection string is a secret, so the document never holds it, and no error, log line or
report shows it. The server compose starts has no certificate and listens on this machine's
loopback alone, so the document connects in the clear, with `tls: { mode: disable }`, which the
connector refuses unless `allow_plaintext: true` says so too; the program counts rows over a
connection of its own, in the clear too, which a deployment would not have. Against any other
server, leave `tls` out: its default, `verify-full`, checks the server's certificate against the
system's roots and its host name. The [user's guide](../../../docs/connectors/postgres) has every
field.

## Its test

[`tests/it/main.rs`](tests/it/main.rs) runs the program twice against a Postgres the repository's
testkit starts in a container, on a database of its own whose role holds only what the guide
grants, and checks that it prints what the console block above shows. It checks that the
console block's connection string reaches the server compose starts, and that a run without one
exits 1. Where no container can start, the test that needs a server returns early, unless
`NURT_REQUIRE_POSTGRES=1` makes it fail. `just examples postgres-embedded`, from the repository's
root, runs it with the other checks of the examples' workspace.
