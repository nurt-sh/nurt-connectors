# Examples

Programs to run and copy, each loading through one of this repository's connectors. Each teaches
one thing, runs with the command its README gives against a server its `compose.yaml` starts,
and is tested on every change.

| Example | Shows |
|---|---|
| [`rust/postgres-load`](rust/postgres-load) | The reference generator's rows loaded into Postgres once in each write mode, `append`, `replace`, `merge` and `history`, run twice to show what a second load does in each; as a program with the connector compiled in, and as a document `nurt run` runs with the connector's binary spawned. |
| [`rust/postgres-query`](rust/postgres-query) | The example's own Postgres table, which it drops and makes again, read into the reference SQLite destination: in full, replacing SQLite's table, then, once rows are added and changed, incrementally by its cursor column, merged by its primary key, twice, the second finding nothing new; as a program with both connectors compiled in, and as a document `nurt run` runs with the connector's binary spawned. |

## Running them

The Rust examples need Rust 1.98 or newer, a C compiler and a container runtime with `compose`,
Docker's or Podman's. They are a Cargo workspace of their own, run from `examples/rust` with
`cargo run -p <example>`, and they build into the repository's `target` directory: run from
elsewhere, with `--manifest-path`, Cargo does not read `examples/rust/.cargo/config.toml` and
builds them all again in `examples/rust/target`.

They depend on the connectors by path and on nurt from git, at the commit the repository's own
`Cargo.toml` names, which `examples/rust/Cargo.toml` names again.

| Example | Command |
|---|---|
| Postgres load | `docker compose --file examples/rust/postgres-load/compose.yaml up --detach --wait`, then from `examples/rust`, `export POSTGRES_LOAD_DSN=postgres://loader:example-password@127.0.0.1:54329/loads` and `cargo run -q -p postgres-load` |
| Postgres query | `docker compose --file examples/rust/postgres-query/compose.yaml up --detach --wait`, then from `examples/rust`, `mkdir -m 700 -p /tmp/postgres-query`, `export POSTGRES_QUERY_DSN=postgres://shop:example-password@127.0.0.1:54330/shop` and `cargo run -q -p postgres-query` |

## How they are tested

- `just examples` checks the workspace's formatting, runs clippy with every warning an error,
  builds its docs and runs its tests, which CI's `examples` job does on Linux. `just engine lint
  --root .` holds the examples to the code standard, and `just deny` checks their lockfile with
  every other.
- **No test starts an example's compose file.** Each runs its example against the Postgres the
  repository's testkit starts, one server for the whole run, and checks that the README's
  connection string reaches the server the compose file starts.
- **Each console block is checked:** the program run as the block runs it prints what the block
  shows, digits and all.
