# Examples

Pipelines to run and copy, each loading through one of this repository's connectors with the
`nurt` command line, as an operator installs and runs a connector: its shipped binary, spawned in
the sandbox and granted what its document asks for. Each is the files of a directory,
`<connector>/<example>/`: the pipeline, `nurt.yaml`, the server it runs against, `compose.yaml`,
and a README whose commands run it, which are tested on every change as they are written.

| Example | Shows |
|---|---|
| [`postgres/load`](postgres/load) | The reference generator's rows loaded into Postgres once in each write mode, `append`, `replace`, `merge` and `history`, then again, to show what a second load does in each |
| [`postgres/query`](postgres/query) | The example's own Postgres table read into the reference SQLite destination by its cursor column, merged by its primary key: the whole table from no cursor, then the rows changed since, then nothing new, then, its position reset, the whole table again |

One example embeds the engine instead, for a program in Rust that runs a pipeline itself:

| Example | Shows |
|---|---|
| [`rust/postgres-embedded`](rust/postgres-embedded) | The generator's rows loaded into Postgres by a program with both connectors compiled in, and the run's outcome read in code |

## Before you start

The examples run `nurt` and the connectors' binaries, which no release publishes yet: install
`nurt` and the reference connectors from the engine's repository, at the commit this repository
builds against, and this repository's connectors from your checkout, with Rust 1.98 or newer and
a C compiler. `nurt connector install` places each binary in the directory `nurt` looks in by
default, `$XDG_DATA_HOME/nurt/connectors` (`~/.local/share/nurt/connectors` where it is unset),
that directory its user's alone whatever the shell's `umask`. From the repository's root:

```sh
cargo install --locked --git https://github.com/nurt-sh/nurt --rev 70e8eec8cd2bfd256c598263575386738cf699c3 nurt-cli
built="$(mktemp -d)"
cargo install --locked --git https://github.com/nurt-sh/nurt --rev 70e8eec8cd2bfd256c598263575386738cf699c3 \
    nurt-connector-reference --bins --features test-connectors --root "$built"
for connector in "$built"/bin/nurt-connector-*; do nurt connector install "$connector"; done
cargo build --release -p nurt-connector-postgres
nurt connector install target/release/nurt-connector-postgres
```

Run the same commands again to update them. Each example runs against a server in a container,
which needs a container runtime with `compose`, Docker's or Podman's. On Linux, `nurt` runs each
connector's binary in its sandbox, which needs bubblewrap; macOS has none, so there each `nurt`
command takes `--trust-binaries` too, which runs the connectors with your own access, as each
example's README says.

## How they are tested

`just examples`, from the repository's root, runs every example, `just examples postgres` every
one of a connector, and `just examples postgres-query` one, by its name, `<connector>-<example>`.
CI runs a connector's examples among its jobs, on Linux, at its server's default major on each
change, which its examples' compose files name, and at every major it supports each night.

- **A CLI example has no code of its own.** The harness, [`rust/harness`](rust/harness), runs
  the console blocks of its README, in order, as one shell session, and holds what each command
  prints to what its block shows. Each `nurt` command runs as it is written, on a pseudo-terminal
  of 80 columns, so it prints what a terminal shows, a result wrapped where such a terminal wraps
  it; the bytes, durations and rates a run prints, which differ
  from run to run, are masked on both sides before they are compared. The `nurt` and the
  reference connectors are built at the engine's commit, and the connector's shipped binary from
  its package alone, each installed by `nurt connector install` on a machine of the harness's
  own: a directory with its own `XDG_DATA_HOME` and `XDG_CONFIG_HOME`, so no host file of yours
  changes what it does, and a copy of the example to run in.
- **No test starts an example's compose file.** The harness runs each example against the
  Postgres the repository's testkit starts, one server for the whole run, a database of its own
  for each example, and holds the connection string its README exports to the server its compose
  file starts, part by part. In place of `docker compose up` it takes that database; in place of
  `psql` in the server's container it runs the same SQL there, printing what `psql -tA` prints;
  and in place of `sqlite3` it reads the database the same way, printing what `sqlite3` prints.
  No part of the connection string is printed: a `nurt` command that prints one fails the
  example.
- **The sandbox.** On Linux each `nurt` command spawns its connectors in the sandbox, and an
  example whose machine cannot make one is skipped, unless `NURT_REQUIRE_SANDBOX=1` makes it fail,
  as CI's jobs do; an example skips where no server can start, unless `NURT_REQUIRE_POSTGRES=1`
  makes it fail. On macOS the harness passes `--trust-binaries`, as its user would.
- **The Rust example runs its own test**, which runs its program against the testkit's server and
  holds what it prints to its README's console block.

`just examples` also runs clippy with every warning an error over the examples' workspace, the
harness and the Rust example, and builds their docs; `just lint` checks their formatting and each
example's image against the testkit's, and `just deny` their lockfile with every other.

## Writing an example

A CLI example is a directory `examples/<connector>/<example>/`, named after the connector it
shows, holding:

- `nurt.yaml`, the pipeline, its paths relative to its own directory;
- `compose.yaml`, the server, its image the testkit's by digest, and its project named after the
  example, `name: <connector>-<example>`, so no other example's compose file shares its
  containers;
- a README, whose ` ```console ` blocks, every one of them, are the session the harness runs. A
  line that starts with `$ ` is a command, which a line ending in ` \` continues; the lines after
  it are what it prints. The first command is `cd examples/<connector>/<example>`, from the
  repository's root. A ` ```sh ` block is not run.

The harness runs a closed set of commands, so that no command a reader copies goes unchecked:
`cd` into the example; `docker compose up --detach --wait` and `docker compose down --volumes`;
`export` of a variable, a connection string the document reads held to compose's server; `rm -rf`
and `mkdir -m 700` of a directory beneath the example's; `docker compose exec [-T] postgres psql`
with `-q`, rows printed as `-tA` prints them, each `-c` or a file `<` gives it with
`-v ON_ERROR_STOP=1`, logging in as compose's role to compose's database; `sqlite3` of a database
beneath the example's; and `nurt`, whose arguments may name `$PWD`, the one variable a command may
name. Anything else, a pipe or a redirection of output among it, fails the example. The example
adds a row to the index above, which the harness holds it to.
