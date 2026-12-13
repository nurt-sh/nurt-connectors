# ADR 0002: One crate a connector, cut into modules where crates by role would be cut

Status: accepted, 2026-12-04.

## Context

This repository holds the engine's production connectors, and is the blueprint later connector
repositories copy, so the shape of its first connector is copied with it. A connector has up to
two roles, a source and a destination, which share what reaches the system they talk to: the
configuration of a connection, opening one, and converting the system's types to and from
Arrow. The engine serves both roles from one binary (`Served`), and its own reference
connectors are one crate, `nurt-connector-reference`.

Three shapes were weighed:

- **One crate a connector:** the source, the destination and what they share, served by one
  binary.
- **Crates by role:** a core crate, a source crate, a destination crate and a binary crate. The
  boundaries are sharper and a role could ship alone, for four crates of manifests, features and
  lints a connector, where the engine already serves both roles from one binary.
- **A framework first:** generic SQL source and destination kits, with Postgres their first
  instance. The next SQL connector would write less, but the kits would be drawn from one example,
  and the engine already holds the part SQL connectors share: `sqlgen` plans every statement of
  a SQL destination, and the SDK the rest.

## Decision

**One crate a connector, `nurt-connector-<name>`,** holding both roles and what they share. Its
modules are cut where crates by role would be cut, so a later split moves files and changes no
design. For Postgres, under `crates/nurt-connector-postgres/src`:

| Module | What it holds |
|---|---|
| `config` | The configuration both roles share to reach the server: the target, as fields or one `dsn`, TLS, the login policy and the timeouts, each refusal a typed `Config` error |
| `connect` | One way to open a connection: TLS, a watch over the login that refuses the ways the configuration does not allow, the session's settings, the pool, and the map of Postgres's errors to the engine's kinds |
| `types` | The native type table, and values both ways across binary `COPY`: `encode` writes a batch's rows, `decode` reads tuples into batches, `numeric` converts Postgres's `numeric` exactly |
| `destination` | The destination: what it declares, its `dialect` of `sqlgen`, `database`, which runs the planner's statements, its `session`, with the commit, the owner checks and the table `writer`, and `read_back`, behind the `certify` feature |
| `source` | The source: its `config`, its `catalog`, which discovers a database's tables as streams and checks that they still stand as found, each table's `stream`, the `part` and key `ranges` a plan reads it in, the `query` and the `read` of a partition by binary `COPY` in a `snapshot`, and the `cursor` and `boundary` of a read by a cursor column |
| `fuzzing` | What the fuzz targets reach, behind the `fuzzing` feature |

The source is the `source` module beside `destination`, on the same `config`, `connect` and
`types`.

**Two binaries.** `nurt-connector-postgres`, which a host spawns or reaches, serves the
connector, its source and its destination, and nothing else: its `main` is one call to
`Served::serve`. The other, `nurt-connector-postgres-certify`, is built only with the `certify`
feature and serves both roles too, the destination with its read-back, for certification over
the wire. The engine's check of what ships, which `just shipped` runs on the binaries and the
features of its own that the crate declares, fails where a build of the shipped binary alone
holds any surface of a test or of certification, and a test builds it as a release builds it.

**Tests where they can reach what they test.** `tests/it` holds the tests through the public
surface: each role through the SDK's factory, pipelines through the facade, and the binaries,
each role's own tests in a module of its name, beside the parts the shared configuration selects
by name ([CONTRIBUTING](../../CONTRIBUTING.md#integration-tests)). A test of a crate-private
item is in the crate, in `<module>/tests.rs`, and its tests that need a server in
`<module>/tests/server.rs` and below, so the engine's lint and the coverage measure see every
test as a test.

**The repository's layout mirrors the engine's.** The crates are in `crates/`, beside
`connectors-testkit`, which holds only what a second connector would also use: a server in a
container, a proxy that cuts connections, and certification in each placement. A connector's
examples are directories of files in `examples/<connector>/`, which a harness runs through the
`nurt` CLI; the harness and the one Rust example of embedding the engine are a workspace of their
own in `examples/rust`, and every connector's fuzz targets one workspace in `fuzz/`, both where
the engine keeps its own, so the engine's lint, which knows that layout, runs here as it is, and a
contributor finds things in the same places in both repositories.

## Consequences

- A connector's two roles ship in one binary, and a host that places one places the other's code
  too; a role shipped alone would take the split this cut prepares.
- What two SQL connectors share is copied until a second one shows what is common; no framework
  is drawn before then.
- A module's tests live beside it or in `tests/it`, never in a crate of their own, and the
  shipped binary's check keeps them out of what ships.
