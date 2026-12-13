# Postgres

The user's guide of the Postgres connector: its id is `sh.nurt.postgres`, and its crate and the
binary a host spawns or reaches are `nurt-connector-postgres`. It is a source and a destination,
and the one binary serves both. Its source discovers a database's tables as streams, checks that
they still stand as found, and reads each, whole, in ranges of its key read in parallel, or
incrementally by a cursor column.

| Page | What it says |
|---|---|
| [The destination](destination.md) | Setting up the database and its role, with the exact grants; every configuration field; the tables it keeps; what each write mode makes; its errors, limits and placements |
| [The source](source.md) | Setting up its role, with the exact grants; every configuration field; what it discovers as streams, what `check` verifies, and the discoveries it refuses; how it reads a table, and the reads it refuses; every error it returns, with its code and what to do; its placements, its certification, and what its tests load and the faults its reads converge through |
| [Types](types.md) | What each logical type lands as, the widenings it makes in place, and the values it refuses, with their codes; then what each Postgres type is read as, and the values a read refuses |

To see it work, run an example with `nurt` and the shipped binary, each against a Postgres in a
container:

- [`postgres/load`](../../../examples/postgres/load), the destination: the reference generator's
  rows loaded into Postgres, once in each write mode.
- [`postgres/query`](../../../examples/postgres/query), the source: a Postgres table read into
  SQLite incrementally by its cursor column, and in full again once its position is reset.

[`rust/postgres-embedded`](../../../examples/rust/postgres-embedded) runs the destination
compiled into a Rust program instead.

## In brief

- **Postgres 15 to 19,** on Linux and macOS, reached with `tokio-postgres` over rustls: no
  OpenSSL and no libpq.
- **Safe by default.** TLS is `verify-full` unless the configuration says otherwise, and the clear
  only with `allow_plaintext`; the login is `SCRAM-SHA-256`, MD5 and clear-text passwords only
  where allowed by name; secrets reach it only as references its host resolves, and no error, log
  line or report holds one, or any part of a connection string.
- **Least privilege.** The destination's role needs `CONNECT` on the database and `USAGE` and
  `CREATE` on one schema, and the source's `CONNECT`, `USAGE` on the schemas it reads and `SELECT`
  on the tables, which `check` verifies, naming the grant that is missing.
- **Exact.** Every value lands as itself or is refused with a typed error naming its column and
  never itself.
- **Exactly once.** Each commit is one transaction, fenced by the pipeline's epoch, so a retried
  or racing run lands each row once. A load converges to every row once through faults: into the
  destination, its connections cut, its binary killed, its server restarted, its statements
  cancelled by the server and its messages delayed; from the source, a read's backend ended, its
  connection cut, its binary killed, its server restarted, its statement cancelled by the server
  and its messages delayed.
- **Every write mode:** `append`, `replace`, `merge` and `history`, and change streams merged
  with hard, soft or ignored deletes, or kept as a log.
- **Every placement:** in process, spawned in the sandbox or trusted, and remote over mutual TLS,
  each certified.
