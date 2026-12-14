# ADR 0003: The testkit starts a real server with the container CLI, one for a whole run

Status: accepted, 2026-12-04.

## Context

Most of a connector's code runs only against its system: the dialect's statements, binary
`COPY`, the login, TLS, the commit's transaction. Its tests need a real server of each supported
version, Postgres 15 to 19, on Linux and macOS, on a developer's machine and in CI, and they must
skip where no server can start, or fail where CI requires one, as the engine's sandbox tests skip
or fail. Its integration tests also cut connections and restart the server, which needs a server
the test controls.

A container can be started through a library, such as testcontainers, that speaks the Docker
Engine's API over its socket and removes what its tests leave, or by running the container CLI,
`docker` or `podman`, which take the same commands.

nextest runs each test in a process of its own, so a server a test process keeps is a server a
test, and the suite would start a container for each of its hundreds of tests. That argues for one
server shared by a whole run, below, whichever way the server is started.

## Decision

**The container CLI starts the server,** for three reasons:

- it adds no Docker API client to the dependency tree, nor that client's share of what
  `deny.toml` admits;
- one code path serves Docker and rootless Podman alike, where a library would reach Podman
  only through the API service Podman runs when asked to;
- the CLI is present wherever a container runtime is.

`connectors-testkit` runs `docker` or `podman`: the one `NURT_CONTAINER_RUNTIME` names, or else
the first on `PATH` that answers `info`. The image is `docker.io/library/postgres:<major>`, named
by its digest, one table of them in `postgres/container.rs` for 15 to 19; `NURT_POSTGRES_VERSION`
picks the major, 18 by default. Where no runtime answers and no server is named,
`Postgres::shared` returns none and the test returns early, saying why; `NURT_REQUIRE_POSTGRES=1`
makes it fail instead, as CI's Linux jobs set it.

**One server serves TLS and plain connections on one port.** It runs with `ssl=on`, a CA and a
certificate for `localhost` the testkit makes at start, and a `pg_hba.conf` that asks every role
for `scram-sha-256` either way, with a line each for roles that log in by MD5 or by password, so
the tests of those refusals run on it too, and one for roles that log in over TLS by a
certificate. Only a server a test takes for itself, `Postgres::asking_for_certificates`, asks each
client over TLS for a certificate, and refuses one its CA did not sign; the run's server asks for
none. The TLS tests verify against its CA, and the tests that cut connections reach it in the
clear through the testkit's proxy, which reads the protocol. One container serves both.

**One server for a whole run,** since a server a test process keeps would be a server a test.
`just test`, `just faults`, `just soak`, `just certify`, `just examples`, `just bench-check`,
`just coverage`, `just mutants-diff` and `just mutants` source `scripts/postgres/server.sh`,
which starts the testkit's binary, `connectors-testkit-postgres`, once. It starts the container
as `Postgres::shared` would and prints `NURT_TEST_POSTGRES_URL` and `NURT_TEST_POSTGRES_CA`, the
URL of its superuser and its CA; every test process then reaches that server instead of starting
one. Each test takes a database and a role of its own from it, `Postgres::database`, or
`Postgres::database_in(locale)` for one made in a locale the test names, the role holding only
what a destination needs, so tests run in parallel on one server. A test that
restarts a server takes one of its own, `Postgres::dedicated`, which the run's server is not.

**Nothing outlives its run,** which the testkit sees to itself, as a library's reaper would. A
container runs with a label naming the process that owns it, and without `--rm`, so one whose
server ends while it starts keeps what it wrote, which the start reports at once. A watchdog
removes the container, its volume, the process's networks, a primary and its standby's or a
server's a test silences, and its private directory, which holds its CA and the CA's key, its
server's key and its `pg_hba.conf`, once that process ends, however it ends; each start sweeps
away the labelled containers, volumes and networks, and the private directories, whose owner is
gone; and the binary removes its container when the recipe that started it ends or is killed.

An owner is told by its process id, which the sweep looks up in its own pid namespace. The
testkit assumes that the processes sharing a runtime's daemon share one pid namespace, as on a
developer's machine or a CI runner: a job in another namespace sharing the daemon would find a
live owner gone, and remove its server mid-run.

**The testkit is test infrastructure.** Coverage and mutation testing leave it out, as the
engine leaves out its simulation: run against one server, its own start-up and refusals are never
reached.

## Consequences

- A developer with Docker or Podman runs every test on Linux; one without runs those that need no
  server. The secret scan runs on Linux: it plants a loopback address other than `127.0.0.1`,
  drawn at random, which Linux's loopback answers. macOS's answers only `127.0.0.1` and the
  addresses aliased on `lo0`, so there the scan skips, or fails under `NURT_REQUIRE_POSTGRES=1`,
  unless the address it draws is aliased; every other test runs there.
- A server named by `NURT_TEST_POSTGRES_URL` runs the suite in place of a container, which the
  testkit cannot restart: the tests that restart one take a server of their own.
- Moving to a new image is one table, and each example's `compose.yaml` names the same digest of
  the default major.
- The testkit owns what a library would give it: the watchdog, the label that names a
  container's owner, the sweep at each start, and the parsing of the CLI's output, where a
  library would hand back an API's types. Each command it runs is one an operator can type to
  see what it sees.
- A container whose owner and watchdog are both killed outright is left running, its private
  directory with it, until the next start of the testkit sweeps both away.
