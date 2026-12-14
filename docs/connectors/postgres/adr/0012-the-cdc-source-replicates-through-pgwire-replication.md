# ADR 0012: The CDC source replicates through pgwire-replication, on a connection the connector opens

Status: accepted, 2026-12-15.

## Context

The Postgres source reads a table's changes through Postgres's logical replication protocol: a
login with `replication=database`, the replication commands (`IDENTIFY_SYSTEM`,
`TIMELINE_HISTORY`, `CREATE_REPLICATION_SLOT` with an exported snapshot),
`START_REPLICATION … LOGICAL` with `pgoutput`, and standby status updates on a CopyBoth stream.
`tokio-postgres`, which the connector's other connections use, speaks none of it.

The engine's rules for a change source, and the connector's own, set the bar for whatever carries
that protocol:

- the slot's position moves only when the engine tells a cursor, and exactly to it
  ([the engine's ADR 0030](https://github.com/nurt-sh/nurt/blob/70e8eec8cd2bfd256c598263575386738cf699c3/docs/adr/0030-acknowledged-positions.md)),
  so the client reports the flush position it is given and no other;
- a read dropped mid-message leaves the connection usable, or closes it, and never yields wrong
  bytes;
- the source stays bounded in bytes while a consumer holds it back;
- the client dials as the connector dials: TCP with keepalive and a user timeout; TLS through
  rustls with aws-lc-rs and the connector's own `ClientConfig`, with a CA from configuration or
  the system's roots; SCRAM, bound to the TLS session where configured; and no password sent in
  clear or by MD5 unless the configuration allows it;
- no error, `Debug` or log names the host, port, role, password or database;
- `deny.toml` admits it.

`pgwire-replication` is a tokio client of that protocol: Apache-2.0 OR MIT, no `unsafe`, no
`build.rs`, one maintainer, ten releases in 2026. Its version 0.5.0 was measured against Postgres
15 to 19.

It reports exactly the position it is given:

- every standby status update carries that position as write, flush and apply, and the position
  only rises;
- `confirmed_flush_lsn` held the told LSN through keepalives while the stream read on, on every
  major, and none of 137 samples stood past it;
- nothing is sent at close;
- a session given no initial position reports its start as flushed, and the slot moves there on
  its own.

Its reads survive cancellation byte for byte: the consumer's receive is a channel's, and the
worker's socket reads keep a partial message across the reads they drop. The same range was read
calmly and again through a proxy that cut the server's bytes at and inside message boundaries
while the consumer cancelled its own receives: 32,882 records, 1.34 GB, matched byte for byte on
all five majors, through 8,190 cancelled receives and 37,117 status updates sent while a message
stood half-read.

Its gated session runs the replication commands, and plain SQL, on the session that then
streams.

Its channel to the consumer is bounded in events, 8,192 by default, each holding one message of up
to 1 GiB, keepalives among them: on 15 and 18, a consumer that read nothing had all 200 MiB
committed held for it, where a buffer of four events held 2 MiB and left the rest in the socket.

It falls short in seven ways. Its dial, its login and what it names were run on 15 and 18, and
its worker on every major.

- It dials by itself, with its own TLS. That TLS installs ring as the process's default provider;
  trusts a CA file or webpki-roots, never the system's roots; reads a client key from a file only;
  fails `verify-ca` on the very name mismatch it exists to accept; and brings in `webpki-roots`,
  whose licence `deny.toml` does not allow. Built with its default features off and `scram` on, it
  passes `deny.toml`, and has no TLS at all.
- It never binds SCRAM to the TLS session.
- It answers a request for a cleartext password unconditionally.
- Its worker waits for a whole message with no timer while its buffer holds a header, so a slow
  link starves standby feedback past `wal_sender_timeout`: at 2 MB/s and a timeout of 2 s, the
  server ended the session after 3.7 to 4.5 s on every major.
- It sends a raised applied position only once its status interval has passed, so a tell reaches
  the slot up to an interval late.
- It always asks `pgoutput` for logical messages, and one larger than the largest message the
  session takes ends the stream, at the same position on every restart.
- Its configuration's `Debug`, the server messages its errors carry, and the line its worker logs
  as it ends name the role, the database, the host and the port. That line is logged inside the
  crate's task, before the caller can map the error.

Upstream's maintainer agreed to a constructor on a stream the caller opens, which refuses any TLS
mode but none (upstream issue 17).

## Decision

**The transport is `pgwire-replication`, without its TLS.** The connector depends on it with
default features off and `scram` on, so neither ring nor webpki-roots enters the tree.

**The connector opens the connection, and the crate runs the protocol on it.** The connector's
dialer makes the stream as it makes every other:

- TCP with its socket options;
- the SSLRequest;
- rustls with its `ClientConfig`;
- the stream that watches the login and ends it before a password goes out in a way the
  configuration does not allow.

`connect_gated_on_stream` takes that stream. Where SCRAM is bound, it also takes the
`tls-server-end-point` digest of the server's certificate, by the hash of the certificate's
signature algorithm. TLS failures, refused logins and their codes stay the connector's own.

**One module of the source wraps the crate, and nothing else touches it.** It builds the crate's
configuration only to connect, and keeps none of it. It sets every session's:

- initial acknowledged position (`ack_lsn`) to the position the caller holds the slot at, never
  leaving it unset, so that nothing is reported before the engine tells it;
- event buffer to four events, and its largest message to the engine's frame, a larger one
  refused as `limit_exceeded`, so that the crate holds a bounded number of bytes;
- status interval and idle wakeup to a quarter of the session's `wal_sender_timeout`, which `SHOW`
  reads on the gated session before the stream starts, or to 10 s each where it is 0, which
  disables the server's timeout;
- startup options: the settings that shape a value's text, by the one list every session of the
  source is set by ([ADR 0010](0010-key-ranges-carry-their-bounds.md)), with `lc_monetary` left
  to the role's and the database's defaults as every session leaves it, since the stream's text
  is printed under them ([ADR 0016](0016-change-streams-read-pgoutput-s-text.md)), a
  `search_path` of `pg_catalog`, and an `application_name` of its own;
- logical messages: none asked for, as the source reads none.

It double-quotes publication names, since `pgoutput` folds them like identifiers, and checks by
SQL on the gated session that the publication exists before `START_REPLICATION`, since Postgres
18 streams nothing from a missing one, silently, where 15 refuses it. It refuses a slot name
outside Postgres's own alphabet, `[a-z0-9_]{1,63}`, since the crate writes it into
`START_REPLICATION` unquoted. It maps the crate's errors as `connect/errors.rs` maps the
driver's: a server error by its SQLSTATE, with the message kept only for the classes listed
there.

**`committed` reports at once, and waits on the slot.** The hub passes the least position it
holds ([ADR 0015](0015-one-slot-held-at-the-least-of-its-streams.md)) to `update_applied_lsn`,
which sends it in a status update at once, and `committed` returns once `pg_replication_slots`
shows it ([ADR 0014](0014-a-change-stream-resumes-at-its-last-transactions-end.md)).

**The crate comes from `nurt-sh/pgwire-replication`, a fork nurt maintains, with upstream
later.** The connector pins the fork's `main` by commit, and `deny.toml`'s `allow-git` admits the
fork's repository as it admits the engine's; `xtask sources` admits the pin only at a commit on
the fork's `main`, as it does the engine's. A pin move is a commit of its own in this
repository. The fork carries seven patches, each one commit with its own tests, written in
upstream's style so each can be offered as it is:

- (a) `connect_on_stream` and `connect_gated_on_stream`: a session on a stream the caller opens,
  refusing any TLS mode but none, on upstream issue 17's terms;
- (b) SCRAM channel binding: `SCRAM-SHA-256-PLUS` with `tls-server-end-point` where the server
  offers it and a binding is given, and a required binding the server does not offer refused
  before a password is sent;
- (c) a worker that drains only messages wholly buffered, so a message still arriving is read
  under its timers;
- (e) the worker's end logged without its error's text, which the caller gets;
- (f) a raised applied position sent at once, whether the worker waits on its socket or is parked
  behind a full channel;
- (g) logical messages optional, asked for by default as upstream asks for them;
- (h) a configuration whose `Debug` names nothing of the connection, nor `TlsConfig`'s paths.

A fix of the crate's `verify-ca` is not carried: it belongs to the crate's own TLS, which is not
built. No patch is offered upstream until the connector has proven them end to end, and when to
offer them is the owner's decision.

**The fork's layout:**

- **`main` carries the patches, and a branch `upstream` mirrors upstream.** Upstream's changes
  reach `main` by a merge commit, never by a rebase, and `main` refuses force pushes and deletion.
  The connector pins a commit by `rev`, which must stay reachable from a ref for every clean build
  that fetches it: a patch branch rebuilt over each upstream change would strand every commit
  pinned before. A merge keeps the history whole, each patch stays one commit, and
  `upstream..main` shows exactly the patches.
- **An upstream change reaches `main` only by a pull request a person reviews and merges.** A
  daily sync merges upstream into a branch cut from `main`, runs the fork's tests and nurt's
  checks on that merge, and only once they pass opens the pull request, linking the run. It runs
  the checks itself, since a pull request opened with the fork's `GITHUB_TOKEN` starts no
  workflow, and the fork stores no other token: where upstream changes a workflow file, which that
  token cannot push, the sync stops and asks for the merge by hand. Nothing merges by itself, as
  an upstream change no one reviewed is the supply-chain gap the fork closes.
- **The fork publishes nothing.** Upstream's release workflow, which publishes to crates.io on a
  `v*` tag, is deleted on `main` and disabled in the fork's settings, so a tag pushed by hand
  fires nothing, whatever a merge brings back. The fork pushes no tags, and the connector pins by
  commit.
- **Upstream's CI stays as upstream wrote it**, and runs upstream's checks on the patches. nurt's
  own checks run beside it, and the sync calls them: the crate's checks, its clippy and tests in
  the build the connector uses, `scram` alone, the patches' tests against Postgres 15 and 19, and
  `cargo deny` with this repository's `deny.toml`.

## Consequences

- The replication connection is dialed, secured, logged in and classified by the same code as
  every other connection of the connector.
- The crate's TLS is not built: the process gets no default provider from it, and its trust of
  webpki-roots never comes into play. Beside the connector the crate adds nine crates, seven of
  them duplicates at other versions, as it is a generation behind `tokio-postgres` on RustCrypto
  and `rand` and uses `thiserror` 1.
- A slot moves only by the hub's `update_applied_lsn`. The crate's applied position only rises,
  so a position lower than one reported needs a new session; the hub's restart for a stream
  joining below it is such a session.
- A consumer held back stops the crate's worker reading its socket. The session lives on the
  periodic status updates, which carry the last told position, while the status interval is
  shorter than `wal_sender_timeout`: held for 8 s against a timeout of 2 s, a session parked
  behind four events with a 500 ms interval lived on every major, where one with a 10 s interval
  died. A message still arriving is read under the idle wakeup, which sends the same position.
  The server's keepalives fill the crate's channel too, so the hub reads them off.
- The crate hands the decoder Begin and Commit as parsed fields, and every other `pgoutput`
  message raw. It asks for protocol 1 and for no logical messages, so no message
  `pg_logical_emit_message` writes reaches the session, whatever its size. The server sends a
  relation's schema again after a relcache invalidation, as a vacuum or an analyze makes, to the
  session decoding at that moment, so the decoder takes a Relation message at any point.
- nurt carries the patches, and merges each upstream change under them by a reviewed pull
  request; a pin moves only by a commit here, which review holds too. The upstream crate's single
  maintainer is a risk the fork answers: where upstream stops, the fork goes on as the transport.
