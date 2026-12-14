# The Postgres CDC source — implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use
> checkbox (`- [ ]`) syntax for tracking.

**Goal:** A certified change-data-capture source in `nurt-connector-postgres`: each table of a
configured publication is a change stream, read as a snapshot and then as its changes from one
logical replication slot the source's streams share, exactly once through kills, cuts, restarts
and failover, and meeting the repository's testing bar from its first merge to `main`.

**Architecture:** The change streams are a part of the source role, `src/source/changes.rs` and
its modules, beside the queried streams and on the same `config`, `connect` and `types`. The
transport is `pgwire-replication` from our fork, on a stream the connector's own `Dialer` opens,
behind one wrapper module. A stream's snapshot is ranges of its key, read in parallel by binary
`COPY` under a snapshot exported with a slot's consistent point P, each row sequenced (P, 0). Its
changes come from one hub per source, which holds the replication session, decodes `pgoutput`,
hands each stream its own table's changes through a queue bounded in bytes, marks the same
transaction ends for every stream, and reports to Postgres the least of every stream's start and
told cursor, and nothing on its own.

**Tech stack:** Rust (edition 2024), `nurt-connector` from git at the pinned engine commit,
`pgwire-replication` from `nurt-sh/pgwire-replication` at a pinned commit (`default-features =
false, features = ["scram"]`), `tokio-postgres` over rustls, Arrow 59, Postgres 15 to 19 in
containers.

**Spec:** `docs/superpowers/specs/2026-12-03-postgres-connector-design.md`: *The source*, *Change
streams: CDC*, *Spikes that open the CDC plan*, *Slot topology*, *Security*, *Tests*,
*Benchmarks*, *Examples*, *Acceptance*, *Engine gaps*. The four spikes settle what the spec left
to them, and the owner's rulings bind: `.superpowers/sdd/cdc-spikes/decisions.md`,
`transport-report.md`, `exact-pairs-report.md`, `confirmed-position-report.md` and
`hold-back-report.md`. Where a spike and the spec differ, the spike wins; the differences are
listed under [What the spikes change](#what-the-spikes-change). This is plan 3 of 3.

**Base:** `main` after Testing 3 (connectors #51, `test/faults-3`) has merged: its proxy cuts and
holds, `soak:<role>`, `soak/source.rs`, `secrets/valued.rs` and the source's fault modules are
what this plan extends. The engine is pinned at `70e8eec8cd2bfd256c598263575386738cf699c3` when
this is written.

**Read before writing code:** the engine's `AGENTS.md`, `CONTRIBUTING.md` and `STYLE.md`; this
repository's `AGENTS.md`, `CONTRIBUTING.md` (the definition of done, the layout of tests) and
`docs/blueprint.md`; the engine's ADRs 0023 (change streams), 0030 (acknowledged positions), 0031
(continuous runs), 0034 (unreplayable change streams) and 0035 (history); the SDK's
`nurt-connector/src/source.rs`, `emitter.rs`, `change.rs`, `source/plan.rs` and
`testing/source/acks.rs`; and the reference change source,
`nurt-connector-reference/src/changes.rs`, the model of a phased stream.

## Global constraints

Plan 2's constraints hold. These are the ones a change-stream task meets, each binding.

- **No workaround for an engine gap.** A gap is fixed in the engine by a pull request there,
  merged, then the pin moves; a task that meets one stops and reports it.
- **Greenfield.** No protocol-major bump, no upgrade-only code, no compatibility shim.
- **No secret and no part of a connection string** (host, port, database, role, password) in any
  error, log, span, report, record, test output or document, this plan's examples included.
- **Exact.** A value lands as itself or is refused with a typed error. A replication slot moves
  only in `committed`, never past what the engine told, never on its own.
- **Nothing is written to a source database.** With `create_slot: true` the slot is the only
  object the connector creates there. The connector never creates or alters a publication and
  never drops a slot.
- **Statements carry no text the database or the host chose** (engine ADR 0049): identifiers are
  quoted, values bound; a publication's row filter, which is the database's text, is refused, not
  spliced.
- **Postgres 15, 16, 17, 18, 19.** Linux and macOS. A test of a feature of a later major (failover
  slots, 17) skips below it and says why.
- **`#![forbid(unsafe_code)]`**, `STYLE.md`, the vocabulary, no `mod.rs`, tests in
  `<module>/tests.rs`, `#[expect(.., reason = "..")]`, `biased;` in every `select!`.
- **The fork's patches are written in upstream's style**, each one commit with its own tests, so
  each can be offered upstream as it is. None is offered yet: the fork is maintained, upstream
  later, and offering waits for the owner.
- **Coverage floors** 97.12 % of lines, 96.3 % of branches, the package's; no surviving mutant in
  `just mutants-diff`.
- **Docs describe what is**; a comparison with an earlier commit goes in the pull request.
- **One heavy job at a time**, under `nice -n 19`, at 4 threads while the owner is at the laptop.
  Benches start only once the one-minute load has held under 1.0. Every server the testkit
  starts is held to its memory limit.
- **Commits:** Conventional Commits, subjects of at most 72 characters, bodies wrapped at 72,
  ending `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. A refused command is
  reported, never run again another way.

## Branches and pull requests

- **The fork** (`nurt-sh/pgwire-replication`): each of Tasks A2 to A6 is a pull request to the
  fork's `main`.
- **The engine** (`nurt-sh/nurt`): Task B1 is engine PR 7, merged before Task B2 moves the pin.
- **This repository, on `main`:** Tasks A1, B2 and C1 to C4, each a pull request of its own. Each
  is whole on its own: the testkit's replication support, the proxy's and the standby pair are
  tested in the testkit, and the bar's new part binds no connector until one has the module.
- **This repository, on `feat/postgres-cdc`:** Tasks D1 to E11, each a pull request into that
  branch, which is cut from `main` once B2 and C1 to C4 have merged. CI runs on each such pull
  request as on any (`ci.yml` runs on every `pull_request`). Between two tasks, with no task's
  pull request open, the branch is rebased onto a moved `main`. Task E12 lands it on `main` by a
  rebase merge, keeping each task's commits, once `xtask bar` holds Postgres to every requirement
  of the new part with nothing owed, and a branch nightly at every major is green. Until then the
  branch's manifest names in `owes` what the part still lacks, each line removed by the task that
  meets it: the mechanism `CONTRIBUTING.md` gives, used where it cannot reach `main`.
- `just mutants-diff` runs as the last step of every task that adds code, against the branch it
  targets (`just mutants-diff origin/feat/postgres-cdc` for the D and E tasks, and `NURT_BASE`
  set alike for `just commits`).

## Review focus

Inputs the spec implies and a user will meet; each has a test in the task that owns the code.

1. **A publication the spec is silent on:** a column list, a row filter, a `publish` set without
   updates, deletes or truncates, a partitioned table published without
   `publish_via_partition_root`, a mixed-case name, a missing one, which Postgres 18 streams
   nothing from silently. Each is read exactly as published or refused by `connect` and `check`
   with a typed `Config` error naming it (Task D2).
2. **A commit at exactly P, and transactions straddling it.** In the snapshot iff
   `commit_lsn < P`; one committed at P is streamed and applied, never dropped (Tasks D4, E3).
3. **The slot moved, dropped, invalidated or held between two reads,** and a long-running or
   prepared transaction delaying a slot's creation. Each is refused with its code
   (`retention_lost`, `slot_active`, the transient refusal of a read from before the slot,
   `slot_creation_waiting` naming what it waits for), never a silent start elsewhere, and no slot
   or walsender is left behind (Tasks D4, D8).
4. **A published table changed under a running stream:** a column added, dropped or retyped, a
   Relation message sent again after an `ANALYZE`, the table dropped from the publication. The
   next batch carries the new schema, a relation sent again changes nothing, and a table no longer
   published is refused at the next plan (Tasks D3, D7, D8).
5. **TOAST:** an update that leaves a toasted column untouched lands as a partial update with the
   column flagged unchanged; the same with a changed key is refused as `key_change_incomplete`;
   under replica identity `FULL` the value is taken from the old row (Tasks D3, D7).

## File structure

```text
crates/nurt-connector-postgres/src/
  connect.rs                     (extended) Dialer::opened: the socket, TLS and login watch alone
  connect/binding.rs             tls-server-end-point of the server's certificate
  source.rs                      (extended) both kinds of stream; `acknowledged`
  source/config.rs               (extended) publication, slot, create_slot
  source/changes.rs              ChangeStream: ReadStream; the part's own types
  source/changes/lsn.rs          Lsn, Sequence
  source/changes/cursor.rs       ChangeCursor
  source/changes/replication.rs  the one wrapper of pgwire-replication
  source/changes/published.rs    the publication's tables, columns and identities; check
  source/changes/decode.rs       pgoutput messages to change rows
  source/changes/decode/text.rs  a value's text to its Arrow value, by its Reading
  source/changes/slot.rs         the slot: its checks, its position, its creation
  source/changes/pairs.rs        snapshots exported with their consistent points
  source/changes/snapshot.rs     the snapshot phase: plan and read
  source/changes/hub.rs          one replication session, its subscribers, holds and tells
  types/read.rs                  (extended) the readings of a change stream
  bin/nurt-connector-postgres-certify.rs  (extended) the acknowledging source factory
crates/nurt-connector-postgres/tests/it/
  source/changes.rs, source/changes/*.rs   the part's own tests, `cancel` and `drawn` among them
  faults/source/changes.rs, faults/source/changes/*.rs
  soak/source/changes.rs
  certify.rs, wire.rs, secrets.rs          (extended)
crates/nurt-connector-postgres/benches/changes.rs
crates/connectors-testkit/src/postgres/  (extended) logical servers, crash, the standby pair, proxy
fuzz/fuzz_targets/postgres/pgoutput.rs, binding.rs   (state.rs extended)
examples/postgres/replicate/
docs/connectors/postgres/source.md, types.md, README.md, perf/changes.md
docs/connectors/postgres/adr/0012-… to 0016-…
xtask/src/bar.rs                 (extended) the part of a source that reads changes
```

---

## Phase A — the decisions, and the fork

### Task A1: The decision records

Four records the spikes drafted land as accepted, on `main`, numbered after the repository's
last, 0011, in the connector's own `docs/connectors/postgres/adr/` (connectors #42 moved them
there; the drafts still say `docs/adr/`). No test reads `adr/`, so this runs only the
repository's checks.

**Files:**
- Create: `docs/connectors/postgres/adr/0012-the-cdc-source-replicates-through-pgwire-replication.md`,
  `0013-a-snapshot-row-is-sequenced-at-its-consistent-point.md`,
  `0014-a-change-stream-resumes-at-its-last-transactions-end.md`,
  `0015-one-slot-held-at-the-least-of-its-streams.md`
- Modify: `docs/blueprint.md` row 12 (the records it owes)

- [ ] **Step 1: ADR 0012** from the draft in `transport-report.md`, changed as `decisions.md`
  says: the crate comes from `nurt-sh/pgwire-replication`, **maintained by us, upstream later**,
  pinned by commit and admitted by `deny.toml`'s `allow-git`; its patches are (a) a connection on
  a caller's stream, (b) SCRAM channel binding, (c) a worker that drains only whole messages and
  (e) a log line without the error's text, the draft's list having left (e) out. Drop "the pin
  moves to a release as each change lands" and "each change is offered upstream; issue 17 is
  accepted in principle" as plans; keep only, as a fact of upstream's, that its maintainer
  agreed to (a) in issue 17. Add the fork's layout as Task A2 decides it.
- [ ] **Step 2: ADR 0013** from `exact-pairs-report.md`'s draft, with one change: a permanent slot
  a failed creation left behind is not dropped. It is the slot, whoever made it: a pair taken
  beside it starts every stream at or after its position, so it loses nothing, and nothing records
  who made a slot. The creation's two limits are both the configuration's `timeouts.lock`
  (Task D4).
- [ ] **Step 3: ADR 0014** from `confirmed-position-report.md`'s draft, as written.
- [ ] **Step 4: ADR 0015**, the shared slot: one slot a source configuration, which its change
  streams share; the hub reports the least of every planned stream's start and every joined
  stream's told cursor, so the slot is never ahead of any stream and may stand behind one (spec,
  *Slot topology*); it rests on the engine planning every stream of an attempt before telling any
  (`hold-back-report.md`, question 1) and on a lost source being started again only by `check`
  and `discover` (D78, Task B1); after a crash on any major, or any restart on 15 and 16, the slot
  stands behind the cursor last told, never ahead (D76); a pipeline follows at most
  `resources.partitions − 1` change streams, refused at its start (D75).
- [ ] **Step 5:** blueprint row 12: move these four from owed to done. Commit
  `docs(postgres): record the CDC spikes' decisions`.

### Task A2: The fork's layout and CI

In `nurt-sh/pgwire-replication`, whose `main` is upstream's `2b6f49034` and holds upstream's
`ci.yml` and `release.yml`.

**Decisions this task carries out:**
- **`main` carries our patches; a branch `upstream` mirrors upstream.** Upstream's changes reach
  `main` by a merge commit, never by a rebase, and `main` refuses force pushes and deletion. The
  reason: the connector pins a commit by `rev`, and a pinned commit must stay reachable from a
  ref for every clean build that fetches it; a patch branch rebuilt over each upstream change
  would strand every commit pinned before. A merge keeps history whole, and each patch stays one
  commit, offered upstream later as it is. `upstream..main` shows exactly our patches.
- **`release.yml` goes.** It publishes to crates.io on a `v*` tag; the fork publishes nothing and
  the connector pins by commit. The file is deleted on `main`, and the workflow is disabled in
  the fork's settings too, so that a tag pushed by hand fires nothing whatever a merge brings.
  The fork pushes no tags.
- **`ci.yml` stays upstream's**, running upstream's checks on our patches.

**Files (in the fork):**
- Delete: `.github/workflows/release.yml`
- Create: `.github/workflows/nurt.yml` (our checks, callable), `.github/workflows/sync.yml`
  (upstream, daily), `NURT.md` (what the fork is, its layout, how a pin moves)

- [ ] **Step 1:** Protect `main` (no force push, no deletion, changes by pull request). Create
  `upstream` at `2b6f49034`. Disable the `Release` workflow (`gh workflow disable`).
- [ ] **Step 2: `nurt.yml`**, `on: [pull_request, workflow_call]`, actions pinned by SHA as this
  repository pins them: `cargo fmt --check`; clippy and the crate's tests with
  `--no-default-features --features scram`, the build the connector uses; our patches'
  integration tests (Tasks A3 to A6) against Postgres 15 and 19 started by the container CLI with
  `wal_level=logical`, images by the digests the testkit names; `cargo deny check` with this
  repository's `deny.toml`, fetched from `main` at run time. A job that builds this repository's
  replication tests against the candidate commit joins in Task E12.
- [ ] **Step 3: `sync.yml`**, daily and on dispatch, from `main` (scheduled workflows run only
  from the default branch): fetch upstream's default branch; where it moved, fast-forward
  `upstream`, merge it into a branch `sync/upstream` cut from `main`, call `nurt.yml` on that
  branch, and open or update a pull request to `main` with the result. Where upstream's change
  touches `.github/workflows/`, the job stops with a failure saying a person merges it by hand:
  `GITHUB_TOKEN` cannot push a change to a workflow, and the fork stores no other token
  ([Open questions](#open-questions-for-the-owner)). A scheduled workflow GitHub disables after
  60 days of a quiet repository is re-enabled from the fork's Actions page; `NURT.md` says so.
- [ ] **Step 4: `NURT.md`:** the fork is maintained by nurt, upstream later; the branches; that
  the connector pins `main` by commit and a pin move is a commit of its own in nurt-connectors;
  that no patch is offered upstream without the owner.
- [ ] **Step 5:** Open the pull request; dispatch `sync.yml` once, which finds upstream unmoved and
  does nothing; merge.

### Tasks A3 to A6: The four patches

Each is a pull request to the fork's `main`, one commit of the patch and its tests, in upstream's
style, after the transport report's patched copy (`spike-transport/vendor/pgwire-replication`,
diff +153 −15), which proved each against Postgres 15 and 18. Each test that needs a server runs
in `nurt.yml`'s integration job, and skips where its variable names no server.

**Task A3: (a) connect on a caller's stream** (~50 lines, `tokio_client.rs`).
- Produces: `ReplicationClient::connect_on_stream<S>(stream: S, config: ReplicationConfig)` and
  `connect_gated_on_stream`, `S: AsyncRead + AsyncWrite + Unpin + Send + 'static`, refusing any
  `TlsConfig` mode but `Disable` (issue 17's terms); the crate sends its startup message on the
  stream as given, with the startup options the configuration holds.
- [ ] Failing tests: `a_gated_session_runs_on_a_stream_it_was_given` (a TCP stream the test opens:
  `IDENTIFY_SYSTEM` answers); `a_stream_with_a_tls_mode_is_refused` (no I/O happens);
  `a_session_on_a_given_stream_streams_from_a_slot` (create a temporary slot, start, one insert
  arrives). Run; they fail to compile. Implement; run; pass. Commit
  `feat: connect on a stream the caller opens`.

**Task A4: (b) SCRAM channel binding** (~70 lines, `auth/scram.rs`, `config.rs`, `worker.rs`).
- Produces: `ChannelBinding { tls_server_end_point: Vec<u8>, required: bool }` on
  `ReplicationConfig`; the client offers `SCRAM-SHA-256-PLUS` with the gs2 header
  `p=tls-server-end-point,,` where the server offers it and a binding is given; refuses, before
  sending a password, a required binding the server does not offer.
- [ ] Failing tests: unit tests of the client-first and client-final messages with and without a
  binding (`c=` is the base64 of the gs2 header and the digest); integration, over TLS the test
  opens with rustls on a CA it makes: `a_bound_login_with_binding_required_streams`,
  `a_wrong_digest_is_refused_by_the_server`, `binding_required_over_plaintext_is_refused`. Run;
  fail. Implement; run; pass. Commit `feat: bind SCRAM to the TLS session`.

**Task A5: (c) drain only whole messages** (25 lines, `framing.rs` +22, `worker.rs` +3).
- Produces: `MessageReader::completes_from(&self) -> bool`; the drain phase reads only messages
  wholly buffered, so a message still arriving is read under the wait phase's timers.
- [ ] Failing tests: unit tests of `completes_from` at every cut of a buffered message;
  integration `a_slow_link_keeps_feedback_flowing`: 10 MB of wide rows through a proxy in the
  test that forwards 8 KiB every 4 ms, `wal_sender_timeout` 2 s on the session, status interval
  and idle wakeup 100 ms: the session lives, and the longest gap between status updates is under
  the timeout. Run on the unpatched code; it ends in `EOF` (spike 1's `starve`). Implement; run;
  pass. Commit `fix: drain only messages wholly buffered`.

**Task A6: (e) log without the error's text** (5 lines, `tokio_client.rs:170`).
- [ ] Failing test: `a_failed_worker_logs_no_error_text`: a subscriber captures every event of
  target `pgwire_replication`; a session refused for a missing database whose name is a canary
  logs nothing holding the canary. Run; fail. Log the termination without `{e}`; the caller gets
  the error. Run; pass. Commit `fix: log a worker's end without its error's text`.

---

## Phase B — the engine, and the pin

### Task B1: Engine PR 7, what change streams need

On `nurt-sh/nurt`, from its `main`, one pull request of a commit an item, each with its RED test,
its docs and the engine's `just checks`; mutants and the branch's simulation nightly before the
merge, as the engine's pull requests run them.

What plan 3 closes, and why each cannot wait:

| Item | The change | Why now |
|---|---|---|
| D78 | A lost source is started again only by `check` and `discover`, the calls an attempt begins with; `plan`, `read` and `committed` on a spent connection fail `connector_lost`, transient (`nurt-host/src/supervise/source.rs`) | A respawned hub would otherwise hear some streams' plans and tells and not others', and could move the shared slot past a stream it never heard (`hold-back-report.md`, question 2). The hub relies on it (Task D6) |
| D75 | Admission at launch: in a run that follows its source, each stream read as changes takes one followed place in `spawn_partitions`, so a pipeline of more change streams than `resources.partitions − 1` is refused at its start, `partitions_too_few` (`nurt-engine/src/attempt.rs`) | Today it is admitted, holds the slot back while its `changes` partitions wait unread, and fails a re-plan interval later. Engine-pr-plan ruling 5 left the choice to this plan: admission, not a documented limit |
| D76 | ADR 0030 and `S-ACK`'s docs say what holds: a position is never ahead of what was told, and exact while the source runs | A Postgres slot stands behind its last told cursor after a crash, or after any restart on 15 and 16; the record and the guide must not promise more |
| D139 (new) | A stream declares that it tells where it stands, `StreamSpec::with_acknowledged(bool)`; `S-ACK` takes the first stream read as changes, else incrementally, that declares it, and is inapplicable where none does | `ACKNOWLEDGES` is the connector's, and `S-ACK` falls back to an incremental stream (`testing/source/acks.rs:43`): the Postgres source, acknowledging for its change streams, would fail `S-ACK` on its queried certification, whose cursor-column stream keeps no position. Tuning the fixture instead is forbidden |
| D138 (new) | `Emitter::behind` takes a lag in records or in bytes, either optional, beside the headroom (`SourceEvent::Behind`) | A slot's lag is bytes of WAL; a source that cannot count records would have to invent a count |

What waits, and why: **D77** (an attempt on `plan`): the hub rebuilds what it holds from each
plan it hears, and D78 closes the window that made an attempt boundary necessary; it may land
later as hardening. **D44** (a plan's share of the partition limit): a snapshot splits as the
queried planner does, within its own maximum. **D70, D66, D72** (PR 6: the re-plan interval and
read events): no change-stream test waits on a re-plan once D75 refuses at the start, and every
fault aim below is a statement the testkit's proxy holds or a row of Postgres's catalogs.
**D122, D123, D81** (PR 5's test drivers): the change stream's cancellation and drawn tests use
`Drain` as the queried source's do.

- [ ] **Step 1:** Write the brief from this table and `hold-back-report.md`, then the PR, commit by
  commit, each with its RED.
- [ ] **Step 2:** Merge once CI, mutants and the branch simulation nightly are green.

### Task B2: The pin move to engine PR 7

**Files:** `Cargo.toml`, `examples/rust/Cargo.toml`, `STYLE.md`, every
`nurt-sh/nurt/blob/<commit>` link, the examples index's `--rev`, the three lockfiles; the
queried source's certification assertions.

- [ ] **Step 1:** Move the pin as `CONTRIBUTING.md` says, in one commit; `just lock`.
- [ ] **Step 2:** The queried source's streams declare no acknowledgment. Its expected report in
  `tests/it/certify.rs` and `wire.rs` names `S-ACK` inapplicable for the reason D139 gives, the
  report observed first and the assertion written to it.
- [ ] **Step 3:** The fault test of the killed shipped binary still converges: under D78 the
  attempt fails and the next one starts the binary again. `just ready` on 18 and on 15. Commit
  `build: move the engine pin to <commit>, adopting nurt#<n>`.

---

## Phase C — the testkit and the bar, on `main`

### Task C1: Servers that replicate

The testkit's servers have no `wal_level=logical` today, the default ten slots and senders face
24 tests at once, and a test database cannot be dropped while a logical slot of it exists, which
`DROP DATABASE … WITH (FORCE)` refuses. Testing 4's standby and liveness work build on this too.

**Files:**
- Modify: `crates/connectors-testkit/src/postgres/container.rs` (settings),
  `crates/connectors-testkit/src/postgres/dropping.rs`, `src/postgres/database.rs`,
  `src/postgres.rs`, `src/bench.rs`, `scripts/postgres/untested-in-server.txt` if a phrase is
  new
- Test: `crates/connectors-testkit/tests/it/postgres.rs`

**Interfaces:**
- Produces:
  ```rust
  impl Database {
      /// This database's role, given the `REPLICATION` attribute, which a change stream's role
      /// needs and a queried read's does not.
      pub async fn replicating(&self) -> Self;
  }
  impl Postgres {
      /// Stops the server at once, as a crash does (an immediate shutdown), and starts it again,
      /// keeping its data; panics where it is not restartable.
      pub async fn crash(&self);
  }
  ```
- Every test server runs with `wal_level=logical`, `max_replication_slots=128` and
  `max_wal_senders=128`: the server group runs 24 tests at once, a change-stream test holds at
  most three senders and two slots, and certification spawns a few more. Walsenders do not count
  against `max_connections` from Postgres 12 on. The bench's settings gain `wal_level=logical`
  only for the server the change bench starts (`Purpose::Bench` keeps its settings, so the two
  papers already written stay comparable).

- [ ] **Step 1: Failing tests:** `every_server_decodes_logically` (`SHOW wal_level` is `logical`,
  and a temporary logical slot is made and dropped by a role `replicating` gave the attribute);
  `a_database_with_a_logical_slot_is_dropped` (a permanent slot made, held active by a session,
  and the database dropped with its clone: no database and no slot left);
  `a_crash_leaves_a_slot_where_it_was_last_saved` (a slot told past its creation, then `crash`:
  it reads back at its creation's position, as spike 3 found; the server answers again).
- [ ] **Step 2:** Run; they fail.
- [ ] **Step 3: Implement.** The settings above. `Dropping` ends each walsender of the database
  and drops its slots (`pg_drop_replication_slot` of each `pg_replication_slots` row whose
  `database` is it) before the `DROP DATABASE`. `crash` signals the postmaster `QUIT` through the
  runtime and starts the container again, as `restart` does after its stop.
- [ ] **Step 4:** Run; pass. `just test testkit`, `just untested-check`.
- [ ] **Step 5:** Commit `test(testkit): servers that decode logically, and a crash`.

### Task C2: The proxy for replication, and for TLS

The proxy reads the protocol in the clear and knows `COPY` out and in, but not a replication
session's `CopyBoth`, and it declines TLS.

**Files:**
- Modify: `crates/connectors-testkit/src/postgres/proxy.rs`, `proxy/hold.rs`, `proxy/cut.rs`
- Create: `crates/connectors-testkit/src/postgres/proxy/feedback.rs`
- Test: `crates/connectors-testkit/tests/it/proxy.rs`

**Interfaces:**
- Produces:
  ```rust
  impl Proxy {
      /// A proxy that forwards each connection's bytes unread, TLS included, which only
      /// `cut_now`, `cut_after` and `stall` act on.
      pub async fn raw(database: &Database) -> Self;
      /// Holds the next simple query whose SQL starts with `sql` before the server sees it, as
      /// `CREATE_REPLICATION_SLOT`, `START_REPLICATION` or a snapshot read's `BEGIN`.
      pub fn hold_query(&self, sql: &'static str) -> Held;
      /// Cuts the next replication session once its server has sent `bytes` of WAL data, which
      /// falls inside a transaction where `bytes` does.
      pub fn cut_after(&self, bytes: usize) -> Armed;
      /// The flush position of every standby status update each session's client sent, in order.
      pub fn feedback(&self) -> Vec<u64>;
  }
  ```
- `backend` knows `CopyBothResponse` (`W`); in a session in `CopyBoth`, a client's `CopyData`
  that holds a standby status update (`r`) is recorded, its flush position read big-endian at
  offset 9 of the update.

- [ ] **Step 1: Failing tests,** each against a server of C1: `a_held_start_reaches_the_server_
  once_released` (a replication session's `START_REPLICATION` held: the slot is inactive until
  released); `the_feedback_a_session_sends_is_recorded` (a session told two positions: both
  recorded, in order); `a_session_cut_mid_transaction_ends` (a transaction of 4 MiB of wide rows,
  `cut_after(1 MiB)`: the client's next receive fails, the walsender is gone);
  `a_raw_proxy_carries_tls_and_cuts_it` (a TLS session through `raw` logs in with `verify-full`,
  and `cut_now` ends it mid-query).
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass.
- [ ] **Step 5:** Commit `test(testkit): hold, cut and hear a replication session`.

### Task C3: A standby pair

A primary and a streaming physical standby, for failover. Testing 4 takes it for the queried
source's recovery conflicts and the destination's promotion.

**Files:**
- Create: `crates/connectors-testkit/src/postgres/standby.rs`
- Modify: `src/postgres.rs`, `src/postgres/container.rs` (a network the two share, a physical
  replication line in `pg_hba.conf`), `scripts/postgres/server.sh` if its log reader must read
  two servers
- Test: `crates/connectors-testkit/tests/it/standby.rs`

**Interfaces:**
- Produces:
  ```rust
  /// A primary and a standby that streams from it, each in a container of its own, on a network
  /// of their own; both removed with it, or when the process that started them ends.
  pub struct StandbyPair { .. }
  impl StandbyPair {
      /// A pair at the major `NURT_POSTGRES_VERSION` names; from 17, the standby synchronizes the
      /// primary's failover slots (`sync_replication_slots`), and the primary waits for the
      /// standby before sending a logical walsender's changes past it
      /// (`synchronized_standby_slots`); `None` where no server can run.
      pub async fn started() -> Option<Self>;
      pub fn primary(&self) -> &Postgres;
      pub fn standby(&self) -> &Postgres;
      /// Promotes the standby, stops the primary, and returns once the standby takes writes.
      pub async fn promote(&self);
  }
  ```
- The standby is made by `pg_basebackup` from the primary through a physical slot, with
  `hot_standby_feedback` on.

- [ ] **Step 1: Failing tests:** `a_standby_follows_its_primary` (a row committed on the primary is
  read on the standby); `a_promoted_standby_takes_writes`; on 17 and later,
  `a_failover_slot_is_on_the_promoted_standby` (a logical slot made with `failover`, told a
  position: after `promote` it exists on the new primary, at or behind that position, never
  ahead).
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass, at 15 and 19.
- [ ] **Step 5:** Commit `test(testkit): a primary and a standby that can be promoted`.

### Task C4: The bar's part for a source that reads changes

`xtask bar` knows two roles by their modules, and the source role's requirements are met by its
queried streams' files: a change source would pass with no test of its own. A source's change
streams become a part the bar holds to its own tests, found by convention as roles are, by its
module, `src/source/changes.rs`, never by a connector's name. MySQL's, Oracle's and MongoDB's
change sources take the same module and the same requirements.

**Files:**
- Modify: `xtask/src/bar.rs`, `xtask/src/bar/tests.rs`, `CONTRIBUTING.md` (the definition of done
  and the layout of tests), `docs/blueprint.md` (the part, for a later connector)

**Interfaces:**
- Produces: where a connector has `src/source/changes.rs`, four requirements beside its roles':
  | Id | Met by |
  |---|---|
  | `tests:changes` | `tests/it/source/changes.rs` |
  | `faults:changes` | `tests/it/faults/source/changes.rs` |
  | `soak:changes` | `tests/it/soak/source/changes.rs`, with `soak` declared |
  | `cancel:changes` | a `cancel.rs` beneath a `tests` module of `src/source/changes/`, or in `tests/it/source/changes/` |
- What else the bar binds for the part it binds already, by the files a change source adds: its
  fuzz targets' `seeds:` and `options:`, and its bench's `paper:`.

- [ ] **Step 1: Failing tests** in `bar/tests.rs`, on fixtures: `a_source_that_reads_changes_needs_
  their_own_tests` (a fixture with the module and none of the four files: four unmet, each named);
  `each_requirement_of_the_changes_part_is_met_by_its_file`; `a_source_without_the_module_owes_
  nothing_of_the_part`; `owes_may_name_a_requirement_of_the_part`.
- [ ] **Step 2:** Run (`cargo test -p xtask bar`); fail. **Step 3:** Implement. **Step 4:** Run;
  pass; `just bar` says Postgres meets the bar, as `main` has no `src/source/changes.rs`.
- [ ] **Step 5:** `CONTRIBUTING.md`: the part in the definition of done (lines 7, 17 and 18 name it
  beside each role) and in *Integration tests* (`source::changes::`, `faults::source::changes::`,
  `soak::source::changes::`). Commit `build: hold a source's change streams to the bar`.

---

## Phase D — the change source, on `feat/postgres-cdc`

Cut `feat/postgres-cdc` from `main` once B2 and C1 to C4 have merged. Its first commit adds
`src/source/changes.rs` with nothing in it but its module doc, and names in the manifest's `owes`
the four ids of the part with the task that meets each, so that `just lint` holds from the first
task on.

### Task D1: The transport

**Files:**
- Modify: `Cargo.toml` (the workspace's `pgwire-replication`, by `rev`, `default-features =
  false, features = ["scram"]`), `crates/nurt-connector-postgres/Cargo.toml`, `deny.toml`
  (`allow-git` admits `https://github.com/nurt-sh/pgwire-replication`, with why), the three
  lockfiles, `src/connect.rs`
- Create: `src/connect/binding.rs`, `src/source/changes/lsn.rs`,
  `src/source/changes/replication.rs`, their tests; `fuzz/fuzz_targets/postgres/binding.rs`,
  its `.options` and seeds
- Test: `src/source/changes/replication/tests/server.rs`

**Interfaces:**
- Produces:
  ```rust
  // connect.rs
  /// A stream to the server, made as every connection's is: the socket and its options, the
  /// SSLRequest, TLS through the connector's own `ClientConfig`, and the watch that ends a login
  /// the configuration does not allow; before any login.
  pub(crate) struct Opened { pub stream: Box<dyn Duplex>, pub binding: Option<EndPoint> }
  /// What a protocol runs over: `AsyncRead + AsyncWrite + Unpin + Send`, plain or TLS.
  pub(crate) trait Duplex: AsyncRead + AsyncWrite + Unpin + Send {}
  impl Dialer { pub(crate) async fn opened(&self) -> Result<Opened>; }
  // connect/binding.rs
  /// The `tls-server-end-point` digest of the server's certificate, by the hash its signature
  /// algorithm names (SHA-256 for MD5 and SHA-1).
  pub(crate) struct EndPoint(Vec<u8>);
  pub(crate) fn end_point(certificate: &[u8]) -> Result<EndPoint>;
  // source/changes/lsn.rs
  /// A position in the server's write-ahead log, compared as a number; printed `X/Y` in
  /// upper-case hexadecimal, read with or without the zero padding Postgres 19 prints.
  #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
  pub(crate) struct Lsn(u64);   // FromStr, Display, serde as its text
  /// A change's place: its transaction's commit LSN, then its ordinal from 1; a snapshot row's:
  /// its pair's consistent point, then 0. Sixteen bytes, big-endian, as `SEQ_COLUMN` holds.
  pub(crate) struct Sequence { .. }
  impl Sequence {
      pub(crate) const fn change(commit: Lsn, ordinal: NonZeroU64) -> Self;
      pub(crate) const fn snapshot(point: Lsn) -> Self;
      pub(crate) fn to_bytes(self) -> [u8; 16];
  }
  // source/changes/replication.rs: the one module that names pgwire-replication
  pub(crate) struct SlotName(String);        // FromStr: [a-z0-9_]{1,63}, else `slot_name_invalid`
  pub(crate) struct Publication(String);     // sent double-quoted, as pgoutput folds names
  /// A replication session, logged in, before it streams; its `Debug` names nothing of the
  /// connection.
  pub(crate) struct Gated { .. }
  impl Gated {
      pub(crate) async fn open(dialer: &Dialer, purpose: &Replicating) -> Result<Self>;
      /// The session's backend, read before any command, which the slot's `active_pid` names.
      pub(crate) fn pid(&self) -> u32;
      pub(crate) async fn identify(&mut self) -> Result<Identity>;   // { timeline, xlogpos: Lsn }
      pub(crate) async fn create(&mut self, slot: &SlotName, creation: Creation) -> Result<Created>;
      pub(crate) async fn start(self, slot: &SlotName, publication: &Publication, from: Lsn,
          acknowledged: Lsn) -> Result<Streaming>;
  }
  pub(crate) enum Creation { Permanent { export: bool, failover: bool }, Temporary }
  pub(crate) struct Created { pub point: Lsn, pub snapshot: Option<String> }
  pub(crate) struct Streaming { .. }
  impl Streaming {
      pub(crate) async fn next(&mut self) -> Result<Event>;  // cancel-safe
      pub(crate) fn tell(&self, at: Lsn);                     // the crate's update_applied_lsn
      pub(crate) async fn stop(self) -> Result<()>;
  }
  pub(crate) enum Event {
      Begin { commit: Lsn, time: i64 },   // Begin's final_lsn, and its commit time in µs, UTC
      Commit { end: Lsn },
      Message(Bytes),                      // R, Y, O, I, U, D, T as pgoutput sends them
      Keepalive { end: Lsn },
  }
  ```
- `Replicating` is the session's purpose: `application_name` `nurt-postgres-changes`, and startup
  options pinning `TimeZone` `UTC`, `DateStyle` `ISO`, `IntervalStyle` `iso_8601`,
  `extra_float_digits` `3` and `lc_monetary` `C`, so `pgoutput`'s text of every value is the
  text the snapshot reads under the source's session settings; and, for a creating session,
  `lock_timeout` at `timeouts.lock`.
- The wrapper sets every session's `ack_lsn` to the position the caller passes, never leaving it
  unset; an event buffer of 4; a largest message of the engine's frame; a status interval and an
  idle wakeup of a quarter of `wal_sender_timeout`, read by `SHOW` on the gated session; it never
  formats the crate's configuration, and maps the crate's errors by their `SQLSTATE` through
  `connect/errors.rs`, keeping Postgres's text only for the classes listed there. A publication
  is checked to exist by SQL on the gated session before `START_REPLICATION`, as Postgres 18
  streams nothing from a missing one.

- [ ] **Step 1: Failing unit tests and properties:** `lsn` parses and prints every `u64` back to
  itself, reads `0/02B7BB50` and `0/2B7BB50` alike, refuses anything else; `Sequence` orders as
  its bytes; `slot_names_outside_postgres_s_alphabet_are_refused`; `end_point` of certificates
  `rcgen` signs with each algorithm is the digest by the right hash.
- [ ] **Step 2: Failing server tests**, each on every major: `a_temporary_slot_exports_a_snapshot_
  another_session_imports`; `a_session_never_moves_the_slot_on_its_own` (a session started ahead
  of the slot with `acknowledged` at the slot's position, reading 12 s while a writer commits: the
  slot never moves, and the proxy's `feedback` holds only that position);
  `a_told_position_is_the_slot_s` (told X: the slot shows X within one status interval, and no
  update the proxy recorded is past X); `a_mixed_case_publication_streams` and
  `a_missing_publication_is_refused_on_every_major` (`publication_missing`);
  `a_held_back_session_lives_past_wal_sender_timeout` (`wal_sender_timeout` 2 s for the role, no
  receive for 8 s: the session lives, then delivers every row in order); `a_login_the_
  configuration_does_not_allow_ends_before_the_password` (a role of the testkit's password group:
  `login_method_refused`, and the proxy saw no password message); `a_bound_login_streams_over_
  tls` (`verify-full`, `channel_binding: require`); `a_refused_login_names_nothing_of_the_
  connection` (a wrong password and a missing database, each a canary: no canary in the error,
  its causes or any event the test's subscriber hears).
- [ ] **Step 3:** Run; fail. **Step 4: Implement.** Move the pin to the fork's `main` after Task A6;
  `just lock`. **Step 5:** Run; pass.
- [ ] **Step 6: The fuzz target `postgres_binding`:** any bytes as a certificate give an
  `EndPoint` or a typed refusal, never a panic; seeds are certificates of each algorithm and
  their truncations; options set `-malloc_limit_mb`; `fuzz` in the manifest names it.
- [ ] **Step 7:** `just lint`, the tests, `just fuzz-check`, `just mutants-diff`; commit
  `feat(postgres): open a replication session as every connection opens`.

### Task D2: The configuration, discovery and `check`

**Files:**
- Modify: `src/source/config.rs`, `src/source.rs`, `src/source/catalog.rs` (a published table is
  no queried stream), `src/types/read.rs`, `fuzz/seeds/postgres/config/`
- Modify: `src/source/changes.rs` (the spec of a change stream)
- Create: `src/source/changes/published.rs`, its tests
- Test: `src/source/changes/published/tests/server.rs`, `tests/it/source/changes.rs`

**Interfaces:**
- Produces:
  ```rust
  pub struct PostgresSourceConfig {
      // … as now, and:
      /// The publication whose tables are read as change streams; none where absent, and every
      /// table is a queried stream.
      pub publication: Option<String>,
      /// The logical replication slot the change streams share, which the publication needs.
      pub slot: Option<String>,
      /// Whether the source creates the slot where it does not exist; false by default.
      #[serde(default)] pub create_slot: bool,
  }
  /// A table of the publication, as discovery found it.
  pub(crate) struct Published {
      pub table: Table,                 // its published columns only, in attnum order
      pub identity: Identity,           // Key (the primary key) or Full
  }
  pub(crate) async fn published(tx: &Transaction<'_>, config: &PostgresSourceConfig)
      -> Result<Vec<Published>>;
  pub(crate) async fn holds(tx: &Transaction<'_>, published: &[&Published]) -> Result<()>;
  pub(crate) struct ChangeStream { published: Arc<Published>, .. }
  impl ReadStream<PostgresSource> for ChangeStream { type Cursor = ChangeCursor; .. }
  /// The column of a change stream that holds when its row's version began: a change's
  /// transaction's commit time, or a snapshot row's pair's time.
  pub(crate) const COMMITTED_AT: &str = "_pg_committed_at";
  ```
- A change stream's spec: its published columns, each by the type table's reading for change
  streams (below), then `_pg_committed_at` (`timestamp(Microsecond, UTC)`, not null); its primary
  key; read mode `Cdc` alone; `Checkpointing::OnDemand`; not replayable; change time
  `_pg_committed_at`; acknowledged (D139).
- **The type table for change streams** is the queried one but for two rows: arrays and
  composites, which a queried read lands as JSON through `to_json`, land as `utf8`, their exact
  Postgres text, read `::text` in the snapshot and taken as `pgoutput` sends them in the changes.
  The reason: a stream's snapshot rows and its changes must land the same value, `pgoutput`
  protocol 1 sends text, and `to_json`'s forms of every element type, a type's own cast to `json`
  among them, would have to be written again in the decoder
  ([Open questions](#open-questions-for-the-owner)). `types::read` gives
  `reading_of_change(column, as_text) -> Reading`.
- **What `connect` refuses,** each a `Config` error naming the publication, the table or the
  column, quoting no value, with the fix as its hint: `slot` without `publication` or the other
  way round; a slot name outside `[a-z0-9_]{1,63}` (`slot_name_invalid`); a publication that does
  not exist (`publication_missing`); one that does not publish inserts, updates, deletes and
  truncates alike (`publication_incomplete`: dropping them is the pipeline's `deletes` and
  `on_truncate`, which count what they drop, never the publication's, which drops them silently);
  a published table with a row filter (`publication_filtered`: the filter is the database's text,
  which no statement here may carry); a published partitioned table without
  `publish_via_partition_root` (`publication_not_via_root`); a table without a primary key whose
  replica identity is not `FULL`, or with one whose identity is neither its key nor `FULL`
  (`replica_identity_unusable`); a published table with a column named `_pg_committed_at`
  (`column_reserved`); a published table `tables` gives a `cursor` (`cursor_on_change_stream`);
  a server not at `wal_level` `logical` (`wal_level_not_logical`); a server in recovery
  (`server_in_recovery`: a change stream reads a primary in this round). A column list is read
  as published: the stream holds those columns, and the snapshot reads them alone; a generated
  column is in the stream only where Postgres publishes it (`pg_publication_tables.attnames`).
- **What `check` verifies beyond the queried source's:** the role may replicate (`rolreplication`
  or superuser, else `replication_denied`, hinting `ALTER ROLE … REPLICATION` with the role
  unnamed); the publication and each change stream's table still stand as discovery found them
  (`stream_changed`); the slot exists as a logical slot of `pgoutput` on this database, not
  invalidated (`slot_missing` where `create_slot` is false, `slot_mismatch`, `retention_lost`),
  or `create_slot` is set.

- [ ] **Step 1: Failing configuration tests** (`source/config/tests.rs`):
  `a_publication_needs_a_slot_and_a_slot_a_publication`, `create_slot_is_off_by_default`,
  `slot_names_outside_postgres_s_alphabet_are_refused`, `the_schema_lists_the_new_fields`. Seeds
  for `postgres_config`: a source with a publication and a slot, each refusal above.
- [ ] **Step 2: Failing discovery tests** (`published/tests/server.rs`, a database each, the role
  `replicating`): `a_published_table_is_a_change_stream_and_the_rest_are_queried`;
  `a_column_list_is_read_as_published`; `each_publication_the_source_refuses_is_refused_by_name`
  (one case each above); `a_keyless_table_of_full_identity_is_a_change_stream_without_a_key`;
  `names_are_found_exactly` (a publication and tables named with quotes, both cases, dots and 63
  bytes of multi-byte text). In `tests/it/source/changes.rs`: `connect_builds_a_change_stream_
  with_its_spec`; `check_passes_where_replicating_can`; `check_fails_where_the_role_cannot_
  replicate`; `check_fails_where_the_slot_is_gone_and_none_is_created`;
  `the_guides_grants_are_what_changes_need` (the guide's setup, run as written, gives a role
  `check` passes).
- [ ] **Step 3:** Run; fail. **Step 4: Implement.** One catalog read of the publication
  (`pg_publication`, `pg_publication_tables` with `attnames` and `rowfilter`), the tables'
  `relreplident` and keys, beside discovery's queries, every name bound. **Step 5:** Run; pass.
- [ ] **Step 6:** `just lint`, tests, `just fuzz-check`, `just mutants-diff`; commit
  `feat(postgres): discover a publication's tables as change streams`.

### Task D3: The `pgoutput` decoder

**Files:**
- Create: `src/source/changes/decode.rs`, `src/source/changes/decode/text.rs`, their tests;
  `fuzz/fuzz_targets/postgres/pgoutput.rs`, `pgoutput.options`, `fuzz/seeds/postgres/pgoutput/`;
  `docs/connectors/postgres/adr/0016-change-streams-read-pgoutput-s-text.md`
- Modify: `fuzz/Cargo.toml`, the manifest's `fuzz`, `src/fuzzing.rs`, `docs/connectors/postgres/
  types.md` (the change streams' rows)
- Test: `src/source/changes/decode/tests.rs`

**Interfaces:**
- Consumes: `Event` and `Sequence` (Task D1), `Published` and `reading_of_change` (Task D2).
- Produces:
  ```rust
  /// Decodes a session's messages into each stream's change rows, keeping the relations it was
  /// sent and the transaction it is in.
  pub(crate) struct Decoder { .. }
  impl Decoder {
      pub(crate) fn new(published: &[Arc<Published>], limits: Limits) -> Self;
      pub(crate) fn begin(&mut self, commit: Lsn, time: i64) -> Result<()>;
      /// The change a message makes, of the stream it belongs to; none for a relation, a type,
      /// an origin, or a table no stream reads.
      pub(crate) fn message(&mut self, message: &[u8]) -> Result<Option<Change>>;
      pub(crate) fn commit(&mut self, end: Lsn) -> Result<()>;
  }
  /// One stream's rows, built into a change batch: the stream's columns, `_pg_committed_at`,
  /// then `OP_COLUMN`, `SEQ_COLUMN` and `UNCHANGED_COLUMN`.
  pub(crate) struct Changes { .. }
  impl Changes {
      pub(crate) fn new(stream: &Published, rows: usize) -> Self;
      pub(crate) fn push(&mut self, change: Change) -> Result<()>;
      pub(crate) fn bytes(&self) -> usize;
      pub(crate) fn finish(self) -> Result<RecordBatch>;
  }
  ```
- What each message makes, as the spec says and spike 1 found:
  - `R` at any point: kept; one equal to the last of its relation changes nothing; one that
    differs changes the stream's schema from this transaction on, a new column's reading taken
    from its type's oid and modifier, looked up once and kept; a column the type table cannot
    read is refused as it is at discovery.
  - `I`, `U`, `D`: a row each, at `Sequence::change(commit, ordinal)`, ordinals from 1 in the
    transaction; `D` carries its key alone. A `U` whose old key differs from its new is a delete
    of the old key and an insert of the new, at consecutive ordinals; with a value left unchanged
    (`u`) it is refused, `key_change_incomplete`, `Data`, naming the table and the column and
    pointing at replica identity `FULL`. A `u` in an update under `FULL` takes the old row's
    value; otherwise it flags the column unchanged, a partial update.
  - `T`: a truncate row for each stream among its relations, no column but its op and seq.
  - `Y`, `O`, and a logical message (which the crate parses itself) make nothing.
  - A value is its text read by its column's reading (`decode/text.rs`): the natives by their
    text forms under the session's settings; `money` from its `C` locale text to its number;
    `oid` as `int64`; a value past a frame refused `limit_exceeded`, naming its column; a special
    value refused `value_unrepresentable` with its row's key, as the queried decoder refuses it;
    a column `as_text` lists, its text.
  - Malformed bytes of any kind are a `Data` error, never a panic; nothing a message says is
    quoted in it.

- [ ] **Step 1: Failing unit tests,** a message built by hand for each case above:
  `a_relation_sent_again_changes_nothing`, `a_relation_that_differs_changes_the_schema`,
  `inserts_updates_and_deletes_are_sequenced_from_one`, `a_changed_key_is_a_delete_and_an_insert`,
  `a_changed_key_with_a_value_left_unchanged_is_refused`, `an_unchanged_value_is_flagged`,
  `an_unchanged_value_under_full_identity_is_the_old_row_s`, `a_truncate_of_two_tables_is_a_row_
  each`, `a_table_no_stream_reads_makes_nothing`, `each_native_is_read_from_its_text`,
  `money_is_read_as_its_number`, `a_special_value_is_refused_naming_its_key`,
  `a_value_past_a_frame_is_refused_naming_its_column`, `malformed_messages_are_data_errors`.
  Properties: every value of each native, printed by Postgres's rules (the drawn round trip of
  Task E3 holds them to the server), reads back as itself.
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass.
- [ ] **Step 5: The fuzz target `postgres_pgoutput`:** the fuzzed bytes split into a session's
  events, framed by `Begin` and `Commit`, through a `Decoder` of two published tables of every
  native and a text column: no panic, every refusal typed, none quoting the input. Seeds: the
  unit tests' messages, and a session recorded from a server by a test behind `fuzzing`.
- [ ] **Step 6: ADR 0016:** change streams read `pgoutput` protocol 1's text, under pinned session
  settings; arrays and composites land as their text; why not binary mode (a type without a
  binary form, and every text-read type's binary form, would need decoders of their own).
- [ ] **Step 7:** `types.md`: the change streams' two rows. `just lint`, tests, `just fuzz-check`,
  `just mutants-diff`; commit `feat(postgres): decode pgoutput into change rows`.

### Task D4: The slot, and snapshots with their points

**Files:**
- Create: `src/source/changes/slot.rs`, `src/source/changes/pairs.rs`, their tests
- Test: `src/source/changes/slot/tests/server.rs`, `pairs/tests/server.rs`

**Interfaces:**
- Consumes: `Gated`, `Creation`, `Created`, `SlotName` (Task D1).
- Produces:
  ```rust
  /// A snapshot exported together with its consistent point, and the server's time as it was made.
  pub(crate) struct Pair { pub point: Lsn, pub snapshot: String, pub time: i64 }
  /// The source's pairs: at most one held at a time, by a task of its own that owns each creating
  /// session, so a plan cancelled while it waits drops its wait, never the session.
  pub(crate) struct Pairs { .. }
  impl Pairs {
      pub(crate) fn new(dialer: Dialer, slot: SlotName, create: bool, wait: Duration) -> Self;
      /// The pair a stream planned from empty state starts from: the one held, or one made by
      /// creating the slot with an export where it does not exist and `create` says so, or else
      /// by a temporary slot beside it.
      pub(crate) async fn first(&self) -> Result<Pair>;
      /// A pair for a snapshot partition read on after the pair its cursor names is gone.
      pub(crate) async fn fresh(&self) -> Result<Pair>;
      /// Says `stream` no longer reads its snapshot; the pair is let go once no stream does.
      pub(crate) fn done(&self, stream: &StreamName);
  }
  // slot.rs
  pub(crate) async fn standing(client: &Client, slot: &SlotName) -> Result<Standing>;
  pub(crate) struct Standing { pub confirmed: Lsn, pub active: Option<u32>, pub lost: bool }
  /// Refuses a read whose session is not the one holding the slot, or whose slot stands past
  /// `from`, as transient, before anything is told.
  pub(crate) async fn started(client: &Client, slot: &SlotName, pid: u32, from: Lsn) -> Result<()>;
  ```
- **A creation is bounded twice, never by dropping its session** (spike 2): the creating session
  runs with `lock_timeout` at `timeouts.lock`, which the server enforces even where the connector
  is gone; and past `timeouts.lock` for the whole creation, `Pairs` cancels the creating backend
  (`pg_cancel_backend` of `pid()`) from another connection. Either way the error is transient,
  `slot_creation_waiting`, naming what the creation waited for: the blocking backend's pid from
  `pg_blocking_pids`, or a prepared transaction from `pg_prepared_xacts`. A creation exhausting
  `max_replication_slots` or `max_wal_senders` is `Config`, `slots_exhausted`.
- **The pair's time** is the server's `clock_timestamp()` read on another connection as the
  creation answers; a snapshot row's `_pg_committed_at`, the time from which its version is known.
- **The checks before and after a start** (spike 3): a cursor past `IDENTIFY_SYSTEM`'s `xlogpos`,
  or of another timeline, is `ConnectorError::cursor_unissued`; once started, the slot's
  `active_pid` must be the session's and its `confirmed_flush_lsn` at or before the start. A slot
  gone or invalidated (`wal_status` `lost`, or `conflicting` from 16) is `retention_lost`; one
  another session holds is transient, `slot_active`.
- The main slot is created with `failover` from Postgres 17, so a standby that synchronizes slots
  keeps it across a promotion; a temporary slot cannot be one.

- [ ] **Step 1: Failing server tests:** `a_pair_s_snapshot_holds_exactly_what_committed_before_
  its_point` (writers commit throughout from five connections, two of them pausing inside their
  transactions; for each transaction the main slot streams within 256 KiB of P, it is in the
  imported snapshot iff its `commit_lsn < P`; repeated until a commit at P is seen or 30 pairs
  are made); `a_pair_beside_a_live_slot_disturbs_nothing` (the main slot's walsender and stream
  go on); `a_creation_waits_for_an_open_transaction_and_says_for_what` (an idle transaction
  holding an xid: `slot_creation_waiting` naming its pid at `timeouts.lock` 2 s, and no slot or
  walsender left); `the_same_for_a_prepared_transaction`; `a_cancelled_plan_leaves_no_slot`
  (the plan's future dropped while it waits: the creation still ends within its limit, and no
  slot or walsender is left); `an_existing_slot_is_the_slot` (a slot made beforehand, `create`
  set: no second slot, a temporary pair beside it); `a_slot_moved_between_reads_is_refused` (an
  advance before a start: refused by `started`, transient); `a_slot_held_is_refused_as_active`;
  `a_cursor_past_the_server_s_wal_is_refused`; `a_dropped_slot_is_retention_lost`.
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass, on every major.
- [ ] **Step 5:** `just lint`, tests, `just mutants-diff`; commit
  `feat(postgres): make a slot's snapshots exactly, and check it before a read`.

### Task D5: The snapshot phase

**Files:**
- Create: `src/source/changes/cursor.rs`, `src/source/changes/snapshot.rs`, their tests
- Modify: `src/source/changes.rs`, `src/source/read.rs` (a read under an imported snapshot, its
  rows pushed as changes), `src/source/fuzzing.rs` and `fuzz/fuzz_targets/postgres/state.rs` (a
  change stream's cursors and ids), `fuzz/seeds/postgres/state/`
- Test: `src/source/changes/snapshot/tests/server.rs`, `tests/it/source/changes/snapshot.rs`

**Interfaces:**
- Consumes: `Pairs`, `Pair` (D4), `ranges::split`, `Part`, `query`, the read path (plan 2).
- Produces:
  ```rust
  #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
  #[serde(deny_unknown_fields, rename_all = "snake_case")]
  pub(crate) enum ChangeCursor {
      /// A snapshot partition from its beginning, under the pair held or a fresh one; refused for
      /// the changes partition, whose start comes from state.
      #[default] Start,
      /// A snapshot partition: the stream's start, the point its rows were read at, the last key
      /// read, and whether it is done.
      Snapshot { start: Lsn, snapshot: Lsn, key: Option<Vec<String>>, done: bool },
      /// The changes partition: the end of the last transaction wholly delivered, or a mark.
      Changes { at: Lsn },
  }
  pub(crate) const SNAPSHOT: u16 = 0;
  pub(crate) const CHANGES: u16 = 1;
  ```
- **The plan** (spec I3): from empty state, `Pairs::first()`, the key split by `ranges::split` as a
  queried read splits it (one partition for a keyless table), phase `SNAPSHOT`, each partition
  started at `Snapshot { start: P, snapshot: P, key: None, done: false }` (Task D6 adds that the
  plan holds the stream at P with the hub). From state in `SNAPSHOT`: the partitions state names
  and the stretches they leave, as `ranges::replanned` does, never a new pair. Once every snapshot
  partition is done: phase `CHANGES`, the one partition `changes`, unbounded, started at
  `Changes { at: start }`, the start read from any snapshot partition's cursor, and
  `Pairs::done(stream)`.
- **The read:** a pooled connection imports the pair whose point the cursor's `snapshot` names
  (`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT`), or, where that
  pair is gone, `Pairs::fresh()`, its checkpoints then naming the new point; it reads its range
  past `key` by binary `COPY` of the change stream's readings, as a queried range is read, and
  pushes each batch as changes: op insert, `Sequence::snapshot(point)`, `_pg_committed_at` the
  pair's time. A checkpoint follows each batch but the last; the last checkpoint says `done`. A
  keyless table's one partition checkpoints only once done.

- [ ] **Step 1: Failing tests:** cursor serde round trips and refusals (properties in
  `cursor/tests.rs`); `a_snapshot_reads_every_row_once_in_ranges`; `a_snapshot_row_lands_as_a_
  queried_read_lands_it` (a table of every type of the change streams' table, read both ways:
  equal values); `a_partition_resumed_after_its_pair_is_gone_misses_nothing` (writers committing;
  a range read part way, the pair let go, read on: the rows of the whole stream, once the changes
  from P are applied by the guard's rule, equal the table); `a_plan_from_state_names_the_same_
  partitions_and_no_new_pair`; `a_keyless_table_starts_again_when_its_read_fails`;
  `a_finished_snapshot_plans_its_changes_from_its_start`.
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass.
- [ ] **Step 5:** Extend `postgres_state`: a change stream's stored cursors and partition ids, any
  bytes refused `cursor_invalid` or `partition_invalid` quoting none of them; its seeds.
  `just lint`, tests, `just fuzz-check`, `just mutants-diff`; commit
  `feat(postgres): read a change stream's snapshot at its pair's point`.

### Task D6: The hub, and the changes phase

**Files:**
- Create: `src/source/changes/hub.rs`, its tests
- Modify: `src/source/changes.rs` (`plan` holds each stream with the hub; `read` of `changes`,
  `committed`, `acknowledged`), `src/source.rs` (the hub and the acknowledged reader)
- Test: `src/source/changes/hub/tests/server.rs`, `tests/it/source/changes/hub.rs`

**Interfaces:**
- Consumes: `Streaming`, `Event` (D1), `Decoder`, `Changes` (D3), `slot::started` (D4).
- Produces:
  ```rust
  /// One replication session a source, started by the first `changes` read, which every change
  /// stream's read subscribes to.
  pub(crate) struct Hub { .. }
  impl Hub {
      /// Holds the slot at or before `at` for `stream`: its start while in its snapshot or planned
      /// and not yet reading its changes, then the cursor its changes read from.
      pub(crate) fn hold(&self, stream: &StreamName, at: Lsn);
      /// A subscription to `stream`'s changes from `from`; following, or ending once caught up to
      /// where the server stood as it subscribed.
      pub(crate) async fn subscribe(&self, stream: &StreamName, from: Lsn, follow: bool)
          -> Result<Subscription>;
      /// Records that `stream` was told `at`, reports the least held to the slot, and returns once
      /// the slot shows it.
      pub(crate) async fn tell(&self, stream: &StreamName, at: Lsn) -> Result<()>;
      /// Where the slot stands, read on a connection of its own.
      pub(crate) async fn standing(&self) -> Result<Lsn>;
  }
  pub(crate) struct Subscription { .. }
  impl Subscription { pub(crate) async fn next(&mut self) -> Result<Delivered>; }
  pub(crate) enum Delivered { Rows(RecordBatch), Mark(Lsn), Caught(Lsn) }
  ```
- **What the hub reports:** the least of every hold, and nothing below what it last reported or
  above anything a stream was told. It reports only from `tell`, so only once the engine has
  planned every stream of the attempt, which it does before any tell (`hold-back-report.md`,
  question 1); a tell for a stream this process never planned moves nothing. With a session
  streaming it passes the least to `Streaming::tell`; with none, it opens a session that starts
  at the least with `acknowledged` at the least, and stops it once the slot shows it. `tell`
  waits on `pg_replication_slots` for at most four status intervals, then fails transient,
  `slot_unconfirmed`, and the engine tells again with its next commit.
- **Joining:** a subscription from below where the session reads restarts the session from the
  least subscriber's cursor, with `acknowledged` at the slot's position; each subscriber is handed
  a transaction iff its `commit_lsn` is at or past its own cursor.
- **Marks:** every transaction's end is a mark for every subscriber, with or without rows of its
  own, and so is a keepalive's `wal_end` once everything before it is delivered (spike 3: sound
  for advancing an idle slot). A read checkpoints only at a mark: where its batch filled at a
  transaction's end, or where the engine asks (`checkpoint_due`), so a barrier is answered at the
  next mark and a table that never changes still moves on. A transaction larger than a batch is
  pushed in several, with no checkpoint between.
- **Bounded:** each subscriber's queue holds at most the batch it builds and one more; a full one
  stops the hub reading, and the session lives on the crate's status updates (spike 1, case A).
  The hub holds the crate's 4 events of at most a frame each, and its subscribers' queues.
- **A read that is not following** ends at the first mark at or past the server's flush position
  as it subscribed, with a checkpoint there; Postgres pings a caught-up session whose reported
  flush trails what it sent, so an idle slot's read ends within a status interval.
- **Silence:** no event for `wal_sender_timeout` and a half ends the session, and every
  subscriber's read fails transient, `connection_lost`.
- **Lag:** a following read reports, once a minute, how far its last mark trails the server's
  flush position, in bytes, and the slot's `safe_wal_size` as headroom where Postgres reports one
  (D138).
- `committed` of a snapshot partition does nothing; of `changes`, `Hub::tell`. `acknowledged` of
  `changes` is `Changes { at: standing }`; of a snapshot partition, none.

- [ ] **Step 1: Failing tests** (`hub/tests/server.rs` for the hub alone, `tests/it/source/
  changes/hub.rs` through `Drain`): `one_stream_s_slot_stands_at_its_last_told`; `two_streams_
  hold_the_slot_at_the_least`; `a_stream_in_its_snapshot_holds_the_slot_at_its_start`;
  `nothing_is_reported_before_a_tell` (the proxy's `feedback` holds only the slot's position until
  the first tell); `a_stream_joining_below_restarts_the_session_and_drops_its_own_past`;
  `a_table_that_never_changes_moves_on_at_marks`; `a_barrier_is_answered_at_the_next_mark`;
  `a_large_transaction_is_one_segment`; `a_full_queue_holds_the_hub_and_the_session_lives`;
  `a_read_that_does_not_follow_ends_once_caught_up`; `a_tell_with_no_session_reaches_the_slot`;
  `a_silent_session_ends_every_read`; `lag_is_reported_in_bytes`.
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass.
- [ ] **Step 5:** `just lint`, tests, `just mutants-diff`; commit
  `feat(postgres): follow a slot's changes for every change stream at once`.

### Task D7: Change streams loaded end to end

**Files:**
- Create: `tests/it/source/changes/loads.rs`, `tests/it/source/changes/schema.rs`
- Modify: `tests/it/main.rs` (a pipeline of change streams, a writer that commits throughout)

Each load runs through the facade, `ReadMode::Cdc`, into the Postgres destination, a following
run stopped by `Run::stop(StopMode::AfterCommit)` once the destination holds what the test
expects, never at a fixed time, so each ends in seconds and runs in each mutant's run.

- [ ] **Step 1: Failing tests:** `a_snapshot_then_its_changes_merge_into_a_table` (inserts,
  updates and hard deletes while the snapshot reads); `soft_deletes_and_truncates_apply`;
  `a_change_log_appends_every_change` (`append`, the keyless table of `FULL` identity among
  them); `history_needs_full_identity` (`FULL`: versions begin at `_pg_committed_at`; the default
  identity with a toasted column left unchanged: the engine's `partial_updates` refusal for
  history, as the guide says); `an_unchanged_toast_value_lands_as_a_partial_update`;
  `a_changed_key_moves_the_row`; `a_changed_key_with_toast_left_unchanged_is_refused` (first
  confirming what `pgoutput` sends here, as the spec asks); `a_commit_at_the_point_is_applied`
  (a writer that commits as the pair is made, repeated until one commits at P: it lands once);
  `a_relation_sent_again_after_analyze_changes_nothing`; `a_stream_added_in_a_later_run_takes_a_
  pair_beside_the_slot` (the slot never passes its start); `a_bounded_run_catches_up_and_ends`;
  `a_table_that_never_changes_lets_the_slot_move_on` (two streams, one table written: the slot
  follows the written one's tells, the quiet stream checkpointing at marks as the engine's
  streaming commits, every 10 s, ask); `a_quiet_database_lets_the_slot_move_on` (writes only in
  another database of the server: the slot moves on within two commit intervals, so it holds no
  WAL of theirs). Where the engine commits no checkpoint that sealed no rows, stop: it is an
  engine gap, and the spec's *Idle databases* rests on it.
  In `schema.rs`: `a_column_added_mid_stream_lands_from_its_transaction`;
  `a_column_retyped_mid_stream_follows_the_schema_policy`; `a_column_dropped_mid_stream_lands_
  null_from_its_transaction`. Where the engine refuses a change batch of a new schema, stop: it is
  an engine gap, fixed in the engine.
- [ ] **Step 2:** Run; each fails where the source is wrong; fix the source. Run; pass.
- [ ] **Step 3:** `just lint`, tests, `just mutants-diff`; commit
  `test(postgres): load change streams into every write mode`.

### Task D8: The slot's and the publication's lifecycle

**Files:**
- Modify: `src/source/changes.rs` (`plan` checks the publication), `src/source/changes/hub.rs`
- Create: `tests/it/source/changes/lifecycle.rs`

- A table dropped from the publication sends nothing more, and nothing says so on the stream: so
  every plan of a change stream, at each attempt and at each of a following run's re-plans, checks
  that its table is still published as discovery found it, and refuses the attempt with
  `stream_changed` where it is not. The slot is created only by a plan from empty state; a read
  that finds it gone fails `retention_lost`, never creates it again.

- [ ] **Step 1: Failing tests:** `create_slot_creates_the_slot_once`; `a_slot_dropped_mid_stream_
  ends_the_run_with_retention_lost`; `a_slot_invalidated_by_max_slot_wal_keep_size_is_retention_
  lost` (a dedicated server, `max_slot_wal_keep_size` small, the stream held while WAL passes it);
  `a_slot_another_run_holds_is_retried_until_free` (`slot_active`, then it converges);
  `a_table_dropped_from_the_publication_is_refused_at_the_next_plan`; `a_publication_dropped_is_
  refused_at_the_next_plan`; `the_connector_drops_no_slot` (a pipeline's last run ends: the slot
  stands).
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass.
- [ ] **Step 5:** `just lint`, tests, `just mutants-diff`; commit
  `feat(postgres): refuse a change stream whose slot or publication went`.

---

## Phase E — the bar, on `feat/postgres-cdc`

Each task removes from `owes` the id it meets. Each long test is under `faults::` or `soak::`; a
part's own test under `source::changes::` ends in seconds, as each mutant's run runs it.

### Task E1: Certification

**Files:** `src/source.rs` (`#[source(id = "sh.nurt.postgres", acknowledged)]`),
`src/bin/nurt-connector-postgres-certify.rs` (`acknowledging_source_factory::<PostgresSource>()`),
`tests/it/certify.rs`, `tests/it/wire.rs` (the writer is a task each test starts beside its
placement's run, no part of the testkit's runner).

- The certification database: one published table, keyed, analysed so its snapshot splits into
  two ranges or more, read with `batch_rows` 1,000 so each range checkpoints before its end, on a
  slot of its own (`S-ACK` certifies one stream alone on its slot, where its position is exact);
  a writer committing to it every 50 ms throughout, so `S-ACK` finds changes ahead of where the
  stream stands. The pair is held for the whole snapshot phase (Task D4), so `S-RESUME`'s
  resumed reads read under the point the first read did.
- Expected report (spec, *Acceptance*): the source clauses pass, `S-BARRIER` and `S-ACK` among
  them; `K-SOURCE` is unobserved, as ADR 0034 says of a source that cannot read again; the verdict
  is `incomplete` by design. A clause that does not pass as expected is a finding for the report,
  never a fixture to tune.

- [ ] **Step 1: Failing tests:** `the_change_source_is_certified_in_process`,
  `the_change_source_is_certified_spawned`, `the_change_source_is_certified_listening`, each with
  the report above; the queried source's three still with theirs.
- [ ] **Step 2:** Run; fail. **Step 3:** Fix what certification finds, in the source. **Step 4:**
  Run; pass, at 15 and at 19 (`just certify postgres`).
- [ ] **Step 5:** `just ready`; commit `test(postgres): certify the change source`.

### Task E2: Cancellation

**Files:** `tests/it/source/changes/cancel.rs` (meets `cancel:changes`).

- [ ] **Step 1: Failing tests,** each call cut at every wait by `nurt_testkit::cancel::at_every_
  wait`, its tables made before the runs by `before_runs`: a plan from empty state that creates
  the slot; one that takes a temporary pair beside it; a plan from state; a snapshot range resumed
  past a key; a `changes` read that subscribes and one that restarts the session for a stream
  joining below; `committed` with a session and without; `check`; `connect`. After each cut: no
  slot but the stream's own, no temporary slot, no walsender but the hub's, no source session in
  a transaction, no lock it holds; and the next call reads every row once.
- [ ] **Step 2:** Run; each fails where a cut leaks; fix the source. Run; pass.
- [ ] **Step 3:** `just lint`, tests, `just mutants-diff`; commit
  `test(postgres): cut the change source at every wait`.

### Task E3: Drawn properties against the server

**Files:** `tests/it/source/changes/drawn.rs`, `drawn/pairs.rs`, `drawn/positions.rs`,
`drawn/values.rs`, `drawn/workloads.rs`; the manifest's `properties` comment.

Each draws its cases from `nurt_testkit::cases`, a few a run, the package's `server-cases` a
night, or fewer where its own limit, written in the test beside its reason and its measured cost
on CI's runner, says so (see [Budgets](#budgets)).

- [ ] **Step 1: Failing properties:**
  - `pairs`: `a_pair_s_snapshot_and_its_stream_hold_every_transaction_once`: drawn writers (count,
    pauses inside a transaction, rows), a pair made among them; every transaction is in the
    snapshot iff its `commit_lsn < P`, the slot's stream from P holds exactly the others, and the
    guard's rule on (`commit_lsn`, ordinal from 1) against (P, 0) applies exactly the changes the
    snapshot lacks.
  - `positions`: `a_stream_resumed_at_its_told_cursor_repeats_and_skips_nothing`: drawn cycles of
    reads, tells (a transaction's end, or a mark) and restarts; the next session begins with
    exactly the next transaction; a lower tell moves nothing.
  - `values`: `a_change_lands_as_its_snapshot_row_lands`: drawn values of every type of the
    change streams' table, `as_text` among them, in a table of a session whose `TimeZone`,
    `DateStyle`, `IntervalStyle` and `lc_monetary` are not the source's: each value's snapshot
    row, its insert and its update land equal, and equal what Postgres says it is in a session set
    as the source's.
  - `workloads`: `drawn_changes_land_as_postgres_holds_them`: drawn workloads over two tables of
    inserts, updates, partial updates, key changes, deletes and truncates, some before the pair and
    some during the snapshot, loaded into `merge` through the facade; the destination's tables
    equal the source's, compared in Postgres (`EXCEPT` both ways on the text forms).
- [ ] **Step 2:** Run; fix what they find. Run; pass.
- [ ] **Step 3:** `just lint`, tests, `just mutants-diff` (test code: none); commit
  `test(postgres): draw change streams against Postgres`.

### Task E4: Faults: kills at every step of a join

The test spike 4 left for this plan (`hold-back-report.md`, *Proposal for the fault test*), against
the real connector, served.

**Files:** `tests/it/faults/source/changes.rs` (meets `faults:changes`), `faults/source/changes/
joined.rs`

- The scene: a following pipeline of two tables, a writer committing to both throughout; stream A
  already follows on the shared slot; a new run adds B, whose pair comes from a temporary slot,
  P_B. The connector is spawned (`spawning`, as `faults.rs` gives it) and killed with its process
  group by `Kills`.
- Each step is a test of its own, so the night's twenty repetitions run them side by side: the
  kill falls once (1) the temporary slot exists in `pg_replication_slots`; (2) B's snapshot read's
  `BEGIN` is held by the proxy (`hold_query`), its plan returned and nothing read; (3) k of B's
  snapshot commits have landed; (4) B's snapshot ended and committed, its `START_REPLICATION`
  held; (5) the hub's restart for B's join held at its `START_REPLICATION`; (6) B's first tell
  shown by the slot; and (7) a loss with no read in flight: the connector killed as a phase's last
  read ends, before its commit lands, which D78 makes fail the attempt.
- A second pass of each kills the server instead, `Postgres::crash`, which leaves the slot behind
  (spike 3).
- A third, `too_few_places_are_refused_at_the_start`: three change streams and
  `resources.partitions` 3: `partitions_too_few` before anything is read, and the slot unmoved
  (D75).

- [ ] **Step 1: Failing tests,** asserting **always**, from `pg_replication_slots` every 50 ms, that
  the shared slot's `confirmed_flush_lsn` is never past P_B until B's `changes` has been told a
  cursor, and never past A's last told; **after every kill**, that no temporary slot outlives its
  session, no permanent slot is left but the shared one, and the walsenders come back to the
  run's own; **at the end**, every row once, the destination's tables equal to the source's.
- [ ] **Step 2:** Run; fix what they find. Run; pass; `just faults postgres`.
- [ ] **Step 3:** Commit `test(postgres): kill a change stream's join at every step`.

### Task E5: Faults: each class the system has

**Files:** `tests/it/faults/source/changes/{cancelled,cut,delayed,silent,restarted,
dropped}.rs`

Each converges to every row once, compared exactly, unless it says otherwise.

- [ ] **Step 1: Failing tests:** the walsender ended by `pg_terminate_backend` mid-transaction, and
  a snapshot's `COPY` cancelled by the server (`statement_timeout`, as Testing 3 holds the
  queried read); the replication session cut mid-transaction (`cut_after`), in the clear and,
  through `Proxy::raw`, over TLS; a network that delays each message 10 ms each way (one attempt,
  no retry); a silent network (`stall` past `wal_sender_timeout`: the session's reads fail
  `connection_lost` within `wal_sender_timeout` and a half, and the next attempt converges); the
  server restarted cleanly and crashed (`restart`, `crash`), each mid-snapshot and mid-changes,
  the slot standing at or behind the cursor last told and the read replaying nothing; the slot
  dropped (`retention_lost`, the run failed, nothing landed twice); a slot creation behind an open
  transaction (`slot_creation_waiting`, then it converges once the transaction ends).
- [ ] **Step 2:** Run; fix what they find. Run; pass; `just faults postgres`.
- [ ] **Step 3:** Commit `test(postgres): hold change streams through every fault`.

### Task E6: Faults: a standby promoted

**Files:** `tests/it/faults/source/changes/promoted.rs`

- [ ] **Step 1: Failing tests,** on a `StandbyPair`: from 17, `a_promoted_standby_s_failover_slot_
  carries_the_stream` (a following run, the standby promoted mid-changes, the source's
  configuration pointed at the new primary: every row once, the synchronized slot at or behind
  the last told, the guard absorbing what it replays); on 15 and 16,
  `a_promotion_loses_the_slot_and_says_so` (`retention_lost`).
- [ ] **Step 2:** Run; fix what they find. Run; pass at 16 and 17 locally.
- [ ] **Step 3:** Commit `test(postgres): carry a change stream across a promotion`.

### Task E7: Secrets and values

**Files:** `tests/it/secrets.rs`, `tests/it/secrets/valued.rs`

- [ ] **Step 1: Failing tests,** in the same scan, in process and spawned: the change source's
  configuration with the planted password, DSN and client key, through a failed replication
  login, a refused slot (`slot_active`, `retention_lost`), a creation that waits, a check that
  fails, and its certification report: no plant anywhere, the crate's own log lines included
  (patch (e)); a row's value planted in the WAL, as a change refused `value_unrepresentable` (an
  infinite date inserted after the snapshot) and `key_change_incomplete`: the value held out of
  every error, hint and log, at TRACE, the decoder's included. The scan's `RUST_LOG` hears target
  `pgwire_replication`.
- [ ] **Step 2:** Run; fix what leaks. Run; pass. Commit
  `test(postgres): scan the change source for secrets and values`.

### Task E8: The soak

**Files:** `tests/it/soak/source/changes.rs` (meets `soak:changes`), `.config/nextest.toml` only
if the three soaks side by side need it, the blueprint's row 18.

- [ ] **Step 1:** `soak::source::changes::two_tables_are_followed_through_their_changes`: a writer
  of inserts, updates, deletes and a truncate an hour on two tables at a steady rate, a following
  run into `merge`, for `NURT_SOAK_SECONDS`; sampled throughout: one walsender of the source's,
  its readers' sessions within `readers`, the slot's retained WAL
  (`pg_current_wal_lsn() − confirmed_flush_lsn`) within a bound measured as Testing 3 measured
  staging, from a 120 s local run and a branch night at full length, with its basis in the
  comment; ending on a condition: the writer stops, the run goes on until the destination holds
  the writer's last change, bounded, a failure saying how far it got; then the tables equal.
- [ ] **Step 2:** `just soak` at 120 s; a branch night at full length; set the bound. Commit
  `test(postgres): soak the change source`.

### Task E9: The bench and its paper

**Files:** `benches/changes.rs`, `benches/changes/*.rs`, `Cargo.toml` (`[[bench]]`),
`crates/connectors-testkit/src/bench.rs` (a server that decodes logically for this bench),
`docs/connectors/postgres/perf/changes.md` (meets `paper:changes`)

- `source-changes` (spec, *Benchmarks*): changes a second, a million changes of the engine's ten
  mixed columns over a table of a million rows, and push-to-landed latency at a 1 s commit; the
  baseline `pg_recvlogical` reading the same slot's same range (`-o proto_version=1 -o
  publication_names=…`, `--endpos`, to `/dev/null`) in the server's container through the runtime,
  so it needs no client tools on the host. The bench states each case's share of the baseline.
- [ ] **Step 1:** Write the bench; its cases run once each under `just bench-check`.
- [ ] **Step 2:** Fix its rules before running: the default batch, status interval and queue
  bytes, each the smallest of the values weighed within 3 % of the best, on two rounds, each
  starting at the load gate.
- [ ] **Step 3:** Run two rounds; apply the rules. Write the paper as the source's is: the system,
  method, machine and commit, figures and ranges, where the time goes, limits. Commit
  `perf(postgres): measure the change source against pg_recvlogical`.

### Task E10: The example

**Files:** `examples/postgres/replicate/` (`nurt.yaml`, `compose.yaml` with `wal_level=logical`,
`setup.sql`, `README.md`), `examples/README.md`, the harness only where its Postgres stand-in
lacks what the README's blocks run.

- [ ] **Step 1:** `postgres/replicate`: a Postgres table into Postgres by change data capture,
  through `nurt` and the shipped binary: `nurt check`; a run that reads the snapshot and its
  changes and ends caught up; inserts, updates, deletes and an added column through `psql`;
  another run that lands them; each followed by a count and a look at the landed rows. Each run
  ends once caught up, as the harness runs each block to its end; the README says a following run
  is the same document with `until: forever`. No reset: a change stream cannot be reset (ADR
  0034), and the README says so.
- [ ] **Step 2:** `just examples postgres`, `just compose-check`. Commit
  `docs(postgres): an example of replicating Postgres into Postgres`.

### Task E11: The guide, the type table and the blueprint

**Files:** `docs/connectors/postgres/source.md`, `README.md`, `types.md`, `docs/blueprint.md`,
the README's connectors table, `src/tests/guides.rs` only where a new code's part needs it.

- [ ] **Step 1:** `source.md`, rewritten where change streams change it: setting up (`wal_level`,
  the `REPLICATION` attribute, the publication and what it may not hold, the slot and
  `create_slot`, the grants, as `the_guides_grants_are_what_changes_need` runs them); every new
  field; what `check` verifies; how a change stream is read: its snapshot at a pair's point, its
  changes, the sequences, the hub and its marks, what a shared slot keeps and costs (it stands at
  the least of its streams, behind one where they differ, and holds its WAL meanwhile), slot
  creation's waits, the limit of `resources.partitions − 1` streams, a slot that a restart leaves
  behind; the type table's two rows for change streams; TOAST, key changes and replica identity
  `FULL`; schema changes; the publications refused; a primary only; the Errors table with every
  new code, held both ways by `the_source_s_guide_lists_every_code_that_reaches_its_user`;
  certification's report.
- [ ] **Step 2:** The blueprint: rows 1 to 19 for the change streams, each line's files, nothing
  left owed of them; the part, for a later connector. Commit
  `docs(postgres): the change source's guide`.

### Task E12: Landing

- [ ] **Step 1:** The fork: `nurt.yml` gains the job that builds this repository's `main` against
  the candidate commit (a `[patch."https://github.com/nurt-sh/pgwire-replication"]` to the
  checkout) and runs `just test postgres -E 'test(/changes/)'` at 15 and 19. Merge it.
- [ ] **Step 2:** `owes` names nothing; `just bar` says Postgres meets the bar. `just ready`.
- [ ] **Step 3:** A branch nightly on `feat/postgres-cdc`; read it against [Budgets](#budgets) and
  set the caps and shards it measures, each with its basis, before the merge.
- [ ] **Step 4:** Rebase onto `main`; open the pull request of the branch; merge by rebase once CI
  and the night are green.

---

## Budgets

Measured on the branch's nightly, set before the merge, never by lowering a package's
`server-cases`:

- **Soak** (night 4: 62 of 100 minutes, the two soaks side by side for 3,600 s each). The change
  soak runs beside them on the shared server, a database of its own, so the job's time stays its
  hour plus the build; the branch night checks the runner holds three, its samples within their
  bounds, before the merge.
- **Properties** (the hour a package's properties get, a test ended at 45 minutes). Each of
  E3's four draws the package's `server-cases` unless its case costs more than the job's room
  holds: then a limit of its own, written in the test with its reason and its cost per case on
  CI's runner, printed where it holds the count down, as the queried source's three are. The four
  together take at most the minutes the branch night shows the job has left under 45.
- **Faults** (night 4: 18 m 26 s of 60, twenty repetitions). E4 to E6 add tests that each end
  within a minute and run side by side in the server group; the branch night shows the job within
  45 minutes, else the slowest is cut down, never left out of the twenty.
- **Mutants** (8 shards). The night's shard times decide whether `mutants` rises.
- **Fuzz:** two new targets, `postgres_pgoutput` and `postgres_binding`, join the nightly rotation
  and `fuzz-check`, each with its corpus cached.

## CI per connector

The change streams add no workflow and no job by a connector's name. What runs is what the
manifest declares: `fuzz` gains the two targets; `faults` and `soak`, selected by `^faults::`
and `^soak::`, take the new modules as they are; the properties and the `drawn::` output
convention take E3's; the testkit's servers decode logically for every package that declares
Postgres. The fork's checks run in the fork. `xtask plan` and `.github/server.sh` change in
nothing.

## What the spikes change

Settled by the spikes and the owner, beside the spec:

- The transport is `pgwire-replication` from our maintained fork, without its TLS, on the
  connector's own stream (spike 1, `decisions.md`).
- A change's sequence is (`commit_lsn`, ordinal from 1); a snapshot row's is (P, 0), P the
  creation's `consistent_point` (spike 2).
- A changes cursor is the Commit's `end_lsn`; a read starts at its cursor explicitly, never at the
  slot's position; the check of a slot standing past a read runs after `START_REPLICATION`, while
  the session holds the slot, not before it, which races; a cursor past the server's WAL is
  refused (spike 3).
- The engine's order holds and no slot a stream is needed; D75, D76 and D78 are fixed in the
  engine (spike 4).
- A slot creation waits for every transaction holding an xid and is bounded twice, never by a
  dropped connection (spike 2); an orphaned permanent slot is the slot, not dropped (this plan).
- Beyond the spec, this plan decides: arrays and composites in change streams land as text;
  the walsender session pins the source's settings and `lc_monetary`; snapshot rows' change time
  is their pair's; the publications the source refuses; change streams read a primary alone;
  the hub reports through a session of its own when none streams; a stream declares its
  acknowledgment (D139) and its lag in bytes (D138).

## Open questions for the owner

1. **Arrays and composites in change streams land as their Postgres text,** where a queried read
   lands them as JSON. JSON would need the decoder to write `to_json`'s form of every element
   type again, a type's own cast to `json` among them, held to the server by a drawn property.
   Text is exact and consistent within a stream; is it what you want for this round?
2. **The fork's sync merges an upstream change to its workflows by hand,** as `GITHUB_TOKEN` cannot
   push one. A GitHub App token stored in the fork would make it automatic: do you want one?
3. **Change streams read a primary alone in this round:** `check` refuses a server in recovery.
   Reading from a standby (16 and later) needs an exported snapshot there, which no spike
   measured.

## What this plan leaves

- D77 (an attempt on `plan`), D44 (a plan's share of the partition limit), PR 6's events and
  re-plan interval, and PR 5's test drivers, each adopted at a later pin move.
- Reading changes from a standby; publications with row filters; arrays and composites as JSON in
  change streams.
- Offering the fork's patches upstream, after the owner says so.
