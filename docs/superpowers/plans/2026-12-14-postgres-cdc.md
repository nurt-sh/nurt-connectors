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
  targets (`NURT_BASE=origin/feat/postgres-cdc` for the D and E tasks).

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
