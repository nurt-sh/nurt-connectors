# The Postgres CDC source — implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development
> (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use
> checkbox (`- [ ]`) syntax for tracking.

**Goal:** A certified change-data-capture source in `nurt-connector-postgres`: each table of a
configured publication is a change stream, read as a snapshot and then as its changes from one
logical replication slot the source's streams share, exactly once through kills, cuts, restarts
and failover, landing each value as a queried read of the same table lands it, and meeting the
repository's testing bar from its first merge to `main`.

**Architecture:** The change streams are a part of the source role, `src/source/changes.rs` and
its modules, beside the queried streams and on the same `config`, `connect` and `types`. The
transport is `pgwire-replication` from our fork, on a stream the connector's own `Dialer` opens,
behind one wrapper module, its session set by the same list of settings as every other session
of the source. A stream's snapshot is ranges of its key, read in parallel by binary `COPY` under a
snapshot exported with a slot's consistent point P, each row sequenced (P, 0). Its changes come
from one hub per source, which holds the replication session, decodes `pgoutput`, hands each
stream its own table's changes through a queue bounded in bytes, marks the same transaction ends
for every stream, and reports to Postgres the least of every stream's start and told cursor, and
nothing on its own.

**Tech stack:** Rust (edition 2024), `nurt-connector` from git at the pinned engine commit,
`pgwire-replication` from `nurt-sh/pgwire-replication` at a pinned commit (`default-features =
false, features = ["scram"]`), `tokio-postgres` over rustls, Arrow 59, Postgres 15 to 19 in
containers.

**Spec:** `docs/superpowers/specs/2026-12-03-postgres-connector-design.md`: *The source*, *Change
streams: CDC*, *Spikes that open the CDC plan*, *Slot topology*, *Security*, *Tests*,
*Benchmarks*, *Examples*, *Acceptance*, *Engine gaps*. The four spikes settle what the spec left
to them, and the owner's rulings bind: `.superpowers/sdd/cdc-spikes/decisions.md`,
`transport-report.md`, `exact-pairs-report.md`, `confirmed-position-report.md` and
`hold-back-report.md`; so do the rulings on this plan's review, `plan-3-review.md`. Where a spike
and the spec differ, the spike wins; the differences are listed under
[What the spikes change](#what-the-spikes-change). This is plan 3 of 3.

**Base and order:** `main` after Testing 3 (connectors #51) has merged, and after Testing 4, which
builds the pieces this plan and the queried source share
([below](#what-this-plan-takes-from-testing-4)). Then, in order: this plan's Phase A (light,
beside anything), the engine's PR 7 and its pin (Phase B, at the heavy gate after Testing 4), the
fork's patches (Phase A, the fork's own CI), what lands on `main` first (Phase C), and the
integration branch (Phases D and E). The engine is pinned at
`70e8eec8cd2bfd256c598263575386738cf699c3` when this is written.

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
- **Greenfield.** No protocol-major bump, no upgrade-only code, no compatibility shim; a cursor's
  form may change.
- **No secret and no part of a connection string** (host, port, database, role, password) in any
  error, log, span, report, record, test output or document, this plan's examples included. **No
  text someone else chose is echoed** either: another session's `application_name`, a prepared
  transaction's `gid`, a row's value.
- **Exact.** A value lands as itself or is refused with a typed error, and lands the same whether
  its table is read by query or by changes, and in a change stream's snapshot as in its changes.
  A replication slot moves only in `committed`, never past what the engine told, never on its own.
- **Nothing is written to a source database.** With `create_slot: true` the slot is the only
  object the connector creates there. The connector never creates or alters a publication and
  never drops a slot.
- **Statements carry no text the database or the host chose** (engine ADR 0049): identifiers are
  quoted, values bound; a publication's row filter, which is the database's text, is refused, not
  spliced; an exported snapshot's name, which `SET TRANSACTION SNAPSHOT` takes only as a literal,
  is checked against Postgres's own form before it is quoted.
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
  ending `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`; no merge commit
  (`committed.toml`). A refused command is reported, never run again another way.

## Branches and pull requests

- **The fork** (`nurt-sh/pgwire-replication`): each of Tasks A4 to A11 is a pull request to the
  fork's `main`.
- **The engine** (`nurt-sh/nurt`): Task B1 is engine PR 7, merged before Task B2 moves the pin.
- **`main` first.** Everything that is whole on `main` without change streams lands there first,
  each a pull request squash-merged as `main`'s are: Tasks A1, A3's record, B2 and C1 to C6. The
  integration branch is cut only once they have, so it lives as short a time as it can.
- **One integration branch, `feat/postgres-cdc`,** for Tasks D1 to E11:
  - cut once from `main`; each task a pull request into it, squash-merged; never rebased, never
    force-pushed, and `main` never merged into it;
  - each task's pull request title, which becomes its squash commit's subject, is at most 64
    characters, since GitHub appends ` (#N)` and `committed.toml` holds a subject to 72;
  - where `main` must come in (a pin move, a fix the branch needs), and only between two tasks,
    with no task pull request open, the branch is cut again from `main` as
    `feat/postgres-cdc-<n>`, each of its squash commits taken across in order with
    `git cherry-pick -x`, CI and a branch nightly run on it, and the next task's pull request
    opened against it; the old branch is then retired. No open pull request is ever retargeted,
    which would bring the old commits into its diff;
  - before anything that touches the branch's files merges on `main`, `git merge-tree` of it with
    the branch shows whether a re-cut will conflict, and where;
  - its first commit names in the manifest's `owes` the part's four requirements, each beside the
    task that meets it, and each task removes its line; `owes` never grows on `main`;
  - it lands by Task E12 as one squash pull request, whose body lists the task commits and pull
    requests it holds, once `xtask bar` holds Postgres to every requirement of the part with
    nothing owed and a branch nightly at every major is green.
- `just mutants-diff` runs as the last step of every task that adds code, against the branch it
  targets (`just mutants-diff origin/feat/postgres-cdc` for the D and E tasks, and `NURT_BASE`
  set alike for `just commits`).

## Review focus

Inputs the spec implies and a user will meet; each has a test in the task that owns the code.

1. **A publication the spec is silent on, or changed under a running stream:** a column list, a
   row filter, a `publish` set without updates, deletes or truncates, a partitioned table
   published without `publish_via_partition_root`, a mixed-case name, a missing one (Postgres 18
   streams nothing from it, silently); a publication of all tables, or of a schema's; a table
   dropped from the publication and added back, or dropped and made again, or `publish` losing
   `delete`, between two plans or two runs. Each is read as published or refused with a typed
   error naming it, never a silent loss (Tasks D2, D8).
2. **A commit at exactly P, and transactions straddling it.** In the snapshot iff
   `commit_lsn < P`; one committed at P is streamed and applied, never dropped (Tasks D4, E3).
3. **A slot that is not this pipeline's own as it should be:** of another plugin, database or
   kind, temporary or two-phase, moved, dropped, invalidated or held by another session between
   two reads; and a long-running or prepared transaction delaying a creation. Each is refused with
   its code (`slot_mismatch`, `retention_lost`, `slot_active`, the transient refusal of a read
   from before the slot, `slot_creation_waiting`), never a silent start elsewhere, and no slot or
   walsender is left behind (Tasks D4, D8).
4. **A value the server's settings shape:** a database or role whose `TimeZone`, `DateStyle`,
   `IntervalStyle`, `bytea_output`, `extra_float_digits`, `search_path`, `quote_all_identifiers`
   or `lc_monetary` (a currency of 0 or 3 decimals) is not the default; an array, a composite, a
   `char(n)`, an `inet`. Each lands the same in the snapshot, in the changes and in a queried read
   (Tasks C1, D3, E3).
5. **TOAST:** an update that leaves a toasted column untouched lands as a partial update with the
   column flagged unchanged; the same with a changed key is refused as `key_change_incomplete`;
   under replica identity `FULL` the value is taken from the old row (Tasks D3, D7).

## File structure

```text
crates/nurt-connector-postgres/src/
  connect.rs                     (extended) the settings that shape text, one list; Dialer::opened
  connect/login.rs               (extended) SCRAM's iteration count bounded
  connect/binding.rs             tls-server-end-point of the server's certificate
  source.rs                      (extended) both kinds of stream
  source/config.rs               (extended) publication, slot, create_slot
  source/changes.rs              ChangeStream: ReadStream; the part's own types
  source/changes/lsn.rs          Lsn, Sequence
  source/changes/cursor.rs       ChangeCursor
  source/changes/replication.rs  the one wrapper of pgwire-replication
  source/changes/published.rs    the publication's tables, columns, identities and flags
  source/changes/decode.rs       pgoutput messages to change rows
  source/changes/decode/text.rs  a value's text to its Arrow value, by its Reading
  source/changes/decode/structured.rs  an array's or a composite's text to JSON, as ADR 0016 says
  source/changes/slot.rs         the slot: its checks, its position, its creation
  source/changes/pairs.rs        snapshots exported with their consistent points
  source/changes/snapshot.rs     the snapshot phase: plan and read
  source/changes/hub.rs          one replication session, its subscribers, holds and tells
  bin/nurt-connector-postgres-certify.rs  (extended) the acknowledging source factory
crates/nurt-connector-postgres/tests/it/
  source/changes.rs, source/changes/*.rs   the part's own tests, `cancel` and `drawn` among them
  faults/source/changes.rs, faults/source/changes/*.rs
  soak/source/changes.rs
  certify.rs, wire.rs, secrets.rs          (extended)
crates/nurt-connector-postgres/benches/source-changes.rs
crates/connectors-testkit/src/postgres/   (extended) servers that replicate; the proxy, in a session
fuzz/fuzz_targets/postgres/pgoutput.rs, binding.rs   (login.rs, state.rs extended)
examples/postgres/replicate/
docs/connectors/postgres/source.md, types.md, README.md, perf/source-changes.md
docs/connectors/postgres/adr/0012-… to 0016-…
xtask/src/bar.rs                 (extended) the part of a source that reads changes
```

## What this plan takes from Testing 4

Testing 4 builds once what both plans need, shaped for change streams as named here; each task
below that uses one says so.

| Id | Testing 4 builds | Change streams need of it | Used by |
|---|---|---|---|
| T4.1 | A TLS-terminating mode of the testkit's proxy, with the testkit's CA | as a design constraint, C5's arms work through it: every cut, hold and record of the proxy, C5's replication awareness among them. A login through it binds to the proxy's certificate, not the server's, so logins through it do not require channel binding, and a test holds that one requiring it fails, which is the protection binding gives | C5, E5 |
| T4.2 | `StandbyPair`: a primary and a streaming standby, promoted on demand | `wal_level=logical` on both; `dbname` in the standby's `primary_conninfo`; the standby's `max_*` at or above the primary's; from 17, `sync_replication_slots` on the standby and `synchronized_standby_slots` on the primary; `hot_standby_feedback`; `promote` returning only once each failover slot the primary held is synchronized on the standby | E6 |
| T4.3 | `Postgres::crash()`, an immediate stop and a start, on a `dedicated()` server alone | an immediate stop at a point the test chooses, the data kept, the server answering again as `crash()` returns; C4 adds the test that a logical slot comes back behind | C4, E4, E5 |
| T4.4 | Liveness: the socket's keepalive and user timeout on every connection, `client_connection_check_interval`, and a silent network's aim | the socket options every connection takes stay in the one function the dial calls (`tune`), which C3's `opened()` calls too | D6, E5 |

Each need is met by Testing 4 alone, with nothing of this plan's before it. `Dialer::opened` is
this plan's (C3), as the coordinator's ruling gives it, where the review had given it to Testing
4: Testing 4 needs no part of it.

---

## Phase A — the decisions, the measurements, and the fork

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
  a caller's stream, (b) SCRAM channel binding, (c) a worker that drains only whole messages, (e)
  a log line without the error's text, (f) a raised applied position sent at once, (g) `messages`
  optional and (h) a configuration whose `Debug` names nothing of the connection, the draft's list
  having left out (e) and having no (f) to (h). Drop "the pin moves to a release as each change
  lands" and "each change is offered upstream; issue 17 is accepted in principle" as plans; keep
  only, as a fact of upstream's, that its maintainer agreed to (a) in issue 17. Add the fork's
  layout as Task A4 decides it, and that an upstream change reaches the fork by a reviewed pull
  request, never by itself.
- [ ] **Step 2: ADR 0013** from `exact-pairs-report.md`'s draft, with two changes. A permanent
  slot of the configured name, whoever made it, is adopted as the slot, never dropped, and only
  behind the checks of Task D4 on every start, the hub's reporting session's included: a pair
  taken beside it starts every stream at or after its position, so adopting loses nothing where
  dropping it would cost a fresh snapshot, and nothing records who made a slot; spike 2's draft
  dropped it. The creation's two limits are both the configuration's `timeouts.lock`, and a
  prepared transaction it waits for is named by its age, never its `gid`.
- [ ] **Step 3: ADR 0014** from `confirmed-position-report.md`'s draft, with the timeline as Task
  A2 finds it can be checked: a cursor holds its timeline, and one on an ancestor timeline at or
  before its switch point is accepted; or, where a logical session cannot read a timeline's
  history, the record says the check is the server's WAL position alone and what that leaves.
- [ ] **Step 4: ADR 0015**, the shared slot: one slot a source configuration, which its change
  streams share and no other pipeline; the hub reports the least of every planned stream's start
  and every joined stream's told cursor, so the slot is never ahead of any stream and may stand
  behind one (spec, *Slot topology*); it rests on the engine planning every stream of an attempt
  before telling any (`hold-back-report.md`, question 1) and on a lost source being started again
  only by `check` and `discover` (D78, Task B1); after a crash on any major, or any restart on 15
  and 16, the slot stands behind the cursor last told, never ahead (D76); a pipeline follows at
  most `resources.partitions − 1` change streams, refused at its start (D75).
- [ ] **Step 5:** blueprint row 12: move these four from owed to done. Commit
  `docs(postgres): record the CDC spikes' decisions`.

### Task A2: Measurements before what rests on them

Throwaway code in the spike harness (`spike-transport/`), changing nothing in the repository, on
15 and 18 at least, each answer with its evidence in `.superpowers/sdd/cdc-spikes/`. Three
inferences decide parts of this plan, so each is measured before the task that rests on it.

- [ ] **Step 1: Does a slot's creation wait on transactions holding an xid in other databases of
  the server?** Two databases; an idle transaction holding an xid in the second; create a
  temporary slot in the first. Spike 2 waited on any xid holder, the running-xacts record being
  the cluster's. The answer decides C4's topology: where it waits server-wide, every test that
  holds an xid or prepares a transaction while slots are made runs on a `dedicated()` server, and
  so do E3's properties that make slots; where it does not, they may share.
- [ ] **Step 2: What does `pgoutput` with `binary 'true'` send for a type with no send function,**
  and for a column `as_text` would read as text? A table holding such a type; a session with the
  crate's `binary` option. The answer, beside the crate's own docs, is ADR 0016's reason for
  reading text.
- [ ] **Step 3: Can a logical replication session read a timeline's history?** `TIMELINE_HISTORY`
  on a session with `replication=database`, through the crate's gated session, or else by a patch
  the answer sizes. Where it can, ADR 0014 and Tasks D4 and E6 keep the timeline check; where it
  cannot, the check is dropped, E6 is worded for the position check alone, and the guide says
  what the check leaves: never a silent gap.
- [ ] **Step 4: Does a walsender take the database's and the role's defaults,** `lc_monetary`
  among them, as a plain session of the same role does? `ALTER DATABASE … SET` and `ALTER ROLE
  … SET lc_monetary` to a currency of 0 decimals; a `money` value inserted; `pgoutput`'s text of
  it against `format('%s', …)` on a plain session. The answer decides how `money` lands (Task
  D3): where it does, the walsender leaves `lc_monetary` as the defaults set it, and every session
  the source opens prints money alike; where it does not, the fallback is taken: `as_text` money,
  and money inside an array or a composite, refused with a typed `Config` error,
  `money_text_refused`, which the guide documents, and a top-level money converted as below.

### Task A3: Spike: arrays and composites in a change stream

A queried read lands an array or a composite as JSON through the server's `to_json`; a table read
by changes lands the same type and value (the coordinator's ruling). `pgoutput` sends their text.
This spike settles how the change stream gets to the same JSON, and gates Task D3. Throwaway
code, on 15 and 19, its record landing on `main`.

**Files:** `docs/connectors/postgres/adr/0016-change-streams-read-pgoutput-s-text.md`

- [ ] **Step 1: Settle what the mechanism must meet:**
  - a composite's fields: `pgoutput` prints a composite as its type was at the WAL position,
    while the catalog shows it as it is now; what an `ALTER TYPE … ADD`, `DROP` or `RENAME
    ATTRIBUTE` between the two does to each mechanism;
  - whether the server's `to_json` uses a type's own cast to `json` (an extension's, as
    `hstore`'s), for an element and for a field;
  - `to_json`'s forms of dates and times, non-finite numbers, an array's dimensions and lower
    bounds, domains, and nesting of arrays and composites in each other;
  - `money`: a top-level value's text, under the role's and the database's `lc_monetary`, made its
    number by the side session (`$1::money::numeric::text`, which `money_in` reads under the same
    locale), as the snapshot's `::numeric::text` makes it; and money inside an array or a
    composite, under currencies of 0, 2 and 3 decimals.
- [ ] **Step 2: Measure the two mechanisms** against the server's own `to_json` over drawn values
  of every element type the type table supports: (1) the decoder renders the literal as `to_json`
  would, composites' field names from the catalog; (2) the server converts it, the literal bound
  as a parameter on a side session, a batch's values in one statement. Each one's agreement and
  its cost a change. A top-level `money` takes the side session whichever is chosen, so the side
  session is the decoder's in either case.
- [ ] **Step 3: ADR 0016:** change streams read `pgoutput` protocol 1's text under the one list of
  settings (Task C1), for the reason A2's second step found; arrays and composites reach the
  queried read's JSON by the mechanism this spike chose, held to `to_json` by E3. **Or, where
  neither holds:** the named fallback, a change stream refusing an array or composite column with
  a typed `Config` error, `as_text_required`, unless `as_text` lists it, where the snapshot and
  the changes both land its text. Commit `docs(postgres): decide how change streams land arrays`.

### Task A4: The fork's layout and CI

In `nurt-sh/pgwire-replication`, whose `main` is upstream's `2b6f49034` and holds upstream's
`ci.yml` and `release.yml`.

**Decisions this task carries out:**
- **`main` carries our patches; a branch `upstream` mirrors upstream.** Upstream's changes reach
  `main` by a merge commit, never by a rebase, and `main` refuses force pushes and deletion. The
  reason: the connector pins a commit by `rev`, and a pinned commit must stay reachable from a
  ref for every clean build that fetches it; a patch branch rebuilt over each upstream change
  would strand every commit pinned before. A merge keeps history whole, and each patch stays one
  commit, offered upstream later as it is. `upstream..main` shows exactly our patches.
- **An upstream change reaches `main` only by a pull request a person reviews and merges** (the
  owner's ruling, recorded in `decisions.md`): the sync opens it, the fork's tests and our checks
  run on it, and nothing merges it by itself, as an unreviewed upstream change would be the
  supply-chain gap the fork closes. A pull request the sync opens with `GITHUB_TOKEN` starts no
  workflow of its own (GitHub runs none for an event that token makes), so the sync's run runs
  the checks itself, through `nurt.yml` called on the merge's commit, and opens the pull request
  only once they pass, its body linking that run; a reviewer who wants them again dispatches
  `nurt.yml` with that branch as its `ref`. `nurt.yml` therefore runs the fork's own tests too,
  as upstream's `ci.yml` runs them, since `ci.yml` cannot be called.
- **`release.yml` goes.** It publishes to crates.io on a `v*` tag; the fork publishes nothing and
  the connector pins by commit. The file is deleted on `main`, and the workflow is disabled in
  the fork's settings too, so that a tag pushed by hand fires nothing whatever a merge brings.
  The fork pushes no tags.
- **`ci.yml` stays upstream's**, running upstream's checks on our patches.

**Files (in the fork):**
- Delete: `.github/workflows/release.yml`
- Create: `.github/workflows/nurt.yml` (our checks, callable), `.github/workflows/sync.yml`
  (upstream, daily), `NURT.md` (what the fork is, its layout, how a pin moves)

- [ ] **Step 1:** Protect `main` (no force push, no deletion, changes by pull request with a
  review). Create `upstream` at `2b6f49034`. Disable the `Release` workflow (`gh workflow
  disable`). The fork is public, as are this repository and the engine's, so no workflow needs a
  token to read them.
- [ ] **Step 2: The owner's settings step:** in the fork's settings, Actions may create pull
  requests ("Allow GitHub Actions to create and approve pull requests"), which the sync's third
  job needs; the coordinator's settings step (`settings.sh`) and the pull request plan's fourth
  phase list it, as the owner sets a repository's settings.
- [ ] **Step 3: `nurt.yml`**, `on: [pull_request, workflow_call, workflow_dispatch]`, with an input
  `ref`, the commit or branch its jobs check out explicitly (`actions/checkout` with `ref:`): a
  called workflow runs in its caller's context, whose default checkout is the caller's commit,
  `main`'s for a scheduled run, so without it the sync would test `main` and open its pull request
  green. Where no `ref` is given (a pull request's own run), the event's commit. Actions pinned by
  SHA as this repository pins them; `permissions: contents: read`. It runs `cargo fmt --check`;
  the crate's own checks as `ci.yml` runs them (clippy of both feature sets, unit, doc and
  integration tests, docs); clippy and the crate's tests with `--no-default-features --features
  scram`, the build the connector uses; our patches' integration tests (Tasks A5 to A11) against
  Postgres 15 and 19 started by the container CLI with `wal_level=logical`, images by the digests
  the testkit names; and `cargo deny check` with this repository's `deny.toml`, fetched from
  `main` at run time. A job that builds the integration branch against the candidate commit joins
  in Task E12.
- [ ] **Step 4: `sync.yml`**, daily and on dispatch, from `main` (scheduled workflows run only
  from the default branch), in three jobs:
  1. **merge**, `permissions: contents: write`: fetch upstream's default branch; where it has not
     moved, end, and the jobs after it are skipped; where it has, fast-forward `upstream`, merge it
     into a branch `sync/upstream` cut from `main`, and push that branch; where upstream's change
     touches `.github/workflows/`, fail, saying a person makes the merge by hand, as
     `GITHUB_TOKEN` cannot push a change to a workflow and the fork stores no other token (the
     owner's ruling, `decisions.md`);
  2. **checks**, a job-level `uses: ./.github/workflows/nurt.yml` with `ref: sync/upstream`'s
     commit the first job pushed, `permissions: contents: read`;
  3. **pull request**, `needs` both, `permissions: pull-requests: write` and `contents: read`:
     once the checks pass, open or update the pull request from `sync/upstream` to `main`, its
     body linking the run; where they fail, nothing opens and the run fails, naming the check.

  A person merges the pull request after review. A scheduled workflow GitHub disables after 60
  days of a quiet repository is re-enabled from the fork's Actions page; `NURT.md` says so.
- [ ] **Step 5: `NURT.md`:** the fork is maintained by nurt, upstream later; the branches; that
  an upstream change merges only after review; that the connector pins `main` by commit and a pin
  move is a commit of its own in nurt-connectors; that no patch is offered upstream without the
  owner.
- [ ] **Step 6:** Open the pull request; dispatch `sync.yml` once, which finds upstream unmoved and
  skips its checks and pull request; dispatch `nurt.yml` with `ref` set to a branch of a known
  failing commit, made for the purpose, to see it check out that commit and fail; merge after
  review.

### Tasks A5 to A11: The fork's seven patches

Each is a pull request to the fork's `main`, one commit of the patch and its tests, in upstream's
style. (a), (b), (c) and (e) follow the transport report's patched copy
(`spike-transport/vendor/pgwire-replication`, diff +153 −15), which proved each against Postgres
15 and 18; (f), (g) and (h) come from this plan's review. Each test that needs a server runs in
`nurt.yml`'s integration job, and skips where its variable names no server.

**Task A5: (a) connect on a caller's stream** (~50 lines, `tokio_client.rs`).
- Produces: `ReplicationClient::connect_on_stream<S>(stream: S, config: ReplicationConfig)` and
  `connect_gated_on_stream`, `S: AsyncRead + AsyncWrite + Unpin + Send + 'static`, refusing any
  `TlsConfig` mode but `Disable` (issue 17's terms); the crate sends its startup message on the
  stream as given, with the startup options the configuration holds.
- [ ] Failing tests: `a_gated_session_runs_on_a_stream_it_was_given` (a TCP stream the test opens:
  `IDENTIFY_SYSTEM` answers); `a_stream_with_a_tls_mode_is_refused` (no I/O happens);
  `a_session_on_a_given_stream_streams_from_a_slot` (create a temporary slot, start, one insert
  arrives). Run; they fail to compile. Implement; run; pass. Commit
  `feat: connect on a stream the caller opens`.

**Task A6: (b) SCRAM channel binding** (~70 lines, `auth/scram.rs`, `config.rs`, `worker.rs`).
- Produces: `ChannelBinding { tls_server_end_point: Vec<u8>, required: bool }` on
  `ReplicationConfig`; the client offers `SCRAM-SHA-256-PLUS` with the gs2 header
  `p=tls-server-end-point,,` where the server offers it and a binding is given; refuses, before
  sending a password, a required binding the server does not offer.
- [ ] Failing tests: unit tests of the client-first and client-final messages with and without a
  binding (`c=` is the base64 of the gs2 header and the digest); integration, over TLS the test
  opens with rustls on a CA it makes: `a_bound_login_with_binding_required_streams`,
  `a_wrong_digest_is_refused_by_the_server`, `binding_required_over_plaintext_is_refused`. Run;
  fail. Implement; run; pass. Commit `feat: bind SCRAM to the TLS session`.

**Task A7: (c) drain only whole messages** (25 lines, `framing.rs` +22, `worker.rs` +3).
- Produces: `MessageReader::completes_from(&self) -> bool`; the drain phase reads only messages
  wholly buffered, so a message still arriving is read under the wait phase's timers.
- [ ] Failing tests: unit tests of `completes_from` at every cut of a buffered message;
  integration `a_slow_link_keeps_feedback_flowing`: 10 MB of wide rows through a proxy in the
  test that forwards 8 KiB every 4 ms, `wal_sender_timeout` 2 s on the session, status interval
  and idle wakeup 100 ms: the session lives, and the longest gap between status updates is under
  the timeout. Run on the unpatched code; it ends in `EOF` (spike 1's `starve`). Implement; run;
  pass. Commit `fix: drain only messages wholly buffered`.

**Task A8: (e) log without the error's text** (5 lines, `tokio_client.rs:170`).
- [ ] Failing test: `a_failed_worker_logs_no_error_text`: a subscriber captures every event of
  target `pgwire_replication`; a session refused for a missing database whose name is a canary
  logs nothing holding the canary. Run; fail. Log the termination without `{e}`; the caller gets
  the error. Run; pass. Commit `fix: log a worker's end without its error's text`.

**Task A9: (f) send a raised applied position at once** (`worker.rs:434-460`).
- The worker sends a raised applied position only once `status_interval` has passed, so a tell
  waits up to that interval, and each commit that moves the slot waits on it: the engine awaits
  each stream's `committed` in turn (`coordinator/acks.rs:208-221`).
- Produces: `update_applied_lsn` of a position above the last sent wakes the worker, which sends
  a status update carrying it at once, whatever its interval, both where it waits for the socket
  and where it is parked in `send_event_backpressured` (`worker.rs:663-724`) because its consumer
  holds it back, as a hub with a full queue does; a position not above it sends nothing.
- [ ] Failing tests: `a_raised_position_is_sent_at_once` (status interval 15 s: the update the
  test's proxy records, and `confirmed_flush_lsn`, follow the call within 2 s, far inside the
  interval); `a_raised_position_is_sent_at_once_while_parked` (buffer 4, the consumer reading
  nothing while a backlog arrives: the same); `a_raised_position_is_sent_at_once_while_draining_
  a_backlog` (the consumer reading as fast as it can through a backlog of thousands of
  transactions, so the worker stays in its drain phase between waits: the same);
  `a_position_not_raised_sends_nothing`. Run; fail. Implement; run;
  pass. Commit `feat: send a raised applied position at once`.

**Task A10: (g) `messages` optional** (`worker.rs:333-334`).
- The crate always asks `pgoutput` for logical messages (`messages 'true'`): one larger than the
  largest message the session takes ends the stream with `MessageTooLarge` at every restart, at
  the same position, and the connector reads none.
- Produces: `ReplicationConfig::with_messages(bool)`, `true` by default as now; `false` leaves
  the option out of `START_REPLICATION`.
- [ ] Failing tests: `a_session_without_messages_is_sent_none` (a `pg_logical_emit_message`
  transactional and not, of 2 MiB, with a largest message of 1 MiB: the session streams past it);
  `messages_are_sent_by_default`. Run; fail. Implement; run; pass. Commit
  `feat: let a session leave logical messages out`.

**Task A11: (h) a configuration whose `Debug` names nothing of the connection** (`config.rs:319-337`).
- `ReplicationConfig` derives `Debug` over its user, password, database and host.
- Produces: a hand-written `Debug` that names its fields' presence alone, as `"<redacted>"`, and
  the same for `TlsConfig`'s paths.
- [ ] Failing test: `debug_names_nothing_of_the_connection` (each field a canary: none in `{:?}`
  or `{:#?}`). Run; fail. Implement; run; pass. Commit `fix: redact a configuration's Debug`.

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
| D139 (new) | One declaration, a stream's, replaces the connector's `ACKNOWLEDGES`: `StreamSpec::with_acknowledged(bool)`; the SDK derives from it what the factory and certification need; `S-ACK` takes the first stream read as changes, else incrementally, that declares it, and is inapplicable where none does | `ACKNOWLEDGES` is the connector's, and `S-ACK` falls back to an incremental stream (`testing/source/acks.rs:43`): the Postgres source, acknowledging for its change streams, would fail `S-ACK` on its queried certification, whose cursor-column stream keeps no position. Tuning the fixture instead is forbidden |
| D138 (new) | `Emitter::behind` takes a lag in records or in bytes, either optional, beside the headroom (`SourceEvent::Behind`) | A slot's lag is bytes of WAL; a source that cannot count records would have to invent a count |

What waits, and why: **D77** (an attempt on `plan`): the hub rebuilds what it holds from each
plan it hears, and D78 closes the window that made an attempt boundary necessary; it may land
later as hardening. **D44** (a plan's share of the partition limit): a snapshot splits as the
queried planner does, within its own maximum. **D70, D66, D72** (PR 6: the re-plan interval and
read events): no change-stream test waits on a re-plan once D75 refuses at the start and Task D8
checks a publication before each tell; every fault aim below is a statement the testkit's proxy
holds or a row of Postgres's catalogs. The one path left untested until D70 lands is a following
run's re-plan reaching the plan's publication check, which the same function's direct tests
hold. **D122, D123, D81** (PR 5's test drivers): the change stream's cancellation and drawn
tests use `Drain` as the queried source's do.

- [ ] **Step 1:** Write the brief from this table and `hold-back-report.md`, then the PR, commit by
  commit, each with its RED.
- [ ] **Step 2:** Merge once CI, mutants and the branch simulation nightly are green.

### Task B2: The pin move to engine PR 7

**Files:** `Cargo.toml`, `examples/rust/Cargo.toml`, `STYLE.md`, every
`nurt-sh/nurt/blob/<commit>` link, the examples index's `--rev`, the three lockfiles; the
queried source's streams, which declare no acknowledgment.

- [ ] **Step 1:** Move the pin as `CONTRIBUTING.md` says, in one commit; `just lock`.
- [ ] **Step 2:** The queried source's streams declare `with_acknowledged(false)` where D139 asks a
  declaration; its certification reports stay as they are, `S-ACK` inapplicable, read first from
  the report and asserted as observed. (The reports change when the source first acknowledges, in
  Task E1.)
- [ ] **Step 3:** The fault test of the killed shipped binary still converges: under D78 the
  attempt fails and the next one starts the binary again. `just ready` on 18 and on 15. Commit
  `build: move the engine pin to <commit>, adopting nurt#<n>`.

---

## Phase C — `main` first

Each task is whole on `main` without change streams, a pull request squash-merged there, after
Testing 4's shared pieces.

### Task C1: One list of the settings that shape text

A session's settings shape the text of a value: the source's sessions set them
(`connect.rs:416-431`), and a replication session, which takes its settings as startup options,
must be set by the same list, or a database whose `bytea_output` is `escape`, or whose
`search_path` or `quote_all_identifiers` changes a `reg*` value's text, lands one value two ways.
A queried read already takes a text-read value by its type's output function, its null kept
(`types/read.rs:337-365`: `format('%s', …)`, a `character` read whole by its binary form), which
is the text `pgoutput` sends: that part needs no change, and E3 holds it.

**Files:**
- Modify: `src/connect.rs`, `src/connect/tests.rs`, `src/connect/tests/server/session.rs`

**Interfaces:**
- Produces:
  ```rust
  /// The settings that shape a value's text, each `(name, value)`, which every session the
  /// source and the destination open is set by, in this order: `quote_all_identifiers` off
  /// first, `standard_conforming_strings` on, `client_encoding` UTF8, `TimeZone` UTC, `DateStyle`
  /// ISO, `IntervalStyle` iso_8601, `extra_float_digits` 3, `bytea_output` hex.
  pub(crate) const SHAPING: [(&str, &str); 8];
  /// `purpose`'s settings as a startup message's `options`: `SHAPING`, its `search_path` and its
  /// `application_name`, each `-c name=value`, a space or backslash in a value escaped.
  pub(crate) fn startup_options(purpose: &Purpose) -> String;
  ```
  `settings()` is built from `SHAPING` and sets nothing of it otherwise.

- [ ] **Step 1: Failing test:** `the_startup_options_set_what_the_settings_set` (a plain session
  given `startup_options` and one given `settings()`, on a database whose defaults differ in every
  setting of `SHAPING`, `search_path` and `quote_all_identifiers` among them: `SHOW` of each is
  equal). Run; it fails to compile.
- [ ] **Step 2:** Implement. **Step 3:** Run; pass, and the session tests as they were.
- [ ] **Step 4:** `just lint`, `just test postgres`, `just mutants-diff`; commit
  `refactor(postgres): set every session by one list of settings`.

### Task C2: SCRAM's iteration count, bounded

The server names SCRAM's iteration count, and the client's `Hi()` runs it synchronously: a
hostile server can spend a worker's CPU for as long as it likes, in `tokio-postgres` and in the
crate alike. The login watch both transports run under refuses it before the client sees it.

**Files:** `src/connect/login.rs`, its tests, `fuzz/fuzz_targets/postgres/login.rs`,
`fuzz/seeds/postgres/login/`, `docs/connectors/postgres/destination.md` and `source.md` (the
Errors tables, and the limits, where the bound is listed)

- Produces: `login::MOST_ITERATIONS: u32 = 1_048_576` (2²⁰, 256 times Postgres's default of
  4,096, about a second of one core at worst); a server-first message asking more, or a count no
  `u32` holds, ends the login as `Auth`, `login_iterations_exceeded`, naming the bound and the
  count, before the client reads it, its hint to set the role's password again under a
  `scram_iterations` within the bound.
- [ ] **Step 1: Failing tests,** of the watch's decision on a server-first message's bytes, so no
  test runs 2²⁰ rounds: `a_server_asking_more_iterations_than_the_bound_is_refused` (2²⁰ + 1);
  `a_count_past_a_u32_is_refused`; `the_bound_itself_is_allowed`; and one through the scripted
  server of `connect/tests/server/scripted.rs`, asking 2²⁰ + 1, refused with no client-final
  message sent. Seeds `sasl_iterations_past_the_bound`, `sasl_iterations_at_the_bound`,
  `sasl_iterations_past_u32`; the target holds the refusal for any count past the bound.
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass; `just fuzz-check`.
- [ ] **Step 5:** `just lint`, tests, `just mutants-diff`; commit
  `fix(postgres): refuse a SCRAM login that asks too many iterations`.

### Task C3: `Dialer::opened`, the one place a stream to the server is made

**Files:** `src/connect.rs`, `src/connect/tls.rs`, `src/connect/tests/server/tls.rs`,
`src/connect/tests/server/login.rs`

**Interfaces:**
- Produces:
  ```rust
  /// A stream to the server, made as every connection's is, before any login: the socket and its
  /// options (T4.4), the SSLRequest, TLS through the connector's own `ClientConfig` with the
  /// server's certificate kept, and the watch that ends a login the configuration does not allow.
  pub(crate) struct Opened { pub stream: Box<dyn Duplex>, pub certificate: Option<Vec<u8>> }
  /// What a protocol runs over: `AsyncRead + AsyncWrite + Unpin + Send`, plain or TLS.
  pub(crate) trait Duplex: AsyncRead + AsyncWrite + Unpin + Send {}
  impl Dialer { pub(crate) async fn opened(&self) -> Result<Opened>; }
  ```
- The existing dial is refactored onto it: in the clear it takes `opened()` whole; over TLS
  `tokio-postgres` sends its own SSLRequest, so it takes from the same place the socket, the
  `Secured` connector and the watch `opened()` uses, and runs them through `connect_raw` as now.
- [ ] **Step 1: Failing tests:** each TLS refusal the dial's tests hold (an untrusted certificate,
  a name that does not match, a server without TLS, a handshake the server ends, `verify-ca`, a
  client certificate) over both paths, `dial` and `opened`, with the same code and the same
  message; `opened_in_the_clear_is_the_dial_s_stream`.
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass.
- [ ] **Step 5:** `just lint`, tests, `just mutants-diff`; commit
  `refactor(postgres): make a stream to the server in one place`.

### Task C4: Servers that replicate

The testkit's servers have no `wal_level=logical` today, the default ten slots and senders face
24 tests at once, `max_prepared_transactions` is 0, and a test database cannot be dropped while a
logical slot of it exists, which `DROP DATABASE … WITH (FORCE)` refuses, nor while a transaction
it prepared is left.

**Files:**
- Modify: `crates/connectors-testkit/src/postgres/container.rs` (the three lists of settings,
  `TEST_SETTINGS`, `CERTIFICATE_SETTINGS` and `TMPFS_SETTINGS`, and the start script's locales),
  `src/postgres/container/arguments.rs` (the tmpfs server's start script takes them too),
  `src/postgres/dropping.rs`, `src/postgres/database.rs`, `src/postgres.rs`, `src/bench.rs`,
  `src/bin/connectors-testkit-postgres.rs`, `scripts/postgres/server.sh`,
  `scripts/postgres/untested-in-server.txt` if a phrase is new, `scripts/untested.sh` where it
  names the servers whose logs it reads, `CONTRIBUTING.md` (the variable)
- Test: `crates/connectors-testkit/tests/it/postgres.rs`, `just untested-check`

**Interfaces:**
- Produces:
  ```rust
  impl Database {
      /// This database's role, given the `REPLICATION` attribute, which a change stream's role
      /// needs and a queried read's does not.
      pub async fn replicating(&self) -> Self;
      /// A slot's name of this database's own, `<database>_<suffix>`, within Postgres's 63 bytes
      /// and alphabet: slots are the server's, not a database's, so two tests never share one.
      pub fn slot(&self, suffix: &str) -> String;
  }
  impl Postgres {
      /// A bench server that decodes logically, for the change stream's bench alone.
      pub async fn bench_replicating() -> Option<Self>;
      /// The server the change streams' tests share, where Task A2 finds a slot's creation waits
      /// server-wide: the one `NURT_TEST_POSTGRES_REPLICATING_URL` names, as `shared()` takes
      /// `NURT_TEST_POSTGRES_URL`, or one a test process starts where none is named.
      pub async fn shared_replicating() -> Option<&'static Self>;
  }
  ```
- Every test server runs with `wal_level=logical`, `max_replication_slots=128`,
  `max_wal_senders=128` and `max_prepared_transactions=8`, whatever it is started for: the three
  lists of `container.rs` and the tmpfs server's start script all hold them, so a test of change
  streams finds them on any server a recipe or a test starts. The server group runs 24 tests at
  once; a change-stream test holds at most three senders and two slots; walsenders do not count
  against `max_connections` from Postgres 12 on. **The benches:** a timed round takes
  `Postgres::bench()`, whose `bench::SETTINGS` this leaves as they are, so the destination's and
  the queried source's papers keep their conditions; `just bench-check` runs on the shared test
  server, which measures nothing. The change stream's bench takes `bench_replicating()`,
  `bench::SETTINGS` and the logical settings, which its paper states.
- **Where tests that make slots run,** from Task A2's first step. Where a slot's creation waits on
  every xid holder of the server, a creation on the shared server would wait on the transactions
  of every other test there, the destination's staging and Testing 3's held commits among them:
  so the change streams' tests share a server of their own, `Postgres::shared_replicating()`,
  used by them alone, on which nothing holds a transaction long but what a change-stream test
  holds itself; and a test that holds one open or prepares one while slots are made, D4's creation
  tests among them, runs on a `dedicated()` server. Nextest runs each test in a process of its
  own, so a server a process starts on first use would be one a test: as `shared()`'s server is,
  this one is started for the run by `scripts/postgres/server.sh` through the testkit's binary,
  which exports its URL and CA as `NURT_TEST_POSTGRES_REPLICATING_URL` and
  `NURT_TEST_POSTGRES_REPLICATING_CA`, named by the layout's rule for a database's server
  (`NURT_TEST_<DATABASE>_*`) and listed in `CONTRIBUTING.md`'s variables; the trap on the
  recipe's exit removes it as it removes the other, and `postgres_server_log` writes both servers'
  logs, so the mutation recipes scan each. Where a creation does not wait server-wide, the change
  streams' tests take `shared()`, only the tests that hold an xid take `dedicated()`, and no
  second server is started.
- The start script generates two locales whose currencies have 0 and 3 decimals (as `ja_JP` and
  `ar_KW` have, held by the test below), for `lc_monetary`.

- [ ] **Step 1: Failing tests:** `every_server_decodes_logically` (`SHOW wal_level` is `logical`,
  and a temporary logical slot is made and dropped by a role `replicating` gave the attribute);
  `a_database_with_a_logical_slot_is_dropped` (a permanent slot made, held active by a session,
  and the database dropped with its clone: no database and no slot left);
  `a_database_with_a_prepared_transaction_is_dropped` (rolled back first, by its `gid`, the
  testkit's own); `a_tmpfs_server_decodes_logically`; where the second server is started,
  `the_run_s_replicating_server_is_shared_and_its_log_read` (two test processes reach the one
  server the variable names, and `postgres_server_log` writes its log);
  `money_has_0_and_3_decimals_where_the_locales_say`
  (`scale('0'::money::numeric)` under each); `a_crash_leaves_a_slot_where_it_was_last_saved` (a
  `dedicated()` server, a slot told past its creation, then T4.3's `crash`: it reads back at its
  creation's position, as spike 3 found).
- [ ] **Step 2:** Run; fail. **Step 3: Implement.** `Dropping` rolls back each prepared transaction
  of the database, `ROLLBACK PREPARED` run on a connection to that database, as Postgres asks,
  ends each walsender of it and drops its slots before the `DROP DATABASE`.
  **Step 4:** Run; pass. `just test testkit`, `just untested-check`.
- [ ] **Step 5:** Commit `test(testkit): servers that decode logically`.

### Task C5: The proxy, in a replication session

The proxy reads the protocol and knows `COPY` out and in, but not a replication session's
`CopyBoth`. It works in the clear and through Testing 4's TLS-terminating mode (T4.1), and so do
these. A login through the TLS-terminating mode binds to the proxy's certificate, not the
server's, so a connection through it is configured with `channel_binding: prefer`, never
`require`: binding exists to refuse a server end that is not the server's, and a test holds that
it does.

**Files:**
- Modify: `crates/connectors-testkit/src/postgres/proxy.rs`, `proxy/hold.rs`, `proxy/cut.rs`
- Create: `crates/connectors-testkit/src/postgres/proxy/feedback.rs`
- Test: `crates/connectors-testkit/tests/it/proxy.rs`

**Interfaces:**
- Produces:
  ```rust
  impl Proxy {
      /// Holds the next simple query whose SQL starts with `sql` before the server sees it, as
      /// `CREATE_REPLICATION_SLOT`, `IDENTIFY_SYSTEM`, `START_REPLICATION`, or a plan's or a read's
      /// first statement.
      pub fn hold_query(&self, sql: &'static str) -> Held;
      /// Holds the answers to the next Parse whose statement's text starts with `sql`, on
      /// whichever connection sends it, as `hold_answers_to_parse` holds the next Parse of any:
      /// a plan's membership check held, and not a tell's that comes first.
      pub fn hold_answers_to_parse_of(&self, sql: &'static str) -> Held;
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

- [ ] **Step 1: Failing tests,** each against a server of C4, each in the clear and through T4.1:
  `a_held_start_reaches_the_server_once_released` (a replication session's `START_REPLICATION`
  held: the slot is inactive until released); `the_feedback_a_session_sends_is_recorded` (a
  session told two positions: both recorded, in order); `a_session_cut_mid_transaction_ends` (a
  transaction of 4 MiB of wide rows, `cut_after(1 MiB)`: the client's next receive fails, the
  walsender is gone); `a_parse_hold_takes_only_the_statement_it_names` (two connections each
  preparing a statement, the one named second: the first's answers pass, the second's are held).
  Through T4.1 alone: `a_login_requiring_binding_through_the_proxy_fails` (a connection with
  `channel_binding: require`: refused, as the end the proxy shows is not the server's).
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass.
- [ ] **Step 5:** Commit `test(testkit): hold, cut and hear a replication session`.

### Task C6: The bar's part for a source that reads changes

`xtask bar` knows two roles by their modules, and the source role's requirements are met by its
queried streams' files: a change source would pass with no test of its own. A source's change
streams become a part the bar holds to its own tests, found by convention as roles are, by its
module, `src/source/changes.rs`, never by a connector's name; a declaration in the manifest would
be a second truth that can drift. MySQL's, Oracle's and MongoDB's change sources take the same
module and the same requirements.

**Files:**
- Modify: `xtask/src/bar.rs`, `xtask/src/bar/tests.rs`, `CONTRIBUTING.md` (the definition of done,
  the layout table and the layout of tests), `docs/blueprint.md` (the part, for a later connector)

**Interfaces:**
- Produces: where a connector has `src/source/changes.rs`, four requirements beside its roles',
  each id qualified by its role:
  | Id | Met by |
  |---|---|
  | `tests:source/changes` | `tests/it/source/changes.rs` |
  | `faults:source/changes` | `tests/it/faults/source/changes.rs` |
  | `soak:source/changes` | `tests/it/soak/source/changes.rs`, with `soak` declared |
  | `cancel:source/changes` | a `cancel.rs` beneath a `tests` module of `src/source/changes/`, or in `tests/it/source/changes/` |
- What else the bar binds for the part it binds already, by the files a change source adds: its
  fuzz targets' `seeds:` and `options:`, and its bench's `paper:`.

- [ ] **Step 1: Failing tests** in `bar/tests.rs`, on fixtures: `a_source_that_reads_changes_needs_
  their_own_tests` (a fixture with the module and none of the four files: four unmet, each named);
  `each_requirement_of_the_changes_part_is_met_by_its_file`; `a_source_without_the_module_owes_
  nothing_of_the_part`; `owes_may_name_a_requirement_of_the_part`.
- [ ] **Step 2:** Run (`cargo test -p xtask bar`); fail. **Step 3:** Implement. **Step 4:** Run;
  pass; `just bar` says Postgres meets the bar, as `main` has no `src/source/changes.rs`.
- [ ] **Step 5:** `CONTRIBUTING.md`: the part in the definition of done (lines 1, 7, 17 and 18
  name it beside each role), a row of the layout table for it, and in *Integration tests*
  (`source::changes::`, `faults::source::changes::`, `soak::source::changes::`). Commit
  `build: hold a source's change streams to the bar`.

---

## Phase D — the change source, on `feat/postgres-cdc`

Cut `feat/postgres-cdc` from `main` once Phases A to C have merged. Its first commit adds
`src/source/changes.rs` with nothing in it but its module doc, and names in the manifest's `owes`
the four ids of the part, each beside the task that meets it, so that `just lint` holds from the
first task on.

### Task D1: The transport

**Files:**
- Modify: `Cargo.toml` (the workspace's `pgwire-replication`, by `rev`, `default-features =
  false, features = ["scram"]`), `crates/nurt-connector-postgres/Cargo.toml` (and its `fuzz`
  list), `deny.toml` (`allow-git` admits `https://github.com/nurt-sh/pgwire-replication`, with
  why), the three lockfiles, `fuzz/Cargo.toml`, `src/fuzzing.rs`
- Create: `src/connect/binding.rs`, `src/source/changes/lsn.rs`,
  `src/source/changes/replication.rs`, their tests; `fuzz/fuzz_targets/postgres/binding.rs`,
  `binding.options`, `fuzz/seeds/postgres/binding/`
- Test: `src/source/changes/replication/tests/server.rs`

**Interfaces:**
- Consumes: `Dialer::opened`, `Opened` (C3); `SHAPING`, `startup_options` (C1).
- Produces:
  ```rust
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
  /// A WAL position and the timeline it is on, which a cursor holds; the timeline is checked
  /// where Task A2 found a logical session can read a timeline's history. A mark's and a
  /// transaction's end take the streaming session's timeline, from its `IDENTIFY_SYSTEM`; a
  /// pair's, its creating session's; where the slot stands, the server's timeline as a session's
  /// `IDENTIFY_SYSTEM` names it, never another reading of it. Where A2 finds no
  /// history can be read, `Position` is `Lsn` alone and the cursors hold no timeline.
  #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
  pub(crate) struct Position { pub lsn: Lsn, pub timeline: u32 }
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
  /// The creation's consistent point, on the timeline the creating session's `IDENTIFY_SYSTEM`
  /// named, and its snapshot's name.
  pub(crate) struct Created { pub point: Position, pub snapshot: Option<String> }
  pub(crate) struct Streaming { .. }
  impl Streaming {
      pub(crate) async fn next(&mut self) -> Result<Event>;  // cancel-safe
      pub(crate) fn tell(&self, at: Lsn);                     // sent at once, patch (f)
      pub(crate) async fn stop(self) -> Result<()>;
  }
  pub(crate) enum Event {
      Begin { commit: Lsn, time: i64 },   // Begin's final_lsn, and its commit time in µs, UTC
      Commit { end: Lsn },
      Message(Bytes),                      // R, Y, O, I, U, D, T as pgoutput sends them
      Keepalive { end: Lsn },
  }
  ```
- `Replicating` is the session's purpose: `application_name` `nurt-postgres-changes`,
  `search_path` `pg_catalog`, `SHAPING` by `startup_options`; for a creating session,
  `lock_timeout` at `timeouts.lock`. It leaves `lc_monetary` as the role's and the database's
  defaults set it, as every session of the source does, so `money` prints alike in the snapshot
  and the changes (Task A2's fourth step holds it).
- The wrapper builds the crate's configuration only to connect and keeps none of it; sets every
  session's `ack_lsn` to the position the caller passes, never leaving it unset; asks for no
  logical messages (patch (g)); an event buffer of 4; a largest message of the engine's frame, a
  larger one refused `limit_exceeded` with that limit, as a `Data` error; a status interval and an
  idle wakeup of a quarter of `wal_sender_timeout`, read by `SHOW` on the gated session, or 10 s
  each where it is 0, which disables the server's timeout; maps the crate's errors by their
  `SQLSTATE` through `connect/errors.rs`, keeping Postgres's text only for the classes listed
  there. A publication is checked to exist by SQL on the gated session before
  `START_REPLICATION`, as Postgres 18 streams nothing from a missing one.

- [ ] **Step 1: Failing unit tests and properties:** `lsn` parses and prints every `u64` back to
  itself, reads `0/02B7BB50` and `0/2B7BB50` alike, refuses anything else; `Sequence` orders as
  its bytes; `slot_names_outside_postgres_s_alphabet_are_refused`; `end_point` of certificates
  `rcgen` signs with each algorithm is the digest by the right hash.
- [ ] **Step 2: Failing server tests**, each on every major: `a_temporary_slot_exports_a_snapshot_
  another_session_imports`; `a_session_never_moves_the_slot_on_its_own` (a session started ahead
  of the slot with `acknowledged` at the slot's position, reading 12 s while a writer commits: the
  slot never moves, and the proxy's `feedback` holds only that position);
  `a_told_position_is_the_slot_s_at_once` (told X: the slot shows X within 2 s, and no update
  the proxy recorded is past X); `a_mixed_case_publication_streams` and
  `a_missing_publication_is_refused_on_every_major` (`publication_missing`);
  `a_held_back_session_lives_past_wal_sender_timeout` (`wal_sender_timeout` 2 s for the role, no
  receive for 8 s: the session lives, then delivers every row in order);
  `a_server_without_a_sender_timeout_is_streamed_from` (`wal_sender_timeout` 0 for the role);
  `a_session_is_set_as_every_session_is` (`SHOW` of each of `SHAPING` on the gated session, on a
  database whose defaults differ); `a_login_the_configuration_does_not_allow_ends_before_the_
  password`; `a_bound_login_streams_over_tls` (`verify-full`, `channel_binding: require`);
  `a_refused_login_names_nothing_of_the_connection` (a wrong password and a missing database, each
  a canary: no canary in the error, its causes or any event the test's subscriber hears).
- [ ] **Step 3:** Run; fail. **Step 4: Implement.** Pin the fork's `main` after Task A11;
  `just lock`. **Step 5:** Run; pass.
- [ ] **Step 6: The fuzz target `postgres_binding`:** any bytes as a certificate give an
  `EndPoint` or a typed refusal, never a panic; seeds are certificates of each algorithm and
  their truncations; options set `-malloc_limit_mb`.
- [ ] **Step 7:** `just lint`, the tests, `just fuzz-check`, `just mutants-diff`; commit
  `feat(postgres): open a replication session as every connection opens`.

### Task D2: The configuration, discovery and `check`

**Files:**
- Modify: `src/source/config.rs`, `src/source.rs`, `src/source/catalog.rs` (a published table is
  no queried stream), `src/source/changes.rs` (the spec of a change stream), the manifest's `owes`
  (`tests:source/changes` goes), `fuzz/seeds/postgres/config/`
- Create: `src/source/changes/published.rs`, its tests; `tests/it/source/changes.rs`
- Test: `src/source/changes/published/tests/server.rs`, `tests/it/source/changes.rs`

**Interfaces:**
- Produces:
  ```rust
  pub struct PostgresSourceConfig {
      // … as now, and:
      /// The publication whose tables are read as change streams; none where absent, and every
      /// table is a queried stream.
      pub publication: Option<String>,
      /// The logical replication slot the change streams share, which the publication needs, and
      /// which serves this pipeline alone.
      pub slot: Option<String>,
      /// Whether the source creates the slot where it does not exist; false by default.
      #[serde(default)] pub create_slot: bool,
  }
  /// A table of the publication, as discovery found it.
  pub(crate) struct Published {
      pub table: Table,                 // its published columns only, in attnum order
      pub identity: Identity,           // Key (the primary key) or Full
      /// How it is published, as found.
      pub membership: Membership,
  }
  /// How a table is published, which a change stream's cursor carries from its first plan on, so
  /// a new run or a respawned source holds the catalog to what the stream started under, not to
  /// what it found itself: a table dropped and made again, or dropped from the publication and
  /// added back, whichever way the publication names it, is another membership.
  #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
  pub(crate) struct Membership {
      /// The table's oid.
      pub table: u32,
      /// Its row of `pg_publication_rel`, its schema's of `pg_publication_namespace`, or the
      /// publication's own oid where it publishes all tables.
      pub by: PublishedBy,
      /// The publication's `pubinsert`, `pubupdate`, `pubdelete` and `pubtruncate`.
      pub publish: Publish,
      /// The publication's `pubviaroot`.
      pub via_root: bool,
      /// Whether a row filter, or a column list, applies to the table.
      pub row_filter: bool,
      pub column_list: bool,
  }
  #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
  pub(crate) enum PublishedBy { Table(u32), Schema(u32), AllTables(u32) }
  pub(crate) async fn published(tx: &Transaction<'_>, config: &PostgresSourceConfig)
      -> Result<Vec<Published>>;
  /// Refuses a table no longer published as `membership` says it was, as `Config`, coded
  /// `publication_changed`: a change between was never sent, so no retry heals it, and the guide
  /// says the pipeline starts again with a new one. At a plan it runs `PLAN_HOLDS`, which reads
  /// the table's columns beside its membership; at a tell, `TELL_HOLDS`, the membership alone.
  pub(crate) async fn holds(client: &Client, table: &Published, membership: Membership,
      at: Checked) -> Result<()>;
  pub(crate) enum Checked { Plan, Tell }
  pub(crate) struct ChangeStream { published: Arc<Published>, .. }
  impl ReadStream<PostgresSource> for ChangeStream { type Cursor = ChangeCursor; .. }
  /// The column of a change stream that holds when its row's version began: a change's
  /// transaction's commit time, or a snapshot row's pair's time.
  pub(crate) const COMMITTED_AT: &str = "_pg_committed_at";
  ```
- A change stream's spec: its published columns, each read as a queried read reads it (the same
  `Reading`, JSON for arrays and composites by `to_json`, text by each type's output, `as_text`
  as a queried read takes it), then `_pg_committed_at` (`timestamp(Microsecond, UTC)`, not
  null); its primary key; read mode `Cdc` alone; `Checkpointing::OnDemand`; not replayable;
  change time `_pg_committed_at`; acknowledged (D139). Under ADR 0016's fallback, an array or
  composite column `as_text` does not list is refused, `as_text_required`, naming it.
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
  (`server_in_recovery`: a change stream reads a primary in this round, the owner's ruling; a
  standby promoted to primary through a failover slot is read as a primary, Task E6). A column
  list is read as published: the stream holds those columns, and the snapshot reads them alone; a
  generated column is in the stream only where Postgres publishes it
  (`pg_publication_tables.attnames`). A publication of all tables, or of a schema's, is read as
  one of tables: each table it publishes is a change stream.
- **What `check` verifies beyond the queried source's:** the role may replicate (`rolreplication`
  or superuser, else `replication_denied`, hinting `ALTER ROLE … REPLICATION` with the role
  unnamed); each change stream's table still stands as discovery found it (`stream_changed`) and
  is published as it was found (`publication_changed`); the slot, as every start checks it (Task
  D4): a logical slot of `pgoutput` on `current_database()`, neither temporary nor `two_phase`
  (`slot_mismatch`), not lost (`retention_lost` for `wal_status` `lost`, `conflicting` from 16,
  or an `invalidation_reason` from 17), held by no session (`slot_active`, saying a session holds
  it and never its `application_name`), or absent with `create_slot` set (`slot_missing` where it
  is not).

- [ ] **Step 1: Failing configuration tests** (`source/config/tests.rs`):
  `a_publication_needs_a_slot_and_a_slot_a_publication`, `create_slot_is_off_by_default`,
  `slot_names_outside_postgres_s_alphabet_are_refused`, `the_schema_lists_the_new_fields`. Seeds
  for `postgres_config`: a source with a publication and a slot, each refusal above.
- [ ] **Step 2: Failing discovery tests** (`published/tests/server.rs`, a database each, the role
  `replicating`): `a_published_table_is_a_change_stream_and_the_rest_are_queried`;
  `a_change_stream_reads_each_column_as_a_queried_read_does`; `a_column_list_is_read_as_published`;
  `each_publication_the_source_refuses_is_refused_by_name` (one case each above);
  `a_keyless_table_of_full_identity_is_a_change_stream_without_a_key`; `names_are_found_exactly`
  (a publication and tables named with quotes, both cases, dots and 63 bytes of multi-byte text);
  `a_table_dropped_from_the_publication_and_added_back_does_not_hold`;
  `a_publication_of_all_tables_and_one_of_a_schema_are_read_as_their_tables`. In
  `tests/it/source/changes.rs`: `connect_builds_a_change_stream_with_its_spec`;
  `check_passes_where_replicating_can`; `check_fails_where_the_role_cannot_replicate`;
  `check_refuses_each_slot_not_this_pipeline_s_own` (of another plugin, of another database,
  physical, temporary, `two_phase`, held by another session: each refused with its code, the
  holder unnamed); `check_says_slot_active_beside_the_pipeline_s_own_run` (a following run of the
  pipeline holds the slot while `check` runs: `slot_active`, "a session holds it");
  `check_fails_where_the_slot_is_gone_and_none_is_created`;
  `the_guides_grants_are_what_changes_need` (the guide's setup, run as written, gives a role
  `check` passes).
- [ ] **Step 3:** Run; fail. **Step 4: Implement.** One catalog read of the publication
  (`pg_publication` with `puballtables` and `pubviaroot`, `pg_publication_tables` with `attnames`
  and `rowfilter`, `pg_publication_rel` with `prqual` and `prattrs`, and
  `pg_publication_namespace`), the tables' `relreplident` and keys, beside discovery's queries,
  every name bound. **Step 5:** Run; pass.
- [ ] **Step 6:** `just lint`, tests, `just fuzz-check`, `just mutants-diff`; commit
  `feat(postgres): discover a publication's tables as change streams`.

### Task D3: The `pgoutput` decoder

Gated by Task A3: its ADR 0016 says how arrays and composites reach JSON, or that they are
refused unless `as_text` lists them.

**Files:**
- Create: `src/source/changes/decode.rs`, `src/source/changes/decode/text.rs`,
  `src/source/changes/decode/structured.rs` (its side session for `money` whatever ADR 0016
  decides of arrays and composites), their tests;
  `fuzz/fuzz_targets/postgres/pgoutput.rs`, `pgoutput.options`, `fuzz/seeds/postgres/pgoutput/`
- Modify: `fuzz/Cargo.toml`, the manifest's `fuzz`, `src/fuzzing.rs`, `docs/connectors/postgres/
  types.md` (how a change stream reads each row), `src/types/tests/guide.rs` (those rows held to
  the code both ways)
- Test: `src/source/changes/decode/tests.rs`

**Interfaces:**
- Consumes: `Event` and `Sequence` (Task D1), `Published` (Task D2), ADR 0016 (Task A3).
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
      /// The batch, its arrays and composites made JSON and its top-level `money` made numbers
      /// by `structured`, as ADR 0016 says.
      pub(crate) async fn finish(self, structured: &mut Structured) -> Result<RecordBatch>;
  }
  /// What makes an array's or a composite's text the JSON `to_json` gives, as ADR 0016 chose, and
  /// a top-level `money`'s text its number: a side session of the source's, set as every session
  /// of it is, a batch's values bound in one statement.
  pub(crate) struct Structured { .. }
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
  - `Y` and `O` make nothing; the session asks for no logical messages (patch (g)).
  - A value is its text read by its column's reading (`decode/text.rs`): the natives by their
    text forms under `SHAPING`; a top-level `money`, printed under the role's and the database's
    `lc_monetary` as every session of the source prints it, made its number by `Structured`'s side
    session (`$1::money::numeric::text`), as the snapshot's `::numeric::text` makes it; money
    `as_text` lists, or inside an array or a composite, as its text, the same in both phases (or,
    where Task A2's fourth step took the fallback, refused `money_text_refused`); `oid` as
    `int64`; an array or a composite by `Structured`; a value past a frame
    refused `limit_exceeded`, naming its column; a special value refused `value_unrepresentable`
    with its row's key, as the queried decoder refuses it; a column `as_text` lists, its text.
  - Malformed bytes of any kind are a `Data` error, never a panic; nothing a message says is
    quoted in it.

- [ ] **Step 1: Failing unit tests,** a message built by hand for each case above:
  `a_relation_sent_again_changes_nothing`, `a_relation_that_differs_changes_the_schema`,
  `inserts_updates_and_deletes_are_sequenced_from_one`, `a_changed_key_is_a_delete_and_an_insert`,
  `a_changed_key_with_a_value_left_unchanged_is_refused`, `an_unchanged_value_is_flagged`,
  `an_unchanged_value_under_full_identity_is_the_old_row_s`, `a_truncate_of_two_tables_is_a_row_
  each`, `a_table_no_stream_reads_makes_nothing`, `each_native_is_read_from_its_text`,
  `money_lands_as_the_snapshot_lands_it` (a server test: currencies of 0, 2 and 3 decimals as the
  role's and the database's defaults, top-level, `as_text` and in an array),
  `a_special_value_is_refused_naming_its_key`, `a_value_past_a_frame_is_refused_naming_its_
  column`, `malformed_messages_are_data_errors`; and, by ADR 0016's mechanism,
  `arrays_and_composites_are_made_json` over its spike's cases (dimensions, lower bounds,
  nesting, non-finite numbers, dates and times, money). The guide test of `types.md` holds the
  change streams' rows to the code both ways.
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass.
- [ ] **Step 5: The fuzz target `postgres_pgoutput`:** the fuzzed bytes split into a session's
  events, framed by `Begin` and `Commit`, through a `Decoder` of two published tables of every
  native, a text column and, unless ADR 0016 refuses them, an array and a composite column: no
  panic, every refusal typed, none quoting the input. Seeds: the unit tests' messages, and a
  session recorded from a server by a test behind `fuzzing`.
- [ ] **Step 6:** `types.md`: how a change stream reads each row. `just lint`, tests,
  `just fuzz-check`, `just mutants-diff`; commit `feat(postgres): decode pgoutput into change rows`.

### Task D4: The slot, and snapshots with their points

**Files:**
- Create: `src/source/changes/slot.rs`, `src/source/changes/pairs.rs`, their tests
- Test: `src/source/changes/slot/tests/server.rs`, `pairs/tests/server.rs`, on `dedicated()`
  servers where Task A2's first step says a creation waits server-wide

**Interfaces:**
- Consumes: `Gated`, `Creation`, `Created`, `SlotName` (Task D1).
- Produces:
  ```rust
  /// A snapshot exported together with its consistent point, and the server's time as it was made.
  pub(crate) struct Pair { pub point: Position, pub snapshot: String, pub time: i64 }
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
  /// Refuses a slot not this pipeline's own as it should be, as `check` says (Task D2).
  pub(crate) async fn standing(client: &Client, slot: &SlotName) -> Result<Standing>;
  /// Where the slot stands, `confirmed_flush_lsn` on the server's timeline as the hub's last
  /// `IDENTIFY_SYSTEM` named it, and the session holding it.
  pub(crate) struct Standing { pub confirmed: Position, pub active: Option<u32> }
  /// Refuses a read whose cursor the server cannot have issued, whose session is not the one
  /// holding the slot, or whose slot stands past `from`, before anything is told.
  pub(crate) async fn started(client: &Client, slot: &SlotName, pid: u32, from: &Position)
      -> Result<()>;
  ```
- **Every start is checked, before and after** (spike 3), the hub's reporting session's included:
  before, `standing`, and a cursor past `IDENTIFY_SYSTEM`'s `xlogpos` on its own timeline is
  `ConnectorError::cursor_unissued`; where Task A2 found a logical session reads a timeline's
  history, a cursor on an ancestor timeline is accepted at or before its switch point
  (`TIMELINE_HISTORY`) and is `cursor_unissued` past it, the cursor holding its timeline; once
  started, the slot's `active_pid` must be the session's and its `confirmed_flush_lsn` at or before
  the start, else transient, with a hint that something moved the slot while no read held it. A
  slot gone or lost is `retention_lost`; one a session holds is transient, `slot_active`, saying a
  session holds it, never which.
- **An adopted slot:** a permanent slot of the configured name, made by a failed creation or by
  anyone, is the slot, behind these checks; never dropped (ADR 0013).
- **A creation is bounded twice, never by dropping its session** (spike 2): the creating session
  runs with `lock_timeout` at `timeouts.lock`, which the server enforces even where the connector
  is gone; and past `timeouts.lock` for the whole creation, `Pairs` cancels the creating backend
  (`pg_cancel_backend` of `pid()`) from another connection. Either way the error is transient,
  `slot_creation_waiting`, naming what the creation waited for: the blocking backend's pid from
  `pg_blocking_pids`, or a prepared transaction by its age from `pg_prepared_xacts`, never its
  `gid`. A creation exhausting `max_replication_slots` or `max_wal_senders` is `Config`,
  `slots_exhausted`.
- **A temporary pair's slot** is named `nurt_pair_<16 lowercase hex>`, drawn at random, 26 bytes,
  as slots are the server's.
- **The pair's time** is the server's `clock_timestamp()` read on another connection as the
  creation answers; a snapshot row's `_pg_committed_at`, the time from which its version is known.
- The main slot is created with `failover` from Postgres 17, so a standby that synchronizes slots
  keeps it across a promotion; a temporary slot cannot be one.

- [ ] **Step 1: Failing server tests:** `a_pair_s_snapshot_holds_exactly_what_committed_before_
  its_point` (writers commit throughout from five connections, two of them pausing inside their
  transactions; for each transaction the main slot streams within 256 KiB of P, it is in the
  imported snapshot iff its `commit_lsn < P`; repeated until a commit at P is seen or 30 pairs
  are made); `a_pair_beside_a_live_slot_disturbs_nothing`; `a_creation_waits_for_an_open_
  transaction_and_says_for_what` (an idle transaction holding an xid: `slot_creation_waiting`
  naming its pid at `timeouts.lock` 2 s, and no slot or walsender left); `the_same_for_a_prepared_
  transaction` (named by its age; its `gid`, a canary, nowhere); `a_cancelled_plan_leaves_no_slot`
  (the plan's future dropped while it waits: the creation still ends within its limit, and no slot
  or walsender is left); `an_existing_slot_is_adopted` (a slot made beforehand, `create` set: no
  second slot, a temporary pair beside it); `a_slot_moved_between_reads_is_refused` (an advance
  before a start: refused by `started`, transient); `a_slot_held_is_refused_as_active` (its
  holder's `application_name`, a canary, nowhere); `a_cursor_past_the_server_s_wal_is_refused`;
  `a_dropped_slot_is_retention_lost`; and, where A2 found it can be read,
  `a_cursor_on_an_ancestor_timeline_is_taken_up_to_its_switch` (a dedicated server promoted from
  a backup of itself is the cheapest second timeline, but carries no slot, as a backup holds none:
  the test makes one there, and holds the check before a start alone; E6 holds it whole, on T4.2's
  pair, whose failover slot survives the promotion).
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
- Consumes: `Lsn`, `Position` (D1), `Pairs`, `Pair` (D4), `ranges::split`, `Part`, `query`, the
  read path (plan 2).
- Produces:
  ```rust
  #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
  #[serde(deny_unknown_fields, rename_all = "snake_case")]
  pub(crate) enum ChangeCursor {
      /// A snapshot partition from its beginning, under the pair held or a fresh one; refused for
      /// the changes partition, whose start comes from state.
      #[default] Start,
      /// A snapshot partition: the stream's start, the point its rows were read at, the last key
      /// read, whether it is done, and the membership the stream started under.
      Snapshot { start: Position, snapshot: Position, key: Option<Vec<String>>, done: bool,
          membership: Membership },
      /// The changes partition: the end of the last transaction wholly delivered, or a mark, and
      /// the membership the stream started under.
      Changes { at: Position, membership: Membership },
  }
  pub(crate) const SNAPSHOT: u16 = 0;
  pub(crate) const CHANGES: u16 = 1;
  ```
- **The plan** (spec I3): from empty state, `Pairs::first()`, the key split by `ranges::split` as a
  queried read splits it (one partition for a keyless table), phase `SNAPSHOT`, each partition
  started at `Snapshot { start: P, snapshot: P, key: None, done: false, membership }`, the
  membership discovery found (Task D6 adds that the plan holds the stream at P with the hub). From
  state in `SNAPSHOT`: the partitions state names and the stretches they leave, as
  `ranges::replanned` does, never a new pair. Once every snapshot partition is done: phase
  `CHANGES`, the one partition `changes`, unbounded, started at `Changes { at: start, membership
  }`, both read from any snapshot partition's cursor, and `Pairs::done(stream)`. Every plan from
  state holds the catalog to the membership its cursors carry (`published::holds`), so a table
  dropped from the publication and added back between two runs, or between a kill and a respawn,
  is refused `publication_changed` though discovery found it published again.
- **The read:** a pooled connection imports the pair whose point the cursor's `snapshot` names
  (`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SET TRANSACTION SNAPSHOT '<name>'`, the name
  first held to Postgres's own form, `^[0-9A-F]{8}-[0-9A-F]{8}-[0-9]+$`, else `Internal`), or,
  where that pair is gone, `Pairs::fresh()`, its checkpoints then naming the new point; it reads
  its range past `key` by binary `COPY` of the change stream's readings, as a queried range is
  read, and pushes each batch as changes: op insert, `Sequence::snapshot(point)`,
  `_pg_committed_at` the pair's time. A checkpoint follows each batch but the last; the last
  checkpoint says `done`. A keyless table's one partition checkpoints only once done.

- [ ] **Step 1: Failing tests:** cursor serde round trips and refusals (properties in
  `cursor/tests.rs`); `a_snapshot_reads_every_row_once_in_ranges`; `a_snapshot_row_lands_as_a_
  queried_read_lands_it` (a table of every type of the type table, arrays and composites among
  them, read both ways: equal values); `a_partition_resumed_after_its_pair_is_gone_misses_nothing`
  (writers committing; a range read part way, the pair let go, read on: the rows of the whole
  stream, once the changes from P are applied by the guard's rule, equal the table);
  `a_plan_from_state_names_the_same_partitions_and_no_new_pair`; `a_keyless_table_starts_again_
  when_its_read_fails`; `a_finished_snapshot_plans_its_changes_from_its_start`;
  `a_snapshot_name_of_another_form_is_refused`.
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
- Consumes: `Streaming`, `Event` (D1), `Decoder`, `Changes` (D3), `slot::started` (D4),
  `published::holds` (D2).
- Produces:
  ```rust
  /// One replication session a source, started by the first `changes` read, which every change
  /// stream's read subscribes to.
  pub(crate) struct Hub { .. }
  impl Hub {
      /// Holds the slot at or before `at` for `stream`: its start while in its snapshot or planned
      /// and not yet reading its changes, then the cursor its changes read from.
      pub(crate) fn hold(&self, stream: &StreamName, at: Position);
      /// A subscription to `stream`'s changes from `from`; following, or ending once caught up to
      /// where the server stood as it subscribed.
      pub(crate) async fn subscribe(&self, stream: &StreamName, from: Position, follow: bool)
          -> Result<Subscription>;
      /// Checks `stream` is still published as found, records that it was told `at`, reports the
      /// least held to the slot, and returns once the slot shows it.
      pub(crate) async fn tell(&self, stream: &StreamName, at: Position) -> Result<()>;
      /// Where the slot stands, read on a connection of its own.
      pub(crate) async fn standing(&self) -> Result<Position>;
  }
  pub(crate) struct Subscription { .. }
  impl Subscription { pub(crate) async fn next(&mut self) -> Result<Delivered>; }
  pub(crate) enum Delivered { Rows(RecordBatch), Mark(Position), Caught(Position) }
  ```
- **What the hub reports:** the least of every hold, and nothing below what it last reported or
  above anything a stream was told. It reports only from `tell`, so only once the engine has
  planned every stream of the attempt, which it does before any tell (`hold-back-report.md`,
  question 1); a tell for a stream this process never planned moves nothing. Before each tell it
  holds the catalog to the membership the told cursor carries (`published::holds`): a table
  dropped from the publication and added back, or made again, or a `publish` that lost a kind of
  change, is refused `publication_changed`, the slot unmoved, as the changes between were never
  sent. With a session streaming it passes the least to `Streaming::tell`, which patch (f) sends
  at once; with none, it opens a session that starts at the least with `acknowledged` at the
  least, through `slot::started`'s checks, and stops it once the slot shows it. `tell` waits on
  `pg_replication_slots` for at most five seconds, then fails transient, `slot_unconfirmed`, and
  the engine tells again with its next commit; three tells of a stream failing in a row fail its
  `changes` read, transient, which ends the attempt, so a slot that stops moving is said, not
  left behind silently.
- **Joining:** a subscription from below where the session reads restarts the session from the
  least subscriber's cursor, with `acknowledged` at the slot's position; each subscriber is handed
  a transaction iff its `commit_lsn` is at or past its own cursor.
- **Marks:** every transaction's end is a mark for every subscriber, with or without rows of its
  own, and so is a keepalive's `wal_end` once everything before it is delivered (spike 3: sound
  for advancing an idle slot). A read checkpoints only at a mark: where its batch filled at a
  transaction's end, or where the engine asks (`checkpoint_due`), so a barrier is answered at the
  next mark and a table that never changes still moves on: a seal of no rows is reported moved
  and kept as a seal for the next commit (`nurt-engine/src/partition.rs:470-484`,
  `coordinator.rs:387-391`), which a run reading changes makes every 10 s
  (`CommitPolicy::streaming`); Task D7 holds that such a commit tells it. A transaction larger
  than a batch is pushed in several, with no checkpoint between.
- **Bounded:** each subscriber's queue holds at most the batch it builds and one more; a full one
  stops the hub reading, and the session lives on the crate's status updates (spike 1, case A).
  The hub holds the crate's 4 events of at most a frame each, and its subscribers' queues.
- **A read that is not following** ends at the first mark at or past the server's flush position
  as it subscribed, with a checkpoint there; Postgres pings a caught-up session whose reported
  flush trails what it sent, so an idle slot's read ends within a status interval.
- **Silence:** no event for `wal_sender_timeout` and a half ends the session, and every
  subscriber's read fails transient, `connection_lost`; where `wal_sender_timeout` is 0 the hub
  sets no limit of its own, and a peer gone silent is found by the socket's keepalive and user
  timeout (T4.4).
- **Lag:** a following read reports, once a minute, how far its last mark trails the server's
  flush position, in bytes, and the slot's `safe_wal_size` as headroom where Postgres reports one
  (D138).
- `committed` of a snapshot partition does nothing; of `changes`, `Hub::tell`. `acknowledged` of
  `changes` is `Changes { at: standing, membership }`, the stream's membership as it started;
  of a snapshot partition, none. `S-ACK` compares whole cursors: the slot's timeline is the one the
  told cursor was read on until a promotion, which certification makes none of.

- [ ] **Step 1: Failing tests** (`hub/tests/server.rs` for the hub alone, `tests/it/source/
  changes/hub.rs` through `Drain`): `one_stream_s_slot_stands_at_its_last_told`; `two_streams_
  hold_the_slot_at_the_least`; `a_stream_in_its_snapshot_holds_the_slot_at_its_start`;
  `nothing_is_reported_before_a_tell` (the proxy's `feedback` holds only the slot's position until
  the first tell); `a_tell_lands_at_once`; `a_tell_for_a_table_no_longer_published_moves_nothing`;
  `a_stream_joining_below_restarts_the_session_and_drops_its_own_past`;
  `a_table_that_never_changes_moves_on_at_marks`; `a_barrier_is_answered_at_the_next_mark`;
  `a_large_transaction_is_one_segment`; `a_full_queue_holds_the_hub_and_the_session_lives`;
  `a_read_that_does_not_follow_ends_once_caught_up`; `a_tell_with_no_session_reaches_the_slot_
  through_the_checks` (a slot moved meanwhile: refused, unmoved); `a_silent_session_ends_every_
  read`; `lag_is_reported_in_bytes`.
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
  `a_table_read_by_query_and_by_changes_lands_alike` (one table, two pipelines, every type of the
  type table, arrays and composites among them: the landed tables equal);
  `a_table_that_never_changes_lets_the_slot_move_on` (two streams, one table written: the slot
  follows the written one's tells, the quiet stream's checkpoints at marks committed and told);
  `a_quiet_database_lets_the_slot_move_on` (writes only in another database of the server: the
  slot moves on within two commit intervals, so it holds no WAL of theirs), each with the
  pipeline's commit policy at every second, so neither waits the streaming policy's 10 s in each
  mutant's run. Where a commit of seals of no rows alone does not reach `committed`, stop: it is an
  engine gap, and the spec's *Idle databases* rests on it. In `schema.rs`:
  `a_column_added_mid_stream_lands_from_its_transaction`; `a_column_retyped_mid_stream_follows_
  the_schema_policy`; `a_column_dropped_mid_stream_lands_null_from_its_transaction`. Where the
  engine refuses a change batch of a new schema, stop: it is an engine gap, fixed in the engine.
- [ ] **Step 2:** Run; each fails where the source is wrong; fix the source. Run; pass.
- [ ] **Step 3:** `just lint`, tests, `just mutants-diff`; commit
  `test(postgres): load change streams into every write mode`.

### Task D8: The slot's and the publication's lifecycle

**Files:**
- Modify: `src/source/changes.rs`, `src/source/changes/hub.rs`
- Create: `tests/it/source/changes/lifecycle.rs`

- A table dropped from the publication sends nothing more, and nothing says so on the stream; one
  added back or made again, or a `publish` that lost a kind of change, loses what passed between,
  whether the publication names the table, its schema or all tables. Every plan from state, and
  every tell (Task D6), holds the catalog to the membership the stream's cursors carry from its
  first plan (Task D5), not to what this process's discovery found: a running stream is refused
  `publication_changed` at its next tell, a resumed one at its plan, in this run or any later
  one. A following run's re-plans reach the same check every interval, which no test reaches
  until D70 lets a test set the interval; the function's own tests hold it. The slot is created
  only by a plan from empty state; a read that finds it gone fails `retention_lost`, never
  creates it again.

- [ ] **Step 1: Failing tests:** `create_slot_creates_the_slot_once`; `a_slot_dropped_mid_stream_
  ends_the_run_with_retention_lost`; `a_slot_invalidated_by_max_slot_wal_keep_size_is_retention_
  lost` (a dedicated server, `max_slot_wal_keep_size` small, the stream held while WAL passes it);
  `a_slot_another_run_holds_is_retried_until_free` (`slot_active`, then it converges);
  `a_table_dropped_from_the_publication_is_refused_at_the_next_tell`; `a_table_dropped_and_added_
  back_is_refused`; `a_table_dropped_and_added_back_between_two_runs_is_refused` (a bounded run,
  the table dropped from the publication and added back, then a second run on a source connected
  anew: refused at its plan, from the membership its cursors carry); `a_publish_set_losing_
  deletes_is_refused`; `a_plan_refuses_a_table_no_longer_published` (the plan called directly);
  `a_publication_dropped_is_refused`; under `FOR ALL TABLES`, which has no `pg_publication_rel`
  row: `a_table_dropped_and_made_again_under_all_tables_is_refused` (its oid another),
  `a_publish_set_losing_deletes_under_all_tables_is_refused` and `a_publication_changed_to_
  name_its_tables_is_refused` (`ALTER PUBLICATION … SET TABLE`: published by a row now, not by
  all tables); under `FOR TABLES IN SCHEMA`, `a_schema_dropped_from_the_publication_and_added_
  back_is_refused`; and `the_connector_drops_no_slot` (a pipeline's last run ends: the slot
  stands). Each refusal is `publication_changed`, `Config`, and not retried.
- [ ] **Step 2:** Run; fail. **Step 3:** Implement. **Step 4:** Run; pass.
- [ ] **Step 5:** `just lint`, tests, `just mutants-diff`; commit
  `feat(postgres): refuse a change stream whose slot or publication went`.

---

## Phase E — the bar, on `feat/postgres-cdc`

Each task removes from `owes` the id it meets. Each long test is under `faults::` or `soak::`; a
part's own test under `source::changes::` ends in seconds, as each mutant's run runs it.

### Task E1: Certification

**Files:** `src/source.rs` (each change stream declares its acknowledgment, D139),
`src/bin/nurt-connector-postgres-certify.rs` (the acknowledging source factory),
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
  is `incomplete` by design. The queried source's reports, the first time its connector
  acknowledges for some streams, are read again and asserted as observed. A clause that does not
  pass as expected is a finding for the report, never a fixture to tune.

- [ ] **Step 1: Failing tests:** `the_change_source_is_certified_in_process`,
  `the_change_source_is_certified_spawned`, `the_change_source_is_certified_listening`, each with
  the report above; the queried source's three with theirs.
- [ ] **Step 2:** Run; fail. **Step 3:** Fix what certification finds, in the source. **Step 4:**
  Run; pass, at 15 and at 19 (`just certify postgres`).
- [ ] **Step 5:** `just ready`; commit `test(postgres): certify the change source`.

### Task E2: Cancellation

**Files:** `tests/it/source/changes/cancel.rs` (meets `cancel:source/changes`).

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
on CI's runner, says so; the properties that make slots run on a server of their own where Task
A2's first step says a creation waits server-wide (see [Budgets](#budgets)).

- [ ] **Step 1: Failing properties:**
  - `pairs`: `a_pair_s_snapshot_and_its_stream_hold_every_transaction_once`: drawn writers (count,
    pauses inside a transaction, rows), a pair made among them; every transaction is in the
    snapshot iff its `commit_lsn < P`, the slot's stream from P holds exactly the others, and the
    guard's rule on (`commit_lsn`, ordinal from 1) against (P, 0) applies exactly the changes the
    snapshot lacks.
  - `positions`: `a_stream_resumed_at_its_told_cursor_repeats_and_skips_nothing`: drawn cycles of
    reads, tells (a transaction's end, or a mark) and restarts; the next session begins with
    exactly the next transaction; a lower tell moves nothing.
  - `values`: `a_change_lands_as_its_snapshot_row_and_a_queried_read_land_it`: drawn values of
    every type of the type table, arrays and composites among them, and `as_text` columns, in a
    database whose defaults and whose role's defaults of every setting of `SHAPING`, of
    `search_path`, of `quote_all_identifiers` and of `lc_monetary` (currencies of 0 and 3
    decimals, C4's locales) are not the source's: each value's snapshot row, its insert and its
    update land equal, and equal a queried read of it; an array's and a composite's JSON equals
    the server's own `to_json` of it, the oracle.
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

**Files:** `tests/it/faults/source/changes.rs` (meets `faults:source/changes`),
`faults/source/changes/joined.rs`, `faults/source/changes/created.rs`

- **The scene:** a following pipeline of two tables, a writer committing to both throughout;
  stream A already follows on the shared slot; a new run adds B, whose pair comes from a temporary
  slot, P_B. The connector is spawned (`spawning`, as `faults.rs` gives it) and killed with its
  process group by `Kills`.
- **Each step is a test of its own,** so the night's twenty repetitions run them side by side. The
  kill falls once:
  1. the temporary slot exists in `pg_replication_slots`;
  2. B's snapshot read's `BEGIN` is held by the proxy (`hold_query`), its plan returned and
     nothing read;
  3. k of B's snapshot commits have landed;
  4. B's snapshot ended and committed, before the plan of its changes has an answer: the answers
     to its membership check, a bound statement, held by the proxy's hold matched by that
     statement's text (`hold_answers_to_parse_of`, Task C5), so that A's tells, checking A's
     membership meanwhile, pass: a plan's check is its own statement, `published::PLAN_HOLDS`,
     which reads the table's columns beside its membership, and a tell's is another,
     `published::TELL_HOLDS`, which reads the membership alone;
  5. B's changes planned, before its read: the hub's new session held at its `IDENTIFY_SYSTEM`;
  6. the hub's restart for B's join started on the slot (`active_pid` the new session's), before
     B's first tell;
  7. B's first tell shown by the slot;
  8. a loss with no read in flight: the connector killed as a phase's last read ends, before its
     commit lands, which D78 makes fail the attempt.
- **A second pass** of each kills the server instead (T4.3, a `dedicated()` server), which leaves
  the slot behind (spike 3).
- **The first slot** (`created.rs`): a kill during the main slot's first permanent creation, held
  behind an open transaction on a `dedicated()` server, the creation then finishing in the server
  with no client: the next attempt adopts the slot it left, and every row lands once; and, served,
  a plan stuck in a creation behind an open transaction: `slot_creation_waiting` at
  `timeouts.lock`, before the engine's wait, no slot or walsender left, then it converges once the
  transaction ends.
- **Too few places,** `too_few_places_are_refused_at_the_start`: three change streams and
  `resources.partitions` 3: `partitions_too_few` before anything is read, the slot unmoved (D75).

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

- [ ] **Step 1: Failing tests:**
  - a streaming walsender cancelled by `pg_cancel_backend`, and ended by `pg_terminate_backend`,
    each mid-transaction; a snapshot's `COPY` cancelled by the server (`statement_timeout`, as
    Testing 3 holds the queried read);
  - the replication session cut mid-transaction (`cut_after`), in the clear and through T4.1's
    TLS-terminating proxy;
  - a network that delays each message 10 ms each way (one attempt, no retry);
  - a silent network (T4.4's aim, held past `wal_sender_timeout`: the session's reads fail
    `connection_lost` within `wal_sender_timeout` and a half, and the next attempt converges);
  - the server restarted cleanly (`restart`) and crashed (T4.3), each mid-snapshot and
    mid-changes, the slot standing at or behind the cursor last told and the read replaying
    nothing;
  - the slot dropped (`retention_lost`, the run failed, nothing landed twice); a slot creation
    behind an open transaction (`slot_creation_waiting`, then it converges once it ends).
- [ ] **Step 2:** Run; fix what they find. Run; pass; `just faults postgres`.
- [ ] **Step 3:** Commit `test(postgres): hold change streams through every fault`.

### Task E6: Faults: a standby promoted

**Files:** `tests/it/faults/source/changes/promoted.rs`, on T4.2's `StandbyPair`

- [ ] **Step 1: Failing tests:** from 17, `a_promoted_standby_s_failover_slot_carries_the_stream`
  (a following run, the standby promoted mid-changes, the source's configuration pointed at the
  new primary: every row once, the synchronized slot at or behind the last told, the guard
  absorbing what it replays; the stream's cursor, on the old timeline at or before the switch,
  accepted where Task A2 found the history readable, and otherwise held by the WAL position alone,
  as the guide says); on 15 and 16, `a_promotion_loses_the_slot_and_says_so` (`retention_lost`).
- [ ] **Step 2:** Run; fix what they find. Run; pass at 16 and 17 locally.
- [ ] **Step 3:** Commit `test(postgres): carry a change stream across a promotion`.

### Task E7: Secrets and values

**Files:** `tests/it/secrets.rs`, `tests/it/secrets/valued.rs`

- [ ] **Step 1: Failing tests,** in the same scan, in process and spawned:
  - the change source's configuration with the planted password, DSN and client key, through a
    failed replication login, a refused slot (`slot_active`, `retention_lost`), a creation that
    waits, a check that fails, and its certification report: no plant anywhere, the crate's own
    log lines included (patches (e) and (h)), and no `application_name` of another session's or
    `gid` of a prepared transaction's, each a canary;
  - a row's value planted in the WAL: as a change refused `value_unrepresentable` (an infinite
    date inserted after the snapshot) and `key_change_incomplete`; in the old row, under `FULL`,
    of an update refused for its new row; in a logical message emitted beside the changes, which
    the session never asks for; and in a server error raised while the walsender decodes (a
    statement of the test's that makes one): each held out of every error, hint and log, at
    TRACE, the decoder's included. The scan's `RUST_LOG` hears target `pgwire_replication`.
- [ ] **Step 2:** Run; fix what leaks. Run; pass. Commit
  `test(postgres): scan the change source for secrets and values`.

### Task E8: The soak

**Files:** `tests/it/soak/source/changes.rs` (meets `soak:source/changes`), `.config/nextest.toml`
only if the three soaks side by side need it, the blueprint's row 18.

- [ ] **Step 1:** `soak::source::changes::two_tables_are_followed_through_their_changes`: a writer
  of inserts, updates, deletes and a truncate an hour on two tables at a steady rate, a following
  run into `merge`, for `NURT_SOAK_SECONDS`; sampled throughout: one walsender of the source's,
  its readers' sessions within `readers`, and the slot never behind the commit the soak's own
  writer made a bound's time before, a bound set by the writer's commits alone, so the other
  soaks' WAL on the shared server moves it not at all, and measured as Testing 3 measured staging,
  from a 120 s local run and a branch night at full length, with its basis in the comment; ending
  on a condition: the writer stops, the run goes on until the destination holds the writer's last
  change, bounded, a failure saying how far it got; then the tables equal.
- [ ] **Step 2:** `just soak` at 120 s; a branch night at full length; set the bound. Commit
  `test(postgres): soak the change source`.

### Task E9: The bench and its paper

**Files:** `benches/source-changes.rs`, `benches/source-changes/*.rs`, `Cargo.toml`
(`[[bench]] name = "source-changes"`), `docs/connectors/postgres/perf/source-changes.md` (meets
`paper:source-changes`)

- `source-changes` (spec, *Benchmarks*): changes a second, a million changes of the engine's ten
  mixed columns over a table of a million rows, and push-to-landed latency at a 1 s commit; on
  `bench_replicating()`'s server (C4), whose settings the paper states. The baseline is
  `pg_recvlogical` reading the same range: two slots made at one point, the second
  `pg_copy_logical_replication_slot` of the first, the connector reading one and `pg_recvlogical`
  the other (`-o proto_version=1 -o publication_names=…`, `--endpos`, to `/dev/null`) in the
  server's container through the runtime, so it needs no client tools on the host. The bench
  states each case's share of the baseline.
- [ ] **Step 1:** Write the bench; its cases run once each under `just bench-check`.
- [ ] **Step 2:** Fix its rules before running: the default batch and queue bytes, each the smallest
  of the values weighed within 3 % of the best, on two rounds, each starting at the load gate.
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
  the `REPLICATION` attribute, the publication and what it may not hold, the slot, that it serves
  one pipeline alone, and `create_slot`, the grants, as `the_guides_grants_are_what_changes_need`
  runs them); every new field; what `check` verifies; how a change stream is read: its snapshot at
  a pair's point, its changes, the sequences, the hub and its marks, what a shared slot keeps and
  costs (it stands at the least of its streams, behind one where they differ, and holds its WAL
  meanwhile), slot creation's waits, the limit of `resources.partitions − 1` streams, a slot that
  a restart leaves behind, what the timeline check holds (or, per Task A2, what it leaves);
  that a table lands alike read by query or by changes, and how `types.md` says each row is read;
  TOAST, key changes and replica identity `FULL`; schema changes; the publications refused; a
  primary only; the Errors table with every new code, held both ways by
  `the_source_s_guide_lists_every_code_that_reaches_its_user`; certification's report.
- [ ] **Step 2:** The blueprint: rows 1 to 19 for the change streams, each line's files, nothing
  left owed of them; the part, for a later connector. Commit
  `docs(postgres): the change source's guide`.

### Task E12: Landing

- [ ] **Step 1:** The fork: `nurt.yml` gains the job that builds this repository's integration
  branch against the candidate commit (a `[patch."https://github.com/nurt-sh/pgwire-replication"]`
  to the checkout), and runs `just test postgres -E 'test(/changes/)'` at 15 and 19; it builds
  `main` once the branch has landed. Merge it after review.
- [ ] **Step 2:** `owes` names nothing; `just bar` says Postgres meets the bar; `just ci` passes.
- [ ] **Step 3:** A branch nightly on `feat/postgres-cdc`: its evidence is the night's own, the
  mutant shards of the whole package (no mutant missed), the faults' twenty runs, the soaks, the
  properties and the fuzz targets at every major, not a local `just ready`, whose mutants run only
  against the last task's change. Read it against [Budgets](#budgets) and set the caps, servers
  and shards it measures, each with its basis, before the merge.
- [ ] **Step 4:** `git merge-tree` of the branch with `main`; where `main` moved, the branch is cut
  again as the branches section says. Open one pull request of the branch to `main`, its body
  listing each task commit and pull request it holds; squash-merge it once CI and the night are
  green.

---

## Budgets

Measured on the branch's nightly, set before the merge, never by lowering a package's
`server-cases`:

- **Soak** (night 4: 62 of 100 minutes, the two soaks side by side for 3,600 s each). The change
  soak runs beside them on the shared server, a database of its own, its bound set by its own
  writer's commits, so the job's time stays its hour plus the build; the branch night checks the
  runner holds three, each within its samples' bounds. Where it does not, the soak job runs once
  for each role a package's soaks name, a split by convention that names no connector.
- **Properties** (the hour a package's properties get, a test ended at 45 minutes). Each of E3's
  four draws the package's `server-cases` unless its case costs more than the job's room holds,
  its cost per case measured on the branch night: then a limit of its own, written in the test
  with its reason and its cost per case on CI's runner, printed where it holds the count down, as
  the queried source's three are. The ones that make slots run on a server of their own where
  Task A2's first step says a creation waits server-wide, and in a properties job, or a shard of
  it, of their own where the hour cannot hold them beside the rest.
- **Faults** (night 4: 18 m 26 s of 60, twenty repetitions). E4 to E6 add tests that each end
  within a minute and run side by side in the server group, those on `dedicated()` servers beside
  them; the branch night shows the job within 45 minutes, else the slowest is cut down, never left
  out of the twenty.
- **Mutants** (8 shards). The night's shard times decide whether `mutants` rises.
- **Fuzz:** two new targets, `postgres_pgoutput` and `postgres_binding`, join the nightly rotation
  and `fuzz-check`, each with its corpus cached; `postgres_login` and `postgres_state` grow.

## CI per connector

The change streams add no workflow and no job by a connector's name. What runs is what the
manifest declares: `fuzz` gains the two targets; `faults` and `soak`, selected by `^faults::`
and `^soak::`, take the new modules as they are; the properties and the `drawn::` output
convention take E3's; the testkit's servers decode logically for every package that declares
Postgres. The fork's checks run in the fork. `xtask plan` and `.github/server.sh` change in
nothing, unless the budgets' fallbacks split a job by role.

## What the spikes change

Settled by the spikes and the owner, beside the spec:

- The transport is `pgwire-replication` from our maintained fork, without its TLS, on the
  connector's own stream (spike 1, `decisions.md`); an upstream change reaches the fork only by a
  reviewed pull request (the owner, `decisions.md`).
- A change's sequence is (`commit_lsn`, ordinal from 1); a snapshot row's is (P, 0), P the
  creation's `consistent_point` (spike 2).
- A changes cursor is the Commit's `end_lsn`; a read starts at its cursor explicitly, never at the
  slot's position; the check of a slot standing past a read runs after `START_REPLICATION`, while
  the session holds the slot, not before it, which races; a cursor past the server's WAL is
  refused (spike 3).
- The engine's order holds and no slot a stream is needed; D75, D76 and D78 are fixed in the
  engine (spike 4).
- A slot creation waits for every transaction holding an xid and is bounded twice, never by a
  dropped connection (spike 2); a permanent slot left behind is adopted, behind every start's
  checks, not dropped (the rulings on this plan).
- Beyond the spec, this plan and its rulings decide: a table lands alike read by query or by
  changes, arrays and composites as JSON, text by each type's output; one list of settings sets
  every session, the walsender's too, which leaves `lc_monetary` to the role's and the database's
  defaults, so `money` lands at the server's own scale and in its own text in both phases;
  snapshot rows' change time is their pair's; the publications the source refuses, and a
  membership, whichever way a table is published, carried in its cursor and checked at every plan
  and tell; the slot checks of every start; change streams read a primary alone; the
  hub reports through a checked session of its own when none streams; a stream declares its
  acknowledgment (D139) and its lag in bytes (D138); three more patches in the fork.

## Decided by the owner

Recorded in `cdc-spikes/decisions.md`, 2026-12-14:

1. **No token is stored on the fork.** The sync runs on `GITHUB_TOKEN`. Where upstream changes a
   workflow file, which that token cannot push, the sync stops and asks for a merge by hand. A
   pull request that token opens starts no workflow, so the sync's run calls `nurt.yml` itself
   and opens the pull request once its checks pass, linking the run (Task A4).
2. **Change streams read a primary this round.** `check` refuses a server in recovery
   (`server_in_recovery`, Task D2). Reading changes on a standby (16 and later) needs a snapshot
   exported there, which no spike has measured: it is later work. A promoted standby that carries
   the stream through a failover slot (17 and later) is in scope (Task E6).

## What this plan leaves

- D77 (an attempt on `plan`), D44 (a plan's share of the partition limit), PR 6's events and
  re-plan interval (D70 among them, which lets a test reach the re-plan's membership check), and
  PR 5's test drivers, each adopted at a later pin move.
- Reading changes from a standby; publications with row filters.
- Offering the fork's patches upstream, after the owner says so.
