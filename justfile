set shell := ["bash", "-euo", "pipefail", "-c"]

nightly := "nightly-2026-09-20"

# The engine's repository, and where `just engine` keeps the commit Cargo.toml pins
engine_repository := "https://github.com/nurt-sh/nurt"

# What a test runs under while mutants are tested: an address space of 6 GiB. A mutant that
# allocates without end aborts its test there, which catches it, where filling the machine would
# end the tests beside it and the run with them
mutant_test_limit := '''
    if command -v prlimit > /dev/null; then
        export "CARGO_TARGET_$(rustc -vV | sed -n 's/host: //p' | tr 'a-z-' 'A-Z_')_RUNNER=prlimit --as=6442450944"
    else
        echo "no prlimit here: a mutant that allocates without end can fill this machine" >&2
    fi
'''

# List the recipes
default:
    @just --list

# Format Rust and TOML sources, the examples' workspace's among them
fmt:
    cargo fmt --all
    cargo fmt --all --manifest-path examples/rust/Cargo.toml
    taplo fmt

# Run every static check CI runs, apart from the pins' (`pins`), which CI runs in a job of its own
lint: checks commits

# Fail when a workspace's lockfile, the fuzzing crate's and the examples' included, is behind its
# manifests. It runs before any other cargo command, since each would bring the lockfile up to
# date instead
locked:
    cargo metadata --locked --format-version 1 > /dev/null
    cargo metadata --locked --format-version 1 --manifest-path fuzz/Cargo.toml > /dev/null
    cargo metadata --locked --format-version 1 --manifest-path examples/rust/Cargo.toml > /dev/null

# Every static check that needs no credential: these build and run the workspace's and its
# dependencies' code
checks: locked style-check compose-check
    cargo fmt --all --check
    taplo fmt --check
    typos
    just engine lint --root .
    cargo clippy --workspace --all-targets --all-features -- -D warnings
    just deny
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features
    RUSTFLAGS="-D warnings" cargo hack check --workspace --each-feature --no-dev-deps
    actionlint
    shellcheck .github/sandbox.sh
    shellcheck --shell=bash scripts/postgres-server.sh scripts/untested.sh
    shellcheck -x scripts/untested-check.sh
    just untested-check

# Check the mutation recipes' scans (scripts/untested.sh): each fails on a log holding any one of
# its phrases, on a run whose logs cannot be read and on a server's log that is missing, and
# passes on clean ones
untested-check:
    bash scripts/untested-check.sh

# Check that each action is pinned to the commit of the version beside it; GITHUB_TOKEN, where
# set, keeps the lookups within GitHub's rate limit. CI runs this in a job of its own, the only
# one given the token, so it builds nothing
pins:
    pinact run --check --verify-comment

# Check the commits of this branch against `main` (NURT_BASE names another base) with the rules of
# committed.toml; where `main` is not a local branch, `origin/main` is the base
commits:
    #!/usr/bin/env bash
    set -euo pipefail
    base="${NURT_BASE:-main}"
    git rev-parse --verify --quiet "$base" > /dev/null || base="origin/$base"
    committed "$(git merge-base "$base" HEAD)..HEAD"

# Check every workspace's locked dependencies, the fuzzing crate's and the examples' included, for
# advisories, bans, licenses and sources; a lockfile behind its manifest fails
deny: locked
    cargo deny --locked check
    cargo deny --locked --manifest-path fuzz/Cargo.toml --config deny.toml check
    cargo deny --locked --manifest-path examples/rust/Cargo.toml --config deny.toml check

# Check out the engine at the commit Cargo.toml pins, into target/engine: the one place the pin is
# read, and what `engine` and `style-check` use. Quiet where the checkout is already there
[private]
engine-checkout:
    #!/usr/bin/env bash
    set -euo pipefail
    rev=$(sed -n 's/^nurt-connector = .*rev = "\([0-9a-f]\{40\}\)".*/\1/p' Cargo.toml)
    [[ -n "$rev" ]] || { echo "Cargo.toml pins no engine commit on its nurt-connector line" >&2; exit 1; }
    # Kept only where it is the pinned commit with nothing missing or changed: a cache restores
    # `target` with this checkout half removed, or at the commit of an earlier pin
    if [[ -d target/engine/.git && "$(git -C target/engine rev-parse HEAD 2> /dev/null || true)" == "$rev" ]] \
        && git -C target/engine diff --quiet HEAD 2> /dev/null; then
        exit 0
    fi
    rm -rf target/engine
    mkdir -p target/engine
    git -C target/engine init --quiet
    git -C target/engine fetch --quiet --depth 1 "{{ engine_repository }}" "$rev"
    git -C target/engine checkout --quiet --detach FETCH_HEAD
    [[ "$(git -C target/engine rev-parse HEAD)" == "$rev" ]] || { echo "target/engine is not at $rev after its checkout" >&2; exit 1; }

# Run one of the engine's xtask commands from the pinned commit, for example `just engine
# coverage-gate target/coverage.json --lines 97 --branches 94`
engine *args: engine-checkout
    cargo run --quiet --manifest-path target/engine/xtask/Cargo.toml -- {{ args }}

# Fail when STYLE.md differs from the engine's at the pinned commit, or when a document names
# the engine at another commit: a `nurt-sh/nurt/blob/<commit>` link or an examples manifest's
# `rev`. The lockfiles follow their manifests (`locked`), and the plans under docs/superpowers
# record the commit each was written at
style-check: engine-checkout
    #!/usr/bin/env bash
    set -euo pipefail
    cmp --quiet STYLE.md target/engine/STYLE.md || {
        echo "STYLE.md differs from the engine's at the pinned commit: copy target/engine/STYLE.md over it, in the commit that moves the pin" >&2
        exit 1
    }
    rev=$(git -C target/engine rev-parse HEAD)
    stale=$(git ls-files -z -- . ':!:*.lock' ':!:docs/superpowers' | xargs -0 grep -InoE 'nurt-sh/nurt/blob/[0-9a-f]{7,40}|nurt-sh/nurt", rev = "[0-9a-f]{7,40}"' | grep -vF "$rev" || true)
    [[ -z $stale ]] || {
        echo "these name the engine at a commit other than the pin, $rev: move them with it" >&2
        echo "$stale" >&2
        exit 1
    }

# Fail when the image the example's compose.yaml names is not the testkit's for the same major,
# by digest: the example runs on the server the tests do
compose-check:
    #!/usr/bin/env bash
    set -euo pipefail
    compose=examples/rust/postgres-load/compose.yaml
    read -r major digest < <(sed -n 's|^ *image: docker.io/library/postgres:\([0-9]*\)@\(sha256:[0-9a-f]*\) *$|\1 \2|p' "$compose") || true
    [[ -n ${digest:-} ]] || { echo "$compose names no Postgres image by major and digest" >&2; exit 1; }
    held=$(awk -v major="$major" '$0 ~ "^ *" major ",$" { getline; gsub(/[" ,]/, ""); print; exit }' crates/connectors-testkit/src/postgres/container.rs)
    [[ $held == "$digest" ]] || {
        echo "$compose names postgres:$major at $digest, and the testkit names ${held:-no digest} for it" >&2
        exit 1
    }

# Fuzz one target for a number of seconds, for example `just fuzz postgres_config 60`, from its
# corpus, which keeps what it finds, and the seeds `fuzz/seeds/<target>` holds for it, if any.
# `postgres_copy_decode` is handed inputs of at most 64 KiB, a header, columns, cuts and a stream,
# from which it holds at most the stream, a batch of 32 rows and the buffers that grow to hold
# them, none near 2 MiB: an allocation of that size in one call is the decoder allocating what a
# field's length says, which no input of that size holds, and is a finding. `postgres_login` is
# handed the same, a count of cuts, the cuts and a stream, from which it holds the cuts and, in four
# runs of the inspector, nine bytes each: the 8 KiB limit on an authentication message is the
# most any input can make a follower hold, and 1 MiB is far above that and far below the 2 GiB a
# message's length can name, so an allocation of that size in one call is the inspector buffering
# what a length says, and is a finding
fuzz target seconds="60":
    #!/usr/bin/env bash
    set -euo pipefail
    rustup toolchain install {{ nightly }} --profile minimal
    corpora=("{{ justfile_directory() }}/fuzz/corpus/{{ target }}")
    mkdir -p "${corpora[0]}"
    seeds="{{ justfile_directory() }}/fuzz/seeds/{{ target }}"
    if [[ -d "$seeds" ]]; then corpora+=("$seeds"); fi
    options=(-max_total_time={{ seconds }})
    if [[ "{{ target }}" == postgres_copy_decode ]]; then options+=(-max_len=65536 -malloc_limit_mb=2); fi
    if [[ "{{ target }}" == postgres_login ]]; then options+=(-max_len=65536 -malloc_limit_mb=1); fi
    cd fuzz
    cargo +{{ nightly }} fuzz run {{ target }} --target "$(rustc -vV | sed -n 's/host: //p')" "${corpora[@]}" -- "${options[@]}"

# Run the test suite against one Postgres server for the whole run: the testkit's binary starts
# one where NURT_TEST_POSTGRES_URL names none. The test that fills a disk starts a server of its own
# on a small tmpfs, and runs only where NURT_TEST_POSTGRES_TMPFS=1 asks. NURT_POSTGRES_VERSION
# picks the server's major (nightly runs 15 to 19). Where each variable is set: CI's Linux jobs set
# NURT_REQUIRE_POSTGRES, NURT_REQUIRE_SANDBOX where they make a sandbox, and NURT_POSTGRES_VERSION;
# nightly adds NURT_TEST_POSTGRES_TMPFS in its fault job (`faults`) and at 19; by hand none is set,
# and a test that cannot run skips. Extra arguments go to nextest, for example `--profile ci`, which
# CI runs; a crate with no tests yet passes
test *args:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/postgres-server.sh
    cargo nextest run --workspace --all-features --no-tests pass {{ args }}
    cargo test --workspace --all-features --doc

# Run the fault tests `times` times (nextest has no repetition of its own), against one Postgres
# server for the whole run as `test` has it, and stop at the first failure. `test` runs them once
# among the rest; nightly runs this with NURT_TEST_POSTGRES_TMPFS=1, which adds the test that
# fills a disk and the testkit's own test of a server on a tmpfs, and NURT_REQUIRE_SANDBOX=1,
# which has the killed connector fail where it cannot be sandboxed. Extra arguments go to nextest
faults times="20" *args:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/postgres-server.sh
    for i in $(seq 1 {{ times }}); do
        echo "faults: run $i of {{ times }}" >&2
        cargo nextest run -p nurt-connector-postgres -p connectors-testkit --all-features --test it \
            -E '(package(nurt-connector-postgres) & test(/^faults::/)) | (package(connectors-testkit) & test(=postgres::a_database_on_a_tmpfs_fills_it_until_its_tables_move_off))' {{ args }}
    done

# Build what `soak` runs: the testkit's binary, which starts its server, and the tests
soak-build:
    cargo build --quiet -p connectors-testkit --bin connectors-testkit-postgres
    cargo nextest run -p nurt-connector-postgres --all-features --test it --no-run

# Follow a log that grows on the real clock, read incrementally, into an append table and a
# merge table for `seconds` (NURT_SOAK_SECONDS, a minute where it is unset), against one Postgres
# server as `test` has it: the destination holds no more connections than its writers and its
# session throughout, and each table every offset the run committed once at the end. Nightly runs
# it for an hour. Extra arguments go to nextest
soak seconds=env("NURT_SOAK_SECONDS", "60") *args: soak-build
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/postgres-server.sh
    NURT_SOAK_SECONDS="{{ seconds }}" cargo nextest run -p nurt-connector-postgres --all-features --test it --run-ignored ignored-only -E 'test(/^soak::/)' {{ args }}

# Certify the Postgres destination in its three placements: in process, read back through its own
# read-back; and its certify binary spawned for each connection, sandboxed where a sandbox can be
# made (NURT_REQUIRE_SANDBOX=1 fails where none can), and listening over mutual TLS, read back
# through the binary itself, beside the shipped binary spawned, which reads back nothing. Against
# one Postgres server for the whole run as `test` has it: NURT_POSTGRES_VERSION picks its major.
# Extra arguments go to nextest
certify *args:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/postgres-server.sh
    cargo nextest run -p nurt-connector-postgres --features certify --test it -E 'test(/^(certify|wire)::/)' {{ args }}

# Check that the shipped binary, built as a release builds it, its package alone, holds no surface
# of a test or of certification, as the engine's `xtask shipped` checks its own. The check builds a
# release, so it runs only where NURT_CHECK_SHIPPED=1 asks, as here: `test`, `coverage` and each
# mutant's run skip it. It needs no server. Extra arguments go to nextest
shipped *args:
    NURT_CHECK_SHIPPED=1 cargo nextest run -p nurt-connector-postgres --features certify --test it -E 'test(/^shipped::/)' {{ args }}

# Check the examples, a workspace of their own that builds into this one's target directory: its
# formatting, clippy with every warning an error and its docs, then its tests, which run each
# example against one Postgres server for the whole run as `test` has it. Extra arguments go to
# nextest
examples *args: locked
    #!/usr/bin/env bash
    set -euo pipefail
    (
        cd examples/rust
        cargo fmt --all --check
        cargo clippy --locked --workspace --all-targets -- -D warnings
        RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps
    )
    source scripts/postgres-server.sh
    cd examples/rust
    cargo nextest run --locked --workspace {{ args }}

# Run each case of every bench once, as a test, against one Postgres server for the whole run as
# `test` has it, so a bench that breaks fails. Each case loads a million rows, so a bench runs its
# cases only where NURT_CHECK_BENCHES=1 asks, as here: a run of the benches without it, as `cargo
# test --benches`, returns at once. Extra arguments go to nextest
bench-check *args:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/postgres-server.sh
    NURT_CHECK_BENCHES=1 cargo nextest run --workspace --all-features --benches -E 'kind(bench)' {{ args }}

# The package whose manifest declares the bench `name`, and the features it builds with
[private]
bench-package name:
    #!/usr/bin/env bash
    set -euo pipefail
    manifest=$(awk -v name="{{ name }}" '/^\[\[bench\]\]/ { bench = 1; next } /^\[/ { bench = 0 } bench && $0 == "name = \"" name "\"" { print FILENAME }' crates/*/Cargo.toml)
    [[ -n $manifest ]] || { echo "{{ name }} is not a bench of any crate" >&2; exit 2; }
    features=$(grep -q '^bench = ' "$manifest" && echo "--features bench" || true)
    echo "$(basename "$(dirname "$manifest")") $features"

# Measure a bench as every recorded figure is measured: built as a release builds, on the CPUs
# `cores` lists, every CPU this process may use by default, saved as criterion's baseline named
# after the commit, with the commit, the machine, its load and its governors. Its Postgres server
# is the bench's own, the testkit's bench server, of the major NURT_POSTGRES_VERSION names, 18
# where it names none, whose settings the bench prints; it runs on the CPUs `server` lists, by
# default every online CPU outside `cores`. The server's work is in its own container, which `perf
# stat` and `strace` of the bench's process would not count, so neither runs. A round starts only
# where the one-minute load average is 1.0 or less, and the recipe refuses where it is above; a
# machine that never quiets sets NURT_BENCH_LOAD_LIMIT to the load it accepts, and the record
# names that. Linux only, which can hold a process to chosen CPUs; the record is in `target/bench`
bench $name $cores="" $filter="" $server="":
    #!/usr/bin/env bash
    set -euo pipefail
    [[ "$(uname -s)" == Linux ]] || { echo "just bench runs only on Linux, which can hold a process to chosen CPUs" >&2; exit 2; }
    [[ -n $cores ]] || cores=$(taskset -cp $$ | sed 's/.*: //')
    found=$(just --quiet bench-package "$name")
    read -r package features <<< "$found"
    list='^[0-9]{1,4}(-[0-9]{1,4})?(,[0-9]{1,4}(-[0-9]{1,4})?)*$'
    [[ $cores =~ $list ]] || { echo "cores must be a CPU list such as 0-3" >&2; exit 2; }
    [[ -z $server || $server =~ $list ]] || { echo "server must be a CPU list such as 4-11" >&2; exit 2; }
    [[ ${NURT_BENCH_LOAD_LIMIT:-1.0} =~ ^[0-9]+(\.[0-9]+)?$ ]] || { echo "NURT_BENCH_LOAD_LIMIT must be a load average, a number such as 2.5" >&2; exit 2; }
    # Checked now, for a refusal before a build, and again once the build is done and the round is
    # about to start, since a build loads the machine: a cold one is followed by a wait
    quiet() {
        local load limit=${NURT_BENCH_LOAD_LIMIT:-1.0}
        load=$(cut -d' ' -f1 /proc/loadavg)
        [[ $(awk -v now="$load" -v most="$limit" 'BEGIN { print (now <= most) ? "quiet" : "loaded" }') == quiet ]] || {
            echo "the one-minute load average is $load, above $limit: wait for the machine to quiet, or set NURT_BENCH_LOAD_LIMIT to the load you accept, which the record names" >&2
            exit 3
        }
    }
    quiet
    mkdir -p target/bench
    changed=$(git status --porcelain --untracked-files=no)
    commit=$(git rev-parse --short=12 HEAD)${changed:+-changed}
    record="target/bench/$name-$commit.txt"
    cargo bench --package "$package" $features --bench "$name" --no-run 2> target/bench/build.log || { cat target/bench/build.log >&2; exit 1; }
    exe=$(sed -n "s|^ *Executable .* (\(.*/deps/$name-[0-9a-f]*\))\$|\1|p" target/bench/build.log | tail -1)
    expand() { local part parts; IFS=, read -ra parts <<< "$1"; for part in "${parts[@]}"; do seq "${part%-*}" "${part#*-}"; done; }
    mapfile -t cpus < <(expand "$cores")
    if [[ -z $server ]]; then
        server=$(expand "$(cat /sys/devices/system/cpu/online)" | grep -vxF -f <(printf '%s\n' "${cpus[@]}") | paste -sd, || true)
    fi
    mapfile -t apart < <([[ -z $server ]] || expand "$server")
    [[ -z $server ]] || export NURT_BENCH_SERVER_CORES=$server
    quiet
    {
        echo "bench $name${filter:+ matching $filter}, commit $(git rev-parse HEAD)${changed:+ with uncommitted changes}"
        echo "$(rustc -V), $(uname -sr)"
        echo "CPUs $cores ($(taskset -c "$cores" nproc) of $(nproc --all)): $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ //')"
        echo "the Postgres server: CPUs ${server:-$cores}"
        for cpu in "${cpus[@]}" "${apart[@]}"; do
            policy=/sys/devices/system/cpu/cpu$cpu/cpufreq
            echo "governor $(cat "$policy/scaling_governor" 2>/dev/null || echo unknown), energy preference $(cat "$policy/energy_performance_preference" 2>/dev/null || echo unknown)"
        done | sort | uniq -c | sed 's/^ *\([0-9]*\) /CPUs: \1, /'
        echo "load before: $(cut -d' ' -f1-3 /proc/loadavg)${NURT_BENCH_LOAD_LIMIT:+, the limit raised to $NURT_BENCH_LOAD_LIMIT by NURT_BENCH_LOAD_LIMIT}"
    } | tee "$record"
    taskset -c "$cores" "$exe" --bench --noplot --save-baseline "$commit" ${filter:+"$filter"} | tee -a "$record"
    echo "load after: $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a "$record"

# Measure line and branch coverage of the code that ships, with the integration tests among those
# that run, the tests, the benches, the fixtures they build on and the testkit (test infrastructure,
# which the shared server leaves its start-up unrun in) left out, print both totals and
# apply the engine's gate. The floors are the spec's, 97 for lines and 94 for branches, which the
# totals measured when they were set cleared (97.82 and 98.90): a floor is a limit to hold, not
# the last total. A run in which no code of the workspace ran fails, as llvm-cov has no data
coverage:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/postgres-server.sh
    rustup toolchain install {{ nightly }} --profile minimal --component llvm-tools-preview
    mkdir -p target
    rm -f target/coverage.json
    cargo +{{ nightly }} llvm-cov nextest --failure-mode all --branch --workspace --all-features --no-tests pass --json --summary-only --output-path target/coverage.json --ignore-filename-regex '/tests?(\.rs|/)|/bench|/fixtures(\.rs|/)|/generated/|/crates/connectors-testkit/'
    just engine coverage-gate target/coverage.json --lines 97 --branches 94

# Mutation testing over this branch's changes against `base`, uncommitted ones and files not yet
# added under `crates/` among them, in `jobs` parallel builds, with one Postgres server (the
# testkit's binary starts it) shared by every mutant's tests; incremental builds are what make
# rebuilding per mutant cheap. Each changed crate's mutants run its own tests, under nextest as
# `test` runs them, each test in a process of its own, with nextest's `mutants` profile
# (.config/nextest.toml), which bounds each test and leaves the fault tests (`faults::`) out,
# whose 200,000-row loads would make each mutant's run long: the paths they load keep their own
# tests, `commit::faults::` and `writer::faults::`, which run. `test` and CI run the fault tests,
# and nightly repeats them. A mutant that a failure not its own counted caught fails the run, as
# scripts/untested.sh tells it from the run's logs and the server's
mutants-diff base="main" jobs="4":
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p target/mutants
    git diff --src-prefix=a/ --dst-prefix=b/ "$(git merge-base {{ base }} HEAD)" > target/mutants.diff
    # A file not yet added is no part of that diff; each one's whole text is one more addition
    git ls-files --others --exclude-standard -z crates/ | while IFS= read -r -d '' file; do
        git diff --no-index --src-prefix=a/ --dst-prefix=b/ /dev/null "$file" >> target/mutants.diff || true
    done
    {{ mutant_test_limit }}
    source scripts/untested.sh
    source scripts/postgres-server.sh
    failed=0
    for dir in crates/*/; do
        crate=$(basename "$dir")
        grep -q "^+++ b/crates/$crate/" target/mutants.diff || continue
        # A crate whose changes hold no mutant leaves no logs; one an earlier run left is not this one's
        rm -rf "target/mutants/$crate/mutants.out"
        CARGO_INCREMENTAL=1 cargo mutants --package "$crate" \
            --in-diff target/mutants.diff -j {{ jobs }} --output "target/mutants/$crate" \
            -- --profile mutants --no-tests pass || failed=1
        if [[ -d "target/mutants/$crate/mutants.out" ]]; then
            untested "target/mutants/$crate" || failed=1
        fi
    done
    if ! { server_log target/mutants/server.log && untested_server target/mutants/server.log; }; then
        failed=1
    fi
    exit "$failed"

# Mutation testing of a crate, whole, against the tests of its own package, as `mutants-diff`
# runs a change's: the nightly pass runs each shard of it, for example `just mutants
# nurt-connector-postgres --shard 1/8`. Extra arguments go to cargo-mutants
mutants crate *args:
    #!/usr/bin/env bash
    set -euo pipefail
    [[ -d "crates/{{ crate }}" ]] || { echo "{{ crate }} is not a crate of this workspace" >&2; exit 2; }
    {{ mutant_test_limit }}
    source scripts/untested.sh
    source scripts/postgres-server.sh
    failed=0
    # cargo-mutants makes its output's directory but not that directory's parent, which a fresh
    # checkout lacks
    mkdir -p "target/mutants/{{ crate }}"
    rm -rf "target/mutants/{{ crate }}/mutants.out"
    CARGO_INCREMENTAL=1 cargo mutants --package "{{ crate }}" --output "target/mutants/{{ crate }}" {{ args }} \
        -- --profile mutants --no-tests pass || failed=1
    untested "target/mutants/{{ crate }}" || failed=1
    server="target/mutants/{{ crate }}/server.log"
    if ! { server_log "$server" && untested_server "$server"; }; then
        failed=1
    fi
    exit "$failed"

# Everything the pull-request workflow runs
ci: lint pins test bench-check certify shipped examples coverage

# Everything to run before pushing: all that the pull-request workflow runs, and mutation testing
# of the change, which CI does not repeat
ready base="main": ci (mutants-diff base)
