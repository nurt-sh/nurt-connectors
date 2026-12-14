set shell := ["bash", "-euo", "pipefail", "-c"]

nightly := "nightly-2026-09-20"

# The engine's repository, and where `just engine` keeps the commit Cargo.toml pins
engine_repository := "https://github.com/nurt-sh/nurt"

# The revision a branch's changes are read against where a recipe is given none: `origin/main`
# where that ref exists, as in a clone of the repository and in each of its worktrees, whose local
# `main` lags it, and `main` where it does not, as in a fork whose remote has another name. Never
# the branch's upstream, which a pushed branch tracks as itself. Every run of `just` reads it, so
# it prints nothing, and is `main` outside a repository
default_base := `git rev-parse --verify --quiet origin/main > /dev/null 2>&1 && echo origin/main || echo main`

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

# Format Rust and TOML sources, the fuzzing crate's and the examples' workspace's among them
fmt:
    cargo fmt --all
    cargo fmt --all --manifest-path fuzz/Cargo.toml
    cargo fmt --all --manifest-path examples/rust/Cargo.toml
    taplo fmt

# Run every static check that needs no credential, which CI runs, apart from the pins' (`pins`),
# which CI runs in a job of its own: those of the whole repository, the compile checks of every
# package, which build and run the workspace's and its dependencies' code, and the branch's
# commits. Each runs whatever an earlier one found, and the recipe fails at the end naming each
# that failed (scripts/steps.sh). The compile checks are skipped, and named so, where a lockfile
# is behind its manifests: their cargo commands would bring it up to date, and hide what `locked`
# found
lint:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/steps.sh
    step just global-checks
    if just locked > /dev/null 2>&1; then
        step just compile-checks
    else
        skip "just compile-checks" "a lockfile is behind its manifests, which its cargo commands would rewrite"
    fi
    step just commits
    steps_end lint

# Fail when a workspace's lockfile, the fuzzing crate's and the examples' included, is behind its
# manifests. It runs before any cargo command that resolves the workspace, since each would bring
# the lockfile up to date instead; `lock` does that on purpose
locked:
    cargo metadata --locked --format-version 1 > /dev/null
    cargo metadata --locked --format-version 1 --manifest-path fuzz/Cargo.toml > /dev/null
    cargo metadata --locked --format-version 1 --manifest-path examples/rust/Cargo.toml > /dev/null

# Bring every workspace's lockfile, the fuzzing crate's and the examples' included, up to its
# manifests after a dependency is added, removed or changed, the engine's pin among them, as
# `locked` checks them: each resolves what its manifests ask anew and keeps every other dependency
# at the version it locks, as `cargo update` would not
lock:
    cargo metadata --format-version 1 > /dev/null
    cargo metadata --format-version 1 --manifest-path fuzz/Cargo.toml > /dev/null
    cargo metadata --format-version 1 --manifest-path examples/rust/Cargo.toml > /dev/null

# The static checks of the whole repository, which every CI run runs, whatever it changes: the
# lockfiles, STYLE.md and the links to the engine, each example's image, the formatting of each
# workspace's Rust, the fuzzing crate's and the examples' included, and of TOML, typos, the
# engine's lint, the advisories, each package a lockfile locks to a git repository held to a commit
# on that repository's `main` (`xtask sources`), the workflows, the scripts, and the bar each
# connector meets (`xtask bar`): each package `nurt-connector-<name>` held to CONTRIBUTING.md's
# definition of done in what its manifest and files show, each requirement by its id, as
# `cancel:source`, but for what its manifest's `owes` names, which fails where it names one met, so
# it only shrinks. Each runs whatever an earlier one found, and the recipe fails at the end naming
# each that failed (scripts/steps.sh); none after `locked` brings a lockfile up to date
global-checks:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/steps.sh
    step just locked
    step just style-check
    step just compose-check
    step cargo fmt --all --check
    step cargo fmt --all --check --manifest-path fuzz/Cargo.toml
    step cargo fmt --all --check --manifest-path examples/rust/Cargo.toml
    step taplo fmt --check
    step typos
    step just engine lint --root .
    step just --no-deps deny
    step cargo run --quiet -p xtask -- sources
    step actionlint
    step shellcheck .github/sandbox.sh .github/server.sh .github/required.sh
    step shellcheck --shell=bash scripts/*/server.sh scripts/fuzz.sh scripts/select.sh scripts/steps.sh scripts/untested.sh
    step shellcheck -x scripts/untested-check.sh
    step just untested-check
    step cargo run --quiet -p xtask -- bar
    steps_end global-checks

# Check the mutation recipes' scans (scripts/untested.sh): each fails on a log holding any one of
# its phrases, every database's among them, on a run whose logs cannot be read and on a server's
# log that is missing or cannot be had, and passes on clean ones; and each database's server
# script, `scripts/<database>/server.sh`, has the phrases of its server beside it and defines what
# reads its log
untested-check:
    bash scripts/untested-check.sh

# Clippy with every warning an error, rustdoc and cargo-hack over each feature, of the packages
# named, each by its name or its connector's (`just compile-checks postgres`), or of every package
# where none is, each whatever an earlier one found, the recipe failing at the end naming each
# that failed (scripts/steps.sh). CI runs it on each system over the packages a change reaches
# (ADR 0007)
[positional-arguments]
compile-checks *packages:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh compile "$@"
    [[ ${#rest[@]} -eq 0 ]] || { echo "${rest[0]} is no package of the workspace" >&2; exit 2; }
    source scripts/steps.sh
    step cargo clippy "${package_flags[@]}" --all-targets --all-features -- -D warnings
    step env RUSTDOCFLAGS="-D warnings" cargo doc "${package_flags[@]}" --no-deps --all-features
    step env RUSTFLAGS="-D warnings" cargo hack check "${package_flags[@]}" --each-feature --no-dev-deps
    steps_end compile-checks

# Print what a change against `base` reaches, the jobs a pull request runs for it, and the recipes
# that run the same by hand (ADR 0007). The change is this branch's commits since it meets `base`
# (`origin/main`, or `main` where there is no `origin/main`), with what is not committed and files
# not yet added; where `head` names a revision, it is that revision's commits alone
affected base=default_base head="":
    #!/usr/bin/env bash
    set -euo pipefail
    base="{{ base }}" head="{{ head }}"
    cargo run --quiet -p xtask -- plan --base "$base" ${head:+--head "$head"}

# The plan of a CI run (ADR 0007): `event` is `pull-request`, `main` or `nightly`, `base` the
# revision the change's commits are compared with, every package where it is empty, and `format`
# `github`, the step outputs a workflow reads, one matrix a line, or `text`, as `affected` prints;
# `since`, for the nightly run, is the commit of the last green night, against which each package
# changed since runs the mutants of its change, none where it is empty
[private]
[positional-arguments]
plan event base="" format="github" since="":
    #!/usr/bin/env bash
    set -euo pipefail
    event=$1 base=$2 format=$3 since=$4
    github=$([[ $format == github ]] && echo --github || true)
    cargo run --quiet -p xtask -- plan --event "$event" ${base:+--base "$base" --head HEAD} ${since:+--since "$since"} $github

# Check that each action is pinned to the commit of the version beside it; GITHUB_TOKEN, where
# set, keeps the lookups within GitHub's rate limit. CI runs this in a job of its own, the only
# one given the token, so it builds nothing
pins:
    pinact run --check --verify-comment

# Check the commits of this branch since it meets `origin/main`, or `main` where there is no
# `origin/main` (NURT_BASE names another base), with the rules of committed.toml
commits:
    #!/usr/bin/env bash
    set -euo pipefail
    base="${NURT_BASE:-{{ default_base }}}"
    committed "$(git merge-base "$base" HEAD)..HEAD"

# Check every workspace's locked dependencies, the fuzzing crate's and the examples' included, for
# advisories, bans, licenses and sources; a lockfile behind its manifest fails. Which repositories a
# git source may name is deny.toml's; which commit of one, `xtask sources` checks beside it
deny: locked
    cargo deny --locked check
    cargo deny --locked --manifest-path fuzz/Cargo.toml --config deny.toml check
    cargo deny --locked --manifest-path examples/rust/Cargo.toml --config deny.toml check

# Print the engine's commit Cargo.toml pins, on its nurt-connector line: the one place the pin is
# read, by `engine-checkout` and by the examples' job, which caches the engine's binaries by it
[private]
engine-pin:
    #!/usr/bin/env bash
    set -euo pipefail
    rev=$(sed -n 's/^nurt-connector = .*rev = "\([0-9a-f]\{40\}\)".*/\1/p' Cargo.toml)
    [[ -n "$rev" ]] || { echo "Cargo.toml pins no engine commit on its nurt-connector line" >&2; exit 1; }
    echo "$rev"

# Check out the engine at the commit Cargo.toml pins, into target/engine, which `engine`,
# `engine-binaries` and `style-check` use. Quiet where the checkout is already there
[private]
engine-checkout:
    #!/usr/bin/env bash
    set -euo pipefail
    rev=$(just --quiet engine-pin)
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
# coverage-gate target/coverage/nurt-connector-postgres.json --lines 97 --branches 94`
engine *args: engine-checkout
    cargo run --quiet --manifest-path target/engine/xtask/Cargo.toml -- {{ args }}

# Fail when STYLE.md differs from the engine's at the pinned commit, or when a document names
# the engine at another commit: a `nurt-sh/nurt/blob/<commit>` link, an examples manifest's
# `rev`, or the `--rev` of a command that installs from the engine's repository, as the examples'
# index does. The lockfiles follow their manifests (`locked`), and the plans under
# docs/superpowers record the commit each was written at
style-check: engine-checkout
    #!/usr/bin/env bash
    set -euo pipefail
    cmp --quiet STYLE.md target/engine/STYLE.md || {
        echo "STYLE.md differs from the engine's at the pinned commit: copy target/engine/STYLE.md over it, in the commit that moves the pin" >&2
        exit 1
    }
    rev=$(git -C target/engine rev-parse HEAD)
    stale=$(git ls-files -z -- . ':!:*.lock' ':!:docs/superpowers' | xargs -0 grep -InoE 'nurt-sh/nurt/blob/[0-9a-f]{7,40}|nurt-sh/nurt", rev = "[0-9a-f]{7,40}"|nurt-sh/nurt --rev [0-9a-f]{7,40}' | grep -vF "$rev" || true)
    [[ -z $stale ]] || {
        echo "these name the engine at a commit other than the pin, $rev: move them with it" >&2
        echo "$stale" >&2
        exit 1
    }

# Fail when the image an example's compose.yaml names, a CLI example's or the Rust one's, is not the
# testkit's for the same major, by digest: each example runs on the server the tests do
compose-check:
    #!/usr/bin/env bash
    set -euo pipefail
    for compose in examples/*/*/compose.yaml; do
        major='' digest=''
        read -r major digest < <(sed -n 's|^ *image: docker.io/library/postgres:\([0-9]*\)@\(sha256:[0-9a-f]*\) *$|\1 \2|p' "$compose") || true
        [[ -n $digest ]] || { echo "$compose names no Postgres image by major and digest" >&2; exit 1; }
        held=$(awk -v major="$major" '$0 ~ "^ *" major ",$" { getline; gsub(/[" ,]/, ""); print; exit }' crates/connectors-testkit/src/postgres/container.rs)
        [[ $held == "$digest" ]] || {
            echo "$compose names postgres:$major at $digest, and the testkit names ${held:-no digest} for it" >&2
            exit 1
        }
    done

# Fuzz one target for a number of seconds, for example `just fuzz postgres_config 60`. A target
# `<connector>_<name>` is `fuzz/fuzz_targets/<connector>/<name>.rs`, as `xtask` holds every target
# to, and it runs from its corpus, `fuzz/corpus/<connector>/<name>`, which keeps what it finds, and
# the seeds `fuzz/seeds/<connector>/<name>` holds for it, if any. The libFuzzer options a target
# needs, such as the most bytes an input holds and the largest allocation it may make in one call,
# are in `fuzz/fuzz_targets/<connector>/<name>.options` beside it, where it needs any: one a line,
# `-<name>=<value>` as libFuzzer's command line takes it, after the recipe's `-max_total_time`,
# which the file may not give, and the reason for each in the comments between them, each line
# starting with `#`. `xtask` refuses an options file of no target, and `scripts/fuzz.sh`, which
# each fuzzing recipe reads a target's files with, a line of another form. The run prints the
# options before it starts. A crash it finds is written to `fuzz/artifacts/<target>/`, which
# nightly keeps as an artifact of its run
fuzz target seconds="60":
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/fuzz.sh "{{ nightly }}" "{{ target }}"
    options=(-max_total_time={{ seconds }} ${options[@]+"${options[@]}"})
    echo "fuzz: $target with ${options[*]}" >&2
    corpora=("$corpus")
    mkdir -p "$corpus"
    if [[ -d $seeds ]]; then corpora+=("$seeds"); fi
    cargo_fuzz run "${corpora[@]}" -- "${options[@]}"

# Build each fuzz target named, or every one where none is, and run each once over its seeds,
# `fuzz/seeds/<connector>/<name>`, with the libFuzzer options its file gives and `-runs=0`, which
# runs each input once and draws none: a target that no longer builds, in its own code or in the
# connector's it reaches, or a seed that now fails, as one past the largest allocation its options
# allow, fails here, on the pull request, where nightly would find it a day later. A target
# without seeds is refused. CI runs it for the targets a change reaches, a job a package, so the
# connector builds once for them all. cargo-fuzz runs on Linux, where mise installs it, so the
# recipe says so and runs nothing on another system, as `just ci` reaches it there
[positional-arguments]
fuzz-check *targets:
    #!/usr/bin/env bash
    set -euo pipefail
    if [[ "$(uname -s)" != Linux ]]; then
        echo "fuzz-check: cargo-fuzz runs on Linux, as CI runs this recipe, and not on $(uname -s): nothing is run" >&2
        exit 0
    fi
    if (( $# == 0 )); then
        rustup toolchain install {{ nightly }} --profile minimal >&2
        while IFS= read -r listed; do set -- "$@" "$listed"; done < <(cd fuzz && cargo +{{ nightly }} fuzz list)
    fi
    for named in "$@"; do
        source scripts/fuzz.sh "{{ nightly }}" "$named"
        [[ -d $seeds ]] || { echo "$target has no seeds to run: fuzz/seeds/$dir is not there" >&2; exit 2; }
        echo "fuzz-check: $target over its seeds, with ${options[*]-no option of its own}" >&2
        cargo_fuzz build
        cargo_fuzz run "$seeds" -- -runs=0 ${options[@]+"${options[@]}"}
    done

# Minimise the corpus a fuzz target keeps, `fuzz/corpus/<connector>/<name>`, to the fewest inputs
# that reach all its inputs reach, with the libFuzzer options its file gives, so that the corpus
# nightly keeps for it grows no larger than its twenty minutes can run through. Nightly runs it
# before each target's run on Sundays, and on a run of the workflow asked for with `minimise`; a
# target with no corpus yet has none to minimise
[private]
fuzz-cmin target:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/fuzz.sh "{{ nightly }}" "{{ target }}"
    if [[ ! -d $corpus || -z "$(ls -A "$corpus")" ]]; then
        echo "fuzz-cmin: $target has no corpus to minimise" >&2
        exit 0
    fi
    before=$(find "$corpus" -type f | wc -l | tr -d ' ')
    cargo_fuzz cmin "$corpus" -- ${options[@]+"${options[@]}"}
    after=$(find "$corpus" -type f | wc -l | tr -d ' ')
    echo "fuzz-cmin: $target's corpus minimised from $before inputs to $after" >&2

# Run the test suite of the packages named, each by its name, its connector's or as `testkit`
# (`just test postgres`), or of every package where none is, against one server of each database
# their tests need for the whole run: the testkit's binary starts Postgres where
# NURT_TEST_POSTGRES_URL names none. A word that names no package is refused, rather than handed to
# nextest as a filter that matches no test: a test's name goes after `--` or in `-E`. The test that
# fills a disk starts a server of its own on a small tmpfs, and runs only where
# NURT_TEST_POSTGRES_TMPFS=1 asks. NURT_POSTGRES_VERSION picks the server's major (nightly runs 15
# to 19). Where each variable is set: CI's Linux jobs set NURT_REQUIRE_POSTGRES,
# NURT_REQUIRE_SANDBOX where they make a sandbox, and NURT_POSTGRES_VERSION; nightly adds
# NURT_TEST_POSTGRES_TMPFS in its fault jobs (`faults`) and at 19; by hand none is set, and a test
# that cannot run skips. The arguments after the packages go to nextest, for example
# `--profile ci`, which CI runs; a crate with no tests yet passes
[positional-arguments]
test *args:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh test "$@"
    start_servers
    cargo nextest run "${package_flags[@]}" --all-features --no-tests pass ${rest[@]+"${rest[@]}"}
    if (( ${#library_flags[@]} > 0 )); then cargo test "${library_flags[@]}" --all-features --doc; fi

# Run the fault tests of the packages named, or of each that declares them (`faults` in its
# `[package.metadata.nurt.ci]`, the nextest arguments that select them), as many times as the
# number after the packages says, 20 where none does (nextest has no repetition of its own),
# against one server for the whole run as `test` has it, and stop at the first failure: `just
# faults postgres 5`. `test` runs them once among the rest; nightly runs this for each package
# with NURT_TEST_POSTGRES_TMPFS=1, which adds the destination's test that fills a disk and the
# testkit's own test of a server on a tmpfs, which is the testkit's fault test, and
# NURT_REQUIRE_SANDBOX=1, which has the killed connector fail where it cannot be sandboxed. The
# arguments after the number go to nextest
[positional-arguments]
faults *args:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh faults "$@"
    times=20
    if [[ ${rest[0]:-} =~ ^[0-9]+$ ]]; then times=${rest[0]}; rest=("${rest[@]:1}"); fi
    start_servers
    for i in $(seq 1 "$times"); do
        echo "faults: run $i of $times" >&2
        for package in "${packages[@]}"; do
            declared faults "$package"
            cargo nextest run -p "$package" "${declared_arguments[@]}" ${rest[@]+"${rest[@]}"}
        done
    done

# Build what `soak` runs for the packages named, or for each that declares a soak: the testkit's
# binary that starts each server they need, `connectors-testkit-<database>`, which
# `scripts/<database>/server.sh` runs, and the tests that select the soak. Nightly runs this under
# a limit of its own, so that the soak's limit holds the soak alone
[positional-arguments]
soak-build *packages:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh soak "$@"
    for server in ${servers[@]+"${servers[@]}"}; do
        cargo build --quiet -p connectors-testkit --bin "connectors-testkit-$server"
    done
    for package in "${packages[@]}"; do
        declared soak "$package"
        cargo nextest run -p "$package" "${declared_arguments[@]}" --no-run
    done

# Run the soaks of the packages named, or of each that declares them, one a role that runs
# continuously, beside each other, for as many seconds as the number after the packages says
# (NURT_SOAK_SECONDS where none does, a minute where it is unset), against one server as `test` has
# it. The destination's follows a log that grows on the real clock, read incrementally, into an
# append table and a merge table: it holds no more connections than its writers and its session,
# and no staging table more than its bound, throughout, and each table every offset the run
# committed once, and its staging none, at the end. The source's follows a table a writer grows,
# read incrementally by its cursor column: it holds no more connections than its readers
# throughout, and once the writer stops and the table it lands holds the writer's last key, that
# table holds each of its rows once. Nightly runs them for an hour. The arguments after the number
# go to nextest
[positional-arguments]
soak *args: soak-build
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh soak "$@"
    seconds=${NURT_SOAK_SECONDS:-60}
    if [[ ${rest[0]:-} =~ ^[0-9]+$ ]]; then seconds=${rest[0]}; rest=("${rest[@]:1}"); fi
    start_servers
    for package in "${packages[@]}"; do
        declared soak "$package"
        NURT_SOAK_SECONDS="$seconds" cargo nextest run -p "$package" "${declared_arguments[@]}" ${rest[@]+"${rest[@]}"}
    done

# Run the tests of the packages named, or of each whose tests draw cases (a package that depends
# on proptest), with each property drawing many more cases than a run of the tests, some 64 to
# 256, draws, against one server as `test` has it, in two passes that set `PROPTEST_CASES`, which
# proptest's own runner reads and so does `nurt_testkit::cases`, which a runner given its cases in
# code takes them from. A property that needs no server, a test of a module's outside its
# `tests::server::`, draws as many cases as the first number after the packages says, 10,000 where
# none does. One that sends its cases to a server, an integration test or a test in a module's
# `tests::server::`, as ADR 0002 lays them out, draws as many as the second number says, or as
# the package declares, `properties = { server-cases = <n> }`, or its own default where it
# declares none. Nightly runs this for each such package within an hour, so a case that fails one
# run in thousands is found within days: a package sizes its server cases so its night ends
# within three quarters of the hour. Nextest's `properties` profile leaves out the parts other
# jobs run that draw no case, certification, the secret scan, the faults, the soak, the shipped
# binary and the cancellation tests, and ends a test at 45 minutes. The arguments after the
# numbers go to nextest
[private]
[positional-arguments]
properties *args:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh properties "$@"
    cases=10000 server=""
    if [[ ${rest[0]:-} =~ ^[0-9]+$ ]]; then cases=${rest[0]}; rest=("${rest[@]:1}"); fi
    if [[ ${rest[0]:-} =~ ^[0-9]+$ ]]; then server=${rest[0]}; rest=("${rest[@]:1}"); fi
    start_servers
    served='binary(it) | test(/(^|::)tests::server::/)'
    for package in "${packages[@]}"; do
        drawn=${server:-$(xtask properties "$package")}
        echo "properties: $package, $cases cases a property that needs no server, ${drawn:-its own default} one that needs a server" >&2
        PROPTEST_CASES="$cases" cargo nextest run -p "$package" --all-features --profile properties --no-tests pass -E "not ($served)" ${rest[@]+"${rest[@]}"}
        if [[ -n $drawn ]]; then export PROPTEST_CASES="$drawn"; else unset PROPTEST_CASES; fi
        cargo nextest run -p "$package" --all-features --profile properties --no-tests pass -E "$served" ${rest[@]+"${rest[@]}"}
    done

# Certify the connectors named, or each that declares its certification (`certify`, the nextest
# arguments that select it), in their three placements. The Postgres source's and destination's:
# each in process, the destination read back through its own read-back; then over the wire, each
# binary spawned for each connection, sandboxed where a sandbox can be made
# (NURT_REQUIRE_SANDBOX=1 fails where none can), and listening over mutual TLS: the source
# through the shipped binary, and the destination through its certify binary, read back through
# the binary itself, beside the shipped binary spawned, which reads back nothing. Against one
# server for the whole run as `test` has it: NURT_POSTGRES_VERSION picks its major. The arguments
# after the packages go to nextest
[positional-arguments]
certify *args:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh certify "$@"
    start_servers
    for package in "${packages[@]}"; do
        declared certify "$package"
        cargo nextest run -p "$package" "${declared_arguments[@]}" ${rest[@]+"${rest[@]}"}
    done

# Check that the shipped binaries of each connector named, or of each that declares the check
# (`shipped`), built as a release builds them, their package alone, hold no surface of a test or of
# certification: the engine's `xtask shipped`, run on this repository, holds the binaries each
# package builds without a feature to those it declares it ships (`ships`), and finds none of the
# engine's surfaces, nor of the features it declares add one (`surfaces`), in a build of it alone;
# then the release is built, which runs only where NURT_CHECK_SHIPPED=1 asks, as here: `test`,
# `coverage` and each mutant's run skip it. It needs no server. The arguments after the packages
# go to nextest
[positional-arguments]
shipped *args:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh shipped "$@"
    checked=()
    for package in "${packages[@]}"; do
        lines=$(xtask ships "$package")
        while IFS= read -r line; do checked+=("$line"); done <<< "$lines"
    done
    just engine shipped --root . "${checked[@]}"
    for package in "${packages[@]}"; do
        declared shipped "$package"
        NURT_CHECK_SHIPPED=1 cargo nextest run -p "$package" "${declared_arguments[@]}" ${rest[@]+"${rest[@]}"}
    done

# Check the examples named, each by its name (`just examples postgres-query`), or every one of a
# connector by its name (`just examples postgres`), or every one where none is, against one server
# of their connector's database for the whole run as `test` has it. A CLI example,
# `examples/<connector>/<example>/`, is run by the harness, `examples/rust/harness`, which runs
# its README's console blocks as one session: each `nurt` command as it is written, on a
# pseudo-terminal, with the `nurt` and the reference connectors `engine-binaries` builds at the
# engine's commit and the connector's shipped binary, built here of its package alone, each
# installed by `nurt connector install` on a machine of the harness's own, and spawned in the
# sandbox on Linux, where NURT_REQUIRE_SANDBOX=1 fails it if none can be made. The Rust example of
# embedding the engine, `examples/rust/<connector>-<example>/`, runs its own test. Clippy with
# every warning an error and the docs of the examples' workspace come first; `global-checks`
# checks its formatting. The arguments after the examples go to nextest, as `--profile ci`
[positional-arguments]
examples *args: locked
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh examples "$@"
    target=${CARGO_TARGET_DIR:-target}
    chosen=$(xtask examples "${packages[@]}")
    read -r -a embedding <<< "$(sed -n 1p <<< "$chosen")"
    read -r -a cli <<< "$(sed -n 2p <<< "$chosen")"
    flags=() filter=""
    for example in ${embedding[@]+"${embedding[@]}"}; do
        flags+=(-p "$example")
        filter+="${filter:+ | }package($example)"
    done
    if (( ${#cli[@]} > 0 )); then
        flags+=(-p examples-harness)
        trials="kind(lib)"
        for example in "${cli[@]}"; do trials+=" | test(=$example)"; done
        filter+="${filter:+ | }(package(examples-harness) & ($trials))"
        # nurt and the reference connectors, and each connector's shipped binary, built of its
        # package alone, in the one directory the harness installs them from
        bin="$target/examples-bin"
        rm -rf "$bin"
        mkdir -p "$bin"
        cp "$(just engine-binaries)"/* "$bin/"
        while read -r package binaries; do
            for binary in $binaries; do
                cargo build --locked -p "$package" --bin "$binary"
                cp "$target/debug/$binary" "$bin/"
            done
        done < <(sed -n '3,$p' <<< "$chosen")
        NURT_EXAMPLES_BIN=$(cd "$bin" && pwd)
        export NURT_EXAMPLES_BIN
    fi
    (
        cd examples/rust
        cargo clippy --locked "${flags[@]}" --all-targets -- -D warnings
        RUSTDOCFLAGS="-D warnings" cargo doc --locked "${flags[@]}" --no-deps
    )
    start_servers
    cd examples/rust
    cargo nextest run --locked "${flags[@]}" -E "$filter" ${rest[@]+"${rest[@]}"}

# Build `nurt` and the reference connectors at the commit Cargo.toml pins, from the engine's own
# workspace and lockfile in target/engine, as `cargo install --locked` builds them for a user, and
# print the directory they are kept in, `<target>/engine-bin/<commit>`: kept where every one is
# there, so they build once a commit, and CI caches that directory by the commit
[private]
engine-binaries: engine-checkout
    #!/usr/bin/env bash
    set -euo pipefail
    target=${CARGO_TARGET_DIR:-target}
    dir="$target/engine-bin/$(git -C target/engine rev-parse HEAD)"
    binaries=(nurt nurt-connector-generator nurt-connector-memory nurt-connector-sqlite nurt-connector-files)
    kept=1
    for binary in "${binaries[@]}"; do [[ -x "$dir/$binary" ]] || kept=0; done
    if (( kept == 0 )); then
        # A package each, as the two `cargo install`s of the examples' index build them: a
        # feature of one of two packages built at once leaves its binaries out without a word
        built() { cargo build --locked --manifest-path target/engine/Cargo.toml --target-dir "$target" "$@" >&2; }
        built -p nurt-cli --bin nurt
        built -p nurt-connector-reference --features test-connectors --bins
        rm -rf "$dir"
        mkdir -p "$dir"
        for binary in "${binaries[@]}"; do cp "$target/debug/$binary" "$dir/"; done
    fi
    cd "$dir" && pwd

# Run each case of every bench of the packages named, or of each that has a bench, once, as a
# test, against one server for the whole run as `test` has it, so a bench that breaks fails. Each
# case of the destination's loads a million rows, and each of the source's reads a table it makes
# of 110,000, so a bench runs its cases only where NURT_CHECK_BENCHES=1 asks, as here: a run of the
# benches without it, as `cargo test --benches`, returns at once. Run so, a bench stands in of its
# own accord for the variables of its own that its timed rounds set, such as a set of other
# defaults and the order of its cases, so the recipe sets nothing but NURT_CHECK_BENCHES. The
# arguments after the packages go to nextest
[positional-arguments]
bench-check *args:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh bench "$@"
    start_servers
    NURT_CHECK_BENCHES=1 cargo nextest run "${package_flags[@]}" --all-features --benches -E 'kind(bench)' ${rest[@]+"${rest[@]}"}

# Measure a bench of a connector as every recorded figure is measured: `just bench postgres source`
# names the connector as the other recipes take it, by its package's name or its own, and refuses
# a bench its package does not have. Built as a release builds, on the CPUs `cores` lists, every
# CPU this process may use by default, saved as criterion's baseline named after the commit, in
# criterion's directory for the package and the bench, with the commit, the machine, its load and
# the governors of the CPUs of the bench and its server, counted together, as `12 of the bench's
# and the server's CPUs: governor …`. Its server is the bench's own, the testkit's bench server of
# its database, of the major NURT_<DATABASE>_VERSION names, Postgres's 18 where it names none,
# whose settings the bench prints; it runs on the CPUs `server` lists, by default every online CPU
# outside `cores`. The server's work is in its own container, which `perf stat` and `strace` of
# the bench's process would not count, so neither runs. A round starts only where the one-minute
# load average is 1.0 or less, and the recipe refuses where it is above; a machine that never
# quiets sets NURT_BENCH_LOAD_LIMIT to the load it accepts, and the record names that. The recipe
# fails, its record written, where the bench's stderr, kept in `target/bench/stderr.log`, holds a
# failure of the testkit's. Linux only, which can hold a process to chosen CPUs; the record is
# `target/bench/<package>-<bench>-<commit>.txt`
bench $connector $bench $cores="" $filter="" $server="":
    #!/usr/bin/env bash
    set -euo pipefail
    [[ "$(uname -s)" == Linux ]] || { echo "just bench runs only on Linux, which can hold a process to chosen CPUs" >&2; exit 2; }
    source scripts/select.sh bench "$connector"
    [[ $named -eq 1 ]] || { echo "$connector is no package of the workspace with a bench" >&2; exit 2; }
    package=${packages[0]}
    features=$(xtask bench "$package" "$bench")
    [[ -n $cores ]] || cores=$(taskset -cp $$ | sed 's/.*: //')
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
    record="target/bench/$package-$bench-$commit.txt"
    cargo bench --package "$package" ${features:+--features "$features"} --bench "$bench" --no-run 2> target/bench/build.log || { cat target/bench/build.log >&2; exit 1; }
    exe=$(sed -n "s|^ *Executable .* (\(.*/deps/$bench-[0-9a-f]*\))\$|\1|p" target/bench/build.log | tail -1)
    # Criterion's own, apart from every other package's and bench's, whose cases may share names
    export CRITERION_HOME="${CARGO_TARGET_DIR:-target}/criterion/$package/$bench"
    expand() { local part parts; IFS=, read -ra parts <<< "$1"; for part in "${parts[@]}"; do seq "${part%-*}" "${part#*-}"; done; }
    mapfile -t cpus < <(expand "$cores")
    if [[ -z $server ]]; then
        server=$(expand "$(cat /sys/devices/system/cpu/online)" | grep -vxF -f <(printf '%s\n' "${cpus[@]}") | paste -sd, || true)
    fi
    mapfile -t apart < <([[ -z $server ]] || expand "$server")
    [[ -z $server ]] || export NURT_BENCH_SERVER_CORES=$server
    quiet
    {
        echo "bench $bench of $package${filter:+ matching $filter}, commit $(git rev-parse HEAD)${changed:+ with uncommitted changes}"
        echo "$(rustc -V), $(uname -sr)"
        echo "CPUs $cores ($(taskset -c "$cores" nproc) of $(nproc --all)): $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ //')"
        echo "the server: CPUs ${server:-$cores}"
        for cpu in "${cpus[@]}" "${apart[@]}"; do
            policy=/sys/devices/system/cpu/cpu$cpu/cpufreq
            echo "governor $(cat "$policy/scaling_governor" 2>/dev/null || echo unknown), energy preference $(cat "$policy/energy_performance_preference" 2>/dev/null || echo unknown)"
        done | sort | uniq -c | sed "s/^ *\([0-9]*\) /\1 of the bench's and the server's CPUs: /"
        echo "load before: $(cut -d' ' -f1-3 /proc/loadavg)${NURT_BENCH_LOAD_LIMIT:+, the limit raised to $NURT_BENCH_LOAD_LIMIT by NURT_BENCH_LOAD_LIMIT}"
    } | tee "$record"
    # The bench's stderr is shown as it runs, and kept: the testkit says each failure of its own
    # there. Only a timed run removes a server of the bench's own, so only here does a database
    # dropped after its server fails to be dropped
    { taskset -c "$cores" "$exe" --bench --noplot --save-baseline "$commit" ${filter:+"$filter"} 2>&1 1>&3 | tee target/bench/stderr.log >&2; } 3>&1 | tee -a "$record"
    echo "load after: $(cut -d' ' -f1-3 /proc/loadavg)" | tee -a "$record"
    if grep -q '^connectors-testkit: ' target/bench/stderr.log; then
        echo "the testkit failed in the bench's run, as target/bench/stderr.log keeps it: the record's figures stand, and the failure is the bench's to mend" >&2
        exit 1
    fi

# Measure line and branch coverage of the code that ships of each package named, or of each that
# declares its floors (`coverage`), with its integration tests among those that run, its tests,
# its benches, the fixtures they build on and every other package's code left out (the testkit is
# test infrastructure, which the shared server leaves its start-up unrun in), each matched below
# the workspace's root alone, so a checkout whose own path holds a directory of such a name, as
# `bench-…`, still measures the code below it, print both totals
# into `target/coverage/<package>.json`, print the ten files least covered by lines, which the
# package's totals can hide, as a new module at 70 % beside a package at 97, and apply the engine's
# gate with the package's floors. A package's floors are its totals measured when they were set,
# less half a point, as Postgres's manifest says of its own: a change that leaves more than half a
# point of its code unrun fails, where a floor far below the totals would let it pass. A run in
# which none of the package's code ran fails, as llvm-cov has no data
[positional-arguments]
coverage *packages:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh coverage "$@"
    [[ ${#rest[@]} -eq 0 ]] || { echo "${rest[0]} is no package of the workspace" >&2; exit 2; }
    start_servers
    rustup toolchain install {{ nightly }} --profile minimal --component llvm-tools-preview
    mkdir -p target/coverage
    root=$(pwd -P | sed 's/[][\.*^$()+?{}|]/\\&/g')
    for package in "${packages[@]}"; do
        floors=$(xtask coverage "$package")
        read -r lines branches others <<< "$floors"
        ignored="^$root/(.*/)?(tests?(\.rs|/)|bench|fixtures(\.rs|/)|generated/)${others:+|^$root($others)}"
        rm -f "target/coverage/$package.json"
        cargo +{{ nightly }} llvm-cov nextest --failure-mode all --branch -p "$package" --all-features --no-tests pass --json --summary-only --output-path "target/coverage/$package.json" --ignore-filename-regex "$ignored"
        xtask lowest "target/coverage/$package.json"
        just engine coverage-gate "target/coverage/$package.json" --lines "$lines" --branches "$branches"
    done

# Mutation testing over this branch's changes since it meets `base` (`origin/main`, or `main` where
# there is no `origin/main`), uncommitted ones and files not yet added under `crates/` among them,
# in `jobs` parallel builds, with one server of each database the tests need, as `test` starts
# them, shared by every mutant's tests; incremental builds are what make rebuilding per mutant
# cheap. Each changed crate's mutants run its own tests, under nextest as `test` runs them, each
# test in a process of its own, with nextest's `mutants` profile (.config/nextest.toml), which
# bounds each test and leaves every package's fault tests (`faults::`) out, whose 200,000-row loads
# would make each mutant's run long: the paths they load keep their own tests, as Postgres's
# `destination::commit::faults::` and `destination::writer::faults::`, which run. It leaves the
# Postgres source's continuous run (`source::loads::followed::`) out too, which waits 90 s for the
# engine to plan its streams again; the source's incremental loads run. `test` and CI run both,
# and nightly repeats the fault tests. A mutant that a failure
# not its own counted caught fails the run, as scripts/untested.sh tells it from the run's logs
# and the log of each server, which its database's script reads. The packages named after `jobs`,
# each by its name or its connector's, are the crates whose changes it mutates, against the server
# of their own database alone, as `just mutants-diff <commit> 2 postgres`; every crate the change
# holds where none is named. Nightly runs it so for each package changed since the last green
# night, against that night's commit, so a change merged without its author's run of this recipe
# is found within a day
[positional-arguments]
mutants-diff base=default_base jobs="4" *packages:
    #!/usr/bin/env bash
    set -euo pipefail
    base=$1 jobs=$2
    source scripts/select.sh test "${@:3}"
    [[ ${#rest[@]} -eq 0 ]] || { echo "${rest[0]} is no package of the workspace" >&2; exit 2; }
    mkdir -p target/mutants
    git diff --src-prefix=a/ --dst-prefix=b/ "$(git merge-base "$base" HEAD)" > target/mutants.diff
    # A file not yet added is no part of that diff; each one's whole text is one more addition
    git ls-files --others --exclude-standard -z crates/ | while IFS= read -r -d '' file; do
        git diff --no-index --src-prefix=a/ --dst-prefix=b/ /dev/null "$file" >> target/mutants.diff || true
    done
    {{ mutant_test_limit }}
    source scripts/untested.sh
    start_servers
    failed=0
    # Each package selected that is a crate of `crates/`, as `xtask` is not
    for crate in "${packages[@]}"; do
        grep -q "^+++ b/crates/$crate/" target/mutants.diff || continue
        # A crate whose changes hold no mutant leaves no logs; one an earlier run left is not this one's
        rm -rf "target/mutants/$crate/mutants.out"
        CARGO_INCREMENTAL=1 cargo mutants --package "$crate" \
            --in-diff target/mutants.diff -j "$jobs" --output "target/mutants/$crate" \
            -- --profile mutants --no-tests pass || failed=1
        if [[ -d "target/mutants/$crate/mutants.out" ]]; then
            untested "target/mutants/$crate" || failed=1
        fi
    done
    # The own log of the server of each database the selection's tests needed
    untested_servers target/mutants || failed=1
    exit "$failed"

# Mutation testing of a crate that declares its shards (`mutants`), whole, against the tests of
# its own package, as `mutants-diff` runs a change's: the nightly pass runs each shard of it, for
# example `just mutants postgres --shard 1/8`. Extra arguments go to cargo-mutants
mutants crate *args:
    #!/usr/bin/env bash
    set -euo pipefail
    source scripts/select.sh mutants "{{ crate }}"
    [[ $named -eq 1 ]] || { echo "{{ crate }} is no package of the workspace with mutants" >&2; exit 2; }
    {{ mutant_test_limit }}
    source scripts/untested.sh
    start_servers
    package="${packages[0]}"
    failed=0
    # cargo-mutants makes its output's directory but not that directory's parent, which a fresh
    # checkout lacks
    mkdir -p "target/mutants/$package"
    rm -rf "target/mutants/$package/mutants.out"
    CARGO_INCREMENTAL=1 cargo mutants --package "$package" --output "target/mutants/$package" {{ args }} \
        -- --profile mutants --no-tests pass || failed=1
    untested "target/mutants/$package" || failed=1
    # The own log of the server of each database the package's tests needed
    untested_servers "target/mutants/$package" || failed=1
    exit "$failed"

# Everything the pull-request workflow runs
ci: lint pins test fuzz-check bench-check certify shipped examples coverage

# Everything to run before pushing: all that the pull-request workflow runs, and mutation testing
# of the change since it meets `base`, which CI does not repeat; `commits`, which `ci` runs,
# reads its base from NURT_BASE, and both default to `origin/main`, or `main` where there is none
ready base=default_base: ci (mutants-diff base)
