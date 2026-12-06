#!/usr/bin/env bash
# Checks the scans of scripts/untested.sh: each fails on a log holding any one of its phrases, on
# a run whose logs cannot be read and on a server's log that is missing, and passes on clean ones.
# `just untested-check` runs it.
set -euo pipefail
here=$(dirname "$0")
# shellcheck source=scripts/untested.sh
source "$here/untested.sh"
scratch=$(mktemp -d)
trap 'chmod -R u+rw "$scratch"; rm -rf "$scratch"' EXIT
failures=0

# Runs the scan after the first two arguments, and counts a failure where it does not end as $1,
# `pass` or `fail`, says; $2 says what it reads.
expect() {
    local wanted=$1 what=$2 got
    shift 2
    if "$@" 2> /dev/null; then got=pass; else got=fail; fi
    if [[ $got != "$wanted" ]]; then
        echo "untested-check: $what: wanted $wanted, got $got" >&2
        failures=$((failures + 1))
    fi
}

run="$scratch/run"
log="$run/mutants.out/log"
mkdir -p "$log"
echo "ok       Unmutated baseline in 120s build + 60s test" > "$log/baseline.log"
echo "assertion \`left == right\` failed: the commit lands" > "$log/killed.log"
expect pass "a run whose mutants' tests failed on their own" untested "$run"
IFS='|' read -r -a phrases <<< "$UNTESTED_IN_RUNS"
for phrase in "${phrases[@]}"; do
    echo "thread panicked: $phrase: 53100" > "$log/flagged.log"
    expect fail "a mutant's log holding \"$phrase\"" untested "$run"
done
rm "$log/flagged.log"
chmod 000 "$log/killed.log"
expect fail "a mutant's log that cannot be read" untested "$run"
chmod 644 "$log/killed.log"
rm "$log/baseline.log"
expect fail "a run with no baseline log" untested "$run"

server="$scratch/server.log"
echo "LOG:  database system is ready to accept connections" > "$server"
expect pass "a clean server's log" untested_server "$server"
IFS='|' read -r -a phrases <<< "$UNTESTED_IN_SERVER"
for phrase in "${phrases[@]}"; do
    echo "2026-12-06 10:00:00 UTC [42] LOG:  $phrase" > "$server"
    expect fail "a server's log holding \"$phrase\"" untested_server "$server"
done
expect fail "a server's log that is missing" untested_server "$scratch/missing.log"

if ((failures > 0)); then
    exit 1
fi
echo "untested-check: each scan fails and passes where it must"
