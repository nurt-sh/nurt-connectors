#!/usr/bin/env bash
# Checks the scans of scripts/untested.sh: each fails on a log holding any one of its phrases, on
# a run whose logs cannot be read and on a server's log that is missing or cannot be had, and
# passes on clean ones. Each database's server script, `scripts/<database>/server.sh`, must have
# beside it the phrases the scans read of its server, `untested-in-runs.txt` and
# `untested-in-server.txt`, and define `<database>_server_log`, which writes its server's log into
# a file, so every phrase is checked, found by the directory it is in. `just untested-check` runs
# it.
set -euo pipefail
here=$(dirname "$0")
# shellcheck source=scripts/untested.sh
source "$here/untested.sh"
scratch=$(mktemp -d)
trap 'chmod -R u+rw "$scratch"; rm -rf "$scratch"' EXIT
failures=0

# Counts a failure, saying what it is.
report() {
    echo "untested-check: $*" >&2
    failures=$((failures + 1))
}

# Runs the scan after the first two arguments, and counts a failure where it does not end as $1,
# `pass` or `fail`, says; $2 says what it reads.
expect() {
    local wanted=$1 what=$2 got
    shift 2
    if "$@" 2> /dev/null; then got=pass; else got=fail; fi
    if [[ $got != "$wanted" ]]; then
        report "$what: wanted $wanted, got $got"
    fi
}

# Prints the phrases of the files given, each line that is neither empty nor a comment, read
# apart from the scan's own reading of them.
phrases_of() {
    grep -h -v -e '^#' -e '^$' -- "$@" || true
}

# The databases, each the directory of a server's script, with what the scans read of it.
databases=()
for script in "$here"/*/server.sh; do
    [[ -f $script ]] || continue
    dir=$(dirname "$script")
    database=$(basename "$dir")
    if [[ ! $database =~ ^[a-z][a-z0-9]*$ ]]; then
        report "$dir is no database's directory: a database is a lower-case word"
        continue
    fi
    databases+=("$database")
    for file in untested-in-runs.txt untested-in-server.txt; do
        if [[ -z $(phrases_of "$dir/$file" 2> /dev/null) ]]; then
            report "$dir/$file is missing, or holds no phrase: the scans read the phrases of the $database server's failures from it"
        fi
    done
    if ! grep -q "^${database}_server_log() {" "$script"; then
        report "$script defines no ${database}_server_log, with which the scans write the log of the server it started into a file"
    fi
done

run="$scratch/run"
log="$run/mutants.out/log"
mkdir -p "$log"
echo "ok       Unmutated baseline in 120s build + 60s test" > "$log/baseline.log"
echo "assertion \`left == right\` failed: the commit lands" > "$log/killed.log"
expect pass "a run whose mutants' tests failed on their own" untested "$run"
checked=0
while IFS= read -r phrase; do
    echo "thread panicked: $phrase: 53100" > "$log/flagged.log"
    expect fail "a mutant's log holding \"$phrase\"" untested "$run"
    checked=$((checked + 1))
done < <(phrases_of "$here/untested-in-runs.txt" "$here"/*/untested-in-runs.txt)
((checked > 0)) || report "no phrase of a mutant's log was found to check"
rm "$log/flagged.log"
chmod 000 "$log/killed.log"
expect fail "a mutant's log that cannot be read" untested "$run"
chmod 644 "$log/killed.log"
rm "$log/baseline.log"
expect fail "a run with no baseline log" untested "$run"

clean="LOG:  the server is ready to accept connections"
for database in ${databases[@]+"${databases[@]}"}; do
    server="$scratch/$database-server.log"
    echo "$clean" > "$server"
    expect pass "a clean $database server's log" untested_server "$database" "$server"
    while IFS= read -r phrase; do
        echo "2026-12-06 10:00:00 UTC [42] LOG:  $phrase" > "$server"
        expect fail "a $database server's log holding \"$phrase\"" untested_server "$database" "$server"
    done < <(phrases_of "$here/$database/untested-in-server.txt" 2> /dev/null)
    expect fail "a $database server's log that is missing" untested_server "$database" "$scratch/missing.log"
done

# The scan of the servers a run needed, each log written by what its database's script defines,
# which here writes the line `written` holds, or fails where it is empty, as where a recipe
# started no server.
stand_in() {
    [[ -n $written ]] || return 1
    echo "$written" > "$1"
}
servers=()
for database in ${databases[@]+"${databases[@]}"}; do
    eval "${database}_server_log() { stand_in \"\$@\"; }"
    servers+=("$database")
done
written=$clean
expect pass "the clean logs of every server a run needed" untested_servers "$scratch"
if ((${#servers[@]} > 0)); then
    flagged=$(phrases_of "$here/${servers[0]}/untested-in-server.txt" 2> /dev/null | head -n 1)
    written="LOG:  $flagged"
    expect fail "a run whose ${servers[0]} server's log holds \"$flagged\"" untested_servers "$scratch"
    written=""
    expect fail "a run whose servers' logs cannot be had" untested_servers "$scratch"
fi
servers=(absent)
expect fail "a run that needed a server whose script defines no way to read its log" untested_servers "$scratch"
servers=()
expect pass "a run that needed no server" untested_servers "$scratch"

if ((failures > 0)); then
    exit 1
fi
echo "untested-check: each scan fails and passes where it must, on every phrase of every database"
