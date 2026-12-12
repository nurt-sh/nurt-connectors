# Sourced by the mutation recipes: what tells a mutant that was never tested from one caught.
#
# cargo-mutants counts a mutant caught where any of its tests failed, and the first failure ends a
# mutant's tests (nextest's `mutants` profile). So a failure that is not the mutant's, a server
# that failed or a test that missed its wall clock, counts a mutant caught that no test of its code
# met. Two scans tell them apart, and each fails the run, naming what it read:
#
# - `untested <directory>` reads the logs of a cargo-mutants run in <directory>, the baseline's
#   and each mutant's, and fails where any holds a phrase of `scripts/untested-in-runs.txt`, the
#   engine's harnesses', or of a database's `scripts/<database>/untested-in-runs.txt`: the
#   testkit's own failures in reaching its server, and the server's words for running out of
#   shared memory or connections or for a crash of one of its processes. It fails too where the
#   directory holds no baseline log, or where a log cannot be read.
# - `untested_servers <directory>` writes into <directory> the log of the server of each database
#   in `servers`, those the run's tests needed (scripts/select.sh), as `<database>-server.log`,
#   with the `<database>_server_log <file>` that `scripts/<database>/server.sh` defines, and fails
#   where one holds a phrase of `scripts/<database>/untested-in-server.txt`: a process of the
#   server killed, its shared memory, connections or disk run out, or the server in recovery after
#   a crash. It fails too where a log cannot be read, as where the recipe started no server, a
#   variable naming one of the user's own.
#
# Each file holds a phrase a line, matched as it is written, and comments, the lines that start
# with `#`. A phrase is one no code a mutant changes holds, so no mutant's diff, which
# cargo-mutants writes into its log, holds one. `just untested-check` checks every phrase, and
# that each database's server script has both its files beside it.
#
# A test helper that prints a driver's error as "db error" hides the server's words; the server's
# own log still holds them.

# The directory this script is in, and the phrases' files with it.
untested_scripts=$(dirname "${BASH_SOURCE[0]}")

# Sets `untested_patterns` to grep's `-e` and the phrase, for each phrase of the files given;
# fails, naming it, where a file is missing or holds no phrase.
untested_phrases() {
    local file line held
    untested_patterns=()
    for file in "$@"; do
        if [[ ! -f $file ]]; then
            echo "$file is missing, which holds the phrases the scan reads" >&2
            return 1
        fi
        held=${#untested_patterns[@]}
        while IFS= read -r line || [[ -n $line ]]; do
            case $line in
                '' | '#'*) ;;
                *) untested_patterns+=(-e "$line") ;;
            esac
        done < "$file"
        if ((${#untested_patterns[@]} == held)); then
            echo "$file holds no phrase for the scan to read" >&2
            return 1
        fi
    done
}

# Fails, naming them, where any of the files after the first argument holds a line with a phrase
# of `untested_patterns`, or where grep cannot read one; $1 says what the files are.
untested_in() {
    local what=$1 found status=0
    shift
    found=$(grep -l -F "${untested_patterns[@]}" -- "$@") || status=$?
    case $status in
        0)
            echo "these $what show a failure that is not their mutant's, so their mutants were never tested:" >&2
            echo "$found" >&2
            return 1
            ;;
        1) return 0 ;;
        *)
            echo "the $what could not be read" >&2
            return 1
            ;;
    esac
}

# Reads the logs of the cargo-mutants run in the directory $1, as the header says.
untested() {
    local log="$1/mutants.out/log" logs phrases globbing
    if [[ ! -f $log/baseline.log ]]; then
        echo "$log holds no baseline log: the run's logs cannot be read" >&2
        return 1
    fi
    globbing=$(shopt -p nullglob || true)
    shopt -s nullglob
    logs=("$log"/*.log)
    phrases=("$untested_scripts/untested-in-runs.txt" "$untested_scripts"/*/untested-in-runs.txt)
    eval "$globbing"
    untested_phrases "${phrases[@]}" || return 1
    untested_in "mutants' logs" "${logs[@]}"
}

# Reads the log of the server of the database $1 in the file $2, as the header says.
untested_server() {
    untested_phrases "$untested_scripts/$1/untested-in-server.txt" || return 1
    untested_in "lines of the $1 server's log" "$2"
}

# Writes into the directory $1 the log of the server of each database in `servers`, and reads it,
# as the header says.
untested_servers() {
    local database log failed=0
    # shellcheck disable=SC2154 # set by scripts/select.sh, which the recipe sources
    for database in ${servers[@]+"${servers[@]}"}; do
        log="$1/$database-server.log"
        if ! declare -F "${database}_server_log" > /dev/null; then
            echo "scripts/$database/server.sh defines no ${database}_server_log, which writes the log of the server it started into a file for the scan" >&2
            failed=1
        elif ! { "${database}_server_log" "$log" && untested_server "$database" "$log"; }; then
            failed=1
        fi
    done
    return "$failed"
}

# Writes into the file $2 the log of the container the testkit started for the process $1, which
# it names `nurt-connectors-testkit-<process>-`, read before the recipe's end removes it, through
# NURT_CONTAINER_RUNTIME, docker or podman: what a database's `<database>_server_log` reads its
# server's log with. Fails where no runtime finds the container.
container_log() {
    local runtime container
    for runtime in ${NURT_CONTAINER_RUNTIME:-} docker podman; do
        command -v "$runtime" > /dev/null || continue
        container=$("$runtime" ps -q --filter "name=nurt-connectors-testkit-$1-")
        if [[ -n $container ]]; then
            "$runtime" logs "$container" > "$2" 2>&1
            return
        fi
    done
    echo "the container of this recipe's server was not found, so its log cannot be read" >&2
    return 1
}
