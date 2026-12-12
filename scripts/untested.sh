# Sourced by the mutation recipes: what tells a mutant that was never tested from one caught.
#
# cargo-mutants counts a mutant caught where any of its tests failed, and the first failure ends a
# mutant's tests (nextest's `mutants` profile). So a failure that is not the mutant's, a server
# that failed or a test that missed its wall clock, counts a mutant caught that no test of its code
# met. Two scans tell them apart, and each fails the run, naming what it read:
#
# - `untested <directory>` reads the logs of a cargo-mutants run in <directory>, the baseline's
#   and each mutant's, and fails where any holds one of `UNTESTED_IN_RUNS`. Each is a phrase no
#   source of this repository holds, so no mutant's diff, which cargo-mutants writes into its
#   log, holds one: the testkit's own failures in reaching its server, the server's words for
#   running out of shared memory or connections or for a crash of one of its processes, and the
#   cancellation harness's for a wait no run reached. It fails too where the directory holds no
#   baseline log, or where a log cannot be read.
# - `untested_server <file>` reads the server's own log, which `server_log <file>` writes, and
#   fails where it holds one of `UNTESTED_IN_SERVER`: a process of the server killed, its shared
#   memory, connections or disk run out, or the server in recovery after a crash.
#
# A test helper that prints a driver's error as "db error" hides the server's words; the server's
# own log still holds them.

UNTESTED_IN_RUNS="connecting to the Postgres server failed|connecting to the database failed|\
setting up a test database failed|reading the server's version failed|\
making a role of the testkit failed|could not resize shared memory segment|out of shared memory|\
too many clients already|crash of another server process|which must be cut"

UNTESTED_IN_SERVER="terminated by signal|could not resize shared memory segment|\
out of shared memory|too many clients already|No space left on device|in recovery mode"

# Fails, naming them, where any of the files after the first two arguments holds a line the
# pattern $2 matches, or where grep cannot read one; $1 says what the files are.
untested_in() {
    local what=$1 pattern=$2 found status=0
    shift 2
    found=$(grep -l -E -- "$pattern" "$@") || status=$?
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
    local log="$1/mutants.out/log" logs globbing
    if [[ ! -f $log/baseline.log ]]; then
        echo "$log holds no baseline log: the run's logs cannot be read" >&2
        return 1
    fi
    globbing=$(shopt -p nullglob || true)
    shopt -s nullglob
    logs=("$log"/*.log)
    eval "$globbing"
    untested_in "mutants' logs" "$UNTESTED_IN_RUNS" "${logs[@]}"
}

# Reads the server's own log in the file $1, as the header says.
untested_server() {
    untested_in "lines of the server's log" "$UNTESTED_IN_SERVER" "$1"
}

# Writes the log of the server `scripts/postgres/server.sh` started for this recipe into the file
# $1, read from its container before the recipe's end removes it; fails where it started none, as
# where NURT_TEST_POSTGRES_URL names a server, or where its container is not found.
server_log() {
    local runtime container
    # shellcheck disable=SC2154 # set by scripts/postgres/server.sh, which the recipe sources
    if [[ -z ${postgres_server:-} ]]; then
        echo "this recipe started no server, so there is no server's log to read" >&2
        return 1
    fi
    for runtime in ${NURT_CONTAINER_RUNTIME:-} docker podman; do
        command -v "$runtime" > /dev/null || continue
        container=$("$runtime" ps -q --filter "name=nurt-connectors-testkit-$postgres_server-")
        if [[ -n $container ]]; then
            "$runtime" logs "$container" > "$1" 2>&1
            return
        fi
    done
    echo "the container of this recipe's server was not found, so its log cannot be read" >&2
    return 1
}
