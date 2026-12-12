# Sourced by the recipes that run tests, so one Postgres serves the whole run, not one a test.
#
# Where NURT_TEST_POSTGRES_URL is set, that server is used. Otherwise the testkit's binary starts
# one, its two `export` lines are sourced, and it is stopped when the recipe ends, however it
# ends: the trap stops it, and where the recipe is killed outright the binary notices its parent
# is gone, a start in progress included, and removes the container itself. Where none can start,
# the tests that need one skip, or the recipe fails under NURT_REQUIRE_POSTGRES=1.
#
# The mutation recipes' scan of each server's log (scripts/untested.sh) reads this one's through
# `postgres_server_log`, and its phrases from `untested-in-runs.txt` and `untested-in-server.txt`
# beside this script.

# Writes the log of the server this script started into the file $1, read from the testkit's
# container (`container_log`, scripts/untested.sh); fails where it started none, as where
# NURT_TEST_POSTGRES_URL names a server, or where its container is not found.
postgres_server_log() {
    if [[ -z ${postgres_server:-} ]]; then
        echo "this recipe started no Postgres server, so there is no server's log to read" >&2
        return 1
    fi
    container_log "$postgres_server" "$1"
}

if [[ -z "${NURT_TEST_POSTGRES_URL:-}" ]]; then
    cargo build --quiet -p connectors-testkit --bin connectors-testkit-postgres
    postgres_exports=$(mktemp)
    "${CARGO_TARGET_DIR:-target}/debug/connectors-testkit-postgres" "$$" > "$postgres_exports" &
    postgres_server=$!
    # shellcheck disable=SC2154 # set above, read when the recipe ends
    trap 'kill "$postgres_server" 2> /dev/null || true; wait "$postgres_server" 2> /dev/null || true; rm -f "$postgres_exports"' EXIT
    # The binary bounds its own start, pull and readiness included, and ends where it fails: wait
    # for what it prints or for its end, with no limit of this script's own.
    while [[ "$(wc -l < "$postgres_exports")" -lt 2 ]]; do
        kill -0 "$postgres_server" 2> /dev/null || break
        sleep 0.5
    done
    if [[ "$(wc -l < "$postgres_exports")" -ge 2 ]]; then
        # shellcheck disable=SC1090 # written by the binary above
        source "$postgres_exports"
    elif [[ "${NURT_REQUIRE_POSTGRES:-}" == 1 ]]; then
        echo "NURT_REQUIRE_POSTGRES=1 and no Postgres server started" >&2
        exit 1
    else
        echo "no Postgres server started: the tests that need one will skip" >&2
    fi
fi
