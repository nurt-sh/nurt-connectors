#!/bin/sh
# Names the server a job's tests start, as the job's row of the plan gives it (ADR 0007), in the
# job's environment: `NURT_<DATABASE>_VERSION`, its major; on Linux, whose runners have a
# container runtime, `NURT_REQUIRE_<DATABASE>=1`, so that a test fails where the server cannot
# start; and where the row asks, `NURT_TEST_<DATABASE>_TMPFS=1`, which runs the tests of a server
# on a tmpfs. The database and the major come from manifests a pull request can change: each is
# checked to be a lower-case word and a number before it is written.
#
# Usage: server.sh <database> <major> <tmpfs: true or false>
set -eu

database=$1
major=$2
tmpfs=$3

case $database in
  '' | [!a-z]* | *[!a-z0-9]*)
    echo "the database '$database' is not a lower-case word" >&2
    exit 1
    ;;
esac
case $major in
  '' | *[!0-9]*)
    echo "the major '$major' of $database is not a number" >&2
    exit 1
    ;;
esac

name=$(printf '%s' "$database" | tr '[:lower:]' '[:upper:]')
{
  echo "NURT_${name}_VERSION=$major"
  if [ "$RUNNER_OS" = Linux ]; then echo "NURT_REQUIRE_${name}=1"; fi
  if [ "$tmpfs" = true ]; then echo "NURT_TEST_${name}_TMPFS=1"; fi
} >> "$GITHUB_ENV"
