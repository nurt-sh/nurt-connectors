#!/usr/bin/env bash
# The check branch protection requires (ADR 0007), which `ci.yml`'s `required` job runs with each
# job's result and, for each matrix job, whether the plan named any of its rows: `true` or
# `false`, as GitHub writes `needs.plan.outputs.<job> != '[]'`. It passes where the plan, `lint`
# and `pins` passed, `commits` on a pull request, and each matrix job passed or was skipped where
# the plan named none of its rows. A job skipped otherwise fails it, as when the plan failed: its
# outputs are then empty, which is not `[]`, so each matrix job counts as planned.
set -u

red=""
ran() { [[ $2 == success ]] || { echo "$1: $2" >&2; red=1; }; }
planned() {
    [[ $2 == success || ($2 == skipped && $3 == false) ]] || {
        echo "$1: $2, where the plan named rows: $3" >&2
        red=1
    }
}

ran plan "$PLAN"
ran lint "$LINT"
ran pins "$PINS"
[[ $EVENT != pull_request ]] || ran commits "$COMMITS"
planned compile "$COMPILE" "$COMPILE_PLANNED"
planned packages "$PACKAGES" "$PACKAGES_PLANNED"
planned examples "$EXAMPLES" "$EXAMPLES_PLANNED"
[[ -z $red ]]
