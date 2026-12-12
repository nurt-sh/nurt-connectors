# Sourced by a recipe that runs each of its checks whatever an earlier one found, and fails at the
# end naming each that failed, so that no failure hides the checks after it: `step` runs one,
# `skip` names one it does not run and why, and `steps_end` says what failed and was skipped and
# gives the recipe its status. Bash 3.2, as every recipe is (CONTRIBUTING.md).

steps_failed=()
steps_skipped=()

# Runs the command its arguments give, and keeps it among the failed where it fails.
step() {
    echo "--- $*" >&2
    if ! "$@"; then
        steps_failed+=("$*")
    fi
}

# Keeps `$1`, a command the recipe does not run, among the skipped, with why, `$2`.
skip() {
    echo "--- $1: skipped, as $2" >&2
    steps_skipped+=("$1: $2")
}

# Says, for the recipe `$1`, each command it skipped and each that failed, and fails where one
# did.
steps_end() {
    local recipe=$1 command
    for command in ${steps_skipped[@]+"${steps_skipped[@]}"}; do
        echo "$recipe: skipped $command" >&2
    done
    for command in ${steps_failed[@]+"${steps_failed[@]}"}; do
        echo "$recipe: failed $command" >&2
    done
    (( ${#steps_failed[@]} == 0 ))
}
