# Sourced by the recipes that run over packages, with the part a recipe runs and its arguments
# (ADR 0007). The leading arguments that name a package, by its name, by its connector's
# (`postgres` for `nurt-connector-postgres`) or by what follows `connectors-` (`testkit`), select
# it; where none does, every package that has the part is selected; the arguments after them go
# on to the command the recipe runs, each a flag but for the counts `faults`, `soak` and
# `properties` take, and a word that names nothing is refused. For the examples, the arguments name examples. `xtask
# select` reads what each package declares.
#
# It sets `packages`, the names selected, `package_flags`, a `-p` for each, `library_flags`, a
# `-p` for each with a library, and `rest`, the arguments left; it defines `start_servers`, which
# starts one server of each database their tests need for the whole run, sourcing
# `scripts/<database>/server.sh`, and `declared`, which reads the nextest arguments a package
# declares for a part into `declared_arguments`. Where no package has the part, it says so and the
# recipe ends, having nothing to run.
#
# macOS's own bash is 3.2, which has no `mapfile` and takes an empty array's `"${a[@]}"` for an
# unset variable under `set -u`: an array that may be empty is expanded as `${a[@]+"${a[@]}"}`.

xtask() { cargo run --quiet -p xtask -- "$@"; }

selection=$(xtask select "$1" -- "${@:2}")
read -r -a packages <<< "$(sed -n 1p <<< "$selection")"
read -r -a libraries <<< "$(sed -n 2p <<< "$selection")"
read -r -a servers <<< "$(sed -n 3p <<< "$selection")"
named=$(sed -n 4p <<< "$selection")
rest=("${@:$((named + 2))}")
if (( ${#packages[@]} == 0 )); then
    echo "no package of the workspace has $1 to run" >&2
    exit 0
fi
package_flags=()
for package in "${packages[@]}"; do package_flags+=(-p "$package"); done
library_flags=()
for library in ${libraries[@]+"${libraries[@]}"}; do library_flags+=(-p "$library"); done

start_servers() {
    local server
    for server in ${servers[@]+"${servers[@]}"}; do
        # shellcheck disable=SC1090 # a script a database, which the selection names
        source "scripts/$server/server.sh"
    done
}

declared() {
    local lines line
    lines=$(xtask arguments "$1" "$2")
    declared_arguments=()
    while IFS= read -r line; do declared_arguments+=("$line"); done <<< "$lines"
}
