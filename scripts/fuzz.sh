# Sourced by the fuzzing recipes with the nightly toolchain they build with and a fuzz target's
# name, `<connector>_<name>`, whose file is `fuzz/fuzz_targets/<connector>/<name>.rs`, as `xtask`
# holds every target to. It refuses a name of no target's file, and sets `target`; `dir`,
# `<connector>/<name>`, the path below `fuzz/` of its file, its seeds and its corpus; `seeds`,
# `fuzz/seeds/<dir>`, which the repository holds, and `corpus`, `fuzz/corpus/<dir>`, which keeps
# what a run finds and git ignores; and `options`, the libFuzzer options of
# `fuzz/fuzz_targets/<dir>.options` beside its file, where it has one. That file holds one option
# a line, `-<name>=<value>` as libFuzzer's command line takes it, and the reason for each in the
# comments between them, each line starting with `#`: a line of another form is refused, and so
# is `-max_total_time`, which a recipe's seconds give. It defines `cargo_fuzz`, which runs a
# command of cargo-fuzz for the target, on that toolchain, for this machine's target, from
# `fuzz/`, the command's own arguments after it.
#
# macOS's own bash is 3.2: `options` may be empty, so it is expanded as
# `${options[@]+"${options[@]}"}`.
#
# Usage: source scripts/fuzz.sh <toolchain> <target>

fuzz_toolchain=$1
target=$2
fuzz="$(pwd)/fuzz"
dir=${target/_//}
[[ -f "$fuzz/fuzz_targets/$dir.rs" ]] || {
    echo "$target is no fuzz target: <connector>_<name> is fuzz/fuzz_targets/<connector>/<name>.rs, and fuzz/fuzz_targets/$dir.rs is not there" >&2
    exit 2
}
# shellcheck disable=SC2034 # the recipe that sources this reads them
seeds="$fuzz/seeds/$dir" corpus="$fuzz/corpus/$dir"
options=()
given="fuzz/fuzz_targets/$dir.options"
if [[ -f "$fuzz/fuzz_targets/$dir.options" ]]; then
    while IFS= read -r line || [[ -n $line ]]; do
        case $line in
            '' | '#'*) ;;
            -max_total_time=*)
                echo "$given gives -max_total_time, which the recipe's seconds give" >&2
                exit 2
                ;;
            -[a-z]*=*) options+=("$line") ;;
            *)
                echo "$given holds \"$line\": a line is a libFuzzer option, -<name>=<value>, or a comment starting with #" >&2
                exit 2
                ;;
        esac
    done < "$fuzz/fuzz_targets/$dir.options"
fi

cargo_fuzz() {
    local command=$1 host
    shift
    rustup toolchain install "$fuzz_toolchain" --profile minimal >&2
    host=$(rustc -vV | sed -n 's/host: //p')
    (cd "$fuzz" && cargo "+$fuzz_toolchain" fuzz "$command" "$target" --target "$host" "$@")
}
