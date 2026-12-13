use std::collections::BTreeSet;

use super::{Affected, Reach, reach};
use crate::testing::{names, repository};

fn set(listed: &[&str]) -> BTreeSet<String> {
    names(listed).into_iter().collect()
}

fn affected(changed: &[&str]) -> Affected {
    Affected::of(&repository(), &names(changed))
}

#[test]
fn a_change_to_a_connector_reaches_it_its_examples_and_its_fuzz_targets_alone() {
    let reached = affected(&["crates/nurt-connector-alpha/src/destination.rs"]);
    assert!(reached.everything.is_empty(), "{reached:?}");
    assert_eq!(reached.packages, set(&["nurt-connector-alpha"]));
    assert_eq!(reached.examples, set(&["alpha-embedded", "alpha-load"]));
    assert_eq!(reached.fuzz, set(&["alpha_config", "alpha_decode"]));
    assert!(reached.python.is_empty());
}

#[test]
fn a_change_to_the_testkit_reaches_every_package_that_uses_it_even_in_its_tests() {
    // Each connector uses the testkit as a dev-dependency alone; gamma and this tool do not.
    let reached = affected(&["crates/connectors-testkit/src/postgres.rs"]);
    assert_eq!(
        reached.packages,
        set(&[
            "connectors-testkit",
            "nurt-connector-alpha",
            "nurt-connector-beta"
        ])
    );
    assert_eq!(reached.examples, set(&["alpha-embedded", "alpha-load"]));
    assert_eq!(
        reached.fuzz,
        set(&["alpha_config", "alpha_decode", "beta_decode"])
    );
}

#[test]
fn a_file_every_package_reads_runs_everything_and_names_itself() {
    for path in [
        "Cargo.toml",
        "Cargo.lock",
        "rust-toolchain.toml",
        "justfile",
        "mise.lock",
        "clippy.toml",
        ".cargo/config.toml",
        ".config/nextest.toml",
        ".github/workflows/ci.yml",
        ".github/workflows/package.yml",
        ".github/sandbox.sh",
        ".github/server.sh",
        ".github/required.sh",
        "mise.toml",
        "scripts/postgres/server.sh",
        "scripts/select.sh",
        "xtask/src/affected.rs",
    ] {
        let reached = affected(&[path, "docs/adr/0001-a-record.md"]);
        assert_eq!(
            reached,
            Affected::all(&repository(), names(&[path])),
            "{path}"
        );
    }
}

#[test]
fn the_documents_reach_nothing_but_a_connector_s_guide_and_a_declared_input() {
    for path in [
        "docs/adr/0007-a-record.md",
        "docs/blueprint.md",
        "docs/connectors/beta/perf/destination.md",
        "docs/connectors/alpha/perf/source.md",
        "docs/connectors/README.md",
        "README.md",
        "CONTRIBUTING.md",
        "STYLE.md",
        "deny.toml",
        "_typos.toml",
        ".github/pull_request_template.md",
        "examples/README.md",
    ] {
        assert_eq!(reach(&repository(), path), Reach::Global, "{path}");
        assert_eq!(affected(&[path]), Affected::default(), "{path}");
    }
    // Each connector's guide by the name of its directory, alpha's types declared among its
    // inputs too, and alpha's perf paper that its tests read, a file it declares alone.
    for (path, reached) in [
        ("docs/connectors/alpha/types.md", "nurt-connector-alpha"),
        ("docs/connectors/beta/guide.md", "nurt-connector-beta"),
        ("docs/connectors/gamma/README.md", "nurt-connector-gamma"),
        (
            "docs/connectors/alpha/perf/destination.md",
            "nurt-connector-alpha",
        ),
    ] {
        assert_eq!(
            affected(&[path]).packages.first(),
            Some(&reached.to_owned()),
            "{path}"
        );
        assert_eq!(
            reach(&repository(), path),
            Reach::Packages(names(&[reached])),
            "{path}"
        );
    }
}

#[test]
fn a_connector_s_decision_records_reach_nothing_as_its_perf_papers_do() {
    // No test reads a record, whether its directory names a package of the repository or none.
    for path in [
        "docs/connectors/alpha/adr/0012-a-record.md",
        "docs/connectors/beta/adr/0013-another-record.md",
        "docs/connectors/delta/adr/0014-a-record.md",
    ] {
        assert_eq!(reach(&repository(), path), Reach::Global, "{path}");
        assert_eq!(affected(&[path]), Affected::default(), "{path}");
    }
    // A page of the guide whose name begins as the directory's does is the guide's.
    assert_eq!(
        reach(&repository(), "docs/connectors/beta/adr.md"),
        Reach::Packages(names(&["nurt-connector-beta"]))
    );
}

#[test]
fn a_guide_whose_directory_names_no_package_runs_everything() {
    let orphan = "docs/connectors/delta/destination.md";
    assert_eq!(
        affected(&[orphan]),
        Affected::all(&repository(), names(&[orphan]))
    );
    let paper = "docs/connectors/delta/perf/destination.md";
    assert_eq!(
        reach(&repository(), paper),
        Reach::Global,
        "no test reads it"
    );
}

#[test]
fn an_example_s_files_reach_it_alone_and_its_workspace_s_files_every_example() {
    for (path, example) in [
        ("examples/alpha/load/README.md", "alpha-load"),
        ("examples/alpha/load/nurt.yaml", "alpha-load"),
        ("examples/rust/alpha-embedded/src/main.rs", "alpha-embedded"),
    ] {
        let reached = affected(&[path]);
        assert_eq!(reached.examples, set(&[example]), "{path}");
        assert!(
            reached.packages.is_empty(),
            "an example tests no package: {reached:?}"
        );
    }
    let harness = affected(&["examples/rust/harness/src/lib.rs"]);
    assert_eq!(
        harness.examples,
        set(&["alpha-load", "gamma-copy"]),
        "the harness runs every CLI example"
    );
    for path in ["examples/rust/Cargo.toml", "examples/rust/Cargo.lock"] {
        let workspace = affected(&[path]);
        assert_eq!(
            workspace.examples,
            set(&["alpha-embedded", "alpha-load", "gamma-copy"]),
            "{path}"
        );
        assert!(workspace.packages.is_empty(), "{path}");
    }
}

#[test]
fn a_fuzz_target_s_files_reach_it_alone_and_its_workspace_s_files_every_target() {
    // A target's file in its connector's directory, its options beside it, a module of that file,
    // and its seeds.
    for path in [
        "fuzz/fuzz_targets/alpha/decode.rs",
        "fuzz/fuzz_targets/alpha/decode.options",
        "fuzz/fuzz_targets/alpha/decode/header.rs",
        "fuzz/seeds/alpha/decode/header-only",
    ] {
        let target = affected(&[path]);
        assert_eq!(target.fuzz, set(&["alpha_decode"]), "{path}");
        assert!(target.packages.is_empty(), "{path}");
    }
    // Beside the workspace's files, a path that names no target, a shared file or one outside a
    // connector's directory, reaches every target.
    for path in [
        "fuzz/Cargo.toml",
        "fuzz/Cargo.lock",
        "fuzz/fuzz_targets/shared.rs",
        "fuzz/fuzz_targets/alpha/shared.rs",
        "fuzz/fuzz_targets/alpha_decode.rs",
        "fuzz/fuzz_targets/alpha_decode.options",
        "fuzz/fuzz_targets/alpha/missing.options",
        "fuzz/seeds/alpha_decode/header-only",
    ] {
        let workspace = affected(&[path]);
        assert_eq!(
            workspace.fuzz,
            set(&["alpha_config", "alpha_decode", "beta_decode"]),
            "{path}"
        );
    }
}

#[test]
fn a_python_connector_s_files_reach_it_and_their_directory_s_own_files_every_one() {
    let connector = affected(&["python/sheets/src/sheets/source.py"]);
    assert_eq!(connector.python, set(&["sheets"]));
    assert!(connector.packages.is_empty());
    assert_eq!(affected(&["python/uv.lock"]).python, set(&["sheets"]));
}

#[test]
fn a_deleted_file_reaches_what_held_it_and_a_deleted_crate_runs_everything() {
    // A path in the change that no longer exists is read as any other: its directory says
    // what held it, and a directory no package holds any more is no rule's.
    let file = affected(&["crates/nurt-connector-gamma/src/removed.rs"]);
    assert_eq!(file.packages, set(&["nurt-connector-gamma"]));
    let deleted = "crates/nurt-connector-delta/src/lib.rs";
    assert_eq!(
        affected(&[deleted]),
        Affected::all(&repository(), names(&[deleted]))
    );
}

#[test]
fn a_file_moved_between_crates_reaches_both() {
    let moved = affected(&[
        "crates/nurt-connector-beta/src/decode.rs",
        "crates/nurt-connector-gamma/src/decode.rs",
    ]);
    assert_eq!(
        moved.packages,
        set(&["nurt-connector-beta", "nurt-connector-gamma"])
    );
}

#[test]
fn a_path_no_rule_names_runs_everything() {
    for path in [
        "tools/release.sh",
        "crates/README.md",
        ".github/CODEOWNERS",
        "examples/go/main.go",
    ] {
        assert_eq!(reach(&repository(), path), Reach::Everything, "{path}");
    }
}

#[test]
fn no_change_reaches_nothing() {
    assert_eq!(affected(&[]), Affected::default());
}
