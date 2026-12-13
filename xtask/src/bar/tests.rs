use std::fs;
use std::path::Path;

use tempfile::TempDir;

use super::check;
use crate::needs::Floors;
use crate::repository::{Package, Repository};
use crate::testing::{names, repository};

/// The files of alpha that meet the bar, relative to the repository's root.
const FILES: &[&str] = &[
    "crates/nurt-connector-alpha/src/source.rs",
    "crates/nurt-connector-alpha/src/destination.rs",
    "crates/nurt-connector-alpha/src/source/read/tests/cancel.rs",
    "crates/nurt-connector-alpha/src/destination/session/tests/cancel.rs",
    "crates/nurt-connector-alpha/tests/it/source.rs",
    "crates/nurt-connector-alpha/tests/it/destination.rs",
    "crates/nurt-connector-alpha/tests/it/certify.rs",
    "crates/nurt-connector-alpha/tests/it/wire.rs",
    "crates/nurt-connector-alpha/tests/it/secrets.rs",
    "crates/nurt-connector-alpha/tests/it/soak.rs",
    "crates/nurt-connector-alpha/tests/it/soak/source.rs",
    "crates/nurt-connector-alpha/tests/it/soak/destination.rs",
    "crates/nurt-connector-alpha/tests/it/faults/source.rs",
    "crates/nurt-connector-alpha/tests/it/faults/destination.rs",
    "fuzz/seeds/alpha/decode/header-only",
    "fuzz/seeds/alpha/config/fields.json",
    "docs/connectors/alpha/README.md",
    "docs/connectors/alpha/perf/destination.md",
];

/// The options of each of alpha's fuzz targets, which set the largest allocation.
const OPTIONS: &[&str] = &[
    "fuzz/fuzz_targets/alpha/decode.options",
    "fuzz/fuzz_targets/alpha/config.options",
];

/// A repository of one connector, alpha, which meets the bar, beside the testkit and this tool,
/// which are no connectors: its files in a directory of their own.
fn fixture() -> (TempDir, Repository) {
    let dir = tempfile::tempdir().unwrap();
    for file in FILES {
        write(dir.path(), file, "");
    }
    for options in OPTIONS {
        write(
            dir.path(),
            options,
            "# the largest allocation\n-malloc_limit_mb=2\n",
        );
    }
    let mut repository = repository();
    let connectors = ["nurt-connector-beta", "nurt-connector-gamma"];
    repository
        .packages
        .retain(|package| !connectors.contains(&package.name.as_str()));
    (dir, repository)
}

fn write(root: &Path, path: &str, text: &str) {
    let path = root.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

fn alpha(repository: &mut Repository) -> &mut Package {
    repository
        .packages
        .iter_mut()
        .find(|package| package.name == "nurt-connector-alpha")
        .unwrap()
}

/// A change to the fixture's repository.
type Change = fn(&mut Repository);

/// Why the bar refuses the fixture with `files` removed and changed by `change`.
fn refusal(files: &[&str], change: Change) -> String {
    let (dir, mut repository) = fixture();
    for file in files {
        fs::remove_file(dir.path().join(file)).unwrap();
    }
    change(&mut repository);
    format!("{:#}", check(dir.path(), &repository).unwrap_err())
}

#[test]
fn a_connector_with_every_part_meets_the_bar_and_no_other_package_is_held_to_it() {
    let (dir, repository) = fixture();
    assert_eq!(
        check(dir.path(), &repository).unwrap(),
        "nurt-connector-alpha meets the bar.\n"
    );
}

#[test]
fn each_file_a_connector_lacks_is_named_by_its_id() {
    let alpha = "crates/nurt-connector-alpha/";
    let cases: &[(&[&str], &str)] = &[
        (&["src/source.rs", "src/destination.rs"], "roles: "),
        (&["tests/it/source.rs"], "tests:source: "),
        (
            &["tests/it/certify.rs"],
            "certify: no `tests/it/certify.rs`",
        ),
        (&["tests/it/wire.rs"], "certify: no `tests/it/wire.rs`"),
        (&["tests/it/secrets.rs"], "secrets: "),
        (&["tests/it/soak/destination.rs"], "soak:destination: "),
        (&["tests/it/faults/destination.rs"], "faults:destination: "),
        (&["src/source/read/tests/cancel.rs"], "cancel:source: "),
    ];
    for (removed, said) in cases {
        let (dir, repository) = fixture();
        for file in *removed {
            fs::remove_file(dir.path().join(alpha).join(file)).unwrap();
        }
        let refused = format!("{:#}", check(dir.path(), &repository).unwrap_err());
        assert!(
            refused.contains(&format!("  nurt-connector-alpha: {said}")),
            "{removed:?}: {refused}"
        );
    }
    for (removed, said) in [
        (
            "fuzz/seeds/alpha/decode/header-only",
            "seeds:alpha_decode: ",
        ),
        (
            "fuzz/fuzz_targets/alpha/config.options",
            "options:alpha_config: ",
        ),
        ("docs/connectors/alpha/README.md", "guide: "),
        (
            "docs/connectors/alpha/perf/destination.md",
            "paper:destination: ",
        ),
    ] {
        let refused = refusal(&[removed], |_| {});
        assert!(refused.contains(said), "{removed}: {refused}");
    }
}

/// Each role a connector has needs a soak of its own, under `soak::<role>::`: one role's soak
/// meets nothing of the other's, and a connector of one role is asked the soak of that role alone.
#[test]
fn each_role_needs_a_soak_of_its_own() {
    let alpha = "crates/nurt-connector-alpha/";
    let removed = format!("{alpha}tests/it/soak/source.rs");
    let refused = refusal(&[removed.as_str()], |_| {});
    assert!(
        refused.contains(
            "  nurt-connector-alpha: soak:source: no `tests/it/soak/source.rs` holds the \
             source's soak"
        ),
        "{refused}"
    );
    assert!(!refused.contains("soak:destination"), "{refused}");
    // A connector of the destination alone owes no soak of a source.
    let (dir, repository) = fixture();
    for file in [
        "src/source.rs",
        "src/source/read/tests/cancel.rs",
        "tests/it/source.rs",
        "tests/it/faults/source.rs",
        "tests/it/soak/source.rs",
    ] {
        fs::remove_file(dir.path().join(alpha).join(file)).unwrap();
    }
    assert_eq!(
        check(dir.path(), &repository).unwrap(),
        "nurt-connector-alpha meets the bar.\n"
    );
}

#[test]
fn a_cancel_module_counts_only_among_tests() {
    // A module of the source's own code named `cancel` cuts nothing; the integration tests'
    // module of the role, all test code, does.
    let (dir, repository) = fixture();
    let crate_dir = dir.path().join("crates/nurt-connector-alpha");
    fs::remove_file(crate_dir.join("src/source/read/tests/cancel.rs")).unwrap();
    write(&crate_dir, "src/source/cancel.rs", "");
    write(&crate_dir, "src/source/cancel/tests.rs", "");
    let refused = format!("{:#}", check(dir.path(), &repository).unwrap_err());
    assert!(refused.contains("cancel:source: "), "{refused}");
    write(&crate_dir, "tests/it/source/reads/cancel.rs", "");
    check(dir.path(), &repository).unwrap();
}

#[test]
fn each_declaration_a_connector_lacks_is_named_by_its_id() {
    let cases: [(Change, &str); 11] = [
        (
            |r| alpha(r).needs.certify = None,
            "certify: `certify` is not declared",
        ),
        (|r| alpha(r).needs.shipped = None, "shipped: "),
        (|r| alpha(r).needs.faults = None, "faults: "),
        (
            |r| alpha(r).needs.soak = None,
            "soak:source: `soak` is not declared",
        ),
        (|r| alpha(r).needs.coverage = None, "coverage: "),
        (|r| alpha(r).needs.mutants = None, "mutants: "),
        (|r| alpha(r).needs.fuzz.clear(), "fuzz: "),
        (
            |r| alpha(r).needs.fuzz = names(&["alpha_decode"]),
            "config: no fuzz target alpha_config",
        ),
        (|r| alpha(r).benches.clear(), "bench: "),
        (
            |r| r.examples.retain(|example| example.name != "alpha-load"),
            "example: ",
        ),
        (
            |r| {
                let server = alpha(r).needs.server.as_mut().unwrap();
                server.majors = names(&["18"]);
            },
            "majors: it supports one major of postgres",
        ),
    ];
    for (change, said) in cases {
        let refused = refusal(&[], change);
        assert!(refused.contains(said), "{said}: {refused}");
    }
}

#[test]
fn a_floor_below_the_bar_s_is_refused() {
    for (lines, branches) in [(96.9, 94.0), (97.0, 93.5)] {
        let (dir, mut repository) = fixture();
        alpha(&mut repository).needs.coverage = Some(Floors { lines, branches });
        let refused = format!("{:#}", check(dir.path(), &repository).unwrap_err());
        assert!(
            refused.contains("coverage: its floors") && refused.contains("below the bar's"),
            "{lines} {branches}: {refused}"
        );
    }
}

#[test]
fn what_a_connector_owes_passes_and_the_list_only_shrinks() {
    let (dir, mut repository) = fixture();
    let crate_dir = dir.path().join("crates/nurt-connector-alpha");
    fs::remove_file(crate_dir.join("src/source/read/tests/cancel.rs")).unwrap();
    alpha(&mut repository).needs.owes = names(&["cancel:source"]);
    let report = check(dir.path(), &repository).unwrap();
    assert!(
        report.starts_with(
            "nurt-connector-alpha meets the bar but for what it owes:\n  cancel:source: "
        ),
        "{report}"
    );
    // Owing what it meets, or what the bar does not ask of it, as a role it has not, fails.
    for (owes, said) in [
        (
            "coverage",
            "`owes` names coverage, which it meets: the line goes",
        ),
        (
            "cancel:sink",
            "`owes` names cancel:sink, which the bar does not ask of it",
        ),
    ] {
        alpha(&mut repository).needs.owes = names(&["cancel:source", owes]);
        let refused = format!("{:#}", check(dir.path(), &repository).unwrap_err());
        assert!(refused.contains(said), "{owes}: {refused}");
    }
    // Once the work lands, the line must go.
    write(&crate_dir, "src/source/read/tests/cancel.rs", "");
    alpha(&mut repository).needs.owes = names(&["cancel:source"]);
    let refused = format!("{:#}", check(dir.path(), &repository).unwrap_err());
    assert!(
        refused.contains("cancel:source, which it meets"),
        "{refused}"
    );
}

#[test]
fn this_repository_s_connectors_meet_the_bar_but_for_what_they_owe() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let repository = Repository::load(root).unwrap();
    let report = check(root, &repository).unwrap();
    assert!(
        report.starts_with("nurt-connector-postgres meets the bar"),
        "{report}"
    );
    assert!(!report.contains("connectors-testkit"), "{report}");
}
