//! The shipped binary, built as a release builds it: its package alone, which turns on no feature
//! that adds a test's or certification's surface.
//!
//! A release build of every dependency takes a minute or more on a cold cache, so the check runs
//! only where `NURT_CHECK_SHIPPED=1` asks for it, as `just shipped` and CI do; a run of the whole
//! suite, coverage's and each mutant's among them, skips it.

use std::collections::BTreeSet;
use std::env;
use std::ffi::OsString;
use std::path::Path;
use std::process::Command;

use serde_json::Value;

/// The package that ships, and the binary it ships.
const SHIPPED: &str = "nurt-connector-postgres";

/// The features that add a test's or certification's surface, by the package that has them: the
/// engine's, as its own check of what ships lists them, and this crate's.
///
/// The engine's rows are a copy, which a move to an engine commit that adds a surface leaves
/// behind without failing: the engine's `xtask shipped` checks only its own packages. Once it
/// takes another workspace's root and package, as `xtask lint --root` does (engine issue
/// pending), `just shipped` runs it and this copy goes.
const SURFACES: [(&str, &[&str]); 5] = [
    ("nurt-connector", &["certify", "strategy", "testing"]),
    ("nurt-connector-reference", &["certify", "test-connectors"]),
    ("nurt-engine", &["bench", "failpoints", "sim"]),
    ("nurt-sql", &["bench"]),
    (
        "nurt-connector-postgres",
        &["bench", "certify", "fuzzing", "panicking"],
    ),
];

/// The variable that, set to `1`, asks for the check and its release build.
const CHECK: &str = "NURT_CHECK_SHIPPED";

/// What a coverage or mutation run builds its tests with, and a release builds without.
const TEST_BUILDS: [&str; 3] = ["RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "LLVM_PROFILE_FILE"];

/// The workspace's root.
fn root() -> &'static Path {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut ancestors = manifest.ancestors();
    ancestors
        .nth(2)
        .expect("the crate is two directories below the workspace's root")
}

/// What cargo prints, run at the workspace's root with `args`, which must succeed.
fn cargo(args: &[&str]) -> String {
    let program = env::var_os("CARGO").unwrap_or_else(|| OsString::from("cargo"));
    let mut command = Command::new(program);
    command.current_dir(root()).args(args);
    for name in TEST_BUILDS {
        command.env_remove(name);
    }
    let output = command.output().expect("cargo runs");
    assert!(
        output.status.success(),
        "cargo {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("cargo prints UTF-8")
}

/// The surfaces a build of the shipped package alone turns on, with `asked` on its command line:
/// each as the package that has it, and the feature.
fn surfaces(asked: &[&str]) -> BTreeSet<(String, String)> {
    let mut args = vec!["tree", "--locked", "--edges", "normal", "--prefix", "none"];
    args.extend(["--format", "{p}|{f}", "--package", SHIPPED]);
    args.extend(asked);
    let tree = cargo(&args);
    assert!(
        tree.lines().any(|line| line.starts_with("nurt-connector ")),
        "the shipped package builds on the SDK: {tree}"
    );
    let mut found = BTreeSet::new();
    for line in tree.lines() {
        let Some((package, features)) = line.split_once('|') else {
            continue;
        };
        let name = package.split(' ').next().unwrap_or_default();
        let Some((_, surfaces)) = SURFACES.iter().find(|(of, _)| *of == name) else {
            continue;
        };
        // A package shown again is marked so, after its features.
        let features = features.trim_end_matches("(*)");
        for feature in features.split(',').map(str::trim) {
            if surfaces.contains(&feature) {
                found.insert((name.to_owned(), feature.to_owned()));
            }
        }
    }
    found
}

/// The binaries the shipped package builds where none is asked for: those that need no feature.
fn unasked() -> Vec<String> {
    let metadata = cargo(&["metadata", "--locked", "--no-deps", "--format-version", "1"]);
    let metadata: Value = serde_json::from_str(&metadata).expect("cargo's metadata is JSON");
    let packages = metadata["packages"].as_array().expect("a list of packages");
    let package = packages
        .iter()
        .find(|package| package["name"] == SHIPPED)
        .expect("the shipped package is a member");
    let targets = package["targets"].as_array().expect("a list of targets");
    let mut binaries = Vec::new();
    for target in targets {
        let binary = target["kind"]
            .as_array()
            .is_some_and(|kinds| kinds.contains(&"bin".into()));
        let needs = target["required-features"]
            .as_array()
            .is_some_and(|features| !features.is_empty());
        if binary && !needs {
            binaries.push(target["name"].as_str().expect("a named target").to_owned());
        }
    }
    binaries
}

#[test]
fn the_shipped_binary_holds_no_test_surface() {
    if env::var(CHECK).as_deref() != Ok("1") {
        eprintln!("skipped, the shipped binary is built and checked only where {CHECK}=1");
        return;
    }
    // The package alone, as a build of the workspace would turn on, in every package, the
    // surfaces the testkit asks for; into a directory of its own, which no build of these tests
    // holds while they run.
    let built = Path::new(env!("CARGO_TARGET_TMPDIR")).join("shipped");
    let directory = built.to_str().expect("the test's directory is UTF-8");
    let release = ["build", "--release", "--locked", "--package", SHIPPED];
    cargo(&[&release[..], &["--bin", SHIPPED, "--target-dir", directory]].concat());
    assert!(built.join("release").join(SHIPPED).is_file());
    assert_eq!(surfaces(&[]), BTreeSet::new());
    // Asked for, certification's surface is found where it is: in the SDK and in this crate.
    let asked = surfaces(&["--features", "certify"]);
    for (package, feature) in [("nurt-connector", "certify"), (SHIPPED, "certify")] {
        let surface = (package.to_owned(), feature.to_owned());
        assert!(asked.contains(&surface), "{asked:?}");
    }
    // And the panicking binary's, in this crate alone.
    let asked = surfaces(&["--features", "panicking"]);
    let panicking = (SHIPPED.to_owned(), "panicking".to_owned());
    assert_eq!(asked, BTreeSet::from([panicking]));
    // The certify and panicking binaries are built only where their feature is asked for.
    assert_eq!(unasked(), [SHIPPED]);
}
