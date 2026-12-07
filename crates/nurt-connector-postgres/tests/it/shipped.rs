//! The shipped binaries, built as a release builds them: their package alone, which turns on no
//! feature that adds a test's or certification's surface.
//!
//! What that build resolves to, the engine's check of what ships holds (`xtask shipped`), which
//! `just shipped` runs first, on the binaries and the surfaces the package declares; this builds
//! the binaries it declares, read from the same declaration.
//!
//! A release build of every dependency takes a minute or more on a cold cache, so the build runs
//! only where `NURT_CHECK_SHIPPED=1` asks for it, as `just shipped` and CI do; a run of the whole
//! suite, coverage's and each mutant's among them, skips it.

use std::env;
use std::ffi::OsString;
use std::path::Path;
use std::process::Command;

use serde_json::Value;

/// The package that ships.
const PACKAGE: &str = env!("CARGO_PKG_NAME");

/// The variable that, set to `1`, asks for the release build.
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

/// The binaries the package ships, as its `[package.metadata.nurt.ci]` declares them to the
/// engine's check of what ships (`ships`).
fn shipped() -> Vec<String> {
    let metadata = cargo(&["metadata", "--locked", "--no-deps", "--format-version", "1"]);
    let metadata: Value = serde_json::from_str(&metadata).expect("cargo's metadata is JSON");
    let packages = metadata["packages"].as_array().expect("a list of packages");
    let package = packages
        .iter()
        .find(|package| package["name"] == PACKAGE)
        .expect("the package is a member");
    let ships = package["metadata"]["nurt"]["ci"]["ships"].as_array();
    let ships = ships.expect("the package declares what it ships");
    let ships: Vec<String> = ships
        .iter()
        .map(|binary| binary.as_str().expect("a binary's name").to_owned())
        .collect();
    assert!(!ships.is_empty(), "the package ships a binary");
    ships
}

#[test]
fn the_shipped_binaries_build_as_a_release_builds_them() {
    if env::var(CHECK).as_deref() != Ok("1") {
        eprintln!("skipped, the shipped binaries are built only where {CHECK}=1");
        return;
    }
    // The package alone, as a build of the workspace would turn on, in every package, the
    // surfaces the testkit asks for; into a directory of its own, which no build of these tests
    // holds while they run.
    let built = Path::new(env!("CARGO_TARGET_TMPDIR")).join("shipped");
    let directory = built.to_str().expect("the test's directory is UTF-8");
    let shipped = shipped();
    let mut args = vec!["build", "--release", "--locked", "--package", PACKAGE];
    for binary in &shipped {
        args.extend(["--bin", binary.as_str()]);
    }
    args.extend(["--target-dir", directory]);
    cargo(&args);
    for binary in &shipped {
        assert!(built.join("release").join(binary).is_file(), "{binary}");
    }
}
