//! The tests of the binary as the recipes run it: its command line, which each command's own
//! tests, beside its module, do not reach.

#![forbid(unsafe_code)]

use std::process::Command;

/// The binary, as the test build builds it.
const XTASK: &str = env!("CARGO_BIN_EXE_xtask");

#[test]
fn a_command_it_does_not_have_fails_naming_it() {
    let output = Command::new(XTASK)
        .arg("no-such-command")
        .output()
        .expect("the binary runs");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(
        stderr.contains("unrecognized subcommand 'no-such-command'"),
        "{stderr}"
    );
}
