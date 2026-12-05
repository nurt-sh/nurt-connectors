use std::fs;
use std::path::Path;
use std::process::Command;

use super::{changed, reached};
use crate::affected::Affected;
use crate::testing::{self, names};

/// Runs `git args` in `root`, and fails the test when git does.
fn git(root: &Path, args: &[&str]) {
    // `git rebase --exec` exports these, which would send this at the repository being rebased.
    let status = Command::new("git")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .arg("-C")
        .arg(root)
        .args(args)
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?}");
}

fn write(root: &Path, path: &str, text: &str) {
    let path = root.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

/// A repository whose `main` holds a crate's decoder and a document, and whose branch `change`
/// moves the decoder to another crate and deletes the document.
fn repository() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    git(root, &["init", "--quiet", "--initial-branch", "main"]);
    write(root, "crates/beta/src/decode.rs", "fn decode() {}\n");
    write(root, "docs/old.md", "Old.\n");
    git(root, &["add", "."]);
    git(root, &["commit", "--quiet", "-m", "base"]);
    git(root, &["checkout", "--quiet", "-b", "change"]);
    fs::create_dir_all(root.join("crates/gamma/src")).unwrap();
    git(
        root,
        &[
            "mv",
            "crates/beta/src/decode.rs",
            "crates/gamma/src/decode.rs",
        ],
    );
    git(root, &["rm", "--quiet", "docs/old.md"]);
    git(root, &["commit", "--quiet", "-m", "change"]);
    dir
}

#[test]
fn a_moved_file_is_its_old_path_and_its_new_one_and_a_deleted_file_is_listed() {
    let dir = repository();
    let changes = changed(dir.path(), "main", Some("change")).unwrap();
    assert_eq!(
        changes.paths,
        [
            "crates/beta/src/decode.rs",
            "crates/gamma/src/decode.rs",
            "docs/old.md"
        ]
    );
}

#[test]
fn the_working_tree_adds_what_is_not_committed_and_files_not_yet_added() {
    let dir = repository();
    let root = dir.path();
    write(
        root,
        "crates/gamma/src/decode.rs",
        "fn decode() -> u8 { 0 }\n",
    );
    write(root, "crates/delta/src/lib.rs", "//! New.\n");
    let changes = changed(root, "main", None).unwrap();
    assert_eq!(
        changes.paths,
        [
            "crates/beta/src/decode.rs",
            "crates/delta/src/lib.rs",
            "crates/gamma/src/decode.rs",
            "docs/old.md"
        ]
    );
    // A revision of the change compares commits alone.
    let committed = changed(root, "main", Some("HEAD")).unwrap();
    assert!(
        !committed
            .paths
            .contains(&"crates/delta/src/lib.rs".to_owned())
    );
}

#[test]
fn a_base_git_cannot_find_is_an_error() {
    let dir = repository();
    let missing = changed(dir.path(), "no-such-branch", None).unwrap_err();
    assert!(missing.to_string().contains("git merge-base"), "{missing}");
}

#[test]
fn a_change_git_cannot_read_runs_everything_and_says_why() {
    let dir = repository();
    let fixture = testing::repository();
    let (affected, line) = reached(&fixture, dir.path(), Some("no-such-branch"), None);
    assert_eq!(
        affected.packages,
        Affected::all(&fixture, Vec::new()).packages
    );
    assert!(
        affected.everything[0].contains("against no-such-branch cannot be read"),
        "{affected:?}"
    );
    assert!(line.contains("every package"), "{line}");
    // The fixture holds no package in `crates/beta/` or `crates/gamma/`: those paths are no
    // rule's, and run everything for themselves, and the document runs nothing.
    let (read, line) = reached(&fixture, dir.path(), Some("main"), Some("change"));
    assert_eq!(
        read.everything,
        names(&["crates/beta/src/decode.rs", "crates/gamma/src/decode.rs"])
    );
    assert!(line.starts_with("3 paths changed in change"), "{line}");
    let (all, _) = reached(&fixture, dir.path(), None, None);
    assert_eq!(
        all.everything,
        names(&["every package, as no base was given"])
    );
}
