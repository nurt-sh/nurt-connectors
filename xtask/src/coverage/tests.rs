use std::path::Path;

use serde_json::{Value, json};

use super::lowest;

/// A file of a report: its lines and branches, each counted and covered.
fn file(name: &str, lines: (u64, u64), branches: (u64, u64)) -> Value {
    let count = |(count, covered): (u64, u64)| json!({ "count": count, "covered": covered });
    json!({
        "filename": format!("/work/repo/{name}"),
        "summary": {
            "lines": count(lines),
            "branches": count(branches),
            "functions": count((1, 1)),
        },
    })
}

/// A report of `files`, as `cargo llvm-cov --json --summary-only` writes one.
fn report(files: &[Value]) -> String {
    json!({
        "data": [{ "files": files, "totals": {} }],
        "type": "llvm.coverage.json.export",
        "version": "2.0.1",
    })
    .to_string()
}

/// Each row the listing prints under its header, as its words.
fn rows(listing: &str) -> Vec<Vec<&str>> {
    listing
        .lines()
        .skip(2)
        .map(|row| row.split_whitespace().collect())
        .collect()
}

#[test]
fn the_files_least_covered_by_lines_come_first_named_from_the_root() {
    let text = report(&[
        file("crates/a/src/whole.rs", (100, 100), (10, 10)),
        file("crates/a/src/new.rs", (100, 70), (10, 5)),
        file("crates/a/src/most.rs", (100, 95), (0, 0)),
        file("crates/a/src/tied.rs", (100, 70), (10, 9)),
        file("crates/a/src/declared.rs", (0, 0), (0, 0)),
    ]);
    let listing = lowest(&text, Path::new("/work/repo"), 3).unwrap();
    assert!(
        listing.starts_with("The 3 files least covered by lines, of 4 that count a line:\n"),
        "{listing}"
    );
    // Among equal lines, the fewer branches covered first; a file that counts no branch shows
    // none, and one that counts no line is no file to list.
    assert_eq!(
        rows(&listing),
        [
            ["70.00%", "50.00%", "crates/a/src/new.rs"],
            ["70.00%", "90.00%", "crates/a/src/tied.rs"],
            ["95.00%", "-", "crates/a/src/most.rs"],
        ]
    );
}

#[test]
fn every_file_is_listed_where_fewer_than_asked_count_a_line() {
    let text = report(&[file("crates/a/src/lib.rs", (8, 6), (2, 1))]);
    let listing = lowest(&text, Path::new("/work/repo"), 10).unwrap();
    assert!(
        listing.starts_with("The 1 file least covered by lines, of 1 that counts a line:\n"),
        "{listing}"
    );
    assert_eq!(
        rows(&listing),
        [["75.00%", "50.00%", "crates/a/src/lib.rs"]]
    );
    // A file outside the root keeps its whole path.
    let elsewhere = lowest(&text, Path::new("/elsewhere"), 10).unwrap();
    assert_eq!(rows(&elsewhere)[0][2], "/work/repo/crates/a/src/lib.rs");
}

#[test]
fn what_is_no_report_is_refused() {
    let refused = lowest("{\"type\": \"other\"}", Path::new("/work/repo"), 10).unwrap_err();
    assert!(
        format!("{refused:#}").contains("llvm-cov JSON export"),
        "{refused:#}"
    );
}
