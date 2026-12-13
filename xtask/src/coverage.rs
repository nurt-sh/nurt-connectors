//! What a coverage report says of each file: the files of a package least covered, which its
//! totals can hide, as a new module at 70 % beside a package at 97.

#[cfg(test)]
mod tests;

use std::fmt::Write as _;
use std::path::Path;

use anyhow::Context as _;
use serde::Deserialize;

/// An llvm-cov JSON export, as `cargo llvm-cov --json --summary-only` writes it: its files, each
/// with its summary, beside the totals the engine's gate reads.
#[derive(Debug, Deserialize)]
struct Export {
    data: Vec<Data>,
}

#[derive(Debug, Deserialize)]
struct Data {
    files: Vec<File>,
}

#[derive(Debug, Deserialize)]
struct File {
    filename: String,
    summary: Summary,
}

#[derive(Debug, Deserialize)]
struct Summary {
    lines: Count,
    /// Written where the run measured branches, as `--branch` has it.
    branches: Option<Count>,
}

/// What a file has of one kind, lines or branches, and how many of them ran.
#[derive(Clone, Copy, Debug, Deserialize)]
struct Count {
    count: u64,
    covered: u64,
}

impl Count {
    /// The share covered, in percent; none where nothing is counted.
    #[expect(
        clippy::cast_precision_loss,
        reason = "a file's count of lines or branches is far below 2^52"
    )]
    fn percent(self) -> Option<f64> {
        (self.count > 0).then(|| self.covered as f64 * 100.0 / self.count as f64)
    }
}

/// One file of the listing.
struct Row {
    path: String,
    lines: f64,
    branches: Option<f64>,
}

/// The `count` files of `report`, the text of an llvm-cov JSON export, least covered by lines.
///
/// Among equal lines, the fewer branches covered come first. A header says how many files count a
/// line, and each file is a line of its lines and branches covered, in percent, `-` where it
/// counts no branch, and its path, relative to `root` where it lies beneath it. A file that
/// counts no line is not listed.
pub(crate) fn lowest(report: &str, root: &Path, count: usize) -> anyhow::Result<String> {
    let export: Export = serde_json::from_str(report).context("reading an llvm-cov JSON export")?;
    let roots: Vec<String> = [Some(root.to_path_buf()), root.canonicalize().ok()]
        .into_iter()
        .flatten()
        .map(|root| format!("{}/", root.display()))
        .collect();
    let mut rows = Vec::new();
    for file in export.data.into_iter().flat_map(|data| data.files) {
        let Some(lines) = file.summary.lines.percent() else {
            continue;
        };
        let path = roots
            .iter()
            .find_map(|root| file.filename.strip_prefix(root.as_str()))
            .unwrap_or(&file.filename)
            .to_owned();
        let branches = file.summary.branches.and_then(Count::percent);
        rows.push(Row {
            path,
            lines,
            branches,
        });
    }
    rows.sort_by(|a, b| {
        let branches = |row: &Row| row.branches.unwrap_or(100.0);
        a.lines
            .total_cmp(&b.lines)
            .then_with(|| branches(a).total_cmp(&branches(b)))
            .then_with(|| a.path.cmp(&b.path))
    });
    let counted = rows.len();
    rows.truncate(count);
    let noun = if rows.len() == 1 { "file" } else { "files" };
    let verb = if counted == 1 { "counts" } else { "count" };
    let mut listing = format!(
        "The {} {noun} least covered by lines, of {counted} that {verb} a line:\n",
        rows.len()
    );
    let _ = writeln!(listing, "  {:>7}  {:>8}  file", "lines", "branches");
    for row in &rows {
        let branches = row
            .branches
            .map_or_else(|| "-".to_owned(), |branches| format!("{branches:.2}%"));
        let lines = format!("{:.2}%", row.lines);
        let _ = writeln!(listing, "  {lines:>7}  {branches:>8}  {}", row.path);
    }
    Ok(listing)
}
