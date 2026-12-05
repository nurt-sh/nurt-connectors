//! What git says a change holds: the paths it adds, changes or deletes, from the commit where it
//! meets its base.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

use anyhow::{Context as _, ensure};

use crate::affected::Affected;
use crate::repository::Repository;

/// The paths a change holds, and the commit they are compared with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Changes {
    /// The commit where the change meets its base.
    pub(crate) since: String,
    /// Each path added, changed or deleted, relative to the repository root.
    pub(crate) paths: Vec<String>,
}

/// The paths of the repository at `root` that differ between the commit where `head` meets
/// `base` and `head`, or the working tree, its files not yet added included, where no `head` is
/// given, a path moved being both its old path and its new one.
pub(crate) fn changed(root: &Path, base: &str, head: Option<&str>) -> anyhow::Result<Changes> {
    let since = git(root, &["merge-base", base, head.unwrap_or("HEAD")])?
        .trim()
        .to_owned();
    let mut diff = vec!["diff", "--name-only", "--no-renames", "-z", since.as_str()];
    diff.extend(head);
    let mut paths: BTreeSet<String> = split(&git(root, &diff)?);
    if head.is_none() {
        let added = git(root, &["ls-files", "--others", "--exclude-standard", "-z"])?;
        paths.extend(split(&added));
    }
    Ok(Changes {
        since,
        paths: paths.into_iter().collect(),
    })
}

/// What the change of `head` against `base` reaches, and a line that says what was compared:
/// everything where no base is given, or where git cannot read the change.
pub(crate) fn reached(
    repository: &Repository,
    root: &Path,
    base: Option<&str>,
    head: Option<&str>,
) -> (Affected, String) {
    let Some(base) = base else {
        let why = vec!["every package, as no base was given".to_owned()];
        return (
            Affected::all(repository, why),
            "No base: every package.".to_owned(),
        );
    };
    match changed(root, base, head) {
        Ok(changes) => {
            let since = short(root, &changes.since).unwrap_or(changes.since);
            let count = changes.paths.len();
            let line = format!(
                "{count} {} changed in {} since {since}, where it meets {base}.",
                if count == 1 { "path" } else { "paths" },
                head.unwrap_or("the working tree"),
            );
            (Affected::of(repository, &changes.paths), line)
        }
        Err(error) => {
            let why = vec![format!(
                "the change against {base} cannot be read ({error:#})"
            )];
            let line = format!("No change against {base} could be read: every package.");
            (Affected::all(repository, why), line)
        }
    }
}

/// The commit `revision` names, shortened.
pub(crate) fn short(root: &Path, revision: &str) -> anyhow::Result<String> {
    Ok(git(root, &["rev-parse", "--short", revision])?
        .trim()
        .to_owned())
}

fn split(listing: &str) -> BTreeSet<String> {
    listing.split_terminator('\0').map(str::to_owned).collect()
}

/// What `git args` prints in `root`, where it succeeds.
fn git(root: &Path, args: &[&str]) -> anyhow::Result<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(args)
        .output()
        .context("running git")?;
    ensure!(
        output.status.success(),
        "git {} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr).trim()
    );
    String::from_utf8(output.stdout).context("git printed a path that is not UTF-8")
}
