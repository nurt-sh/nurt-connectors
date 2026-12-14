//! The commits the lockfiles lock git sources to, each admitted only where it is on its
//! repository's `main`, which went through that repository's review.
//!
//! A git source names its commit by its full hash after its `#`, and GitHub serves under a
//! repository's URL any commit of its network, an unreviewed branch's or a fork's among them.
//! Which repositories a source may name at all is `deny.toml`'s `allow-git`, which `just deny`
//! checks; this check takes each URL as the lockfile gives it.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs;
use std::path::Path;
use std::process::Command;

use anyhow::{Context as _, ensure};
use toml_edit::{Document, Item};

use crate::repository;

/// What a lockfile's source of a package fetched by git begins with.
const GIT: &str = "git+";

/// The branch a commit is admitted on, the only ref fetched.
const MAIN: &str = "refs/heads/main";

/// A package a lockfile locks to a commit of a git repository.
struct Pin {
    package: String,
    /// The repository's URL, as the source gives it before its query and its `#`.
    repository: String,
    /// The commit's full hash, which the source gives after its `#`.
    commit: String,
}

/// Checks that each package every lockfile of the repository at `root` locks to a git repository
/// is at a commit on that repository's `main`; returns a line for each lockfile and commit.
pub(crate) fn check(root: &Path) -> anyhow::Result<String> {
    let mut lockfiles = Vec::new();
    for lockfile in repository::lockfiles(root) {
        let text = fs::read_to_string(root.join(&lockfile))
            .with_context(|| format!("reading {lockfile}"))?;
        lockfiles.push((lockfile, text));
    }
    judge(&lockfiles, on_main)
}

/// Judges the git sources of `lockfiles`, each a path and its text, by the commits `main_of`
/// lists on a repository's `main`, which it is asked once a repository; returns a line for each
/// lockfile and commit admitted, or fails naming each source refused and each repository whose
/// `main` it could not list, on which no verdict was reached.
fn judge(
    lockfiles: &[(String, String)],
    mut main_of: impl FnMut(&str) -> anyhow::Result<BTreeSet<String>>,
) -> anyhow::Result<String> {
    let mut refused = Vec::new();
    let mut read = Vec::new();
    for (lockfile, text) in lockfiles {
        read.push((lockfile, pins(lockfile, text, &mut refused)?));
    }
    let pinned = read.iter().flat_map(|(_, pins)| pins);
    let (mains, undecided) = mains(pinned, &mut main_of);
    let mut report = String::new();
    for (lockfile, pins) in &read {
        if pins.is_empty() {
            let _ = writeln!(report, "{lockfile} locks no package to a git repository.");
        }
        let mut admitted: BTreeMap<(&str, &str), usize> = BTreeMap::new();
        for pin in pins {
            let Some(main) = mains.get(pin.repository.as_str()) else {
                continue;
            };
            if main.contains(&pin.commit) {
                *admitted.entry((&pin.repository, &pin.commit)).or_default() += 1;
            } else {
                refused.push(format!(
                    "{lockfile}: {} is locked to {} of {}, a commit that is not on that \
                     repository's main",
                    pin.package, pin.commit, pin.repository
                ));
            }
        }
        for ((repository, commit), count) in admitted {
            let _ = writeln!(
                report,
                "{lockfile} locks {count} of its packages to {commit} of {repository}, a commit on \
                 its main."
            );
        }
    }
    let mut failures = Vec::new();
    if !refused.is_empty() {
        failures.push(format!(
            "a lockfile locks a package to a git source this check refuses:\n  {}",
            refused.join("\n  ")
        ));
    }
    if !undecided.is_empty() {
        failures.push(format!(
            "no verdict was reached on these repositories, as their main could not be fetched and \
             listed:\n  {}",
            undecided.join("\n  ")
        ));
    }
    ensure!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(report)
}

/// The commits `main_of` lists on the `main` of each repository `pins` name, asked once a
/// repository, and a line for each repository it could not list them of, which says why.
fn mains<'a>(
    pins: impl Iterator<Item = &'a Pin>,
    main_of: &mut impl FnMut(&str) -> anyhow::Result<BTreeSet<String>>,
) -> (BTreeMap<&'a str, BTreeSet<String>>, Vec<String>) {
    let repositories: BTreeSet<&str> = pins.map(|pin| pin.repository.as_str()).collect();
    let mut mains = BTreeMap::new();
    let mut undecided = Vec::new();
    for repository in repositories {
        match main_of(repository) {
            Ok(commits) => {
                mains.insert(repository, commits);
            }
            Err(error) => undecided.push(format!("{repository}: {error:#}")),
        }
    }
    (mains, undecided)
}

/// Each package the lockfile `lockfile`, whose text is `text`, locks to a git source that names a
/// commit by its full hash; adds to `refused` a line for each git source of another shape.
fn pins(lockfile: &str, text: &str, refused: &mut Vec<String>) -> anyhow::Result<Vec<Pin>> {
    let document = Document::parse(text).with_context(|| format!("reading {lockfile} as TOML"))?;
    let Some(packages) = document.get("package") else {
        return Ok(Vec::new());
    };
    let packages = packages
        .as_array_of_tables()
        .with_context(|| format!("{lockfile}'s `package` is no array of tables"))?;
    let mut pins = Vec::new();
    for package in packages {
        let Some(source) = package.get("source") else {
            continue;
        };
        let name = package
            .get("name")
            .and_then(Item::as_str)
            .with_context(|| format!("a package of {lockfile} has no name"))?;
        let source = source
            .as_str()
            .with_context(|| format!("{lockfile}: the source of {name} is no string"))?;
        let Some(rest) = source.strip_prefix(GIT) else {
            continue;
        };
        match pin(rest) {
            Some((repository, commit)) => pins.push(Pin {
                package: name.to_owned(),
                repository: repository.to_owned(),
                commit: commit.to_owned(),
            }),
            None => refused.push(format!(
                "{lockfile}: {name} is locked to {source}, which names no commit by its full hash \
                 after its `#`"
            )),
        }
    }
    Ok(pins)
}

/// The repository and the commit of a git source, `rest` after its [`GIT`]: its URL before any
/// query, and the full hash after its `#`, 40 lower-case hex digits, where it has one; never its
/// `rev`, which may name a branch, a tag or a short hash.
fn pin(rest: &str) -> Option<(&str, &str)> {
    let (url, commit) = rest.split_once('#')?;
    let repository = url
        .split_once('?')
        .map_or(url, |(repository, _)| repository);
    let full = commit.len() == 40
        && commit
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    full.then_some((repository, commit))
}

/// The commits on `repository`'s `main`, each its full hash.
///
/// That branch alone is fetched, with no tags, into a bare repository of its own, which is
/// removed after, and its commits are what `rev-list` lists of it. A commit is admitted by its
/// hash's place in that list, never by being fetched or looked up by its hash: GitHub hands over
/// any commit of a repository's network asked for by its hash, a fork's among them, and the fetch
/// is partial, the commits without their trees, which keeps it small, so a lookup of a commit the
/// repository does not hold (`cat-file`, `merge-base`, `rev-parse`) would fetch it from the
/// remote and find it.
fn on_main(repository: &str) -> anyhow::Result<BTreeSet<String>> {
    let scratch = tempfile::Builder::new()
        .prefix("xtask-sources-")
        .tempdir()
        .context("making a directory to fetch into")?;
    let dir = scratch.path();
    git(dir, &["init", "--quiet", "--bare"])?;
    let refspec = format!("+{MAIN}:{MAIN}");
    let fetch = [
        "fetch",
        "--quiet",
        "--no-tags",
        "--filter=tree:0",
        "--",
        repository,
        &refspec,
    ];
    git(dir, &fetch)?;
    let listed = git(dir, &["rev-list", MAIN])?;
    Ok(listed.lines().map(str::to_owned).collect())
}

/// What `git args` prints, run on the bare repository `dir`; fails where git does.
fn git(dir: &Path, args: &[&str]) -> anyhow::Result<String> {
    let output = Command::new("git")
        .arg("--git-dir")
        .arg(dir)
        // No maintenance left running in the background on a directory about to be removed.
        .args(["-c", "maintenance.auto=false"])
        .args(args)
        // `git rebase --exec` exports these, which would send this at the repository being
        // rebased.
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        // No login is asked for, as GitHub asks one for a repository it does not have, which
        // would wait on a terminal no one answers; and no object is fetched on demand.
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        // A lockfile's URL reaches `git fetch`: only https (GitHub) and file (tests) are fetched.
        .env("GIT_ALLOW_PROTOCOL", "https:file")
        .output()
        .context("running git")?;
    ensure!(
        output.status.success(),
        "git {} failed: {}",
        args.join(" "),
        String::from_utf8_lossy(&output.stderr).trim()
    );
    String::from_utf8(output.stdout).context("git printed what is not UTF-8")
}
