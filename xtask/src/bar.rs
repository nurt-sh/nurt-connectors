//! The bar a connector meets (`CONTRIBUTING.md`, Definition of done), in what its manifest and its
//! files show without a build.
//!
//! Each requirement has an id, as `cancel:source`, and what is unmet of it. A file's presence is
//! what is checked, not what it holds, which its tests and review hold. A connector names what it
//! does not yet meet in its manifest's `owes`, which the check holds to what is still unmet, so
//! the list only shrinks.

#[cfg(test)]
mod tests;

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::bail;

use crate::affected::{GUIDES, PAPERS};
use crate::repository::{
    EXAMPLES, ExampleKind, FUZZ, FUZZ_OPTIONS, FUZZ_SEEDS, FUZZ_TARGETS, Package, Repository,
};

/// What a connector's package is named before its connector's name, `nurt-connector-<name>`:
/// each package so named meets the bar.
pub(crate) const CONNECTOR: &str = "nurt-connector-";

/// The roles a connector may have, each a module of its name, `src/<role>.rs`.
const ROLES: [&str; 2] = ["source", "destination"];

/// The least floors a connector's coverage declares, in percent: of lines, then of branches.
pub(crate) const LEAST_COVERAGE: (f64, f64) = (97.0, 94.0);

/// The libFuzzer option a fuzz target's options set: the largest allocation one call may make.
const MALLOC_LIMIT: &str = "-malloc_limit_mb=";

/// One requirement of the bar a connector meets, by its id, with why it is unmet, where it is.
struct Requirement {
    id: String,
    unmet: Option<String>,
}

/// The requirements of one connector, as they are found.
#[derive(Default)]
struct Found(Vec<Requirement>);

impl Found {
    /// Adds the requirement `id`, unmet for the reason `unmet` gives, where it gives one.
    fn add(&mut self, id: &str, unmet: Option<String>) {
        self.0.push(Requirement {
            id: id.to_owned(),
            unmet,
        });
    }

    /// Adds the requirement `id`, met where `met` says, and unmet for the reason `why` gives
    /// where not.
    fn require(&mut self, id: &str, met: bool, why: impl FnOnce() -> String) {
        self.add(id, (!met).then(why));
    }
}

/// A connector's package, where its files lie, and its connector's name.
struct Connector<'a> {
    package: &'a Package,
    /// The repository's root.
    root: &'a Path,
    /// The package's directory.
    dir: PathBuf,
    /// The connector's name, `postgres` of `nurt-connector-postgres`.
    name: &'a str,
}

impl Connector<'_> {
    /// Whether the package's directory holds the file `path`.
    fn has(&self, path: &str) -> bool {
        self.dir.join(path).is_file()
    }

    /// Whether the repository holds the file `path`.
    fn repository_has(&self, path: &str) -> bool {
        self.root.join(path).is_file()
    }
}

/// Checks that each connector of `repository`, whose files lie below `root`, meets the bar but for
/// what it owes, and that it owes nothing it meets or that the bar does not ask of it; returns a
/// line for each connector, with what it owes.
pub(crate) fn check(root: &Path, repository: &Repository) -> anyhow::Result<String> {
    let mut report = String::new();
    let mut refused = String::new();
    for package in &repository.packages {
        let Some(name) = package.name.strip_prefix(CONNECTOR) else {
            continue;
        };
        let connector = Connector {
            package,
            root,
            dir: root.join(&package.dir),
            name,
        };
        let requirements = requirements(&connector, repository);
        let owed = judge(package, &requirements, &mut refused);
        if owed.is_empty() {
            let _ = writeln!(report, "{} meets the bar.", package.name);
        } else {
            let _ = writeln!(
                report,
                "{} meets the bar but for what it owes:",
                package.name
            );
            for line in owed {
                let _ = writeln!(report, "  {line}");
            }
        }
    }
    if !refused.is_empty() {
        bail!(
            "a connector does not meet the bar CONTRIBUTING.md's definition of done sets:\n\
             {refused}Each is met, or named by its id in the connector's `owes`, beside the work \
             that meets it."
        );
    }
    Ok(report)
}

/// What `package` owes of `requirements`, each a line of its id and why; adds to `refused` a line
/// for each requirement unmet that it does not owe, and for each it owes that it meets or that
/// is none of `requirements`.
fn judge(package: &Package, requirements: &[Requirement], refused: &mut String) -> Vec<String> {
    let named = &package.needs.owes;
    let mut owed = Vec::new();
    for requirement in requirements {
        let Some(why) = &requirement.unmet else {
            continue;
        };
        let line = format!("{}: {why}", requirement.id);
        if named.contains(&requirement.id) {
            owed.push(line);
        } else {
            let _ = writeln!(refused, "  {}: {line}", package.name);
        }
    }
    for id in named {
        let found = requirements
            .iter()
            .find(|requirement| &requirement.id == id);
        let wrong = match found {
            None => "which the bar does not ask of it",
            Some(requirement) if requirement.unmet.is_none() => "which it meets: the line goes",
            Some(_) => continue,
        };
        let _ = writeln!(refused, "  {}: `owes` names {id}, {wrong}", package.name);
    }
    owed
}

/// Each requirement of the bar `connector` meets, with why it is unmet, where it is.
fn requirements(connector: &Connector<'_>, repository: &Repository) -> Vec<Requirement> {
    let roles: Vec<&str> = ROLES
        .into_iter()
        .filter(|role| connector.has(&format!("src/{role}.rs")))
        .collect();
    let mut found = Found::default();
    found.require("roles", !roles.is_empty(), || {
        "it has no module of a role, `src/source.rs` or `src/destination.rs`".to_owned()
    });
    tests(connector, &roles, &mut found);
    declared(connector.package, &mut found);
    fuzzing(connector, &mut found);
    documented(connector, repository, &mut found);
    found.0
}

/// The requirements of `connector`'s tests that shared configuration selects by their modules,
/// each role's for each of `roles`.
fn tests(connector: &Connector<'_>, roles: &[&str], found: &mut Found) {
    let needs = &connector.package.needs;
    let certified = if needs.certify.is_none() {
        Some("`certify` is not declared".to_owned())
    } else if connector.has("tests/it/certify.rs") {
        (!connector.has("tests/it/wire.rs"))
            .then(|| "no `tests/it/wire.rs` certifies it spawned and listening".to_owned())
    } else {
        Some("no `tests/it/certify.rs` certifies it in process".to_owned())
    };
    found.add("certify", certified);
    found.require("secrets", connector.has("tests/it/secrets.rs"), || {
        "no `tests/it/secrets.rs` scans what it says for a secret".to_owned()
    });
    for role in roles {
        let soaked = if needs.soak.is_none() {
            Some("`soak` is not declared".to_owned())
        } else {
            let soak = format!("tests/it/soak/{role}.rs");
            (!connector.has(&soak)).then(|| format!("no `{soak}` holds the {role}'s soak"))
        };
        found.add(&format!("soak:{role}"), soaked);
        found.require(
            &format!("tests:{role}"),
            connector.has(&format!("tests/it/{role}.rs")),
            || format!("the {role}'s own tests are not in `tests/it/{role}.rs`"),
        );
        found.require(
            &format!("faults:{role}"),
            connector.has(&format!("tests/it/faults/{role}.rs")),
            || format!("no `tests/it/faults/{role}.rs` holds the {role}'s fault tests"),
        );
        let cut = finds_cancel(&connector.dir.join("src").join(role), true)
            || finds_cancel(&connector.dir.join("tests/it").join(role), false);
        found.require(&format!("cancel:{role}"), cut, || {
            format!(
                "no module named `cancel` cuts the {role}'s calls at every wait, in `src/{role}/` \
                 beneath a `tests` module or in `tests/it/{role}/`"
            )
        });
    }
}

/// The requirements of what `package` declares beside its tests: the check of what it ships, its
/// faults, its coverage, its mutants and the majors of its server.
fn declared(package: &Package, found: &mut Found) {
    let needs = &package.needs;
    found.require("shipped", needs.shipped.is_some(), || {
        "`shipped` is not declared, which checks the binary it ships".to_owned()
    });
    found.require("faults", needs.faults.is_some(), || {
        "`faults` is not declared".to_owned()
    });
    let (lines, branches) = LEAST_COVERAGE;
    let covered = match needs.coverage {
        None => Some("`coverage` is not declared".to_owned()),
        Some(floors) if floors.lines < lines || floors.branches < branches => Some(format!(
            "its floors, {} % of lines and {} % of branches, are below the bar's, {lines} and \
             {branches}",
            floors.lines, floors.branches
        )),
        Some(_) => None,
    };
    found.add("coverage", covered);
    found.require("mutants", needs.mutants.is_some(), || {
        "`mutants` is not declared".to_owned()
    });
    if let Some(server) = &needs.server {
        found.require("majors", server.majors.len() >= 2, || {
            format!(
                "it supports one major of {}, where the bar asks two or more",
                server.database
            )
        });
    }
}

/// The requirements of `connector`'s fuzz targets: at least one, one of them `<name>_config`,
/// and each with its seeds and its options, which set the largest allocation a call may make.
fn fuzzing(connector: &Connector<'_>, found: &mut Found) {
    let (name, targets) = (connector.name, &connector.package.needs.fuzz);
    found.require("fuzz", !targets.is_empty(), || {
        "`fuzz` names no target".to_owned()
    });
    found.require(
        "config",
        targets.contains(&format!("{name}_config")),
        || format!("no fuzz target {name}_config resolves its configuration"),
    );
    for target in targets {
        let stem = target
            .split_once('_')
            .map_or(target.as_str(), |(_, stem)| stem);
        let seeds = format!("{FUZZ}{FUZZ_SEEDS}{name}/{stem}/");
        found.require(
            &format!("seeds:{target}"),
            holds_a_file(&connector.root.join(&seeds)),
            || format!("`{seeds}` holds no seed"),
        );
        let options = format!("{FUZZ}{FUZZ_TARGETS}{name}/{stem}{FUZZ_OPTIONS}");
        let limited = fs::read_to_string(connector.root.join(&options)).is_ok_and(|text| {
            text.lines().any(|line| {
                line.trim()
                    .strip_prefix(MALLOC_LIMIT)
                    .and_then(|limit| limit.parse::<u64>().ok())
                    .is_some_and(|limit| limit > 0)
            })
        });
        found.require(&format!("options:{target}"), limited, || {
            format!("`{options}` sets no `{MALLOC_LIMIT}<MiB>`")
        });
    }
}

/// The requirements of what documents and shows `connector`: its guide, a CLI example of it in
/// `repository`, a bench, and a perf paper of each bench.
fn documented(connector: &Connector<'_>, repository: &Repository, found: &mut Found) {
    let (name, package) = (connector.name, connector.package);
    let guide = format!("{GUIDES}{name}/README.md");
    found.require("guide", connector.repository_has(&guide), || {
        format!("no `{guide}` begins its guide")
    });
    let example = repository
        .examples
        .iter()
        .any(|example| example.package == package.name && example.kind == ExampleKind::Cli);
    found.require("example", example, || {
        format!("no CLI example in `{EXAMPLES}{name}/` runs it")
    });
    found.require("bench", !package.benches.is_empty(), || {
        "it has no bench".to_owned()
    });
    for bench in &package.benches {
        let paper = format!("{GUIDES}{name}/{PAPERS}{}.md", bench.name);
        found.require(
            &format!("paper:{}", bench.name),
            connector.repository_has(&paper),
            || format!("no `{paper}` records its bench {}", bench.name),
        );
    }
}

/// Whether `dir` holds a file, at its top.
fn holds_a_file(dir: &Path) -> bool {
    fs::read_dir(dir).is_ok_and(|entries| {
        entries
            .filter_map(Result::ok)
            .any(|entry| entry.path().is_file())
    })
}

/// Whether a file `cancel.rs` lies below `dir`, at any depth: beneath a directory named `tests`
/// where `beneath_tests` asks, as a module of a role's unit tests does, or anywhere where it does
/// not, as in the integration tests, which are all test code.
fn finds_cancel(dir: &Path, beneath_tests: bool) -> bool {
    let Ok(entries) = fs::read_dir(dir) else {
        return false;
    };
    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        let named = |name: &str| path.file_name().is_some_and(|file| file == name);
        if path.is_dir() {
            if finds_cancel(&path, beneath_tests && !named("tests")) {
                return true;
            }
        } else if named("cancel.rs") && !beneath_tests {
            return true;
        }
    }
    false
}
