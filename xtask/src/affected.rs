//! What a change reaches.
//!
//! Each changed path selects what reads it, and a package selected selects every package that
//! depends on it, as a dev-dependency or otherwise, and every example and fuzz target built on it.
//! A path no rule names selects everything: a rule narrows only where it is known to be narrow.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use crate::repository::{
    EXAMPLES, ExampleKind, FUZZ, FUZZ_OPTIONS, FUZZ_SEEDS, FUZZ_TARGETS, HARNESS, PYTHON,
    RUST_EXAMPLES, Repository,
};

/// Files that every package's checks read, a change to which runs everything: the workspace's
/// manifest and lockfile, the toolchain, the tools, the recipes, clippy's configuration and the
/// scripts the workflows run.
const EVERY_PACKAGE_FILES: &[&str] = &[
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    "mise.toml",
    "mise.lock",
    "justfile",
    "clippy.toml",
    ".github/sandbox.sh",
    ".github/server.sh",
    ".github/required.sh",
];

/// Directories that every package's checks read: cargo's and nextest's configuration, the
/// workflows, the recipes' scripts, and this tool, which plans every run.
const EVERY_PACKAGE_DIRS: &[&str] = &[
    ".cargo/",
    ".config/",
    ".github/workflows/",
    "scripts/",
    "xtask/",
];

/// Files that only the checks of the whole repository read, which every run runs whatever it
/// changes: formatting, typos, the engine's lint, the advisories, the commits and the links.
const GLOBAL_FILES: &[&str] = &[
    "README.md",
    "CONTRIBUTING.md",
    "AGENTS.md",
    "SECURITY.md",
    "STYLE.md",
    "LICENSE",
    "deny.toml",
    "committed.toml",
    "_typos.toml",
    "taplo.toml",
    "rustfmt.toml",
    ".gitignore",
    ".github/pull_request_template.md",
    "examples/README.md",
];

/// Directories whose files only those checks read, but for a guide and a file a package declares
/// among its inputs.
const GLOBAL_DIRS: &[&str] = &["docs/"];

/// The directory of the connectors' guides, each `<connector>/` in it read by the tests of the
/// connector it names, whose tables and grants they check.
pub(crate) const GUIDES: &str = "docs/connectors/";

/// The directory in a connector's guide that holds its perf papers, which no test reads.
pub(crate) const PAPERS: &str = "perf/";

/// The directory in a connector's guide that holds its decision records, which no test reads.
const RECORDS: &str = "adr/";

/// What one changed path selects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Reach {
    /// Every package, example, fuzz target and Python connector.
    Everything,
    /// Nothing beyond the checks of the whole repository, which every run runs.
    Global,
    /// The packages that hold it or read it.
    Packages(Vec<String>),
    /// One example.
    Example(String),
    /// Every CLI example: the harness that runs them.
    CliExamples,
    /// Every example: the examples' workspace's own files, which the harness builds from too.
    Examples,
    /// One fuzz target: its code or its seeds.
    FuzzTarget(String),
    /// Every fuzz target: the fuzzing workspace's own files.
    Fuzz,
    /// One Python connector.
    Python(String),
    /// Every Python connector: what their directory holds beside them.
    PythonAll,
}

/// What `path`, relative to the repository root, selects in `repository`.
pub(crate) fn reach(repository: &Repository, path: &str) -> Reach {
    if EVERY_PACKAGE_FILES.contains(&path) || under(path, EVERY_PACKAGE_DIRS) {
        return Reach::Everything;
    }
    let mut readers: Vec<String> = repository
        .packages
        .iter()
        .filter(|package| {
            path.starts_with(&package.dir)
                || package.needs.inputs.iter().any(|input| within(path, input))
        })
        .map(|package| package.name.clone())
        .collect();
    if let Some(connector) = guided(path) {
        // A guide whose directory names no package is read by tests this cannot name.
        let Some(package) = repository.named(connector) else {
            return Reach::Everything;
        };
        if !readers.contains(&package.name) {
            readers.push(package.name.clone());
        }
    }
    if !readers.is_empty() {
        return Reach::Packages(readers);
    }
    if GLOBAL_FILES.contains(&path) || under(path, GLOBAL_DIRS) {
        return Reach::Global;
    }
    if path.starts_with(EXAMPLES) {
        return examples_reach(repository, path);
    }
    if let Some(rest) = path.strip_prefix(FUZZ) {
        let has = |target: &String| {
            repository
                .fuzz_targets
                .iter()
                .any(|known| &known.name == target)
        };
        return rest
            .strip_prefix(FUZZ_TARGETS)
            .or_else(|| rest.strip_prefix(FUZZ_SEEDS))
            .and_then(fuzzed)
            .filter(has)
            .map_or(Reach::Fuzz, Reach::FuzzTarget);
    }
    if let Some(rest) = path.strip_prefix(PYTHON) {
        return match rest.split_once('/') {
            Some((connector, _)) => Reach::Python(connector.to_owned()),
            None => Reach::PythonAll,
        };
    }
    Reach::Everything
}

/// What `path`, below [`EXAMPLES`], selects: the example whose directory holds it; every CLI
/// example for the harness that runs them; every example for the examples' workspace's own
/// files; and everything for any other path, as a directory of a connector that holds no
/// example, which the repository's load refuses, so nothing narrower is known.
fn examples_reach(repository: &Repository, path: &str) -> Reach {
    if let Some(example) = repository
        .examples
        .iter()
        .find(|example| path.starts_with(&example.dir))
    {
        return Reach::Example(example.name.clone());
    }
    if path.starts_with(HARNESS) {
        return Reach::CliExamples;
    }
    if path.starts_with(RUST_EXAMPLES) {
        return Reach::Examples;
    }
    Reach::Everything
}

/// The connector whose guide `path` lies in, as the directory under [`GUIDES`] names it; none for
/// a perf paper, under the guide's [`PAPERS`], or a decision record, under its [`RECORDS`].
fn guided(path: &str) -> Option<&str> {
    let (connector, page) = path.strip_prefix(GUIDES)?.split_once('/')?;
    (!under(page, &[PAPERS, RECORDS])).then_some(connector)
}

/// The fuzz target `<connector>_<name>` that `under`, a path below [`FUZZ_TARGETS`] or
/// [`FUZZ_SEEDS`], belongs to: its file, `<connector>/<name>.rs`, its libFuzzer options beside
/// it, `<connector>/<name>.options`, or a path in `<connector>/<name>/`, its seeds or its file's
/// modules; none for a path of none of these forms.
fn fuzzed(under: &str) -> Option<String> {
    let (connector, rest) = under.split_once('/')?;
    let name = match rest.split_once('/') {
        Some((dir, _)) => dir,
        None => rest
            .strip_suffix(".rs")
            .or_else(|| rest.strip_suffix(FUZZ_OPTIONS))?,
    };
    Some(format!("{connector}_{name}"))
}

/// Whether `path` lies under one of `dirs`, each ending in `/`.
fn under(path: &str, dirs: &[&str]) -> bool {
    dirs.iter().any(|dir| path.starts_with(dir))
}

/// Whether `path` is `input`, or lies under it where it is a directory, ending in `/`.
fn within(path: &str, input: &str) -> bool {
    path == input || (input.ends_with('/') && path.starts_with(input))
}

/// What a change reaches.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Affected {
    /// Why everything runs, each a changed path or a reason; none where the change is narrower.
    pub(crate) everything: Vec<String>,
    pub(crate) packages: BTreeSet<String>,
    pub(crate) examples: BTreeSet<String>,
    pub(crate) fuzz: BTreeSet<String>,
    pub(crate) python: BTreeSet<String>,
    /// The changed paths under [`PYTHON`], which no CI covers yet, whatever else runs.
    pub(crate) python_paths: Vec<String>,
}

impl Affected {
    /// Everything in `repository`, for the reasons `why`.
    pub(crate) fn all(repository: &Repository, why: Vec<String>) -> Self {
        Self {
            everything: why,
            packages: repository.packages.iter().map(|p| p.name.clone()).collect(),
            examples: repository.examples.iter().map(|e| e.name.clone()).collect(),
            fuzz: repository
                .fuzz_targets
                .iter()
                .map(|t| t.name.clone())
                .collect(),
            python: repository.python.iter().cloned().collect(),
            python_paths: Vec::new(),
        }
    }

    /// What the paths `changed`, relative to the repository root, reach in `repository`.
    pub(crate) fn of(repository: &Repository, changed: &[String]) -> Self {
        let mut affected = Self::default();
        let mut everything = Vec::new();
        let (mut all_examples, mut all_cli, mut all_fuzz, mut all_python) =
            (false, false, false, false);
        for path in changed {
            match reach(repository, path) {
                Reach::Everything => everything.push(path.clone()),
                Reach::Global => {}
                Reach::Packages(names) => affected.packages.extend(names),
                Reach::Example(name) => {
                    affected.examples.insert(name);
                }
                Reach::CliExamples => all_cli = true,
                Reach::Examples => all_examples = true,
                Reach::FuzzTarget(target) => {
                    affected.fuzz.insert(target);
                }
                Reach::Fuzz => all_fuzz = true,
                Reach::Python(name) => {
                    affected.python.insert(name);
                    affected.python_paths.push(path.clone());
                }
                Reach::PythonAll => {
                    all_python = true;
                    affected.python_paths.push(path.clone());
                }
            }
        }
        if !everything.is_empty() {
            let python_paths = affected.python_paths;
            return Self {
                python_paths,
                ..Self::all(repository, everything)
            };
        }
        affected.packages = dependents(repository, affected.packages);
        for example in &repository.examples {
            if all_examples
                || (all_cli && example.kind == ExampleKind::Cli)
                || example
                    .uses
                    .iter()
                    .any(|name| affected.packages.contains(name))
            {
                affected.examples.insert(example.name.clone());
            }
        }
        for target in &repository.fuzz_targets {
            let fuzzed = repository
                .fuzzed_by(&target.name)
                .is_some_and(|package| affected.packages.contains(&package.name));
            if all_fuzz || fuzzed {
                affected.fuzz.insert(target.name.clone());
            }
        }
        if all_python {
            affected.python.extend(repository.python.iter().cloned());
        }
        affected
    }
}

/// `selected`, and every package of `repository` that depends on one of them, directly or not.
fn dependents(repository: &Repository, mut selected: BTreeSet<String>) -> BTreeSet<String> {
    // Each pass reaches the packages that use one reached, until a pass reaches none.
    loop {
        let reached: Vec<String> = repository
            .packages
            .iter()
            .filter(|package| !selected.contains(&package.name))
            .filter(|package| package.uses.iter().any(|used| selected.contains(used)))
            .map(|package| package.name.clone())
            .collect();
        if reached.is_empty() {
            return selected;
        }
        selected.extend(reached);
    }
}
