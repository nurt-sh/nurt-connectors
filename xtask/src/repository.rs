//! The repository as a plan reads it: the packages of its workspace with what each declares, the
//! examples, CLI examples found by their directories and the examples' workspace, the fuzz
//! targets' workspace and the Python connectors.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, bail, ensure};
use cargo_metadata::{Metadata, MetadataCommand, Package as Manifest, TargetKind};

use crate::needs::{self, Needs, Server};

/// The directory of the examples, relative to the repository root: a CLI example is a directory
/// `<connector>/<example>/` in it, beside the examples' workspace, [`RUST_EXAMPLES`].
pub(crate) const EXAMPLES: &str = "examples/";

/// The directory of the examples' workspace, relative to the repository root: its Rust example of
/// embedding the engine, `<connector>-<example>/`, and the harness, [`HARNESS`].
pub(crate) const RUST_EXAMPLES: &str = "examples/rust/";

/// The directory of the harness that runs each CLI example, a package of the examples' workspace
/// that is no example, relative to the repository root.
pub(crate) const HARNESS: &str = "examples/rust/harness/";

/// The file that makes a directory `<connector>/<example>/` of [`EXAMPLES`] a CLI example: the
/// pipeline it runs.
const DOCUMENT: &str = "nurt.yaml";

/// The directory of the fuzz targets' workspace, relative to the repository root.
pub(crate) const FUZZ: &str = "fuzz/";

/// The directory of the fuzz targets' files in [`FUZZ`], each connector's in a directory of its
/// own: `<connector>/<name>.rs` is the target `<connector>_<name>`.
pub(crate) const FUZZ_TARGETS: &str = "fuzz_targets/";

/// The directory of the fuzz targets' seeds in [`FUZZ`], laid out as [`FUZZ_TARGETS`] is:
/// `<connector>/<name>/` holds the seeds of the target `<connector>_<name>`.
pub(crate) const FUZZ_SEEDS: &str = "seeds/";

/// The ending of the file of a fuzz target's libFuzzer options, beside its file in
/// [`FUZZ_TARGETS`]: `<connector>/<name>.options` holds those `just fuzz` runs
/// `<connector>/<name>.rs` with.
pub(crate) const FUZZ_OPTIONS: &str = ".options";

/// The directory each Python connector has a directory of its own in, relative to the root.
pub(crate) const PYTHON: &str = "python/";

/// A package of the repository's workspace.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Package {
    pub(crate) name: String,
    /// Its directory, relative to the repository root and ending in `/`.
    pub(crate) dir: String,
    /// The packages of the workspace it depends on, as a dev-dependency or otherwise.
    pub(crate) uses: Vec<String>,
    /// Its benches, which `just bench` times and whose cases `just bench-check` runs once each as
    /// tests.
    pub(crate) benches: Vec<Bench>,
    /// Whether it has a library, whose doc tests `just test` runs.
    pub(crate) library: bool,
    pub(crate) needs: Needs,
}

/// A bench of a package.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Bench {
    pub(crate) name: String,
    /// The features it needs, which its manifest's `required-features` names.
    pub(crate) features: Vec<String>,
}

/// An example: a CLI example, which the harness runs, or a Rust example of the examples'
/// workspace, which runs its own test.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Example {
    /// Its name, `<connector>-<example>` of a CLI example, its package's of a Rust one.
    pub(crate) name: String,
    /// Its directory, relative to the repository root and ending in `/`.
    pub(crate) dir: String,
    /// The package of the connector its directory names, whose jobs run it.
    pub(crate) package: String,
    /// The packages of the repository's workspace it is built on: a CLI example's connector's,
    /// whose shipped binary it runs, or a Rust example's dependencies by path.
    pub(crate) uses: Vec<String>,
    pub(crate) kind: ExampleKind,
}

/// The kind of an example, which says what runs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExampleKind {
    /// Files alone in `examples/<connector>/<example>/`, which the harness runs as its README
    /// shows, through `nurt` and its connector's shipped binary.
    Cli,
    /// A package of the examples' workspace, which embeds the engine and runs its own test.
    Rust,
}

/// A target of the fuzzing workspace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FuzzTarget {
    /// Its name, `<connector>_<name>`, which cargo-fuzz needs unique.
    pub(crate) name: String,
    /// Its file, relative to the repository root.
    pub(crate) path: String,
}

/// What a plan reads of the repository.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Repository {
    pub(crate) packages: Vec<Package>,
    pub(crate) examples: Vec<Example>,
    /// The targets of the fuzzing workspace.
    pub(crate) fuzz_targets: Vec<FuzzTarget>,
    /// Each file of libFuzzer options below [`FUZZ_TARGETS`], at any depth, relative to the
    /// repository root.
    pub(crate) fuzz_options: Vec<String>,
    /// The Python connectors, each the name of its directory under [`PYTHON`].
    pub(crate) python: Vec<String>,
}

impl Repository {
    /// The repository at `root`, as cargo reports its workspaces; fails where a package declares
    /// no needs, an input the repository does not have, or what does not hold together.
    pub(crate) fn load(root: &Path) -> anyhow::Result<Self> {
        let workspace = metadata(root, "Cargo.toml")?;
        let names: BTreeSet<&str> = workspace
            .workspace_packages()
            .iter()
            .map(|package| package.name.as_str())
            .collect();
        let mut packages = Vec::new();
        for manifest in workspace.workspace_packages() {
            let mut needs = Needs::from_metadata(&manifest.name, &manifest.metadata)?;
            needs.inputs = inputs(root, &manifest.name, &needs.inputs)?;
            packages.push(Package {
                name: manifest.name.to_string(),
                dir: directory(&workspace, manifest)?,
                uses: path_dependencies(manifest, &names),
                benches: benches(manifest),
                library: has_target(manifest, &TargetKind::Lib),
                needs,
            });
        }
        let mut examples = cli_examples(root, &packages)?;
        if root.join(RUST_EXAMPLES).join("Cargo.toml").is_file() {
            let workspace = metadata(root, &format!("{RUST_EXAMPLES}Cargo.toml"))?;
            for manifest in workspace.workspace_packages() {
                let dir = format!("{RUST_EXAMPLES}{}", directory(&workspace, manifest)?);
                if dir == HARNESS {
                    continue;
                }
                let uses = path_dependencies(manifest, &names);
                let connector = dir
                    .strip_prefix(RUST_EXAMPLES)
                    .and_then(|rest| rest.split_once('-'))
                    .map(|(connector, _)| connector);
                let package = connector
                    .and_then(|connector| named_in(&packages, connector))
                    .filter(|package| uses.contains(&package.name))
                    .with_context(|| {
                        format!(
                            "the Rust example in {dir} is named after no connector it is built on: \
                             it lies in {RUST_EXAMPLES}<connector>-<example>/"
                        )
                    })?;
                examples.push(Example {
                    name: manifest.name.to_string(),
                    package: package.name.clone(),
                    dir,
                    uses,
                    kind: ExampleKind::Rust,
                });
            }
        }
        let repository = Self {
            packages,
            examples,
            fuzz_targets: fuzz_targets(root)?,
            fuzz_options: fuzz_options(root)?,
            python: python(root)?,
        };
        repository.check()?;
        Ok(repository)
    }

    /// The package named `name`.
    pub(crate) fn package(&self, name: &str) -> Option<&Package> {
        self.packages.iter().find(|package| package.name == name)
    }

    /// The package `word` names: by its name, by its connector's, as `postgres` names
    /// `nurt-connector-postgres`, or by what follows `connectors-`, as `testkit` names
    /// `connectors-testkit`.
    pub(crate) fn named(&self, word: &str) -> Option<&Package> {
        named_in(&self.packages, word)
    }

    /// The example named `name`.
    pub(crate) fn example(&self, name: &str) -> Option<&Example> {
        self.examples.iter().find(|example| example.name == name)
    }

    /// The package that declares the fuzz target `target`.
    pub(crate) fn fuzzed_by(&self, target: &str) -> Option<&Package> {
        self.packages
            .iter()
            .find(|package| package.needs.fuzz.iter().any(|fuzzed| fuzzed == target))
    }

    /// The server `example`'s tests start: that of a package it uses, each of which names the
    /// same database where it names one.
    pub(crate) fn server_of(&self, example: &Example) -> Option<&Server> {
        example
            .uses
            .iter()
            .filter_map(|name| self.package(name))
            .find_map(|package| package.needs.server.as_ref())
    }

    /// Checks that names are fit for a shell and a job's name, that each fuzz target is declared
    /// by exactly one package, in the directory of that package's connector, each declared target
    /// is one, and each file of options lies beside a target's file, and that each example's name
    /// is its own and the packages it uses start one database at most.
    pub(crate) fn check(&self) -> anyhow::Result<()> {
        let named = self
            .packages
            .iter()
            .map(|package| &package.name)
            .chain(self.examples.iter().map(|example| &example.name))
            .chain(self.fuzz_targets.iter().map(|target| &target.name))
            .chain(&self.python);
        for name in named {
            ensure!(
                needs::name(name),
                "{name:?} is not a name of lower-case letters, digits, - and _"
            );
        }
        for target in &self.fuzz_targets {
            self.check_fuzz_target(target)?;
        }
        for options in &self.fuzz_options {
            let beside = options
                .strip_suffix(FUZZ_OPTIONS)
                .map(|stem| format!("{stem}.rs"));
            ensure!(
                self.fuzz_targets
                    .iter()
                    .any(|target| Some(&target.path) == beside.as_ref()),
                "{options} holds the libFuzzer options of no fuzz target: those of a target \
                 <connector>_<name> are {FUZZ}{FUZZ_TARGETS}<connector>/<name>{FUZZ_OPTIONS}, \
                 beside its file"
            );
        }
        for package in &self.packages {
            for target in &package.needs.fuzz {
                ensure!(
                    self.fuzz_targets.iter().any(|known| &known.name == target),
                    "{} declares the fuzz target {target}, which {FUZZ} does not have",
                    package.name
                );
            }
        }
        let mut seen = BTreeSet::new();
        for example in &self.examples {
            ensure!(
                seen.insert(example.name.as_str()),
                "two examples are named {}: a CLI example's name is <connector>-<example>, and a \
                 Rust example takes another",
                example.name
            );
            let databases: BTreeSet<&str> = example
                .uses
                .iter()
                .filter_map(|name| self.package(name)?.needs.server.as_ref())
                .map(|server| server.database.as_str())
                .collect();
            ensure!(
                databases.len() <= 1,
                "the example {} uses packages that start different databases: {databases:?}",
                example.name
            );
        }
        Ok(())
    }

    /// Checks that `target` is declared by exactly one package, and that a target
    /// `<connector>_<name>` is `<connector>/<name>.rs` below [`FUZZ_TARGETS`], its connector
    /// naming that package.
    ///
    /// The connector is what precedes the first `_`, so `just fuzz` finds a target's files from its
    /// name alone.
    fn check_fuzz_target(&self, target: &FuzzTarget) -> anyhow::Result<()> {
        let name = &target.name;
        let declaring: Vec<&str> = self
            .packages
            .iter()
            .filter(|package| package.needs.fuzz.contains(name))
            .map(|package| package.name.as_str())
            .collect();
        ensure!(
            declaring.len() == 1,
            "the fuzz target {name} is declared by {} packages, not one: {declaring:?}",
            declaring.len()
        );
        let laid_out = name.split_once('_').filter(|(connector, rest)| {
            target.path == format!("{FUZZ}{FUZZ_TARGETS}{connector}/{rest}.rs")
        });
        let Some((connector, _)) = laid_out else {
            bail!(
                "the fuzz target {name} is {}, where a target <connector>_<name> is \
                 {FUZZ}{FUZZ_TARGETS}<connector>/<name>.rs",
                target.path
            );
        };
        ensure!(
            self.named(connector)
                .is_some_and(|package| package.name == declaring[0]),
            "the fuzz target {name} is in the directory of {connector}, which does not name {}, \
             the package that declares it",
            declaring[0]
        );
        Ok(())
    }
}

/// The package of `packages` that `word` names, as [`Repository::named`] has it.
fn named_in<'a>(packages: &'a [Package], word: &str) -> Option<&'a Package> {
    let named = |name: &str| packages.iter().find(|package| package.name == name);
    named(word)
        .or_else(|| named(&format!("nurt-connector-{word}")))
        .or_else(|| named(&format!("connectors-{word}")))
}

/// The CLI examples of the repository at `root`: each directory `<connector>/<example>/` of
/// [`EXAMPLES`] but the examples' workspace, which holds a [`DOCUMENT`] and runs the shipped
/// binary of the package of `packages` its connector names.
///
/// A directory of a connector that names no package, or one of its directories without a
/// document, is refused.
fn cli_examples(root: &Path, packages: &[Package]) -> anyhow::Result<Vec<Example>> {
    let dir = root.join(EXAMPLES);
    let mut examples = Vec::new();
    if !dir.is_dir() {
        return Ok(examples);
    }
    let workspace = RUST_EXAMPLES
        .trim_start_matches(EXAMPLES)
        .trim_end_matches('/');
    for connector in directories(&dir)? {
        if connector == workspace {
            continue;
        }
        let Some(package) = named_in(packages, &connector) else {
            bail!(
                "{EXAMPLES}{connector}/ names no package of the workspace: a CLI example lies in \
                 {EXAMPLES}<connector>/<example>/, its connector's directory"
            );
        };
        for example in directories(&dir.join(&connector))? {
            let path = format!("{EXAMPLES}{connector}/{example}/");
            ensure!(
                root.join(&path).join(DOCUMENT).is_file(),
                "{path} holds no {DOCUMENT}: a CLI example is a directory of files, the pipeline \
                 it runs among them"
            );
            examples.push(Example {
                name: format!("{connector}-{example}"),
                dir: path,
                package: package.name.clone(),
                uses: vec![package.name.clone()],
                kind: ExampleKind::Cli,
            });
        }
    }
    Ok(examples)
}

/// The names of the directories in `dir`, sorted.
fn directories(dir: &Path) -> anyhow::Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in fs::read_dir(dir).with_context(|| format!("listing {}", dir.display()))? {
        let path = entry
            .with_context(|| format!("listing {}", dir.display()))?
            .path();
        if path.is_dir()
            && let Some(name) = path.file_name().and_then(|name| name.to_str())
        {
            names.push(name.to_owned());
        }
    }
    names.sort();
    Ok(names)
}

/// The `inputs` `package` declares, each a path of the repository at `root` that it has, a
/// directory's written with its `/` whether or not the declaration gives it.
pub(crate) fn inputs(root: &Path, package: &str, inputs: &[String]) -> anyhow::Result<Vec<String>> {
    let mut resolved = Vec::new();
    for input in inputs {
        let path = input.trim_end_matches('/');
        let on_disk = root.join(path);
        ensure!(
            on_disk.exists(),
            "{package} declares the input {input}, which the repository does not have"
        );
        resolved.push(if on_disk.is_dir() {
            format!("{path}/")
        } else {
            path.to_owned()
        });
    }
    Ok(resolved)
}

/// What cargo reports of the workspace whose manifest is `manifest`, relative to `root`, without
/// resolving its dependencies, which needs no network.
fn metadata(root: &Path, manifest: &str) -> anyhow::Result<Metadata> {
    MetadataCommand::new()
        .manifest_path(root.join(manifest))
        .no_deps()
        .exec()
        .with_context(|| format!("running cargo metadata on {manifest}"))
}

/// The directory of `package`, relative to the root of `workspace` and ending in `/`.
fn directory(workspace: &Metadata, package: &Manifest) -> anyhow::Result<String> {
    let manifest = &package.manifest_path;
    let dir = manifest
        .parent()
        .and_then(|dir| dir.strip_prefix(&workspace.workspace_root).ok())
        .filter(|dir| !dir.as_str().is_empty())
        .with_context(|| format!("{manifest} lies in no directory beneath its workspace's root"))?;
    Ok(format!("{dir}/"))
}

/// The dependencies of `package` by path that are among `names`, of any kind.
fn path_dependencies(package: &Manifest, names: &BTreeSet<&str>) -> Vec<String> {
    let used: BTreeSet<String> = package
        .dependencies
        .iter()
        .filter(|dependency| dependency.path.is_some() && names.contains(dependency.name.as_str()))
        .map(|dependency| dependency.name.clone())
        .collect();
    used.into_iter().collect()
}

/// The benches of `package`, each with the features it needs.
fn benches(package: &Manifest) -> Vec<Bench> {
    package
        .targets
        .iter()
        .filter(|target| target.kind.contains(&TargetKind::Bench))
        .map(|target| Bench {
            name: target.name.clone(),
            features: target.required_features.clone(),
        })
        .collect()
}

fn has_target(package: &Manifest, kind: &TargetKind) -> bool {
    package
        .targets
        .iter()
        .any(|target| target.kind.contains(kind))
}

/// The targets of the fuzzing workspace of the repository at `root`, where it has one: each binary
/// of its packages, with its file.
fn fuzz_targets(root: &Path) -> anyhow::Result<Vec<FuzzTarget>> {
    if !root.join(FUZZ).join("Cargo.toml").is_file() {
        return Ok(Vec::new());
    }
    let workspace = metadata(root, &format!("{FUZZ}Cargo.toml"))?;
    let mut targets = Vec::new();
    for manifest in workspace.workspace_packages() {
        for target in &manifest.targets {
            if !target.kind.contains(&TargetKind::Bin) {
                continue;
            }
            let file = target
                .src_path
                .strip_prefix(&workspace.workspace_root)
                .with_context(|| format!("the fuzz target {} lies outside {FUZZ}", target.name))?;
            targets.push(FuzzTarget {
                name: target.name.clone(),
                path: format!("{FUZZ}{file}"),
            });
        }
    }
    Ok(targets)
}

/// The files of libFuzzer options of the repository at `root`, relative to it: each file below
/// [`FUZZ_TARGETS`] of the fuzzing workspace whose name ends in [`FUZZ_OPTIONS`], at any depth, so
/// one that lies beside no target's file is found wherever it is.
fn fuzz_options(root: &Path) -> anyhow::Result<Vec<String>> {
    let dir = root.join(FUZZ).join(FUZZ_TARGETS);
    let mut found = Vec::new();
    if dir.is_dir() {
        files_ending(&dir, FUZZ_OPTIONS, &mut found)?;
    }
    let mut options = Vec::new();
    for path in found {
        let relative = path
            .strip_prefix(root)
            .ok()
            .and_then(Path::to_str)
            .with_context(|| format!("{} is no UTF-8 path below the root", path.display()))?;
        options.push(relative.to_owned());
    }
    options.sort();
    Ok(options)
}

/// Adds to `found` each file below `dir`, at any depth, whose name ends in `ending`.
fn files_ending(dir: &Path, ending: &str, found: &mut Vec<PathBuf>) -> anyhow::Result<()> {
    for entry in fs::read_dir(dir).with_context(|| format!("listing {}", dir.display()))? {
        let path = entry
            .with_context(|| format!("listing {}", dir.display()))?
            .path();
        if path.is_dir() {
            files_ending(&path, ending, found)?;
        } else if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.ends_with(ending))
        {
            found.push(path);
        }
    }
    Ok(())
}

/// The Python connectors of the repository at `root`: each directory under [`PYTHON`] that holds
/// a `pyproject.toml`.
fn python(root: &Path) -> anyhow::Result<Vec<String>> {
    let dir = root.join(PYTHON);
    if !dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut connectors = Vec::new();
    for entry in fs::read_dir(&dir).with_context(|| format!("listing {}", dir.display()))? {
        let path = entry
            .with_context(|| format!("listing {}", dir.display()))?
            .path();
        if path.join("pyproject.toml").is_file()
            && let Some(name) = path.file_name().and_then(|name| name.to_str())
        {
            connectors.push(name.to_owned());
        }
    }
    connectors.sort();
    Ok(connectors)
}
