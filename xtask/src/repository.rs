//! The repository as a plan reads it: the packages of its workspace with what each declares, the
//! examples' workspace, the fuzz targets' workspace and the Python connectors.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use anyhow::{Context as _, ensure};
use cargo_metadata::{Metadata, MetadataCommand, Package as Manifest, TargetKind};

use crate::needs::{self, Needs, Server};

/// The directory of the examples' workspace, relative to the repository root.
pub(crate) const EXAMPLES: &str = "examples/rust/";

/// The directory of the fuzz targets' workspace, relative to the repository root.
pub(crate) const FUZZ: &str = "fuzz/";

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
    /// Whether it has a bench, whose cases `just bench-check` runs once each as tests.
    pub(crate) benches: bool,
    /// Whether it has a library, whose doc tests `just test` runs.
    pub(crate) library: bool,
    pub(crate) needs: Needs,
}

/// An example of the examples' workspace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Example {
    pub(crate) name: String,
    /// Its directory, relative to the repository root and ending in `/`.
    pub(crate) dir: String,
    /// The packages of the repository's workspace it depends on.
    pub(crate) uses: Vec<String>,
}

/// What a plan reads of the repository.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Repository {
    pub(crate) packages: Vec<Package>,
    pub(crate) examples: Vec<Example>,
    /// The targets of the fuzzing workspace.
    pub(crate) fuzz_targets: Vec<String>,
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
                benches: has_target(manifest, &TargetKind::Bench),
                library: has_target(manifest, &TargetKind::Lib),
                needs,
            });
        }
        let mut examples = Vec::new();
        if root.join(EXAMPLES).join("Cargo.toml").is_file() {
            let workspace = metadata(root, &format!("{EXAMPLES}Cargo.toml"))?;
            for manifest in workspace.workspace_packages() {
                examples.push(Example {
                    name: manifest.name.to_string(),
                    dir: format!("{EXAMPLES}{}", directory(&workspace, manifest)?),
                    uses: path_dependencies(manifest, &names),
                });
            }
        }
        let mut fuzz_targets = Vec::new();
        if root.join(FUZZ).join("Cargo.toml").is_file() {
            let workspace = metadata(root, &format!("{FUZZ}Cargo.toml"))?;
            for manifest in workspace.workspace_packages() {
                fuzz_targets.extend(
                    manifest
                        .targets
                        .iter()
                        .filter(|target| target.kind.contains(&TargetKind::Bin))
                        .map(|target| target.name.clone()),
                );
            }
        }
        let repository = Self {
            packages,
            examples,
            fuzz_targets,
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
        self.package(word)
            .or_else(|| self.package(&format!("nurt-connector-{word}")))
            .or_else(|| self.package(&format!("connectors-{word}")))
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
    /// by exactly one package and each declared target is one, and that the packages an example
    /// uses start one database at most.
    pub(crate) fn check(&self) -> anyhow::Result<()> {
        let named = self
            .packages
            .iter()
            .map(|package| &package.name)
            .chain(self.examples.iter().map(|example| &example.name))
            .chain(&self.fuzz_targets)
            .chain(&self.python);
        for name in named {
            ensure!(
                needs::name(name),
                "{name:?} is not a name of lower-case letters, digits, - and _"
            );
        }
        for target in &self.fuzz_targets {
            let declaring: Vec<&str> = self
                .packages
                .iter()
                .filter(|package| package.needs.fuzz.contains(target))
                .map(|package| package.name.as_str())
                .collect();
            ensure!(
                declaring.len() == 1,
                "the fuzz target {target} is declared by {} packages, not one: {declaring:?}",
                declaring.len()
            );
        }
        for package in &self.packages {
            for target in &package.needs.fuzz {
                ensure!(
                    self.fuzz_targets.contains(target),
                    "{} declares the fuzz target {target}, which {FUZZ} does not have",
                    package.name
                );
            }
        }
        for example in &self.examples {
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

fn has_target(package: &Manifest, kind: &TargetKind) -> bool {
    package
        .targets
        .iter()
        .any(|target| target.kind.contains(kind))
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
