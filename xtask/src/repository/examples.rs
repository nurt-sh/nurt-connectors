//! The examples, found where the layout puts them: each CLI example by its directory, and each
//! Rust example among the examples' workspace's packages.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use anyhow::{Context as _, bail, ensure};

use super::{
    EXAMPLES, Example, ExampleKind, HARNESS, Package, RUST_EXAMPLES, directory, metadata, named_in,
    path_dependencies,
};

/// The file that makes a directory `<connector>/<example>/` of [`EXAMPLES`] a CLI example: the
/// pipeline it runs.
const DOCUMENT: &str = "nurt.yaml";

/// The CLI examples of the repository at `root`: each directory `<connector>/<example>/` of
/// [`EXAMPLES`] but the examples' workspace, which holds a [`DOCUMENT`] and runs the shipped
/// binary of the package of `packages` its connector names.
///
/// A directory of a connector that names no package, or one of its directories without a
/// document, is refused.
pub(super) fn cli_examples(root: &Path, packages: &[Package]) -> anyhow::Result<Vec<Example>> {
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

/// The Rust examples of the repository at `root`: each package of the examples' workspace but the
/// harness, in `<connector>-<example>/` of [`RUST_EXAMPLES`], built on the package of `packages`
/// its connector names, among the packages of the repository's workspace, `names`.
///
/// One its directory names after no connector it is built on is refused.
pub(super) fn rust_examples(
    root: &Path,
    packages: &[Package],
    names: &BTreeSet<&str>,
) -> anyhow::Result<Vec<Example>> {
    let mut examples = Vec::new();
    if !root.join(RUST_EXAMPLES).join("Cargo.toml").is_file() {
        return Ok(examples);
    }
    let workspace = metadata(root, &format!("{RUST_EXAMPLES}Cargo.toml"))?;
    for manifest in workspace.workspace_packages() {
        let dir = format!("{RUST_EXAMPLES}{}", directory(&workspace, manifest)?);
        if dir == HARNESS {
            continue;
        }
        let uses = path_dependencies(manifest, names);
        let connector = dir
            .strip_prefix(RUST_EXAMPLES)
            .and_then(|rest| rest.split_once('-'))
            .map(|(connector, _)| connector);
        let package = connector
            .and_then(|connector| named_in(packages, connector))
            .filter(|package| uses.contains(&package.name))
            .with_context(|| {
                format!(
                    "the Rust example in {dir} is named after no connector it is built on: it \
                     lies in {RUST_EXAMPLES}<connector>-<example>/"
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
