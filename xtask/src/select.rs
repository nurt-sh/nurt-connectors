//! What a recipe runs over: the packages, or the examples, its leading words name, every one that
//! has the recipe's part where none is named, and the servers their tests start.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::fmt::Write as _;

use anyhow::{Context as _, bail, ensure};
use clap::ValueEnum;

use crate::needs::Nextest;
use crate::repository::{Example, ExampleKind, Package, Repository};

/// The part of a package's checks a recipe runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Part {
    /// Its tests, which every package has.
    Test,
    /// Clippy, rustdoc and cargo-hack, which every package has, and which start no server.
    Compile,
    Certify,
    /// The check of its shipped binary, which starts no server.
    Shipped,
    /// Each case of its benches, run once.
    Bench,
    Coverage,
    Faults,
    Soak,
    /// Its tests at many more cases than a run of them takes, which a package whose tests draw
    /// cases has.
    Properties,
    Mutants,
    /// The examples, which the words name by their own names.
    Examples,
}

impl Part {
    /// The word the command line takes for it.
    fn name(self) -> String {
        self.to_possible_value()
            .map(|value| value.get_name().to_owned())
            .unwrap_or_default()
    }

    /// The part, where a package declares it as the nextest arguments that select its tests.
    const fn nextest(self) -> Option<Nextest> {
        match self {
            Self::Certify => Some(Nextest::Certify),
            Self::Shipped => Some(Nextest::Shipped),
            Self::Faults => Some(Nextest::Faults),
            Self::Soak => Some(Nextest::Soak),
            _ => None,
        }
    }

    fn has(self, package: &Package) -> bool {
        let needs = &package.needs;
        match self {
            Self::Test | Self::Compile => true,
            Self::Bench => !package.benches.is_empty(),
            Self::Coverage => needs.coverage.is_some(),
            Self::Properties => package.properties,
            Self::Mutants => needs.mutants.is_some(),
            Self::Examples => false,
            Self::Certify | Self::Shipped | Self::Faults | Self::Soak => self
                .nextest()
                .is_some_and(|part| needs.arguments(part).is_some()),
        }
    }

    /// Whether the recipe takes a number after the packages: how many times the faults run, how
    /// many seconds the soak loads, how many cases each property draws.
    const fn takes_count(self) -> bool {
        matches!(self, Self::Faults | Self::Soak | Self::Properties)
    }

    const fn starts_servers(self) -> bool {
        !matches!(self, Self::Compile | Self::Shipped)
    }
}

/// What a recipe runs over.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Selection {
    /// The packages, or the examples, by name.
    pub(crate) names: Vec<String>,
    /// Those of the packages that have a library, whose doc tests run.
    pub(crate) libraries: Vec<String>,
    /// The databases whose servers their tests start.
    pub(crate) servers: Vec<String>,
    /// How many of the words named them: the rest go on to the command the recipe runs.
    pub(crate) named: usize,
}

/// What the leading `words` that name a package, or an example for [`Part::Examples`], select
/// for `part`, every one that has it where none does, refusing a named package without it.
pub(crate) fn select(
    repository: &Repository,
    part: Part,
    words: &[String],
) -> anyhow::Result<Selection> {
    if part == Part::Examples {
        return selected_examples(repository, words);
    }
    let mut chosen: Vec<&Package> = Vec::new();
    for word in words {
        let Some(package) = repository.named(word) else {
            break;
        };
        ensure!(
            part.has(package),
            "{} has no {} to run",
            package.name,
            part.name()
        );
        if !chosen.contains(&package) {
            chosen.push(package);
        }
    }
    let named = words
        .iter()
        .take_while(|word| repository.named(word).is_some())
        .count();
    let known: Vec<String> = repository.packages.iter().map(known_as).collect();
    let known: Vec<&str> = known.iter().map(String::as_str).collect();
    unknown(part, words.get(named), "package", &known)?;
    if named == 0 {
        chosen = repository
            .packages
            .iter()
            .filter(|package| part.has(package))
            .collect();
    }
    let servers: BTreeSet<String> = chosen
        .iter()
        .filter(|_| part.starts_servers())
        .filter_map(|package| package.needs.server.as_ref())
        .map(|server| server.database.clone())
        .collect();
    Ok(Selection {
        names: chosen.iter().map(|package| package.name.clone()).collect(),
        libraries: chosen
            .iter()
            .filter(|package| package.library)
            .map(|package| package.name.clone())
            .collect(),
        servers: servers.into_iter().collect(),
        named,
    })
}

/// Refuses `word`, the first after the names, where it names nothing and is neither an argument
/// of the command, which starts with `-`, nor the count a part takes after its packages: a
/// mistyped name would otherwise reach nextest as a filter that matches no test, and pass.
fn unknown(part: Part, word: Option<&String>, kind: &str, known: &[&str]) -> anyhow::Result<()> {
    let Some(word) = word else {
        return Ok(());
    };
    let counted =
        part.takes_count() && !word.is_empty() && word.bytes().all(|b| b.is_ascii_digit());
    ensure!(
        word.starts_with('-') || counted,
        "{word} is no {kind} of the repository: name one of {}, or give a test's name to nextest \
         after `--` or in `-E`",
        known.join(", ")
    );
    Ok(())
}

/// How a person may name `package`: its name, and the shorter name a recipe takes for it.
fn known_as(package: &Package) -> String {
    let short = package
        .name
        .strip_prefix("nurt-connector-")
        .or_else(|| package.name.strip_prefix("connectors-"));
    match short {
        Some(short) => format!("{} ({short})", package.name),
        None => package.name.clone(),
    }
}

/// What the leading `words` that name an example, or a connector's examples, select, every
/// example where none does, refusing a first word after them that names nothing.
fn selected_examples(repository: &Repository, words: &[String]) -> anyhow::Result<Selection> {
    let selection = examples(repository, words);
    let mut known: Vec<String> = repository
        .examples
        .iter()
        .map(|example| example.name.clone())
        .collect();
    for package in &repository.packages {
        let mut examples = repository.examples.iter();
        if examples.any(|example| example.package == package.name) {
            known.push(format!("every example of {}", known_as(package)));
        }
    }
    let known: Vec<&str> = known.iter().map(String::as_str).collect();
    unknown(
        Part::Examples,
        words.get(selection.named),
        "example",
        &known,
    )?;
    Ok(selection)
}

/// The examples `word` names: that of its name, or every one of the connector it names.
fn examples_named<'a>(repository: &'a Repository, word: &str) -> Vec<&'a Example> {
    if let Some(example) = repository.example(word) {
        return vec![example];
    }
    let Some(package) = repository.named(word) else {
        return Vec::new();
    };
    repository
        .examples
        .iter()
        .filter(|example| example.package == package.name)
        .collect()
}

fn examples(repository: &Repository, words: &[String]) -> Selection {
    let named = words
        .iter()
        .take_while(|word| !examples_named(repository, word).is_empty())
        .count();
    let mut chosen: Vec<&Example> = Vec::new();
    if named == 0 {
        chosen.extend(&repository.examples);
    }
    for word in &words[..named] {
        for example in examples_named(repository, word) {
            if !chosen.contains(&example) {
                chosen.push(example);
            }
        }
    }
    let servers: BTreeSet<String> = chosen
        .iter()
        .filter_map(|example| repository.server_of(example))
        .map(|server| server.database.clone())
        .collect();
    Selection {
        names: chosen.iter().map(|example| example.name.clone()).collect(),
        libraries: Vec::new(),
        servers: servers.into_iter().collect(),
        named,
    }
}

impl Selection {
    /// The selection as the recipes' script reads it: a line each of packages, libraries and
    /// servers, each a list separated by spaces, then the count of words named.
    pub(crate) fn lines(&self) -> String {
        format!(
            "{}\n{}\n{}\n{}\n",
            self.names.join(" "),
            self.libraries.join(" "),
            self.servers.join(" "),
            self.named
        )
    }
}

/// The nextest arguments `package` declares for `part`, one a line.
pub(crate) fn arguments(
    repository: &Repository,
    part: Part,
    package: &str,
) -> anyhow::Result<String> {
    let Some(package) = repository.named(package) else {
        bail!("{package} is no package of the workspace");
    };
    let Some(nextest) = part.nextest() else {
        bail!(
            "{} is no part a package declares nextest arguments for",
            part.name()
        );
    };
    let Some(arguments) = package.needs.arguments(nextest) else {
        bail!("{} declares no {}", package.name, part.name());
    };
    let mut lines = String::new();
    for argument in arguments {
        lines.push_str(argument);
        lines.push('\n');
    }
    Ok(lines)
}

/// The features `package`'s bench `bench` needs, joined by commas on one line, which `just bench`
/// builds it with; refuses a bench the package does not have.
pub(crate) fn bench(repository: &Repository, package: &str, bench: &str) -> anyhow::Result<String> {
    let Some(package) = repository.named(package) else {
        bail!("{package} is no package of the workspace");
    };
    let names: Vec<&str> = package
        .benches
        .iter()
        .map(|known| known.name.as_str())
        .collect();
    ensure!(!names.is_empty(), "{} has no bench", package.name);
    let Some(found) = package.benches.iter().find(|known| known.name == bench) else {
        bail!(
            "{bench} is no bench of {}, whose benches are {}",
            package.name,
            names.join(", ")
        );
    };
    Ok(format!("{}\n", found.features.join(",")))
}

/// What `just examples` builds and runs for the examples `names`: a line of the Rust examples, a
/// line of the CLI examples, then a line for each connector a CLI example runs, its package and
/// the binaries it ships, which the harness installs; each list separated by spaces.
pub(crate) fn examples_run(repository: &Repository, names: &[String]) -> anyhow::Result<String> {
    let (mut rust, mut cli, mut connectors) = (Vec::new(), Vec::new(), Vec::<&Package>::new());
    for name in names {
        let Some(example) = repository.example(name) else {
            bail!("{name} is no example of the repository");
        };
        match example.kind {
            ExampleKind::Rust => rust.push(name.as_str()),
            ExampleKind::Cli => {
                cli.push(name.as_str());
                let package = repository
                    .package(&example.package)
                    .with_context(|| format!("{name} runs no package of the workspace"))?;
                if !connectors.contains(&package) {
                    connectors.push(package);
                }
            }
        }
    }
    let mut lines = format!("{}\n{}\n", rust.join(" "), cli.join(" "));
    for package in connectors {
        let ships = &package.needs.ships;
        ensure!(
            !ships.is_empty(),
            "{} declares no binary it ships (`ships`), which its CLI examples run",
            package.name
        );
        writeln!(lines, "{} {}", package.name, ships.join(" "))?;
    }
    Ok(lines)
}

/// The arguments the engine's check of what ships (`xtask shipped`) takes for `package`, one a
/// line: `--package` and the package with the binaries it ships, then `--surface` and the package
/// with its features that add a test's or certification's surface, where it has any.
pub(crate) fn ships(repository: &Repository, package: &str) -> anyhow::Result<String> {
    let Some(package) = repository.named(package) else {
        bail!("{package} is no package of the workspace");
    };
    let needs = &package.needs;
    ensure!(
        needs.shipped.is_some(),
        "{} declares no {}",
        package.name,
        Part::Shipped.name()
    );
    let name = &package.name;
    let mut lines = vec![format!("--package\n{name}={}\n", needs.ships.join(","))];
    if !needs.surfaces.is_empty() {
        lines.push(format!("--surface\n{name}={}\n", needs.surfaces.join(",")));
    }
    Ok(lines.concat())
}

/// The cases `package`'s properties that send them to a server draw each night, as it declares
/// them, on a line, which is empty where it declares none and each draws its own default;
/// refuses a package whose tests have no properties.
pub(crate) fn properties(repository: &Repository, package: &str) -> anyhow::Result<String> {
    let Some(package) = repository.named(package) else {
        bail!("{package} is no package of the workspace");
    };
    ensure!(
        Part::Properties.has(package),
        "{} has no {} to run",
        package.name,
        Part::Properties.name()
    );
    Ok(package.needs.properties.map_or_else(
        || "\n".to_owned(),
        |drawn| format!("{}\n", drawn.server_cases),
    ))
}

/// The coverage floors `package` declares, and the pattern of the files of every other package of
/// the workspace, which its coverage leaves out: one line of three words.
pub(crate) fn coverage(repository: &Repository, package: &str) -> anyhow::Result<String> {
    let Some(measured) = repository.named(package) else {
        bail!("{package} is no package of the workspace");
    };
    let Some(floors) = measured.needs.coverage else {
        bail!("{} declares no coverage", measured.name);
    };
    let others: Vec<String> = repository
        .packages
        .iter()
        .filter(|package| package.name != measured.name)
        .map(|package| format!("/{}", package.dir.replace('.', r"\.")))
        .collect();
    Ok(format!(
        "{} {} {}\n",
        floors.lines,
        floors.branches,
        others.join("|")
    ))
}
