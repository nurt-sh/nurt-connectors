//! What a package declares that its CI needs, in `[package.metadata.nurt.ci]` of its manifest:
//! the systems its tests run on, the server they start and its majors, the parts beyond its
//! tests that it has, and what a connector owes of the bar it meets.

#[cfg(test)]
mod tests;

use std::mem;

use anyhow::{Context as _, bail, ensure};
use serde::Deserialize;
use serde_json::Value;

/// A system a package's tests run on, each on a runner of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Platform {
    Linux,
    Macos,
}

impl Platform {
    /// The name the plan and the recipes give it.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            Self::Linux => "linux",
            Self::Macos => "macos",
        }
    }

    /// The image of the GitHub runner a job on it runs on.
    pub(crate) const fn runner(self) -> &'static str {
        match self {
            Self::Linux => "ubuntu-24.04",
            Self::Macos => "macos-15",
        }
    }
}

/// The server a package's tests start: a database, named as its script and variables are, at
/// each major the package supports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Server {
    /// The database: `scripts/<database>/server.sh` starts it, and `NURT_<DATABASE>_VERSION`
    /// picks its major.
    pub(crate) database: String,
    /// Every major the package supports, oldest first.
    pub(crate) majors: Vec<String>,
    /// The major a run of one server takes.
    pub(crate) default: String,
}

impl Server {
    /// The oldest major the package supports.
    pub(crate) fn oldest(&self) -> &str {
        self.majors.first().map_or(&self.default, String::as_str)
    }

    /// The newest major the package supports.
    pub(crate) fn newest(&self) -> &str {
        self.majors.last().map_or(&self.default, String::as_str)
    }
}

/// The least line and branch coverage, in percent, that a package's own code keeps.
#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Floors {
    pub(crate) lines: f64,
    pub(crate) branches: f64,
}

/// How a package's properties that send their cases to a server draw them each night, within
/// the hour its properties' job has.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub(crate) struct Properties {
    /// The cases each draws, which its measured nights fit within the hour.
    pub(crate) server_cases: u32,
}

/// What a package's CI needs.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Needs {
    /// The systems its tests and compile checks run on.
    pub(crate) platforms: Vec<Platform>,
    /// The server its tests start, if any.
    pub(crate) server: Option<Server>,
    /// Whether its tests spawn a binary in the sandbox nurt ships, which a job on Linux makes.
    pub(crate) sandbox: bool,
    /// Paths outside its directory that its tests read beside its guide, each a file or a
    /// directory, which [`Repository::load`](crate::repository::Repository::load) checks exist
    /// and ends each directory's in `/`.
    pub(crate) inputs: Vec<String>,
    /// The nextest arguments that select its certification.
    pub(crate) certify: Option<Vec<String>>,
    /// The nextest arguments that select the check of its shipped binary.
    pub(crate) shipped: Option<Vec<String>>,
    /// The binaries it ships, which the engine's check of what ships holds to those its package
    /// builds without a feature.
    pub(crate) ships: Vec<String>,
    /// Its features that add a test's or certification's surface, which the engine's check of
    /// what ships finds in no build of its package alone, beside the engine's own.
    pub(crate) surfaces: Vec<String>,
    /// The nextest arguments that select its fault tests, which nightly repeats.
    pub(crate) faults: Option<Vec<String>>,
    /// The nextest arguments that select its soak, which nightly runs for an hour.
    pub(crate) soak: Option<Vec<String>>,
    /// The coverage its own code keeps, where it is measured.
    pub(crate) coverage: Option<Floors>,
    /// The shards nightly cuts its mutation testing into, where it is run.
    pub(crate) mutants: Option<u32>,
    /// How its properties that send their cases to a server draw them each night, where it
    /// declares it; each draws its own default where it does not.
    pub(crate) properties: Option<Properties>,
    /// The targets of the fuzzing workspace that fuzz its code.
    pub(crate) fuzz: Vec<String>,
    /// What a connector owes of the bar it meets, each requirement by the id
    /// [`bar::check`](crate::bar::check) names it by.
    pub(crate) owes: Vec<String>,
}

/// The table as a manifest writes it.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct Declared {
    platforms: Vec<Platform>,
    database: Option<String>,
    #[serde(default)]
    majors: Vec<String>,
    default_major: Option<String>,
    sandbox: bool,
    #[serde(default)]
    inputs: Vec<String>,
    certify: Option<Vec<String>>,
    shipped: Option<Vec<String>>,
    #[serde(default)]
    ships: Vec<String>,
    #[serde(default)]
    surfaces: Vec<String>,
    faults: Option<Vec<String>>,
    soak: Option<Vec<String>>,
    coverage: Option<Floors>,
    mutants: Option<u32>,
    properties: Option<Properties>,
    #[serde(default)]
    fuzz: Vec<String>,
    #[serde(default)]
    owes: Vec<String>,
}

impl Needs {
    /// What `package` declares in `metadata`, its manifest's `[package.metadata]` as cargo
    /// reports it, refusing a package that declares no table, or one without `platforms` and
    /// `sandbox`, so that none is left untested, or tested on fewer systems, unseen.
    pub(crate) fn from_metadata(package: &str, metadata: &Value) -> anyhow::Result<Self> {
        let table = metadata
            .pointer("/nurt/ci")
            .with_context(|| format!("{package} declares no [package.metadata.nurt.ci]"))?;
        let declared = Declared::deserialize(table)
            .with_context(|| format!("{package}'s [package.metadata.nurt.ci]"))?;
        declared
            .check()
            .with_context(|| format!("{package}'s [package.metadata.nurt.ci]"))
    }

    /// The nextest arguments it declares for `part`, if it has that part.
    pub(crate) fn arguments(&self, part: Nextest) -> Option<&[String]> {
        match part {
            Nextest::Certify => self.certify.as_deref(),
            Nextest::Shipped => self.shipped.as_deref(),
            Nextest::Faults => self.faults.as_deref(),
            Nextest::Soak => self.soak.as_deref(),
        }
    }
}

/// A part a package declares as the nextest arguments that select its tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Nextest {
    Certify,
    Shipped,
    Faults,
    Soak,
}

impl Declared {
    fn check(mut self) -> anyhow::Result<Needs> {
        ensure!(!self.platforms.is_empty(), "`platforms` names none");
        let mut platforms = mem::take(&mut self.platforms);
        platforms.sort_unstable();
        platforms.dedup();
        let server = server(
            self.database.take(),
            self.default_major.take(),
            mem::take(&mut self.majors),
        )?;
        self.check_parts()?;
        Ok(Needs {
            platforms,
            server,
            sandbox: self.sandbox,
            inputs: self.inputs,
            certify: self.certify,
            shipped: self.shipped,
            ships: self.ships,
            surfaces: self.surfaces,
            faults: self.faults,
            soak: self.soak,
            coverage: self.coverage,
            mutants: self.mutants,
            properties: self.properties,
            fuzz: self.fuzz,
            owes: self.owes,
        })
    }

    /// Checks the inputs and each part beside the tests.
    fn check_parts(&self) -> anyhow::Result<()> {
        for input in &self.inputs {
            ensure!(
                relative(input),
                "`inputs` names a path not within the repository: {input:?}"
            );
        }
        for (part, arguments) in [
            ("certify", &self.certify),
            ("shipped", &self.shipped),
            ("faults", &self.faults),
            ("soak", &self.soak),
        ] {
            if let Some(arguments) = arguments {
                ensure!(!arguments.is_empty(), "`{part}` names no nextest argument");
                ensure!(
                    arguments.iter().all(|argument| !argument.contains('\n')),
                    "`{part}` has an argument of more than one line"
                );
            }
        }
        ensure!(
            self.shipped.is_none() || self.certify.is_some(),
            "`shipped` is checked in certification's job, and no `certify` is declared"
        );
        ensure!(
            self.shipped.is_none() || !self.ships.is_empty(),
            "`shipped` is declared, and `ships` names no binary the package ships"
        );
        ensure!(
            self.shipped.is_some() || (self.ships.is_empty() && self.surfaces.is_empty()),
            "`ships` and `surfaces` are checked with `shipped`, which is not declared"
        );
        for (part, names) in [("ships", &self.ships), ("surfaces", &self.surfaces)] {
            for named in names {
                ensure!(name(named), "`{part}` holds what is no name: {named:?}");
            }
        }
        self.check_measures()
    }

    /// Checks the floors, the counts and the names of what is measured beside the tests: the
    /// coverage, the properties' cases, the mutants' shards and the fuzz targets.
    fn check_measures(&self) -> anyhow::Result<()> {
        if let Some(floors) = self.coverage {
            ensure!(
                [floors.lines, floors.branches]
                    .iter()
                    .all(|floor| (0.0..=100.0).contains(floor)),
                "`coverage` holds a floor outside 0 to 100"
            );
        }
        ensure!(
            self.properties
                .is_none_or(|properties| properties.server_cases > 0),
            "`properties` has its properties that send cases to a server draw none"
        );
        ensure!(
            self.mutants != Some(0),
            "`mutants` cuts the mutants into no shard"
        );
        for target in &self.fuzz {
            ensure!(
                name(target),
                "`fuzz` names a target that is no target's name: {target:?}"
            );
        }
        Ok(())
    }
}

/// The server `database`, `default` and `majors` declare, where they declare one.
fn server(
    database: Option<String>,
    default: Option<String>,
    majors: Vec<String>,
) -> anyhow::Result<Option<Server>> {
    match (database, default) {
        (Some(database), Some(default)) => {
            ensure!(
                word(&database),
                "`database` is not a lower-case word: {database:?}"
            );
            check_majors(&majors, &default)?;
            Ok(Some(Server {
                database,
                majors,
                default,
            }))
        }
        (None, None) if majors.is_empty() => Ok(None),
        (None, _) => bail!("`majors` and `default-major` name a server's, and no `database`"),
        (Some(_), None) => bail!("`database` is given without a `default-major`"),
    }
}

/// Checks that `majors` are numbers, oldest first, among which is `default`.
fn check_majors(majors: &[String], default: &str) -> anyhow::Result<()> {
    ensure!(
        !majors.is_empty(),
        "`database` is given without the `majors` it supports"
    );
    let mut numbers = Vec::new();
    for major in majors {
        let number: u32 = major
            .parse()
            .ok()
            .filter(|_| major.bytes().all(|byte| byte.is_ascii_digit()))
            .with_context(|| format!("`majors` holds {major:?}, which is not a number"))?;
        numbers.push(number);
    }
    ensure!(
        numbers.windows(2).all(|pair| pair[0] < pair[1]),
        "`majors` are not listed oldest first, each once"
    );
    ensure!(
        majors.iter().any(|major| major == default),
        "`default-major` {default:?} is not among the `majors`"
    );
    Ok(())
}

/// Whether `text` is a lower-case word of letters and digits, as an environment variable's name
/// takes it.
pub(crate) fn word(text: &str) -> bool {
    text.starts_with(|first: char| first.is_ascii_lowercase())
        && text
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
}

/// Whether `text` is the name of a package, an example or a target: lower-case letters, digits,
/// `-` and `_`, as a shell word and a job's name take it.
pub(crate) fn name(text: &str) -> bool {
    !text.is_empty()
        && text
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_')
}

/// Whether `path` names a path within the repository, relative to its root.
fn relative(path: &str) -> bool {
    !path.is_empty()
        && !path.starts_with('/')
        && !path.contains('\\')
        && path.split('/').all(|part| part != ".." && part != ".")
}
