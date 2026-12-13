//! The jobs a run needs for what a change reaches: each package's tests on the systems and at the
//! majors it declares, its certification, coverage, benches and examples, its fuzz targets built
//! and run over their seeds, and each night its faults, soak, properties at many cases, fuzz
//! targets and mutants, and the mutants of its change since the last green night; and the compile
//! checks of each system.

#[cfg(test)]
mod tests;
mod text;

use std::cmp::Reverse;

use anyhow::ensure;
use clap::ValueEnum;
use serde::{Serialize, Serializer, ser};

use crate::affected::Affected;
use crate::needs::{Platform, Server};
use crate::repository::{Example, ExampleKind, Package, Repository};

pub(crate) use text::render;

/// The run a plan is for, which sets the majors each job takes and the parts that run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Event {
    /// A pull request: the oldest and newest majors on Linux, the default elsewhere.
    PullRequest,
    /// A push to `main`: the default major.
    Main,
    /// The nightly run: every major on Linux, and the parts that take hours.
    Nightly,
}

/// The most packages one compile job checks: a system's are cut into jobs of this many.
const COMPILE_CHUNK: usize = 20;

/// The jobs of a run, each list a matrix; an empty list runs no job.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub(crate) struct Plan {
    /// Clippy, rustdoc and cargo-hack over the packages reached, a job a system for each
    /// [`COMPILE_CHUNK`] of them.
    pub(crate) compile: Vec<Compile>,
    /// Each package reached, or whose examples are, with the jobs it runs.
    pub(crate) packages: Vec<Jobs>,
}

/// The compile checks of one system over some of the packages reached.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Compile {
    pub(crate) platform: &'static str,
    pub(crate) runner: &'static str,
    /// The packages checked, separated by spaces.
    pub(crate) packages: String,
    /// Which of the system's jobs this is, as `1 of 3`.
    pub(crate) chunk: String,
    /// Whether the job saves the system's cache of compile checks, which the first does.
    pub(crate) save: bool,
}

/// The jobs of one package, each a list of the rows of its matrix, written as the text of its JSON:
/// the workflow hands each on, as it is, as an input of `package.yml`, which reads an empty one as
/// `[]`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Jobs {
    pub(crate) package: String,
    #[serde(serialize_with = "as_text")]
    pub(crate) test: Vec<Row>,
    /// Certification, and the check of the shipped binary where the row says so.
    #[serde(serialize_with = "as_text")]
    pub(crate) certify: Vec<Row>,
    #[serde(serialize_with = "as_text")]
    pub(crate) coverage: Vec<Row>,
    #[serde(serialize_with = "as_text")]
    pub(crate) bench: Vec<Row>,
    #[serde(serialize_with = "as_text")]
    pub(crate) faults: Vec<Row>,
    #[serde(serialize_with = "as_text")]
    pub(crate) soak: Vec<Row>,
    /// Its tests with each property drawing many more cases than a run of them draws.
    #[serde(serialize_with = "as_text")]
    pub(crate) properties: Vec<Row>,
    /// Its fuzz targets reached, each fuzzed for twenty minutes, each night.
    #[serde(serialize_with = "as_text")]
    pub(crate) fuzz: Vec<Target>,
    /// Its fuzz targets reached, built and run once over their seeds in one job, on a pull
    /// request and on `main`.
    #[serde(rename = "fuzz-check", serialize_with = "as_text")]
    pub(crate) fuzz_check: Vec<FuzzCheck>,
    #[serde(serialize_with = "as_text")]
    pub(crate) mutants: Vec<MutantShard>,
    /// The mutants of the change to its own code since the last green night, each night.
    #[serde(rename = "mutants-diff", serialize_with = "as_text")]
    pub(crate) mutants_diff: Vec<MutantsDiff>,
    /// Its examples reached, the CLI examples of its connector and its Rust examples, at each
    /// major a row.
    #[serde(serialize_with = "as_text")]
    pub(crate) examples: Vec<ExampleRow>,
}

/// Writes `rows` as the text of their JSON.
fn as_text<S: Serializer, T: Serialize>(rows: &[T], serializer: S) -> Result<S::Ok, S::Error> {
    let text = serde_json::to_string(rows).map_err(ser::Error::custom)?;
    serializer.serialize_str(&text)
}

/// Where one job runs, and the server its tests start.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag is a field of a matrix row, which a workflow reads as `matrix.<flag>`"
)]
pub(crate) struct Row {
    pub(crate) platform: &'static str,
    pub(crate) runner: &'static str,
    /// The database its tests start, empty where they start none.
    pub(crate) database: String,
    /// The database's major, empty where they start none.
    pub(crate) major: String,
    /// Whether the job makes the sandbox nurt ships, and a test that needs one fails without it.
    pub(crate) sandbox: bool,
    /// Whether the tests of a server on a tmpfs run.
    pub(crate) tmpfs: bool,
    /// Whether certification's job checks the shipped binary too.
    pub(crate) shipped: bool,
    /// Whether the job saves the cache the jobs of its kind share on its system, which one row
    /// of a run does where it is not a pull request's.
    pub(crate) save: bool,
}

/// One fuzz target, run for twenty minutes from the corpus nightly keeps for it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Target {
    pub(crate) target: String,
}

/// A package's fuzz targets, each built and run once over its seeds, in one job, so that their
/// connector builds once for them all.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct FuzzCheck {
    /// The targets' names, separated by spaces, as `just fuzz-check` takes them.
    pub(crate) targets: String,
}

/// One shard of a package's mutation testing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct MutantShard {
    #[serde(flatten)]
    pub(crate) row: Row,
    pub(crate) shard: u32,
    pub(crate) shards: u32,
}

/// The mutants of a package's change since a commit, `just mutants-diff` against it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct MutantsDiff {
    #[serde(flatten)]
    pub(crate) row: Row,
    /// The commit the change is read against: the last green night's.
    pub(crate) base: String,
}

/// A package's examples, run against its connector's server at one major.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct ExampleRow {
    /// The examples' names, separated by spaces, as `just examples` takes them.
    pub(crate) examples: String,
    #[serde(flatten)]
    pub(crate) row: Row,
}

impl Plan {
    /// The jobs `event` runs for what `affected` holds of `repository`, refusing a change that
    /// reaches a Python connector, which no job runs yet.
    pub(crate) fn new(
        repository: &Repository,
        affected: &Affected,
        event: Event,
    ) -> anyhow::Result<Self> {
        let python: Vec<&str> = (affected.python_paths.iter())
            .chain(affected.python.iter())
            .map(String::as_str)
            .collect();
        ensure!(
            python.is_empty(),
            "the change reaches {}, and no CI covers python/ yet: the first Python connector \
             comes with the workflow that runs its checks (ADR 0007)",
            python.join(", ")
        );
        let mut plan = Self::default();
        let reached = || {
            repository
                .packages
                .iter()
                .filter(|package| affected.packages.contains(&package.name))
        };
        for package in &repository.packages {
            let examples: Vec<&Example> = repository
                .examples
                .iter()
                .filter(|example| {
                    example.package == package.name && affected.examples.contains(&example.name)
                })
                .collect();
            let mut jobs = if affected.packages.contains(&package.name) {
                Jobs::new(package, event)
            } else {
                Jobs::named(&package.name)
            };
            jobs.examples = example_rows(package, &examples, event);
            fuzz_rows(&mut jobs, package, affected, event);
            if jobs != Jobs::named(&package.name) {
                plan.packages.push(jobs);
            }
        }
        if event != Event::PullRequest {
            plan.choose_savers(repository);
        }
        if event == Event::Nightly {
            return Ok(plan);
        }
        for platform in [Platform::Linux, Platform::Macos] {
            let names: Vec<&str> = reached()
                .filter(|package| package.needs.platforms.contains(&platform))
                .map(|package| package.name.as_str())
                .collect();
            let chunks = names.len().div_ceil(COMPILE_CHUNK);
            for (index, chunk) in names.chunks(COMPILE_CHUNK).enumerate() {
                plan.compile.push(Compile {
                    platform: platform.name(),
                    runner: platform.runner(),
                    packages: chunk.join(" "),
                    chunk: format!("{} of {chunks}", index + 1),
                    save: index == 0 && event == Event::Main,
                });
            }
        }
        Ok(plan)
    }

    /// Adds a job of the mutants of its change for each package `changed` holds a path of.
    ///
    /// `changed` are the paths changed since `base`, the last green night's commit. A package that
    /// declares its mutants and whose own directory holds one of them runs its change's mutants
    /// against that commit, at its default major on Linux and in the sandbox where it declares
    /// one. A package whose directory holds no changed path has no mutant in the change, whatever
    /// it is built on, so it runs no such job.
    pub(crate) fn diff_mutants(&mut self, repository: &Repository, changed: &[String], base: &str) {
        for package in &repository.packages {
            let needs = &package.needs;
            let holds = changed.iter().any(|path| path.starts_with(&package.dir));
            if needs.mutants.is_none() || !holds {
                continue;
            }
            let at = needs.server.as_ref().map(|s| (s, s.default.as_str()));
            let diff = MutantsDiff {
                row: Row::new(Platform::Linux, at).sandboxed(needs.sandbox),
                base: base.to_owned(),
            };
            if let Some(jobs) = self.packages.iter_mut().find(|j| j.package == package.name) {
                jobs.mutants_diff.push(diff);
            } else {
                let mut jobs = Jobs::named(&package.name);
                jobs.mutants_diff.push(diff);
                self.packages.push(jobs);
            }
        }
    }

    /// Marks, for each cache the jobs of one kind share on one system, the row that saves it:
    /// the first of the package that the most packages use, which holds what they build alike.
    fn choose_savers(&mut self, repository: &Repository) {
        let dependents = |name: &str| {
            let using = repository.packages.iter();
            using
                .filter(|package| package.uses.iter().any(|used| used == name))
                .count()
        };
        for (cached, platform) in [
            (Cached::Test, Platform::Linux),
            (Cached::Test, Platform::Macos),
            (Cached::Certify, Platform::Linux),
            (Cached::Coverage, Platform::Linux),
        ] {
            let on = |row: &Row| row.platform == platform.name();
            let saver = self
                .packages
                .iter()
                .filter(|jobs| jobs.rows(cached).iter().any(on))
                .max_by_key(|jobs| (dependents(&jobs.package), Reverse(&jobs.package)))
                .map(|jobs| jobs.package.clone());
            let saving = self
                .packages
                .iter_mut()
                .find(|jobs| Some(&jobs.package) == saver.as_ref());
            if let Some(row) =
                saving.and_then(|jobs| jobs.rows_mut(cached).iter_mut().find(|row| on(row)))
            {
                row.save = true;
            }
        }
    }
}

/// A kind of job whose builds the jobs of every package share a cache of on each system.
#[derive(Clone, Copy, Debug)]
enum Cached {
    /// The tests, beside which the benches, faults, soaks and examples read the same cache.
    Test,
    Certify,
    Coverage,
}

impl Jobs {
    fn rows(&self, cached: Cached) -> &[Row] {
        match cached {
            Cached::Test => &self.test,
            Cached::Certify => &self.certify,
            Cached::Coverage => &self.coverage,
        }
    }

    fn rows_mut(&mut self, cached: Cached) -> &mut Vec<Row> {
        match cached {
            Cached::Test => &mut self.test,
            Cached::Certify => &mut self.certify,
            Cached::Coverage => &mut self.coverage,
        }
    }

    fn named(package: &str) -> Self {
        Self {
            package: package.to_owned(),
            ..Self::default()
        }
    }

    fn new(package: &Package, event: Event) -> Self {
        let needs = &package.needs;
        let server = needs.server.as_ref();
        let nightly = event == Event::Nightly;
        let mut jobs = Self::named(&package.name);
        jobs.test = tests(package, event);
        let linux = |at| Row::new(Platform::Linux, at).sandboxed(needs.sandbox);
        let default = server.map(|s| (s, s.default.as_str()));
        if needs.certify.is_some() {
            let shipped = !nightly && needs.shipped.is_some();
            jobs.certify = at_majors(server, event)
                .into_iter()
                .map(|at| Row {
                    shipped,
                    ..linux(at)
                })
                .collect();
        }
        if !nightly {
            if needs.coverage.is_some() {
                jobs.coverage.push(linux(default));
            }
            if !package.benches.is_empty() {
                jobs.bench.push(Row::new(Platform::Linux, default));
            }
            return jobs;
        }
        if needs.faults.is_some() {
            jobs.faults.push(linux(default).on_tmpfs(true));
        }
        if needs.soak.is_some() {
            jobs.soak.push(Row::new(Platform::Linux, default));
        }
        if package.properties {
            jobs.properties.push(linux(default));
        }
        if let Some(shards) = needs.mutants {
            jobs.mutants = (0..shards)
                .map(|shard| MutantShard {
                    row: linux(default),
                    shard,
                    shards,
                })
                .collect();
        }
        jobs
    }
}

/// Fills `jobs` with the fuzz targets of `package` that `affected` holds, whether or not it holds
/// the package, as a change to a target's file or seeds reaches the target alone: each night,
/// each fuzzed for twenty minutes, a job a target; on a pull request and on `main`, all of them
/// built and run once over their seeds in one job.
fn fuzz_rows(jobs: &mut Jobs, package: &Package, affected: &Affected, event: Event) {
    let targets: Vec<&str> = package
        .needs
        .fuzz
        .iter()
        .filter(|target| affected.fuzz.contains(*target))
        .map(String::as_str)
        .collect();
    if event == Event::Nightly {
        jobs.fuzz = targets
            .iter()
            .map(|target| Target {
                target: (*target).to_owned(),
            })
            .collect();
    } else if !targets.is_empty() {
        jobs.fuzz_check.push(FuzzCheck {
            targets: targets.join(" "),
        });
    }
}

/// The rows of `package`'s tests for `event`: on Linux at each major [`at_majors`] names, the
/// newest running the tests of a server on a tmpfs each night, and on macOS at the default.
fn tests(package: &Package, event: Event) -> Vec<Row> {
    let needs = &package.needs;
    let server = needs.server.as_ref();
    let nightly = event == Event::Nightly;
    let mut rows = Vec::new();
    for &platform in &needs.platforms {
        match platform {
            Platform::Linux => {
                rows.extend(at_majors(server, event).into_iter().map(|at| {
                    let row = Row::new(platform, at).sandboxed(needs.sandbox);
                    let newest = at.is_some_and(|(server, major)| major == server.newest());
                    row.on_tmpfs(nightly && newest)
                }));
            }
            // Nightly runs Linux alone, and macOS's runners have no container runtime, so its
            // tests skip each server's and take its default major.
            Platform::Macos if nightly => {}
            Platform::Macos => {
                rows.push(Row::new(platform, server.map(|s| (s, s.default.as_str()))));
            }
        }
    }
    rows
}

/// The rows of `package`'s `examples` reached for `event`: none where none is; else on Linux, at
/// the default major of its server, which the examples' compose files name, on a pull request and
/// on `main`, and at every major it supports each night; in the sandbox where a CLI example is
/// among them, as each spawns its connectors' binaries there.
fn example_rows(package: &Package, examples: &[&Example], event: Event) -> Vec<ExampleRow> {
    if examples.is_empty() {
        return Vec::new();
    }
    let names: Vec<&str> = examples
        .iter()
        .map(|example| example.name.as_str())
        .collect();
    let sandbox = examples
        .iter()
        .any(|example| example.kind == ExampleKind::Cli);
    let server = package.needs.server.as_ref();
    let majors = if event == Event::Nightly {
        at_majors(server, event)
    } else {
        vec![server.map(|server| (server, server.default.as_str()))]
    };
    majors
        .into_iter()
        .map(|at| ExampleRow {
            examples: names.join(" "),
            row: Row::new(Platform::Linux, at).sandboxed(sandbox),
        })
        .collect()
}

/// The server and each major a job on Linux takes for `event`: the oldest and the newest for a
/// pull request, the default for `main`, every one each night; one job without a server where
/// there is none.
fn at_majors(server: Option<&Server>, event: Event) -> Vec<Option<(&Server, &str)>> {
    let Some(server) = server else {
        return vec![None];
    };
    let mut majors: Vec<&str> = match event {
        Event::PullRequest => vec![server.oldest(), server.newest()],
        Event::Main => vec![server.default.as_str()],
        Event::Nightly => server.majors.iter().map(String::as_str).collect(),
    };
    majors.dedup();
    majors
        .into_iter()
        .map(|major| Some((server, major)))
        .collect()
}

impl Row {
    fn new(platform: Platform, at: Option<(&Server, &str)>) -> Self {
        let (database, major) = at.map_or_else(Default::default, |(server, major)| {
            (server.database.clone(), major.to_owned())
        });
        Self {
            platform: platform.name(),
            runner: platform.runner(),
            database,
            major,
            sandbox: false,
            tmpfs: false,
            shipped: false,
            save: false,
        }
    }

    /// The row, making the sandbox where `sandbox` asks and the row runs on Linux.
    fn sandboxed(self, sandbox: bool) -> Self {
        let sandbox = sandbox && self.platform == Platform::Linux.name();
        Self { sandbox, ..self }
    }

    /// The row, running the tests of a server on a tmpfs where `tmpfs` asks and it starts one.
    fn on_tmpfs(self, tmpfs: bool) -> Self {
        let tmpfs = tmpfs && !self.database.is_empty();
        Self { tmpfs, ..self }
    }
}

impl Plan {
    /// The plan as a workflow step writes it to `GITHUB_OUTPUT`: a line a matrix, each its rows
    /// as JSON.
    pub(crate) fn outputs(&self) -> anyhow::Result<String> {
        Ok(format!(
            "compile={}\npackages={}\n",
            serde_json::to_string(&self.compile)?,
            serde_json::to_string(&self.packages)?,
        ))
    }
}
