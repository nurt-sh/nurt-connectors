//! The rows of a package's jobs: where each runs, at which majors of its server, in the sandbox
//! or not, and the fuzz targets and examples a change reaches.

use super::{Event, ExampleRow, FuzzCheck, Jobs, Row, Target};
use crate::affected::Affected;
use crate::needs::{Platform, Server};
use crate::repository::{Example, ExampleKind, Package};

/// Fills `jobs` with the fuzz targets of `package` that `affected` holds, whether or not it holds
/// the package, as a change to a target's file or seeds reaches the target alone: each night,
/// each fuzzed for twenty minutes, a job a target; on a pull request and on `main`, all of them
/// built and run once over their seeds in one job.
pub(super) fn fuzz_rows(jobs: &mut Jobs, package: &Package, affected: &Affected, event: Event) {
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
pub(super) fn tests(package: &Package, event: Event) -> Vec<Row> {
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
pub(super) fn example_rows(
    package: &Package,
    examples: &[&Example],
    event: Event,
) -> Vec<ExampleRow> {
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
pub(super) fn at_majors(server: Option<&Server>, event: Event) -> Vec<Option<(&Server, &str)>> {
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
    /// The row of a job on `platform`, of the server and major `at` names, where it names one.
    pub(super) fn new(platform: Platform, at: Option<(&Server, &str)>) -> Self {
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
    pub(super) fn sandboxed(self, sandbox: bool) -> Self {
        let sandbox = sandbox && self.platform == Platform::Linux.name();
        Self { sandbox, ..self }
    }

    /// The row, running the tests of a server on a tmpfs where `tmpfs` asks and it starts one.
    pub(super) fn on_tmpfs(self, tmpfs: bool) -> Self {
        let tmpfs = tmpfs && !self.database.is_empty();
        Self { tmpfs, ..self }
    }
}
