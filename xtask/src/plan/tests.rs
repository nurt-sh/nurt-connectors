use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;

use super::{COMPILE_CHUNK, Event, Jobs, Plan, Row, render};
use crate::affected::Affected;
use crate::needs::Platform;
use crate::testing::{names, repository};

fn plan(changed: &[&str], event: Event) -> Plan {
    let repository = repository();
    Plan::new(
        &repository,
        &Affected::of(&repository, &names(changed)),
        event,
    )
    .unwrap()
}

fn everything(event: Event) -> Plan {
    let repository = repository();
    let mut all = Affected::all(&repository, names(&["every package"]));
    // No CI covers the Python connectors yet, which the plan refuses (below).
    all.python.clear();
    Plan::new(&repository, &all, event).unwrap()
}

fn jobs<'a>(plan: &'a Plan, package: &str) -> &'a Jobs {
    plan.packages
        .iter()
        .find(|jobs| jobs.package == package)
        .unwrap_or_else(|| panic!("{package} runs no job: {plan:?}"))
}

/// Each row as `platform database major`, with its flags.
fn at(rows: &[Row]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            let mut said = vec![row.platform, row.database.as_str(), row.major.as_str()];
            for (flag, name) in [
                (row.sandbox, "sandbox"),
                (row.tmpfs, "tmpfs"),
                (row.shipped, "shipped"),
            ] {
                if flag {
                    said.push(name);
                }
            }
            said.retain(|part| !part.is_empty());
            said.join(" ")
        })
        .collect()
}

/// The fuzz targets each of `jobs`' rows of `fuzz-check` builds and runs over their seeds.
fn checked(jobs: &Jobs) -> Vec<&str> {
    jobs.fuzz_check
        .iter()
        .map(|check| check.targets.as_str())
        .collect()
}

#[test]
fn a_pull_request_tests_the_oldest_and_newest_majors_on_linux_and_the_default_on_macos() {
    let plan = plan(
        &["crates/nurt-connector-alpha/src/lib.rs"],
        Event::PullRequest,
    );
    assert_eq!(plan.packages.len(), 1, "{plan:?}");
    let alpha = jobs(&plan, "nurt-connector-alpha");
    assert_eq!(
        at(&alpha.test),
        [
            "linux postgres 15 sandbox",
            "linux postgres 19 sandbox",
            "macos postgres 18"
        ]
    );
    assert_eq!(
        at(&alpha.certify),
        [
            "linux postgres 15 sandbox shipped",
            "linux postgres 19 sandbox shipped"
        ]
    );
    assert_eq!(at(&alpha.coverage), ["linux postgres 18 sandbox"]);
    assert_eq!(at(&alpha.bench), ["linux postgres 18"]);
    for nightly in [&alpha.faults, &alpha.soak, &alpha.properties] {
        assert!(nightly.is_empty(), "{alpha:?}");
    }
    assert!(
        alpha.fuzz.is_empty() && alpha.mutants.is_empty(),
        "{alpha:?}"
    );
    // Its fuzz targets built and run over their seeds, in one job, so the connector builds once.
    assert_eq!(checked(alpha), ["alpha_decode alpha_config"]);
    assert_eq!(plan.compile.len(), 2);
    assert_eq!(plan.compile[0].packages, "nurt-connector-alpha");
    assert_eq!(plan.compile[1].runner, "macos-15");
    // Its examples at its default major, which their compose files name, in the sandbox the CLI
    // example spawns its binary in.
    assert_eq!(alpha.examples.len(), 1);
    assert_eq!(alpha.examples[0].examples, "alpha-load alpha-embedded");
    assert_eq!(
        at(std::slice::from_ref(&alpha.examples[0].row)),
        ["linux postgres 18 sandbox"]
    );
}

#[test]
fn a_change_to_an_example_alone_runs_its_package_s_examples_alone() {
    let cli = plan(&["examples/alpha/load/README.md"], Event::PullRequest);
    assert!(cli.compile.is_empty(), "{cli:?}");
    let alpha = jobs(&cli, "nurt-connector-alpha");
    assert!(
        alpha.test.is_empty() && alpha.certify.is_empty(),
        "{alpha:?}"
    );
    assert_eq!(alpha.examples[0].examples, "alpha-load");
    let embedding = plan(
        &["examples/rust/alpha-embedded/src/main.rs"],
        Event::PullRequest,
    );
    let rows = &jobs(&embedding, "nurt-connector-alpha").examples;
    assert_eq!(rows[0].examples, "alpha-embedded");
    assert_eq!(
        at(std::slice::from_ref(&rows[0].row)),
        ["linux postgres 18"],
        "an example compiled in spawns no binary, so needs no sandbox"
    );
}

#[test]
fn a_change_to_a_fuzz_target_alone_builds_it_and_runs_its_seeds_alone() {
    for event in [Event::PullRequest, Event::Main] {
        for path in [
            "fuzz/seeds/alpha/decode/header-only",
            "fuzz/fuzz_targets/alpha/decode.options",
        ] {
            let plan = plan(&[path], event);
            assert!(plan.compile.is_empty(), "{path}: {plan:?}");
            assert_eq!(plan.packages.len(), 1, "{path}: {plan:?}");
            let alpha = jobs(&plan, "nurt-connector-alpha");
            assert_eq!(checked(alpha), ["alpha_decode"], "{path}");
            assert!(
                alpha.test.is_empty() && alpha.fuzz.is_empty(),
                "{path}: no test, and no fuzzing for minutes: {alpha:?}"
            );
        }
    }
    // The fuzzing workspace's manifest reaches every target, each package's in one job.
    let workspace = plan(&["fuzz/Cargo.toml"], Event::PullRequest);
    assert_eq!(
        checked(jobs(&workspace, "nurt-connector-alpha")),
        ["alpha_decode alpha_config"]
    );
    assert_eq!(
        checked(jobs(&workspace, "nurt-connector-beta")),
        ["beta_decode"]
    );
    // The outputs name the job as `package.yml` takes it.
    let outputs = workspace.outputs().unwrap();
    assert!(outputs.contains(r#""fuzz-check":"[{"#), "{outputs}");
}

#[test]
fn a_push_to_main_takes_the_default_major() {
    let plan = plan(&["crates/nurt-connector-alpha/src/lib.rs"], Event::Main);
    let alpha = jobs(&plan, "nurt-connector-alpha");
    assert_eq!(
        at(&alpha.test),
        ["linux postgres 18 sandbox", "macos postgres 18"]
    );
    assert_eq!(at(&alpha.certify), ["linux postgres 18 sandbox shipped"]);
}

#[test]
fn a_package_of_one_major_or_none_runs_one_job_a_system() {
    let plan = plan(
        &[
            "crates/nurt-connector-beta/src/lib.rs",
            "crates/nurt-connector-gamma/src/lib.rs",
        ],
        Event::PullRequest,
    );
    assert_eq!(
        at(&jobs(&plan, "nurt-connector-beta").test),
        ["linux mysql 8"]
    );
    let gamma = jobs(&plan, "nurt-connector-gamma");
    assert_eq!(at(&gamma.test), ["linux", "macos"]);
    assert!(gamma.certify.is_empty() && gamma.coverage.is_empty() && gamma.bench.is_empty());
    assert_eq!(
        at(std::slice::from_ref(&gamma.examples[0].row)),
        ["linux sandbox"]
    );
    let linux: Vec<&str> = plan.compile[0].packages.split(' ').collect();
    assert_eq!(linux, ["nurt-connector-beta", "nurt-connector-gamma"]);
    assert_eq!(plan.compile[1].packages, "nurt-connector-gamma");
}

#[test]
fn the_nightly_run_tests_every_major_on_linux_and_runs_the_long_parts() {
    let plan = everything(Event::Nightly);
    assert!(plan.compile.is_empty(), "{plan:?}");
    let alpha = jobs(&plan, "nurt-connector-alpha");
    let examples: Vec<String> = alpha
        .examples
        .iter()
        .map(|row| row.row.major.clone())
        .collect();
    assert_eq!(
        examples,
        ["15", "16", "17", "18", "19"],
        "the examples at every major"
    );
    assert!(alpha.examples.iter().all(|row| row.row.sandbox));
    assert_eq!(
        at(&alpha.test),
        [
            "linux postgres 15 sandbox",
            "linux postgres 16 sandbox",
            "linux postgres 17 sandbox",
            "linux postgres 18 sandbox",
            "linux postgres 19 sandbox tmpfs"
        ]
    );
    // Certification at every major, and no check of the shipped binary, a release build.
    assert_eq!(alpha.certify.len(), 5);
    assert!(alpha.certify.iter().all(|row| !row.shipped && row.sandbox));
    assert!(alpha.coverage.is_empty() && alpha.bench.is_empty());
    assert_eq!(at(&alpha.faults), ["linux postgres 18 sandbox tmpfs"]);
    assert_eq!(at(&alpha.soak), ["linux postgres 18"]);
    // Its properties at many cases, as its tests run, at the default major; beta's tests draw
    // no cases.
    assert_eq!(at(&alpha.properties), ["linux postgres 18 sandbox"]);
    assert!(jobs(&plan, "nurt-connector-beta").properties.is_empty());
    let targets: Vec<&str> = alpha
        .fuzz
        .iter()
        .map(|target| target.target.as_str())
        .collect();
    assert_eq!(targets, ["alpha_decode", "alpha_config"]);
    assert!(alpha.fuzz_check.is_empty(), "{alpha:?}");
    let shards: Vec<(u32, u32)> = alpha.mutants.iter().map(|s| (s.shard, s.shards)).collect();
    assert_eq!(shards, [(0, 2), (1, 2)]);
    assert_eq!(
        at(&jobs(&plan, "connectors-testkit").faults),
        ["linux postgres 18 tmpfs"]
    );
    assert_eq!(at(&jobs(&plan, "xtask").test), ["linux"]);
}

#[test]
fn each_night_a_package_changed_since_the_last_green_night_runs_its_change_s_mutants() {
    let repository = repository();
    let mut plan = everything(Event::Nightly);
    assert!(
        plan.packages
            .iter()
            .all(|jobs| jobs.mutants_diff.is_empty()),
        "no job of the kind where no green night is named"
    );
    // Alpha's code and the testkit's changed, and beta's, which declares no mutants; a document
    // too, which mutates nothing.
    let changed = names(&[
        "crates/nurt-connector-alpha/src/destination.rs",
        "crates/connectors-testkit/src/postgres.rs",
        "crates/nurt-connector-beta/src/lib.rs",
        "docs/blueprint.md",
    ]);
    plan.diff_mutants(&repository, &changed, "0123abc");
    let alpha = jobs(&plan, "nurt-connector-alpha");
    let rows: Vec<Row> = alpha
        .mutants_diff
        .iter()
        .map(|diff| diff.row.clone())
        .collect();
    assert_eq!(at(&rows), ["linux postgres 18 sandbox"]);
    assert_eq!(alpha.mutants_diff[0].base, "0123abc");
    // The testkit and beta declare no mutants; gamma, built on nothing changed, holds no change.
    for package in [
        "connectors-testkit",
        "nurt-connector-beta",
        "nurt-connector-gamma",
    ] {
        assert!(jobs(&plan, package).mutants_diff.is_empty(), "{package}");
    }
    let outputs = plan.outputs().unwrap();
    assert!(outputs.contains(r#""mutants-diff":"[{"#), "{outputs}");
    let all = Affected {
        python: BTreeSet::new(),
        ..Affected::all(&repository, names(&["every package"]))
    };
    let text = render(&plan, &all, Event::Nightly, "No base: every package.");
    for said in [
        "    mutants-diff since 0123abc: linux, postgres 18, sandbox",
        "just mutants-diff 0123abc 4 nurt-connector-alpha",
    ] {
        assert!(text.contains(said), "{said:?} in:\n{text}");
    }
    // A package the night's plan names no job of still runs its change's mutants.
    let mut narrow = Plan::default();
    narrow.diff_mutants(&repository, &changed, "0123abc");
    assert_eq!(narrow.packages.len(), 1, "{narrow:?}");
    assert_eq!(narrow.packages[0].package, "nurt-connector-alpha");
}

#[test]
fn a_change_that_reaches_no_package_runs_no_job() {
    let plan = plan(
        &["docs/adr/0007-a-record.md", "deny.toml"],
        Event::PullRequest,
    );
    assert_eq!(plan, Plan::default());
    assert_eq!(plan.outputs().unwrap(), "compile=[]\npackages=[]\n");
}

#[test]
fn the_outputs_are_a_line_a_matrix_each_its_rows_as_json() {
    let outputs = plan(
        &["crates/nurt-connector-beta/src/lib.rs"],
        Event::PullRequest,
    )
    .outputs()
    .unwrap();
    let lines: Vec<&str> = outputs.lines().collect();
    assert_eq!(lines.len(), 2, "{outputs}");
    let packages = lines[1].strip_prefix("packages=").unwrap();
    let parsed: serde_json::Value = serde_json::from_str(packages).unwrap();
    assert_eq!(parsed[0]["package"], "nurt-connector-beta");
    // Each job's rows are the text of their JSON, which the workflow hands on as it is.
    let test: serde_json::Value =
        serde_json::from_str(parsed[0]["test"].as_str().unwrap()).unwrap();
    assert_eq!(test[0]["runner"], "ubuntu-24.04");
    assert_eq!(test[0]["database"], "mysql");
    assert_eq!(parsed[0]["mutants"], "[]");
}

#[test]
fn the_text_names_what_runs_everything_and_the_recipes_that_run_the_same() {
    let repository = repository();
    let mut all = Affected::all(&repository, names(&["justfile"]));
    all.python.clear();
    let plan = Plan::new(&repository, &all, Event::PullRequest).unwrap();
    let text = render(&plan, &all, Event::PullRequest, "1 path changed.");
    for said in [
        "It runs everything, for justfile.",
        "    certify: linux, postgres 15, sandbox, shipped; linux, postgres 19, sandbox, shipped",
        "just test connectors-testkit nurt-connector-alpha nurt-connector-beta",
        "just shipped nurt-connector-alpha",
        "    examples alpha-load alpha-embedded: linux, postgres 18, sandbox",
        "just examples alpha-load alpha-embedded gamma-copy",
        "    fuzz-check, built and run over seeds: alpha_decode alpha_config",
        "just fuzz-check alpha_decode alpha_config beta_decode",
    ] {
        assert!(text.contains(said), "{said:?} in:\n{text}");
    }
    assert!(
        !text.contains("just fuzz "),
        "no fuzzing for minutes:\n{text}"
    );
    let nightly = everything(Event::Nightly);
    let night = render(&nightly, &all, Event::Nightly, "No base: every package.");
    for said in [
        "    properties: linux, postgres 18, sandbox",
        "just properties nurt-connector-alpha",
        "    fuzz: alpha_decode, alpha_config",
        "just fuzz beta_decode 1200",
    ] {
        assert!(night.contains(said), "{said:?} in:\n{night}");
    }
    let narrow = Affected::of(&repository, &names(&["docs/blueprint.md"]));
    let none = render(
        &Plan::default(),
        &narrow,
        Event::PullRequest,
        "1 path changed.",
    );
    assert!(
        none.contains("these jobs, beside the checks of the whole repository:\n  none"),
        "{none}"
    );
}

#[test]
fn a_change_that_reaches_python_fails_the_plan() {
    let repository = repository();
    for (changed, event) in [
        (
            &["python/sheets/src/sheets/source.py"][..],
            Event::PullRequest,
        ),
        (&["python/uv.lock"][..], Event::Main),
        // Beside a path that runs everything, which runs none of `python/` either.
        (
            &["justfile", "python/sheets/README.md"][..],
            Event::PullRequest,
        ),
    ] {
        let affected = Affected::of(&repository, &names(changed));
        let refused = Plan::new(&repository, &affected, event)
            .unwrap_err()
            .to_string();
        let python = changed
            .iter()
            .find(|path| path.starts_with("python/"))
            .unwrap();
        assert!(refused.contains(python), "{refused}");
        assert!(refused.contains("no CI covers python/ yet"), "{refused}");
    }
    // Where no Python connector has a directory yet, a path under `python/` fails it as well.
    let mut none = repository.clone();
    none.python.clear();
    let affected = Affected::of(&none, &names(&["python/pyproject.toml"]));
    assert!(Plan::new(&none, &affected, Event::PullRequest).is_err());
    // Everything reaches every Python connector, which fails the plan too.
    let all = Affected::all(&repository, names(&["justfile"]));
    assert!(Plan::new(&repository, &all, Event::Nightly).is_err());
}

#[test]
fn one_row_saves_each_shared_cache_on_main_that_of_the_package_most_others_use() {
    let saving = |plan: &Plan| -> Vec<String> {
        let mut saving = Vec::new();
        for jobs in &plan.packages {
            for (job, rows) in [
                ("test", &jobs.test),
                ("certify", &jobs.certify),
                ("coverage", &jobs.coverage),
            ] {
                for row in rows.iter().filter(|row| row.save) {
                    saving.push(format!(
                        "{} {job} {} {}",
                        jobs.package, row.platform, row.major
                    ));
                }
            }
        }
        saving
    };
    // The testkit, which alpha and beta use, saves the tests' caches; alpha alone certifies and
    // measures its coverage.
    let main = everything(Event::Main);
    assert_eq!(
        saving(&main),
        [
            "connectors-testkit test linux 18",
            "connectors-testkit test macos 18",
            "nurt-connector-alpha certify linux 18",
            "nurt-connector-alpha coverage linux 18"
        ]
    );
    let compile: Vec<bool> = main.compile.iter().map(|compile| compile.save).collect();
    assert_eq!(compile, [true, true]);
    // A pull request saves none.
    let pull_request = everything(Event::PullRequest);
    assert!(saving(&pull_request).is_empty());
    assert!(pull_request.compile.iter().all(|compile| !compile.save));
    // Nightly saves where its rows run, the oldest major first.
    assert!(
        saving(&everything(Event::Nightly))
            .contains(&"connectors-testkit test linux 15".to_owned())
    );
}

#[test]
fn a_system_s_compile_checks_are_cut_into_jobs_of_twenty_packages() {
    let mut repository = repository();
    let template = repository.packages[3].clone();
    for index in 0..40 {
        let mut package = template.clone();
        package.name = format!("nurt-connector-n{index:02}");
        package.dir = format!("crates/{}/", package.name);
        repository.packages.push(package);
    }
    let all = Affected {
        python: BTreeSet::new(),
        ..Affected::all(&repository, names(&["justfile"]))
    };
    let plan = Plan::new(&repository, &all, Event::PullRequest).unwrap();
    let linux: Vec<(&str, usize)> = plan
        .compile
        .iter()
        .filter(|compile| compile.platform == Platform::Linux.name())
        .map(|compile| (compile.chunk.as_str(), compile.packages.split(' ').count()))
        .collect();
    assert_eq!(
        linux,
        [
            ("1 of 3", COMPILE_CHUNK),
            ("2 of 3", COMPILE_CHUNK),
            ("3 of 3", 5)
        ]
    );
}

/// What `.github/required.sh` exits with for the results `changed` makes of a run in which every
/// job passed and the plan named rows of each.
fn required(event: &str, changed: &[(&str, &str)]) -> i32 {
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/required.sh");
    let mut command = Command::new("bash");
    command
        .arg(script)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap());
    command.env("EVENT", event);
    for name in ["PLAN", "LINT", "PINS", "COMMITS", "COMPILE", "PACKAGES"] {
        command.env(name, "success");
    }
    for name in ["COMPILE_PLANNED", "PACKAGES_PLANNED"] {
        command.env(name, "true");
    }
    for (name, value) in changed {
        command.env(name, value);
    }
    command.output().unwrap().status.code().unwrap()
}

#[test]
fn the_required_check_passes_exactly_where_each_job_the_plan_named_passed() {
    let pull = "pull_request";
    assert_eq!(required(pull, &[]), 0);
    for (event, changed, code) in [
        // A job the plan named no rows of is skipped, and a push runs no commits' check.
        (
            pull,
            &[("COMPILE", "skipped"), ("COMPILE_PLANNED", "false")][..],
            0,
        ),
        ("push", &[("COMMITS", "skipped")][..], 0),
        (pull, &[("PACKAGES", "failure")][..], 1),
        (pull, &[("PACKAGES", "cancelled")][..], 1),
        (pull, &[("COMPILE", "skipped")][..], 1),
        (pull, &[("LINT", "failure")][..], 1),
        (pull, &[("PINS", "cancelled")][..], 1),
        (pull, &[("COMMITS", "skipped")][..], 1),
        // A failed plan names nothing, which GitHub reads as rows named: each skip fails.
        (
            pull,
            &[
                ("PLAN", "failure"),
                ("COMPILE", "skipped"),
                ("PACKAGES", "skipped"),
            ][..],
            1,
        ),
    ] {
        assert_eq!(required(event, changed), code, "{event} {changed:?}");
    }
}
