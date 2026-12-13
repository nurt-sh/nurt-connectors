//! A plan as a person reads it: what the change reaches, the jobs it runs, and the recipes that
//! run the same by hand.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use super::{Event, Jobs, Plan, Row};
use crate::affected::Affected;

/// The most paths named as the reasons everything runs.
const SHOWN: usize = 6;

/// `plan` for `affected`, for `event`, under the line `changes` that says what was compared.
pub(crate) fn render(plan: &Plan, affected: &Affected, event: Event, changes: &str) -> String {
    let mut text = format!("{changes}\n");
    reached(&mut text, affected);
    jobs(&mut text, plan, event);
    let recipes = recipes(plan, affected, event);
    if !recipes.is_empty() {
        text.push_str(
            "\nBy hand, each at the major its database's NURT_<DATABASE>_VERSION names:\n",
        );
        for recipe in recipes {
            let _ = writeln!(text, "  {recipe}");
        }
    }
    text
}

/// What `affected` holds, and why everything runs where it does.
fn reached(text: &mut String, affected: &Affected) {
    if affected.everything.is_empty() {
        text.push_str("It reaches what these paths are read by, and every package built on one.\n");
    } else {
        let shown = affected.everything.len().min(SHOWN);
        let mut why = affected.everything[..shown].join(", ");
        if affected.everything.len() > shown {
            let _ = write!(why, " and {} more", affected.everything.len() - shown);
        }
        let _ = writeln!(text, "It runs everything, for {why}.");
    }
    let listed = |set: &BTreeSet<String>| {
        if set.is_empty() {
            "none".to_owned()
        } else {
            set.iter().cloned().collect::<Vec<_>>().join(", ")
        }
    };
    let _ = writeln!(text, "  packages: {}", listed(&affected.packages));
    let _ = writeln!(text, "  examples: {}", listed(&affected.examples));
    let _ = writeln!(text, "  fuzz targets: {}", listed(&affected.fuzz));
    let _ = writeln!(text, "  Python connectors: {}", listed(&affected.python));
}

/// The jobs of `plan`, each with where its rows run.
fn jobs(text: &mut String, plan: &Plan, event: Event) {
    let run = match event {
        Event::PullRequest => "A pull request runs",
        Event::Main => "A push to main runs",
        Event::Nightly => "The nightly run runs",
    };
    let _ = writeln!(
        text,
        "\n{run} these jobs, beside the checks of the whole repository:"
    );
    if plan.compile.is_empty() && plan.packages.is_empty() {
        text.push_str("  none\n");
    }
    for compile in &plan.compile {
        let _ = writeln!(
            text,
            "  compile checks on {}: {}",
            compile.platform, compile.packages
        );
    }
    for jobs in &plan.packages {
        let _ = writeln!(text, "  {}", jobs.package);
        for (job, rows) in [
            ("test", &jobs.test),
            ("certify", &jobs.certify),
            ("coverage", &jobs.coverage),
            ("bench-check", &jobs.bench),
            ("faults", &jobs.faults),
            ("soak", &jobs.soak),
            ("properties", &jobs.properties),
        ] {
            if !rows.is_empty() {
                let rows: Vec<String> = rows.iter().map(describe).collect();
                let _ = writeln!(text, "    {job}: {}", rows.join("; "));
            }
        }
        parts(text, jobs);
    }
}

/// The jobs of one package's fuzz targets, its mutants and its examples, each with where its rows
/// run.
fn parts(text: &mut String, jobs: &Jobs) {
    if !jobs.fuzz.is_empty() {
        let targets: Vec<&str> = jobs.fuzz.iter().map(|t| t.target.as_str()).collect();
        let _ = writeln!(text, "    fuzz: {}", targets.join(", "));
    }
    for check in &jobs.fuzz_check {
        let _ = writeln!(
            text,
            "    fuzz-check, built and run over seeds: {}",
            check.targets
        );
    }
    if let Some(shard) = jobs.mutants.first() {
        let _ = writeln!(
            text,
            "    mutants: {} shards, {}",
            shard.shards,
            describe(&shard.row)
        );
    }
    for diff in &jobs.mutants_diff {
        let _ = writeln!(
            text,
            "    mutants-diff since {}: {}",
            diff.base,
            describe(&diff.row)
        );
    }
    if let Some(first) = jobs.examples.first() {
        let rows: Vec<String> = jobs.examples.iter().map(|row| describe(&row.row)).collect();
        let _ = writeln!(text, "    examples {}: {}", first.examples, rows.join("; "));
    }
}

/// Where `row` runs and what it starts.
fn describe(row: &Row) -> String {
    let mut text = row.platform.to_owned();
    if !row.database.is_empty() {
        let _ = write!(text, ", {} {}", row.database, row.major);
    }
    for (flag, said) in [
        (row.sandbox, "sandbox"),
        (row.tmpfs, "tmpfs"),
        (row.shipped, "shipped"),
        (row.save, "saves the cache"),
    ] {
        if flag {
            let _ = write!(text, ", {said}");
        }
    }
    text
}

/// The recipes that run what `plan` runs, each over the packages it names.
fn recipes(plan: &Plan, affected: &Affected, event: Event) -> Vec<String> {
    let mut recipes = Vec::new();
    let mut each = |recipe: &str, names: Vec<&str>| {
        if !names.is_empty() {
            recipes.push(format!("just {recipe} {}", names.join(" ")));
        }
    };
    let with = |has: fn(&Jobs) -> bool| -> Vec<&str> {
        plan.packages
            .iter()
            .filter(|jobs| has(jobs))
            .map(|jobs| jobs.package.as_str())
            .collect()
    };
    if event != Event::Nightly {
        each(
            "compile-checks",
            affected.packages.iter().map(String::as_str).collect(),
        );
    }
    each("test", with(|jobs| !jobs.test.is_empty()));
    each("certify", with(|jobs| !jobs.certify.is_empty()));
    each(
        "shipped",
        with(|jobs| jobs.certify.iter().any(|row| row.shipped)),
    );
    each("bench-check", with(|jobs| !jobs.bench.is_empty()));
    each("coverage", with(|jobs| !jobs.coverage.is_empty()));
    each("faults", with(|jobs| !jobs.faults.is_empty()));
    each("soak", with(|jobs| !jobs.soak.is_empty()));
    each("properties", with(|jobs| !jobs.properties.is_empty()));
    each(
        "fuzz-check",
        plan.packages
            .iter()
            .flat_map(|jobs| &jobs.fuzz_check)
            .flat_map(|check| check.targets.split(' '))
            .collect(),
    );
    each(
        "examples",
        plan.packages
            .iter()
            .filter_map(|jobs| jobs.examples.first())
            .map(|row| row.examples.as_str())
            .collect(),
    );
    long_recipes(plan, &mut recipes);
    recipes
}

/// Adds to `recipes` those that run what `plan` runs of the long parts of a night: the mutants,
/// whole and of the change since the last green night, and the fuzzing.
fn long_recipes(plan: &Plan, recipes: &mut Vec<String>) {
    for jobs in &plan.packages {
        if !jobs.mutants.is_empty() {
            recipes.push(format!("just mutants {}", jobs.package));
        }
    }
    let diffs: Vec<(&str, &str)> = plan
        .packages
        .iter()
        .filter_map(|jobs| {
            Some((
                jobs.mutants_diff.first()?.base.as_str(),
                jobs.package.as_str(),
            ))
        })
        .collect();
    if let Some((base, _)) = diffs.first() {
        let packages: Vec<&str> = diffs.iter().map(|(_, package)| *package).collect();
        recipes.push(format!("just mutants-diff {base} 4 {}", packages.join(" ")));
    }
    for target in plan.packages.iter().flat_map(|jobs| &jobs.fuzz) {
        recipes.push(format!("just fuzz {} 1200", target.target));
    }
}
