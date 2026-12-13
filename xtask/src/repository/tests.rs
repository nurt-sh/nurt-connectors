use std::fs;

use super::{ExampleKind, FuzzTarget, HARNESS, Repository, cli_examples, fuzz_options, inputs};
use crate::needs::Properties;
use crate::testing::{fuzz_target, repository};

/// The repository this crate is in, as the plan reads it.
fn this_one() -> Repository {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap();
    Repository::load(root).unwrap()
}

#[test]
fn every_package_of_the_workspace_declares_its_needs() {
    let repository = this_one();
    for name in ["connectors-testkit", "nurt-connector-postgres", "xtask"] {
        assert!(repository.package(name).is_some(), "{name}: {repository:?}");
    }
    let postgres = repository.named("postgres").unwrap();
    assert_eq!(postgres.dir, "crates/nurt-connector-postgres/");
    assert_eq!(
        postgres.uses,
        ["connectors-testkit"],
        "the testkit, as a dev-dependency"
    );
    assert!(postgres.library);
    let mut benches: Vec<(&str, &[String])> = postgres
        .benches
        .iter()
        .map(|bench| (bench.name.as_str(), bench.features.as_slice()))
        .collect();
    benches.sort_unstable();
    let bench = ["bench".to_owned()];
    assert_eq!(
        benches,
        [("destination", &bench[..]), ("source", &bench[..])]
    );
    assert!(!repository.package("xtask").unwrap().library);
    // Postgres's tests draw cases, through proptest; the testkit's and this tool's draw none.
    assert!(postgres.properties);
    for name in ["connectors-testkit", "xtask"] {
        assert!(!repository.package(name).unwrap().properties, "{name}");
    }
}

#[test]
fn the_examples_and_the_fuzz_targets_are_each_their_connector_s() {
    let repository = this_one();
    for (name, dir) in [
        ("postgres-load", "examples/postgres/load/"),
        ("postgres-query", "examples/postgres/query/"),
    ] {
        let example = repository.example(name).unwrap();
        assert_eq!(
            (example.dir.as_str(), example.kind),
            (dir, ExampleKind::Cli)
        );
        assert_eq!(
            example.uses,
            ["nurt-connector-postgres"],
            "its shipped binary"
        );
        assert_eq!(repository.server_of(example).unwrap().database, "postgres");
    }
    let embedding = repository.example("postgres-embedded").unwrap();
    assert_eq!(embedding.dir, "examples/rust/postgres-embedded/");
    assert_eq!(embedding.kind, ExampleKind::Rust);
    assert_eq!(embedding.package, "nurt-connector-postgres");
    assert!(
        repository
            .examples
            .iter()
            .all(|example| example.dir != HARNESS),
        "the harness runs examples and is none"
    );
    // Each target is the package's its connector's directory names, whichever connector it is.
    for target in &repository.fuzz_targets {
        let (connector, _) = target.name.split_once('_').unwrap();
        let owner = repository
            .fuzzed_by(&target.name)
            .map(|package| package.name.as_str());
        let named = repository
            .named(connector)
            .map(|package| package.name.as_str());
        assert_eq!(owner, named, "{target:?}");
        assert!(
            target
                .path
                .starts_with(&format!("fuzz/fuzz_targets/{connector}/")),
            "{target:?}"
        );
    }
    for target in ["postgres_copy_decode", "postgres_config", "postgres_login"] {
        let owner = repository
            .fuzzed_by(target)
            .map(|package| package.name.as_str());
        assert_eq!(owner, Some("nurt-connector-postgres"), "{target}");
    }
    for options in ["copy_decode", "login"] {
        let options = format!("fuzz/fuzz_targets/postgres/{options}.options");
        assert!(repository.fuzz_options.contains(&options), "{options}");
    }
    assert!(repository.python.is_empty());
}

#[test]
fn a_fuzz_target_declared_by_no_package_or_by_two_is_refused() {
    let mut undeclared = repository();
    undeclared.fuzz_targets.push(fuzz_target("delta", "decode"));
    let refused = undeclared.check().unwrap_err().to_string();
    assert!(
        refused.contains("delta_decode is declared by 0 packages"),
        "{refused}"
    );
    let mut twice = repository();
    twice.packages[2].needs.fuzz.push("alpha_decode".to_owned());
    assert!(
        twice
            .check()
            .unwrap_err()
            .to_string()
            .contains("declared by 2 packages")
    );
    let mut missing = repository();
    missing.packages[2]
        .needs
        .fuzz
        .push("beta_config".to_owned());
    assert!(
        missing
            .check()
            .unwrap_err()
            .to_string()
            .contains("does not have")
    );
}

#[test]
fn a_fuzz_target_is_its_connector_s_by_its_name_and_its_directory() {
    let refused = |moved: FuzzTarget| {
        let mut moved_out = repository();
        moved_out.fuzz_targets[2] = moved;
        moved_out.check().unwrap_err().to_string()
    };
    // Beta's beta_decode in alpha's directory, flat, or as a module's file; then a target of
    // beta's named after gamma, in gamma's directory.
    for path in [
        "fuzz/fuzz_targets/alpha/decode.rs",
        "fuzz/fuzz_targets/beta_decode.rs",
        "fuzz/fuzz_targets/beta/decode/main.rs",
    ] {
        let error = refused(FuzzTarget {
            name: "beta_decode".to_owned(),
            path: path.to_owned(),
        });
        assert!(
            error.contains("where a target <connector>_<name> is"),
            "{path}: {error}"
        );
    }
    let mut renamed = repository();
    renamed.packages[2].needs.fuzz = vec!["gamma_decode".to_owned()];
    renamed.fuzz_targets[2] = fuzz_target("gamma", "decode");
    let error = renamed.check().unwrap_err().to_string();
    assert!(
        error.contains("which does not name nurt-connector-beta"),
        "{error}"
    );
}

#[test]
fn a_fuzz_target_s_options_lie_beside_its_file() {
    repository().check().unwrap();
    // Options of a target that is not there, beside no file, in no connector's directory, and in
    // a directory of their target's name.
    for options in [
        "fuzz/fuzz_targets/alpha/missing.options",
        "fuzz/fuzz_targets/alpha_decode.options",
        "fuzz/fuzz_targets/alpha/decode/main.options",
    ] {
        let mut stray = repository();
        stray.fuzz_options.push(options.to_owned());
        let refused = stray.check().unwrap_err().to_string();
        assert!(
            refused.contains(&format!(
                "{options} holds the libFuzzer options of no fuzz target"
            )),
            "{refused}"
        );
    }
}

#[test]
fn every_file_of_options_below_the_targets_is_found_at_any_depth() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    assert!(
        fuzz_options(root).unwrap().is_empty(),
        "no fuzzing workspace"
    );
    let targets = root.join("fuzz/fuzz_targets");
    fs::create_dir_all(targets.join("alpha/decode/deep")).unwrap();
    for file in [
        "alpha/decode.rs",
        "alpha/decode.options",
        "alpha/decode/deep/stray.options",
        "stray.options",
        "alpha/notes.txt",
    ] {
        fs::write(targets.join(file), "-max_len=64\n").unwrap();
    }
    assert_eq!(
        fuzz_options(root).unwrap(),
        [
            "fuzz/fuzz_targets/alpha/decode.options",
            "fuzz/fuzz_targets/alpha/decode/deep/stray.options",
            "fuzz/fuzz_targets/stray.options",
        ]
    );
}

#[test]
fn how_properties_draw_is_declared_only_by_a_package_whose_tests_have_them() {
    repository().check().unwrap();
    let mut beta = repository();
    beta.packages[2].needs.properties = Some(Properties { server_cases: 100 });
    let refused = beta.check().unwrap_err().to_string();
    assert!(
        refused.contains("nurt-connector-beta declares how its properties draw"),
        "{refused}"
    );
}

#[test]
fn an_example_whose_packages_start_two_databases_is_refused() {
    let mut mixed = repository();
    mixed.examples[0]
        .uses
        .push("nurt-connector-beta".to_owned());
    let refused = mixed.check().unwrap_err().to_string();
    assert!(refused.contains("start different databases"), "{refused}");
}

#[test]
fn a_cli_example_is_a_directory_of_its_connector_s_that_holds_a_document() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let packages = repository().packages;
    for path in ["examples/alpha/load", "examples/rust/alpha-embedded"] {
        fs::create_dir_all(root.join(path)).unwrap();
    }
    fs::write(root.join("examples/alpha/load/nurt.yaml"), "version: 1\n").unwrap();
    fs::write(root.join("examples/README.md"), "The index.\n").unwrap();
    let found = cli_examples(root, &packages).unwrap();
    let found: Vec<(&str, &str, &str)> = found
        .iter()
        .map(|example| {
            (
                example.name.as_str(),
                example.dir.as_str(),
                example.package.as_str(),
            )
        })
        .collect();
    assert_eq!(
        found,
        [("alpha-load", "examples/alpha/load/", "nurt-connector-alpha")]
    );
    fs::create_dir_all(root.join("examples/alpha/draft")).unwrap();
    let undocumented = cli_examples(root, &packages).unwrap_err().to_string();
    assert!(
        undocumented.contains("holds no nurt.yaml"),
        "{undocumented}"
    );
    fs::remove_dir(root.join("examples/alpha/draft")).unwrap();
    fs::create_dir_all(root.join("examples/delta/load")).unwrap();
    let unknown = cli_examples(root, &packages).unwrap_err().to_string();
    assert!(unknown.contains("names no package"), "{unknown}");
}

#[test]
fn two_examples_of_one_name_are_refused() {
    let mut twice = repository();
    twice.examples[1].name = "alpha-load".to_owned();
    let refused = twice.check().unwrap_err().to_string();
    assert!(refused.contains("two examples are named"), "{refused}");
}

#[test]
fn a_name_unfit_for_a_shell_is_refused() {
    let mut named = repository();
    named.examples[1].name = "gamma copy".to_owned();
    assert!(named.check().is_err());
}

#[test]
fn an_input_is_a_path_the_repository_has_a_directory_s_ending_in_a_slash() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::create_dir_all(root.join("docs/connectors/alpha/perf")).unwrap();
    let paper = "docs/connectors/alpha/perf/destination.md";
    fs::write(root.join(paper), "Figures.\n").unwrap();
    let declared: Vec<String> = ["docs/connectors/alpha", "docs/connectors/alpha/", paper]
        .map(str::to_owned)
        .to_vec();
    assert_eq!(
        inputs(root, "nurt-connector-alpha", &declared).unwrap(),
        ["docs/connectors/alpha/", "docs/connectors/alpha/", paper]
    );
    let missing = ["docs/connectors/beta/".to_owned()];
    let refused = inputs(root, "nurt-connector-alpha", &missing).unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("which the repository does not have"),
        "{refused}"
    );
}
