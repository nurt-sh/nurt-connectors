use super::{Part, arguments, bench, coverage, examples_run, properties, select, ships};
use crate::testing::{names, repository};

fn chosen(part: Part, words: &[&str]) -> (Vec<String>, Vec<String>, usize) {
    let selection = select(&repository(), part, &names(words)).unwrap();
    (selection.names, selection.servers, selection.named)
}

#[test]
fn the_leading_words_that_name_a_package_by_its_name_or_its_connector_s_select_it() {
    let (packages, servers, named) = chosen(
        Part::Test,
        &[
            "alpha",
            "connectors-testkit",
            "beta",
            "--profile",
            "ci",
            "gamma",
        ],
    );
    assert_eq!(
        packages,
        [
            "nurt-connector-alpha",
            "connectors-testkit",
            "nurt-connector-beta"
        ]
    );
    assert_eq!(servers, ["mysql", "postgres"]);
    assert_eq!(named, 3, "the words from `--profile` on go to nextest");
}

#[test]
fn no_package_named_selects_every_one_that_has_the_part() {
    let (every, servers, named) = chosen(Part::Test, &["-E", "test(x)"]);
    assert_eq!(every.len(), 5);
    assert_eq!(servers, ["mysql", "postgres"]);
    assert_eq!(named, 0);
    assert_eq!(chosen(Part::Certify, &[]).0, ["nurt-connector-alpha"]);
    assert_eq!(chosen(Part::Bench, &[]).0, ["nurt-connector-alpha"]);
    assert_eq!(chosen(Part::Coverage, &[]).0, ["nurt-connector-alpha"]);
    assert_eq!(
        chosen(Part::Faults, &["20"]).0,
        ["connectors-testkit", "nurt-connector-alpha"]
    );
    // The packages whose tests draw cases, before the number of cases each property draws.
    assert_eq!(
        chosen(Part::Properties, &["1000"]),
        (names(&["nurt-connector-alpha"]), names(&["postgres"]), 0)
    );
    let refused = select(&repository(), Part::Properties, &names(&["beta"])).unwrap_err();
    assert!(
        refused.to_string().contains("has no properties"),
        "{refused}"
    );
}

#[test]
fn the_compile_checks_and_the_shipped_binary_start_no_server() {
    assert!(chosen(Part::Compile, &[]).1.is_empty());
    assert!(chosen(Part::Shipped, &["alpha"]).1.is_empty());
}

#[test]
fn the_testkit_is_named_by_what_follows_connectors() {
    let (packages, _, named) = chosen(Part::Test, &["testkit", "alpha"]);
    assert_eq!(packages, ["connectors-testkit", "nurt-connector-alpha"]);
    assert_eq!(named, 2);
}

#[test]
fn a_package_named_without_the_part_is_refused() {
    let refused = select(&repository(), Part::Certify, &names(&["beta"])).unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("nurt-connector-beta has no certify"),
        "{refused}"
    );
}

#[test]
fn only_packages_with_a_library_run_doc_tests() {
    let selection = select(&repository(), Part::Test, &names(&["xtask", "gamma"])).unwrap();
    assert_eq!(selection.libraries, ["nurt-connector-gamma"]);
    assert_eq!(
        selection.lines(),
        "xtask nurt-connector-gamma\nnurt-connector-gamma\n\n2\n"
    );
}

#[test]
fn the_examples_are_named_by_their_own_names_and_start_their_connector_s_server() {
    let (examples, servers, named) = chosen(Part::Examples, &["alpha-load", "--no-capture"]);
    assert_eq!(
        (examples, servers, named),
        (names(&["alpha-load"]), names(&["postgres"]), 1)
    );
    let (every, servers, _) = chosen(Part::Examples, &[]);
    assert_eq!(
        (every, servers),
        (
            names(&["alpha-load", "alpha-embedded", "gamma-copy"]),
            names(&["postgres"])
        )
    );
}

#[test]
fn a_connector_s_name_selects_every_example_of_it_once() {
    let (examples, _, named) = chosen(Part::Examples, &["alpha", "alpha-load", "gamma-copy"]);
    assert_eq!(
        (examples, named),
        (names(&["alpha-load", "alpha-embedded", "gamma-copy"]), 3)
    );
    let refused = select(&repository(), Part::Examples, &names(&["beta"])).unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("every example of nurt-connector-alpha (alpha)"),
        "a connector with no example names none: {refused}"
    );
}

#[test]
fn what_just_examples_builds_and_runs_is_printed_a_line_a_kind() {
    let repository = repository();
    let listed = examples_run(&repository, &names(&["alpha-load", "alpha-embedded"])).unwrap();
    assert_eq!(
        listed,
        "alpha-embedded\nalpha-load\nnurt-connector-alpha nurt-connector-alpha\n"
    );
    let unshipped = examples_run(&repository, &names(&["gamma-copy"])).unwrap_err();
    assert!(
        unshipped
            .to_string()
            .contains("declares no binary it ships"),
        "{unshipped}"
    );
    assert!(examples_run(&repository, &names(&["alpha"])).is_err());
}

#[test]
fn a_package_s_declared_arguments_are_printed_one_a_line() {
    let repository = repository();
    assert_eq!(
        arguments(&repository, Part::Faults, "alpha").unwrap(),
        "--test\nit\n-E\ntest(/^faults::/)\n"
    );
    let undeclared = arguments(&repository, Part::Soak, "connectors-testkit").unwrap_err();
    assert!(
        undeclared.to_string().contains("declares no soak"),
        "{undeclared}"
    );
    assert!(arguments(&repository, Part::Test, "alpha").is_err());
}

#[test]
fn coverage_leaves_out_every_other_package_s_files() {
    let repository = repository();
    assert_eq!(
        coverage(&repository, "nurt-connector-alpha").unwrap(),
        "97 94 /crates/connectors-testkit/|/crates/nurt-connector-beta/|/crates/nurt-connector-gamma/|/xtask/\n"
    );
    assert!(coverage(&repository, "beta").is_err());
}

#[test]
fn a_package_s_properties_that_need_a_server_draw_what_it_declares() {
    let mut repository = repository();
    assert_eq!(properties(&repository, "alpha").unwrap(), "1000\n");
    // Each draws its own default where none is declared; beta's tests draw no case.
    repository.packages[1].needs.properties = None;
    assert_eq!(properties(&repository, "alpha").unwrap(), "\n");
    let refused = properties(&repository, "beta").unwrap_err().to_string();
    assert!(refused.contains("has no properties"), "{refused}");
}

#[test]
fn a_word_that_names_nothing_is_refused_with_every_name_a_recipe_takes() {
    for (part, words) in [
        (Part::Test, &["postgrs"][..]),
        (Part::Test, &["alpha", "betta", "--profile", "ci"][..]),
        (Part::Test, &["20"][..]),
        (Part::Examples, &["alpha-loader"][..]),
    ] {
        let refused = select(&repository(), part, &names(words))
            .unwrap_err()
            .to_string();
        assert!(
            refused.contains("of the repository: name one of"),
            "{words:?}: {refused}"
        );
    }
    let refused = select(&repository(), Part::Test, &names(&["postgrs"])).unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("connectors-testkit (testkit), nurt-connector-alpha (alpha)"),
        "{refused}"
    );
    // A flag, and the count of runs the faults and the soak take, go on to the recipe.
    assert_eq!(chosen(Part::Test, &["alpha", "--", "a_test"]).2, 1);
    assert_eq!(chosen(Part::Faults, &["alpha", "5"]).2, 1);
    assert_eq!(chosen(Part::Soak, &["600"]).2, 0);
}

#[test]
fn what_a_package_ships_is_printed_as_the_engine_s_check_takes_it() {
    let repository = repository();
    assert_eq!(
        ships(&repository, "alpha").unwrap(),
        "--package\nnurt-connector-alpha=nurt-connector-alpha\n\
         --surface\nnurt-connector-alpha=certify,fuzzing\n"
    );
    let unshipped = ships(&repository, "beta").unwrap_err();
    assert!(
        format!("{unshipped:#}").contains("declares no shipped"),
        "{unshipped:#}"
    );
    assert!(ships(&repository, "delta").is_err());
}

#[test]
fn a_bench_is_named_by_its_package_and_its_own_name() {
    let repository = repository();
    assert_eq!(
        bench(&repository, "alpha", "destination").unwrap(),
        "bench\n",
        "the features it needs, on one line"
    );
    let refused = |package, named| bench(&repository, package, named).unwrap_err().to_string();
    let other = refused("alpha", "source");
    assert!(
        other.contains("source is no bench of nurt-connector-alpha")
            && other.contains("destination"),
        "{other}"
    );
    let none = refused("beta", "destination");
    assert!(none.contains("nurt-connector-beta has no bench"), "{none}");
    let unknown = refused("delta", "destination");
    assert!(unknown.contains("delta is no package"), "{unknown}");
}
