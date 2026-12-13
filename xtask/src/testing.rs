//! A repository the tests of several modules share, built in code: three connectors, the testkit
//! and this tool, two CLI examples and a Rust one, three fuzz targets, the options of one, and a
//! Python connector.

use crate::needs::{Floors, Needs, Platform, Properties, Server};
use crate::repository::{Bench, Example, ExampleKind, FuzzTarget, Package, Repository};

/// Postgres at the majors the testkit runs.
pub(crate) fn postgres() -> Server {
    Server {
        database: "postgres".to_owned(),
        majors: ["15", "16", "17", "18", "19"].map(str::to_owned).to_vec(),
        default: "18".to_owned(),
    }
}

/// What a package that declares only where it runs needs.
pub(crate) fn bare(platforms: &[Platform]) -> Needs {
    Needs {
        platforms: platforms.to_vec(),
        server: None,
        sandbox: false,
        inputs: Vec::new(),
        certify: None,
        shipped: None,
        ships: Vec::new(),
        surfaces: Vec::new(),
        faults: None,
        soak: None,
        coverage: None,
        mutants: None,
        properties: None,
        fuzz: Vec::new(),
        owes: Vec::new(),
    }
}

fn arguments(filter: &str) -> Vec<String> {
    vec![
        "--test".to_owned(),
        "it".to_owned(),
        "-E".to_owned(),
        filter.to_owned(),
    ]
}

fn package(name: &str, dir: &str, uses: &[&str], needs: Needs) -> Package {
    Package {
        name: name.to_owned(),
        dir: dir.to_owned(),
        uses: uses.iter().map(|used| (*used).to_owned()).collect(),
        benches: Vec::new(),
        library: true,
        properties: false,
        needs,
    }
}

/// Alpha, a Postgres connector with every part, a page of its guide and a perf paper among its
/// inputs, a bench and property tests.
fn alpha() -> Package {
    let needs = Needs {
        server: Some(postgres()),
        sandbox: true,
        inputs: vec![
            "docs/connectors/alpha/types.md".to_owned(),
            "docs/connectors/alpha/perf/destination.md".to_owned(),
        ],
        certify: Some(arguments("test(/^certify::/)")),
        shipped: Some(arguments("test(/^shipped::/)")),
        ships: vec!["nurt-connector-alpha".to_owned()],
        surfaces: vec!["certify".to_owned(), "fuzzing".to_owned()],
        faults: Some(arguments("test(/^faults::/)")),
        soak: Some(arguments("test(/^soak::/)")),
        coverage: Some(Floors {
            lines: 97.0,
            branches: 94.0,
        }),
        mutants: Some(2),
        properties: Some(Properties { server_cases: 1000 }),
        fuzz: vec!["alpha_decode".to_owned(), "alpha_config".to_owned()],
        ..bare(&[Platform::Linux, Platform::Macos])
    };
    let mut alpha = package(
        "nurt-connector-alpha",
        "crates/nurt-connector-alpha/",
        &["connectors-testkit"],
        needs,
    );
    alpha.benches = vec![Bench {
        name: "destination".to_owned(),
        features: vec!["bench".to_owned()],
    }];
    alpha.properties = true;
    alpha
}

/// Beta, a MySQL connector of one major with its tests alone.
fn beta() -> Package {
    let needs = Needs {
        server: Some(Server {
            database: "mysql".to_owned(),
            majors: vec!["8".to_owned()],
            default: "8".to_owned(),
        }),
        fuzz: vec!["beta_decode".to_owned()],
        ..bare(&[Platform::Linux])
    };
    package(
        "nurt-connector-beta",
        "crates/nurt-connector-beta/",
        &["connectors-testkit"],
        needs,
    )
}

/// Alpha and beta, both built on the testkit; gamma, which starts no server and uses no other
/// package; the testkit; and this tool.
pub(crate) fn repository() -> Repository {
    let testkit = Needs {
        server: Some(postgres()),
        faults: Some(arguments("test(=postgres::on_a_tmpfs)")),
        ..bare(&[Platform::Linux, Platform::Macos])
    };
    let gamma = bare(&[Platform::Linux, Platform::Macos]);
    let mut xtask = package("xtask", "xtask/", &[], bare(&[Platform::Linux]));
    xtask.library = false;
    Repository {
        packages: vec![
            package(
                "connectors-testkit",
                "crates/connectors-testkit/",
                &[],
                testkit,
            ),
            alpha(),
            beta(),
            package(
                "nurt-connector-gamma",
                "crates/nurt-connector-gamma/",
                &[],
                gamma,
            ),
            xtask,
        ],
        examples: vec![
            cli_example("alpha", "load"),
            Example {
                name: "alpha-embedded".to_owned(),
                dir: "examples/rust/alpha-embedded/".to_owned(),
                package: "nurt-connector-alpha".to_owned(),
                uses: names(&["connectors-testkit", "nurt-connector-alpha"]),
                kind: ExampleKind::Rust,
            },
            cli_example("gamma", "copy"),
        ],
        fuzz_targets: vec![
            fuzz_target("alpha", "config"),
            fuzz_target("alpha", "decode"),
            fuzz_target("beta", "decode"),
        ],
        fuzz_options: vec!["fuzz/fuzz_targets/alpha/decode.options".to_owned()],
        python: vec!["sheets".to_owned()],
    }
}

/// The fuzz target `<connector>_<name>`, in its connector's directory.
pub(crate) fn fuzz_target(connector: &str, name: &str) -> FuzzTarget {
    FuzzTarget {
        name: format!("{connector}_{name}"),
        path: format!("fuzz/fuzz_targets/{connector}/{name}.rs"),
    }
}

/// The CLI example `<connector>-<example>`, in its connector's directory, run with its shipped
/// binary.
fn cli_example(connector: &str, example: &str) -> Example {
    let package = format!("nurt-connector-{connector}");
    Example {
        name: format!("{connector}-{example}"),
        dir: format!("examples/{connector}/{example}/"),
        uses: vec![package.clone()],
        package,
        kind: ExampleKind::Cli,
    }
}

/// The names `names` as owned strings, for comparing sets and lists.
pub(crate) fn names(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}
