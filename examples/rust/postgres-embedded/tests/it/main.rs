#![forbid(unsafe_code)]
//! The example prints what its README shows, run against the testkit's server, and the README
//! reaches the server its compose file starts.

use std::path::Path;
use std::process::Output;

use connectors_testkit::{Database, Postgres};
use tokio::process::Command;

/// The variable the program reads its connection string from.
const DSN: &str = "POSTGRES_EMBEDDED_DSN";

/// How the program ends, given `dsn` as its connection string, or none.
async fn ended(dsn: Option<&str>) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_postgres-embedded"));
    command.env_remove(DSN);
    if let Some(dsn) = dsn {
        command.env(DSN, dsn);
    }
    command.output().await.expect("the program runs")
}

/// The text of the file at `path`, relative to the example.
fn read(path: &str) -> String {
    let example = Path::new(env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(example.join(path)).unwrap_or_else(|error| panic!("{path}: {error}"))
}

/// A variable the README exports: its name and its value.
type Variable = (String, String);

/// The README's console block: the variables it exports, then what each run of the program
/// prints, in order.
fn shown() -> (Vec<Variable>, Vec<String>) {
    let readme = read("README.md");
    let block = readme
        .split("```console\n")
        .nth(1)
        .expect("a console block is shown");
    let running = concat!("cargo run -q -p ", env!("CARGO_PKG_NAME"));
    let mut exported = Vec::new();
    let mut runs: Vec<String> = Vec::new();
    for line in block.split("```").next().unwrap_or_default().lines() {
        if let Some(command) = line.strip_prefix("$ ") {
            if command == running {
                runs.push(String::new());
            } else if let Some(variable) = command.strip_prefix("export ") {
                let (name, value) = variable.split_once('=').expect("a variable and its value");
                exported.push((name.to_owned(), value.to_owned()));
            } else {
                assert!(
                    !command.starts_with("cargo"),
                    "it runs no example: {command}"
                );
            }
        } else if let Some(printed) = runs.last_mut() {
            printed.push_str(line);
            printed.push('\n');
        }
    }
    (exported, runs)
}

/// The connection string of `database`, reached in the clear, as the README reaches the server
/// compose starts.
fn dsn(database: &Database) -> String {
    format!(
        "postgres://{}:{}@{}:{}/{}",
        database.user, database.password, database.host, database.port, database.name
    )
}

/// The value compose gives the server's variable `name`.
fn composed(compose: &str, name: &str) -> String {
    compose
        .lines()
        .find_map(|line| line.trim().strip_prefix(&format!("{name}: ")))
        .unwrap_or_else(|| panic!("compose sets {name}"))
        .to_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_loads_print_what_the_readme_shows() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let (exported, runs) = shown();
    let names: Vec<&str> = exported.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, [DSN]);
    assert_eq!(runs.len(), 2);
    // The README names the server compose starts, where the test names the testkit's.
    let dsn = dsn(&database);
    for printed in runs {
        let output = ended(Some(&dsn)).await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stderr}");
        assert_eq!(String::from_utf8(output.stdout).unwrap(), printed);
    }
}

#[test]
fn the_readme_reaches_the_server_compose_starts() {
    let compose = read("compose.yaml");
    let (exported, _) = shown();
    let port = compose
        .lines()
        .find_map(|line| line.trim().strip_prefix("- \"127.0.0.1:"))
        .and_then(|ports| ports.split_once(':'))
        .map(|(port, _)| port.to_owned())
        .expect("compose publishes the server's port on the loopback");
    let expected = format!(
        "postgres://{}:{}@127.0.0.1:{port}/{}",
        composed(&compose, "POSTGRES_USER"),
        composed(&compose, "POSTGRES_PASSWORD"),
        composed(&compose, "POSTGRES_DB")
    );
    assert_eq!(exported, [(DSN.to_owned(), expected)]);
}

#[tokio::test]
async fn a_load_without_a_connection_string_exits_1() {
    let output = ended(None).await;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains(DSN));
}
