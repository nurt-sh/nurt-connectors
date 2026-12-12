#![forbid(unsafe_code)]
//! The example prints what its README shows, run against the testkit's server, and the same when
//! it runs again; the README reaches the server its compose file starts and makes the directory
//! its document names; and no error it prints names a part of the connection.

use std::path::{Path, PathBuf};
use std::process::Output;

use connectors_testkit::{Database, Postgres};
use nurt::Document;
use tokio::process::Command;

/// The variable the program reads its connection string from.
const DSN: &str = "POSTGRES_QUERY_DSN";

/// How the program ends, given `dsn` as its connection string, or none, and the SQLite database
/// at `database`, in a directory of the test's own, in place of its document's.
async fn ended(dsn: Option<&str>, database: &Path) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_postgres-query"));
    command.arg(database).env_remove(DSN);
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

/// What the README's console block runs and shows.
#[derive(Debug, Default)]
struct Shown {
    /// The variables it exports.
    exported: Vec<Variable>,
    /// The directories it makes.
    made: Vec<PathBuf>,
    /// What each run of the program prints, in order.
    runs: Vec<String>,
}

/// The README's console block.
fn shown() -> Shown {
    let readme = read("README.md");
    let block = readme
        .split("```console\n")
        .nth(1)
        .expect("a console block is shown");
    let running = concat!("cargo run -q -p ", env!("CARGO_PKG_NAME"));
    let mut shown = Shown::default();
    for line in block.split("```").next().unwrap_or_default().lines() {
        if let Some(command) = line.strip_prefix("$ ") {
            if command == running {
                shown.runs.push(String::new());
            } else if let Some(variable) = command.strip_prefix("export ") {
                let (name, value) = variable.split_once('=').expect("a variable and its value");
                shown.exported.push((name.to_owned(), value.to_owned()));
            } else if let Some(directory) = command.strip_prefix("mkdir -p ") {
                shown.made.push(PathBuf::from(directory));
            } else {
                assert!(
                    !command.starts_with("cargo"),
                    "it runs no example: {command}"
                );
            }
        } else if let Some(printed) = shown.runs.last_mut() {
            printed.push_str(line);
            printed.push('\n');
        }
    }
    shown
}

/// The connection string of `database`, reached in the clear, as the README reaches the server
/// compose starts, logging in with `password`.
fn dsn(database: &Database, password: &str) -> String {
    format!(
        "postgres://{}:{password}@{}:{}/{}",
        database.user, database.host, database.port, database.name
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
async fn a_full_read_and_two_incremental_ones_print_what_the_readme_shows() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let shown = shown();
    let names: Vec<&str> = shown
        .exported
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();
    assert_eq!(names, [DSN]);
    let [printed] = shown.runs.as_slice() else {
        panic!("the README runs the program once: {:?}", shown.runs);
    };
    // The README names the server compose starts and the database its document names, where the
    // test names the testkit's and one in a directory of its own.
    let dsn = dsn(&database, &database.password);
    let files = tempfile::tempdir().expect("a temporary directory");
    let sqlite = files.path().join("orders.db");
    // A second run makes the table afresh, and its full read replaces what the first left.
    for run in ["the first run", "a second run"] {
        let output = ended(Some(&dsn), &sqlite).await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{run}: {stderr}");
        let stdout = String::from_utf8(output.stdout).expect("the program prints text");
        assert_eq!(&stdout, printed, "{run}");
    }
}

#[test]
fn the_readme_reaches_the_server_compose_starts() {
    let compose = read("compose.yaml");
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
    assert_eq!(shown().exported, [(DSN.to_owned(), expected)]);
}

#[test]
fn the_readme_makes_the_directory_the_document_writes_in() {
    let document = Document::from_text(&read("nurt.yaml"), "nurt.yaml").expect("the document");
    let destination = &document.destination;
    let path = destination.config["path"]
        .as_str()
        .expect("the destination names its database by a path");
    let directory = Path::new(path).parent().expect("the database's directory");
    assert_eq!(destination.access.write, [directory]);
    assert_eq!(shown().made, [directory]);
}

#[tokio::test]
async fn a_run_without_a_connection_string_exits_1() {
    let files = tempfile::tempdir().expect("a temporary directory");
    let output = ended(None, &files.path().join("orders.db")).await;
    assert_eq!(output.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&output.stderr).contains(DSN));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_login_names_no_part_of_the_connection() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    // A password a URL holds as it is, so the login reaches the server and is refused there.
    let password = "wrong-password-7c2e";
    let files = tempfile::tempdir().expect("a temporary directory");
    let output = ended(
        Some(&dsn(&database, password)),
        &files.path().join("orders.db"),
    )
    .await;
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("28P01"), "{stderr}");
    for part in [&database.user, password, &database.name] {
        assert!(!stderr.contains(part), "{stderr}");
    }
}
