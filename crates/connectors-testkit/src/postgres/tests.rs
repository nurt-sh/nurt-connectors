use std::ffi::OsString;

use super::error::{left_out, quoted, told};
use super::{Postgres, as_asked, attached, connect, token};

#[test]
fn a_statement_s_quoted_names_and_strings_are_found() {
    let statement = "CREATE ROLE \"nurt_a\" LOGIN PASSWORD 'secret' IN ROLE \"nurt_b\"";
    assert_eq!(quoted(statement), ["nurt_a", "secret", "nurt_b"]);
    assert!(quoted("CHECKPOINT").is_empty());
    assert!(quoted("an \"unended name").is_empty());
}

#[test]
fn a_connection_s_parts_are_left_out_its_port_only_as_a_whole_number() {
    let parts = ["db.example", "5432", "admin", "secret"].map(str::to_owned);
    let said = "connection to server at \"db.example\" (10.0.0.5), port 5432 failed: \
                password for \"admin\" refused after 15432 ms, 54321 tries, 5432";
    assert_eq!(
        left_out(said.to_owned(), &parts),
        "connection to server at \"…\" (10.0.0.5), port … failed: \
         password for \"…\" refused after 15432 ms, 54321 tries, …"
    );
    // A role that starts the database's name, and a port inside it, each left out with the
    // name, not before it.
    let parts = ["db.example", "5432", "nurt", "secret", "nurt_ab5432cd"].map(str::to_owned);
    let said = "3D000: database \"nurt_ab5432cd\" does not exist";
    assert_eq!(
        left_out(said.to_owned(), &parts),
        "3D000: database \"…\" does not exist"
    );
}

#[tokio::test]
async fn a_refusal_says_the_server_s_code_and_message_without_naming_the_connection() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let missing = format!("nurt_{}", token());
    let Err(error) = connect(&postgres.target, &missing).await else {
        panic!("a database that does not exist is reached");
    };
    let said = told(&error, &postgres.target.parts(&missing));
    assert!(said.starts_with("3D000: "), "{said}");
    assert!(said.contains('…'), "{said}");
    for part in postgres.target.parts(&missing) {
        assert!(!said.contains(&part), "{part}: {said}");
    }
}

#[test]
fn a_server_of_another_major_than_asked_is_refused_naming_both() {
    as_asked(18, 18).expect("the major asked for");
    let error = as_asked(19, 18).unwrap_err().to_string();
    assert!(error.contains("for Postgres 19"), "{error}");
    assert!(error.contains("is Postgres 18"), "{error}");
}

#[test]
fn a_url_without_its_ca_is_refused_and_says_so() {
    let error = attached("postgres://u:p@localhost:5432/postgres", None)
        .unwrap_err()
        .to_string();
    assert!(error.contains("NURT_TEST_POSTGRES_CA"), "{error}");
}

#[test]
fn a_ca_that_is_no_file_is_refused() {
    let error = attached(
        "postgres://u:p@localhost:5432/postgres",
        Some(OsString::from("/nonexistent/ca.pem")),
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("/nonexistent/ca.pem"), "{error}");
}

#[test]
fn a_url_gives_its_host_port_and_superuser() {
    let ca = std::env::current_exe().unwrap();
    let target = attached(
        "postgres://admin:secret@db.example:5433/other",
        Some(ca.into()),
    )
    .unwrap();
    assert_eq!(target.host, "db.example");
    assert_eq!(target.port, 5433);
    assert_eq!(
        (
            target.superuser.user.as_str(),
            target.superuser.password.as_str()
        ),
        ("admin", "secret")
    );
}

#[test]
fn a_url_that_leaves_its_port_out_means_5432() {
    let ca = std::env::current_exe().unwrap();
    let target = attached("postgres://admin:secret@db.example/other", Some(ca.into())).unwrap();
    assert_eq!(target.port, 5432);
}
