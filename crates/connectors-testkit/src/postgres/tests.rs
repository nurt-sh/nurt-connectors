use std::ffi::OsString;

use super::{as_asked, attached};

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
