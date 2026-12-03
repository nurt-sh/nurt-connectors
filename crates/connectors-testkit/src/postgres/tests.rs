use std::ffi::OsString;

use super::{IMAGES, attached, image, is_port_clash};

#[test]
fn a_url_without_its_ca_is_refused_and_says_so() {
    let error = attached("postgres://u:p@localhost:5432/postgres", None).unwrap_err();
    assert!(error.contains("NURT_TEST_POSTGRES_CA"), "{error}");
}

#[test]
fn a_ca_that_is_no_file_is_refused() {
    let error = attached(
        "postgres://u:p@localhost:5432/postgres",
        Some(OsString::from("/nonexistent/ca.pem")),
    )
    .unwrap_err();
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

#[test]
fn an_image_is_pinned_by_digest() {
    for (major, digest) in IMAGES {
        let reference = image(*major).unwrap();
        assert_eq!(
            reference,
            format!("docker.io/library/postgres:{major}@{digest}")
        );
        assert_eq!(digest.len(), "sha256:".len() + 64, "{digest}");
    }
}

#[test]
fn a_major_without_an_image_names_those_there_are() {
    let error = image(7).unwrap_err();
    assert!(error.contains("15, 16, 17, 18, 19"), "{error}");
}

#[test]
fn only_a_port_clash_is_tried_again() {
    assert!(is_port_clash(
        "Bind for 127.0.0.1:5432 failed: port is already allocated"
    ));
    assert!(!is_port_clash("pull access denied"));
}
