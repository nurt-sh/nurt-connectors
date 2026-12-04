use super::cleanup::{is_alive, owner_of};
use super::{IMAGES, image, is_port_clash, run_within};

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
    let error = image(7).unwrap_err().to_string();
    assert!(error.contains("15, 16, 17, 18, 19"), "{error}");
}

#[test]
fn only_a_port_clash_is_tried_again() {
    assert!(is_port_clash(
        "Bind for 127.0.0.1:5432 failed: port is already allocated"
    ));
    assert!(!is_port_clash("pull access denied"));
}

#[test]
fn a_container_name_says_its_owner() {
    assert_eq!(
        owner_of("nurt-connectors-testkit-4242-0123456789abcdef"),
        Some(4242)
    );
    assert_eq!(owner_of("nurt-connectors-testkit-oops-1"), None);
    assert_eq!(owner_of("somebody-elses-4242-1"), None);
}

#[tokio::test]
async fn a_running_process_is_alive_and_an_ended_one_is_not() {
    assert!(is_alive(std::process::id()).await);
    let mut child = std::process::Command::new("true").spawn().unwrap();
    let pid = child.id();
    child.wait().unwrap();
    assert!(!is_alive(pid).await);
}

#[tokio::test]
async fn a_command_that_does_not_end_is_reported() {
    let error = run_within(
        std::ffi::OsStr::new("sleep"),
        &["30"],
        std::time::Duration::from_millis(200),
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(error.contains("no end"), "{error}");
}
