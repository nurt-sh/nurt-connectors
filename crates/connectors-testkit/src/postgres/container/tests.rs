use super::{IMAGES, image, is_port_clash};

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
