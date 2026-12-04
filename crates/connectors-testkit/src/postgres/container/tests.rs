use std::fs;
use std::process::{self, Command};
use std::time::Instant;

use super::cleanup::{is_alive, owner_of, sweep_directories, watch};
use super::{
    Container, IMAGES, Launching, NAME_PREFIX, PG_HBA, Purpose, READY_LIMIT, data_directory,
    find_runtime, image, is_port_clash, launch, private_directory, requested_major, run_within,
};
use crate::postgres::{missing, tls, token};

#[tokio::test]
async fn a_container_that_ends_while_it_starts_fails_at_once_saying_why() {
    let runtime = match find_runtime().await {
        Ok(runtime) => runtime,
        Err(failure) => {
            missing(&failure);
            return;
        }
    };
    let directory = private_directory().unwrap();
    let files = tls::write(&directory).unwrap();
    fs::write(directory.join("pg_hba.conf"), PG_HBA).unwrap();
    let owner = process::id();
    let container = Container {
        runtime,
        name: format!("{NAME_PREFIX}{owner}-{}", token()),
        directory,
        volume: None,
    };
    watch(&container, owner).unwrap();
    let major = requested_major().unwrap();
    // A setting the server refuses as it starts, which it says on its standard error.
    let launching = Launching {
        image: image(major).unwrap(),
        owner,
        purpose: Purpose::Test,
        settings: &["max_connections=many"],
        data: data_directory(major),
    };
    let began = Instant::now();
    let launched = launch(&container, &launching, files.ca).await;
    let took = began.elapsed();
    container.remove().await;
    let error = launched.unwrap_err().to_string();
    assert!(error.contains("container ended with code"), "{error}");
    assert!(error.contains("\"max_connections\""), "{error}");
    assert!(took < READY_LIMIT / 3, "it took {took:?}: {error}");
}

#[tokio::test]
async fn the_sweep_removes_the_directories_of_owners_that_are_gone() {
    // A root of the test's own, whose name names no owner.
    let root = std::env::temp_dir().join(format!("connectors-testkit-sweep-{}", token()));
    fs::create_dir(&root).unwrap();
    let mut ended = Command::new("true").spawn().unwrap();
    let gone = ended.id();
    ended.wait().unwrap();
    let mut running = Command::new("sleep").arg("60").spawn().unwrap();
    let named = |owner: u32| root.join(format!("{NAME_PREFIX}{owner}-0123456789abcdef"));
    let (left, living, own) = (named(gone), named(running.id()), named(process::id()));
    for directory in [&left, &living, &own] {
        fs::create_dir(directory).unwrap();
        fs::write(directory.join("ca.pem"), "a CA").unwrap();
    }
    let unnamed = root.join("somebody-elses-1-0123456789abcdef");
    fs::create_dir(&unnamed).unwrap();
    // A file with a gone owner's name, which is no private directory.
    let file = root.join(format!("{NAME_PREFIX}{gone}-file"));
    fs::write(&file, "kept").unwrap();

    sweep_directories(&root).await;
    running.kill().unwrap();
    running.wait().unwrap();

    let kept: Vec<bool> = [&left, &living, &own, &unnamed, &file]
        .iter()
        .map(|path| path.exists())
        .collect();
    fs::remove_dir_all(&root).unwrap();
    assert_eq!(kept, [false, true, true, true, true]);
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
    assert!(is_alive(process::id()).await);
    let mut child = Command::new("true").spawn().unwrap();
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
