use std::fs;
use std::path::PathBuf;
use std::process::{self, Command};
use std::time::Instant;

use super::arguments::run_arguments;
use super::cleanup::{is_alive, owner_of, sweep_directories, watch};
use super::memory::memory_size;
use super::ready::{Ending, ending};
use super::{
    Container, IMAGES, Launching, NAME_PREFIX, PG_HBA, Purpose, READY_LIMIT, data_directory,
    find_runtime, image, is_port_clash, launch, private_directory, requested_major, run_within,
};
use crate::postgres::{missing, tls, token};

const GIB: u64 = 1 << 30;
const MIB: u64 = 1 << 20;

/// The arguments a container for `purpose` is run with, its memory limit `asked` where that is
/// given; nothing is started.
fn arguments(purpose: Purpose, asked: Option<u64>) -> Vec<String> {
    let container = Container {
        runtime: "docker".into(),
        name: format!("{NAME_PREFIX}1-0123456789abcdef"),
        directory: PathBuf::from("/nonexistent"),
        volume: (purpose == Purpose::Bench).then(|| "a-volume".to_owned()),
    };
    let launching = Launching {
        image: image(18).unwrap(),
        owner: 1,
        purpose,
        settings: purpose.settings(),
        data: data_directory(18),
        memory: purpose.memory(asked).unwrap(),
        cores: None,
    };
    run_arguments(&container, &launching, 5432)
}

/// The value of `flag` in `arguments`, which must name it once, among the runtime's options, before
/// the image and the command that follow `--entrypoint`.
fn option<'a>(arguments: &'a [String], flag: &str) -> &'a str {
    let at: Vec<usize> = (0..arguments.len())
        .filter(|&index| arguments[index] == flag)
        .collect();
    let entrypoint = arguments
        .iter()
        .position(|argument| argument == "--entrypoint")
        .expect("the run names an entrypoint");
    assert!(
        at.len() == 1 && at[0] < entrypoint,
        "{flag} once, before --entrypoint: {arguments:?}"
    );
    &arguments[at[0] + 1]
}

/// The memory limit of a container run with `arguments`, in bytes, which must be its memory and
/// swap limit both, so it has no swap.
fn memory_limit(arguments: &[String]) -> u64 {
    let memory = option(arguments, "--memory");
    assert_eq!(
        option(arguments, "--memory-swap"),
        memory,
        "memory and swap alike, so none is swap: {arguments:?}"
    );
    memory.parse().expect("the limit is a number of bytes")
}

#[test]
fn each_purpose_runs_with_its_memory_limit_and_no_swap() {
    let limits: Vec<u64> = [
        Purpose::Test,
        Purpose::Certificates,
        Purpose::Bench,
        Purpose::Tmpfs { bytes: 40 * MIB },
    ]
    .into_iter()
    .map(|purpose| memory_limit(&arguments(purpose, None)))
    .collect();
    assert_eq!(limits, [4 * GIB, 4 * GIB, 6 * GIB, 4 * GIB + 40 * MIB]);
}

#[test]
fn an_asked_memory_limit_holds_for_every_purpose_with_a_tmpfs_on_top() {
    let limits: Vec<u64> = [
        Purpose::Test,
        Purpose::Certificates,
        Purpose::Bench,
        Purpose::Tmpfs { bytes: 8 * MIB },
    ]
    .into_iter()
    .map(|purpose| memory_limit(&arguments(purpose, Some(8 * GIB))))
    .collect();
    assert_eq!(limits, [8 * GIB, 8 * GIB, 8 * GIB, 8 * GIB + 8 * MIB]);
}

#[test]
fn a_tmpfs_that_takes_the_limit_past_every_size_is_refused() {
    let error = Purpose::Tmpfs { bytes: u64::MAX }
        .memory(None)
        .unwrap_err()
        .to_string();
    assert!(error.contains(&u64::MAX.to_string()), "{error}");
}

#[test]
fn a_memory_size_is_digits_then_kibibytes_mebibytes_or_gibibytes() {
    let sizes: Vec<u64> = ["8g", "512m", "4096k", "1k"]
        .into_iter()
        .map(|text| memory_size(text).unwrap())
        .collect();
    assert_eq!(sizes, [8 * GIB, 512 * MIB, 4 * MIB, 1024]);
}

#[test]
fn a_memory_size_of_any_other_form_is_refused_naming_the_variable() {
    for text in [
        "",
        "8",
        "g",
        "8G",
        "8gb",
        "8gi",
        "8b",
        "8t",
        " 8g",
        "8g ",
        "8 g",
        "+8g",
        "-8g",
        "1.5g",
        "0g",
        "0k",
        "\u{661}g",
        "17179869184g",
        "99999999999999999999k",
    ] {
        let error = memory_size(text).unwrap_err().to_string();
        assert!(
            error.contains("NURT_TEST_POSTGRES_MEMORY") && error.contains(&format!("{text:?}")),
            "{text:?}: {error}"
        );
    }
}

#[test]
fn a_container_killed_at_its_memory_limit_is_told_from_one_that_exited() {
    assert_eq!(
        ending("false 137 true 4294967296"),
        Some(Ending::KilledForMemory {
            code: 137,
            limit: 4 * GIB
        })
    );
    assert_eq!(
        ending("false 1 false 4294967296"),
        Some(Ending::Exited { code: 1 })
    );
    // A container still running is not ended, though a process of it was killed: the server
    // restarts what it lost.
    assert_eq!(ending("true 0 true 4294967296"), None);
    assert_eq!(ending("true 0 false 4294967296"), None);
    assert_eq!(ending("false"), None);
}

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
        memory: Purpose::Test.memory(None).unwrap(),
        cores: None,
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
