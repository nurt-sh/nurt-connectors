use std::fs;
use std::path::{Path, PathBuf};
use std::process::{self, Command};
use std::time::Instant;

use super::arguments::run_arguments;
use super::cgroup::published;
use super::cleanup::{is_alive, owner_of, sweep_directories, watch};
use super::memory::memory_size;
use super::ready::{State, state};
use super::{
    Container, IMAGES, Launching, NAME_PREFIX, PG_HBA, Place, Purpose, READY_LIMIT, STANDBY_SLOT,
    TMPFS_DIRECTORY, data_directory, find_runtime, image, is_port_clash, launch, private_directory,
    requested_major, run_within,
};
use crate::Postgres;
use crate::postgres::{missing, tls, token};

const GIB: u64 = 1 << 30;
const MIB: u64 = 1 << 20;

/// A container for `purpose`, as `start` names it; nothing is started.
fn container(purpose: Purpose) -> Container {
    Container {
        runtime: "docker".into(),
        name: format!("{NAME_PREFIX}1-0123456789abcdef"),
        directory: PathBuf::from("/nonexistent"),
        volume: (purpose == Purpose::Bench).then(|| "a-volume".to_owned()),
    }
}

/// What a container for `purpose` is started from, its memory limit `asked` where that is given,
/// on every CPU.
fn launching(purpose: Purpose, asked: Option<u64>) -> Launching {
    launching_in(purpose, asked, Place::Alone, 18)
}

/// What a container for `purpose` is started from where `place` puts it, as a server of the major
/// `major`, its memory limit `asked` where that is given, on every CPU.
fn launching_in(purpose: Purpose, asked: Option<u64>, place: Place, major: u32) -> Launching {
    Launching {
        image: image(major).unwrap(),
        owner: 1,
        purpose,
        settings: place.settings(purpose.settings(), major),
        data: data_directory(major),
        memory: purpose.memory(asked).unwrap(),
        cores: None,
        place,
    }
}

/// The arguments a container for `purpose` is run with, its memory limit `asked` where that is
/// given; nothing is started.
fn arguments(purpose: Purpose, asked: Option<u64>) -> Vec<String> {
    run_arguments(&container(purpose), &launching(purpose, asked), 5432)
}

/// The values of each `flag` in `arguments` among the runtime's options, before the image and the
/// command that follow `--entrypoint`, which none may name.
fn options(arguments: &[String], flag: &str) -> Vec<String> {
    let entrypoint = arguments
        .iter()
        .position(|argument| argument == "--entrypoint")
        .expect("the run names an entrypoint");
    let (runtime, command) = arguments.split_at(entrypoint);
    assert!(
        !command.iter().any(|argument| argument == flag),
        "{flag} after --entrypoint: {arguments:?}"
    );
    let at = runtime
        .iter()
        .enumerate()
        .filter(|(_, argument)| *argument == flag);
    at.map(|(index, _)| runtime[index + 1].clone()).collect()
}

/// The value of `flag` in `arguments`, which must name it once, among the runtime's options.
fn option(arguments: &[String], flag: &str) -> String {
    let values = options(arguments, flag);
    assert_eq!(values.len(), 1, "{flag} once: {arguments:?}");
    values[0].clone()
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
    assert_eq!(limits, [6 * GIB, 6 * GIB, 6 * GIB, 6 * GIB + 40 * MIB]);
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
fn shared_memory_is_a_gibibyte_or_a_quarter_of_a_smaller_memory_limit() {
    let shm = |asked| -> u64 {
        option(&arguments(Purpose::Test, asked), "--shm-size")
            .parse()
            .expect("the size is a number of bytes")
    };
    assert_eq!(
        [shm(None), shm(Some(8 * GIB)), shm(Some(2 * GIB))],
        [GIB, GIB, GIB / 2]
    );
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
fn a_process_killed_at_the_memory_limit_is_told_whether_or_not_its_container_ended() {
    let read: Vec<Option<State>> = [
        "false 137 true 4294967296",
        "false 1 false 4294967296",
        // Docker's word on a running container a backend of was killed in, which the server
        // outlives.
        "true 0 true 4294967296",
        "true 0 false 4294967296",
        "maybe 0 false 4294967296",
        "false",
    ]
    .into_iter()
    .map(state)
    .collect();
    let told = |exited, killed_at| Some(State { exited, killed_at });
    assert_eq!(
        read,
        [
            told(Some(137), Some(4 * GIB)),
            told(Some(1), None),
            told(None, Some(4 * GIB)),
            told(None, None),
            None,
            None,
        ]
    );
}

#[test]
fn a_bench_server_runs_on_the_cpus_it_is_given_and_on_every_one_where_none_are() {
    let mut given = launching(Purpose::Bench, None);
    given.cores = Some("4-15".to_owned());
    let on_given = run_arguments(&container(Purpose::Bench), &given, 5432);
    assert_eq!(options(&on_given, "--cpuset-cpus"), ["4-15"]);
    assert_eq!(
        options(&arguments(Purpose::Bench, None), "--cpuset-cpus"),
        [] as [String; 0]
    );
}

#[test]
fn only_a_tmpfs_server_mounts_a_tmpfs_and_only_a_bench_server_keeps_a_volume() {
    let mounts: Vec<(Vec<String>, Vec<String>, bool)> = [
        Purpose::Test,
        Purpose::Certificates,
        Purpose::Bench,
        Purpose::Tmpfs { bytes: 8 * MIB },
    ]
    .into_iter()
    .map(|purpose| {
        let given = arguments(purpose, None);
        let makes_tablespace = given.iter().any(|argument| {
            argument.starts_with(&format!(
                "install -d -m 700 -o postgres -g postgres {TMPFS_DIRECTORY} && "
            ))
        });
        (
            options(&given, "--tmpfs"),
            options(&given, "--volume"),
            makes_tablespace,
        )
    })
    .collect();
    let files = "/nonexistent:/testkit:ro,z".to_owned();
    let data = "a-volume:/var/lib/postgresql".to_owned();
    let tmpfs = "/nurt-tmpfs:size=8388608".to_owned();
    assert_eq!(
        mounts,
        [
            (vec![], vec![files.clone()], false),
            (vec![], vec![files.clone()], false),
            (vec![], vec![files.clone(), data], false),
            (vec![tmpfs], vec![files], true),
        ]
    );
}

/// The pair's places, on the network `pair`, the primary's container named `primary`.
fn pair_places() -> [Place; 2] {
    [
        Place::Primary {
            network: "pair".to_owned(),
        },
        Place::Standby {
            network: "pair".to_owned(),
            primary: "primary".to_owned(),
        },
    ]
}

/// Each of `settings` but those `common` holds too, the place's own.
fn own(settings: Vec<String>, common: &[&str]) -> Vec<String> {
    settings
        .into_iter()
        .filter(|setting| !common.contains(&setting.as_str()))
        .collect()
}

#[test]
fn a_pair_decodes_logically_its_standby_streams_and_from_17_keeps_failover_slots() {
    let common = Purpose::Test.settings();
    let [primary, standby] = pair_places();
    let conninfo = format!(
        "primary_conninfo=host=primary port=5432 user=postgres dbname=postgres \
         application_name={STANDBY_SLOT}"
    );
    let streaming = [
        "wal_level=logical".to_owned(),
        "hot_standby=on".to_owned(),
        "hot_standby_feedback=on".to_owned(),
        conninfo,
        format!("primary_slot_name={STANDBY_SLOT}"),
    ];
    for major in [15, 16] {
        assert_eq!(
            own(primary.settings(common, major), common),
            ["wal_level=logical"]
        );
        assert_eq!(own(standby.settings(common, major), common), streaming);
    }
    for major in [17, 18, 19] {
        assert_eq!(
            own(primary.settings(common, major), common),
            [
                "wal_level=logical".to_owned(),
                format!("synchronized_standby_slots={STANDBY_SLOT}")
            ]
        );
        let mut synchronizing = streaming.to_vec();
        synchronizing.push("sync_replication_slots=on".to_owned());
        assert_eq!(own(standby.settings(common, major), common), synchronizing);
    }
    // The standby's limits are the primary's: each runs with every setting of its purpose.
    for place in pair_places() {
        let settings = place.settings(common, 18);
        assert!(
            common
                .iter()
                .all(|setting| settings.contains(&(*setting).to_owned()))
        );
    }
    assert_eq!(Place::Alone.settings(common, 18), common);
}

#[test]
fn a_pair_runs_on_its_network_and_only_its_standby_copies_its_primary() {
    let run = |place: Place| {
        run_arguments(
            &container(Purpose::Test),
            &launching_in(Purpose::Test, None, place, 18),
            5432,
        )
    };
    let alone = run(Place::Alone);
    assert_eq!(options(&alone, "--network"), [] as [String; 0]);
    assert_eq!(options(&alone, "--env"), ["POSTGRES_PASSWORD"]);
    let [primary, standby] = pair_places().map(run);
    assert_eq!(options(&primary, "--network"), ["pair"]);
    assert_eq!(options(&primary, "--env"), ["POSTGRES_PASSWORD"]);
    assert_eq!(options(&standby, "--network"), ["pair"]);
    assert_eq!(
        options(&standby, "--env"),
        ["POSTGRES_PASSWORD", "PGPASSWORD"]
    );
    let copies = |arguments: &[String]| {
        arguments
            .iter()
            .any(|argument| argument.contains("pg_basebackup --host=primary "))
    };
    assert_eq!(
        [copies(&alone), copies(&primary), copies(&standby)],
        [false, false, true]
    );
    // The password is the runtime's to pass, never an argument.
    assert!(
        standby
            .iter()
            .all(|argument| !argument.contains("password="))
    );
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
        settings: vec!["max_connections=many".to_owned()],
        data: data_directory(major),
        memory: Purpose::Test.memory(None).unwrap(),
        cores: None,
        place: Place::Alone,
    };
    let began = Instant::now();
    let launched = launch(&container, &launching, files.ca, token()).await;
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

#[tokio::test]
async fn a_server_s_memory_is_read_from_its_container_s_cgroup_found_either_way() {
    let Some(postgres) = Postgres::dedicated().await else {
        return;
    };
    // Only a Linux host with cgroup v2 keeps the files a container's memory is read from.
    if !Path::new("/sys/fs/cgroup/cgroup.controllers").is_file() {
        postgres.remove().await;
        return;
    }
    let memory = postgres
        .memory()
        .await
        .expect("the testkit's container has a cgroup that limits its memory");
    let limit = memory
        .limit()
        .unwrap()
        .expect("the testkit limits each server's memory");
    let held = memory.held().unwrap();
    assert!(
        0 < held && held < limit,
        "the server holds some memory, within its limit: {held} of {limit}"
    );
    assert_eq!(memory.events().unwrap().killed, 0, "nothing was killed");
    let database = postgres.database().await;
    assert_eq!(
        published(database.port).await,
        postgres.cgroup().await,
        "the container that publishes the server's port is its own"
    );
    postgres.remove().await;
}
