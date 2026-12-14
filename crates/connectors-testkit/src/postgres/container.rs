//! The container a Postgres server of the testkit runs in: finding a runtime, starting it, waiting
//! for the server and removing it, with the named volume a bench server keeps its data on, and
//! the network of its own a pair of servers, or a server a test silences, joins.

use std::env;
use std::ffi::{OsStr, OsString};
use std::fs::{self, DirBuilder};
use std::net::TcpListener;
use std::os::unix::fs::DirBuilderExt as _;
use std::path::PathBuf;
use std::process::{self, Stdio};
use std::time::Duration;

use tokio::process::Command;
use tokio::time;

use self::arguments::run_arguments;
use self::cleanup::{sweep, watch};
use self::memory::requested_memory;
pub(super) use self::network::Network;
pub(super) use self::place::{Place, STANDBY_SLOT};
use self::ready::wait_ready;
use super::error::{CommandError, SetupError};
use super::{ClientCertificate, Credentials, Failure, Target, URL_VARIABLE, tls, token};

mod arguments;
mod cgroup;
mod cleanup;
mod memory;
mod network;
mod place;
mod ready;
#[cfg(test)]
mod tests;

const RUNTIME_VARIABLE: &str = "NURT_CONTAINER_RUNTIME";
pub(super) const VERSION_VARIABLE: &str = "NURT_POSTGRES_VERSION";
/// The CPUs a bench server's container runs on, as a CPU list such as `4-15`; every CPU where it
/// is not set.
const SERVER_CORES_VARIABLE: &str = "NURT_BENCH_SERVER_CORES";
/// The memory limit of every server's container, such as `8g`, in place of its purpose's own.
///
/// A backend the kernel kills at the limit while its server runs on shows as a lost connection,
/// and the server ends every other session with it as it recovers; the testkit names the limit
/// only where a container ends, or its server does not answer, as it starts. `docker inspect`'s
/// `State.OOMKilled` says a process of a container was killed (Podman's only of the container's
/// own), as does the `oom_kill` count in the `memory.events` of the container's cgroup.
pub(super) const MEMORY_VARIABLE: &str = "NURT_TEST_POSTGRES_MEMORY";

const DEFAULT_MAJOR: u32 = 18;

/// The images, by major version, each named by the digest of its multi-platform index.
pub(super) const IMAGES: &[(u32, &str)] = &[
    (
        15,
        "sha256:868b5ee219026c0f34c99d696d4494ccb3705cf1a18bed1e0b9de64d9c011ccd",
    ),
    (
        16,
        "sha256:ce81150802644ddfac1db4da9e63be6f2a3818aa6ee98a7a28838aeea65dc37a",
    ),
    (
        17,
        "sha256:97fb53376be3e4fb1a8a61421daa69dcc3bf2fa39bda3259f5245f9a455af1a9",
    ),
    (
        18,
        "sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328",
    ),
    (
        19,
        "sha256:4ea94de574c17f0372722806c949757050fbb1cd7648410fe45d6bba275cc00e",
    ),
];

/// What every container's name, and the directory beside it, starts with; the process that owns the
/// container follows, then a dash.
const NAME_PREFIX: &str = "nurt-connectors-testkit-";

/// Marks the containers of this testkit; its value is the process that owns one.
const LABEL: &str = "sh.nurt.connectors-testkit";

/// How long the runtime may take to answer `info`, and how long any other command may take.
const INFO_LIMIT: Duration = Duration::from_secs(30);
const COMMAND_LIMIT: Duration = Duration::from_secs(120);
/// How long `run` may take, which includes pulling an image.
const PULL_LIMIT: Duration = Duration::from_secs(600);
const READY_LIMIT: Duration = Duration::from_secs(90);
const ATTEMPT_LIMIT: Duration = Duration::from_secs(5);
const START_ATTEMPTS: u32 = 3;

/// Runs as root, so it can read the mounted directory, which only its owner may enter, and hand
/// the files to the `postgres` user, which refuses a key it does not own; then it becomes the
/// image's own entrypoint, the settings of the server's [`Purpose`] following as its arguments.
const START_SCRIPT: &str = "install -m 600 -o postgres -g postgres /testkit/server.key /tmp/server.key \
    && install -m 644 -o postgres -g postgres /testkit/server.pem /tmp/server.pem \
    && install -m 644 -o postgres -g postgres /testkit/ca.pem /tmp/ca.pem \
    && install -m 644 -o postgres -g postgres /testkit/pg_hba.conf /tmp/pg_hba.conf \
    && exec docker-entrypoint.sh postgres -c listen_addresses=* -c ssl=on \
    -c ssl_cert_file=/tmp/server.pem -c ssl_key_file=/tmp/server.key \
    -c hba_file=/tmp/pg_hba.conf \"$@\"";

/// What a test server runs with beyond its image's defaults: nothing synced to disk, which no
/// test's assertion depends on, and connections enough for every test of a run at once.
const TEST_SETTINGS: [&str; 2] = ["fsync=off", "max_connections=500"];

/// What a server that asks for clients' certificates runs with: a test server's settings, and the
/// testkit's CA, which a client's certificate must chain to.
const CERTIFICATE_SETTINGS: [&str; 3] = [
    "fsync=off",
    "max_connections=500",
    "ssl_ca_file=/tmp/ca.pem",
];

/// What a server on a tmpfs runs with: a test server's settings, and no autovacuum, so what a load
/// takes of the tmpfs does not hang on when a vacuum runs.
const TMPFS_SETTINGS: [&str; 3] = ["fsync=off", "max_connections=500", "autovacuum=off"];

/// Where a server's tmpfs is mounted, and the directory on it that its tablespace keeps its files
/// in: the `postgres` user's, as a tablespace's directory must be its server's user's, where the
/// tmpfs itself is root's.
const TMPFS_MOUNT: &str = "/nurt-tmpfs";
pub(super) const TMPFS_DIRECTORY: &str = "/nurt-tmpfs/tablespace";

/// The roles whose members the server asks for an MD5 digest and for the password in the clear,
/// where its default is `scram-sha-256`.
pub(super) const MD5_GROUP: &str = "nurt_testkit_md5";
pub(super) const PASSWORD_GROUP: &str = "nurt_testkit_password";
/// The role whose members the server asks over TLS for a certificate in place of a password.
pub(super) const CERTIFICATE_GROUP: &str = "nurt_testkit_certificate";

/// One `host` line covers connections with TLS and without, which tests of both rely on.
///
/// The first line that matches decides, so the two of the groups come before the general one. A
/// physical replication connection, as a standby's, matches only a line that names
/// `replication`, which the last does, for the superuser a pair's standby copies and streams as.
const PG_HBA: &str = "local all all trust\n\
    host all +nurt_testkit_md5 all md5\n\
    host all +nurt_testkit_password all password\n\
    hostssl all +nurt_testkit_certificate all cert\n\
    host all all all scram-sha-256\n\
    host replication all all scram-sha-256\n";

/// What a server is started for, which decides its settings and where its data lives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Purpose {
    /// Tests: nothing synced to disk, its data in the container, gone with it.
    Test,
    /// Tests that fill a disk: as [`Test`](Self::Test), with a tmpfs of `bytes` bytes mounted for
    /// a tablespace, and no autovacuum.
    Tmpfs { bytes: u64 },
    /// Tests of a client's certificate: as [`Test`](Self::Test), and the server asks each client
    /// over TLS for a certificate, and refuses one its CA did not sign.
    Certificates,
    /// Benches: synced to disk as the bench settings say, its data on a named volume on the
    /// host's disk, on the CPUs `NURT_BENCH_SERVER_CORES` lists where it is set.
    Bench,
}

impl Purpose {
    /// The settings the server runs with beyond its image's defaults, each `name=value`.
    fn settings(self) -> &'static [&'static str] {
        match self {
            Self::Test => &TEST_SETTINGS,
            Self::Tmpfs { .. } => &TMPFS_SETTINGS,
            Self::Certificates => &CERTIFICATE_SETTINGS,
            Self::Bench => &crate::bench::SETTINGS,
        }
    }
}

/// A container the testkit started.
#[derive(Debug)]
pub(super) struct Container {
    runtime: OsString,
    name: String,
    directory: PathBuf,
    /// The named volume its data is on, which outlives the container until it is removed.
    volume: Option<String>,
}

impl Container {
    /// Stops the container and starts it again, keeping its data but what a tmpfs held, and waits
    /// for the server.
    pub(super) async fn restart(&self, target: &Target) {
        run(&self.runtime, &["restart", "--time", "30", &self.name])
            .await
            .expect("restarting the container failed");
        wait_ready(target, self)
            .await
            .expect("the server did not come back");
    }

    /// Stops the server at once, as `pg_ctl stop -m immediate` does, waits for its container to
    /// end, starts it again, keeping its data but what a tmpfs held, and waits for the server.
    ///
    /// `SIGQUIT` reaches the server's postmaster, the container's first process: it ends every
    /// backend without a checkpoint, and kills one that has not ended within five seconds, as a
    /// backend blocked on a full socket may not.
    pub(super) async fn crash(&self, target: &Target) {
        run(&self.runtime, &["kill", "--signal", "QUIT", &self.name])
            .await
            .expect("stopping the server at once failed");
        run(&self.runtime, &["wait", &self.name])
            .await
            .expect("waiting for the stopped server's container to end failed");
        run(&self.runtime, &["start", &self.name])
            .await
            .expect("starting the container again failed");
        wait_ready(target, self)
            .await
            .expect("the server did not come back");
    }

    /// Removes the container, then its named volume, which no container then holds, and its
    /// files.
    pub(super) async fn remove(&self) {
        run(&self.runtime, &["rm", "--force", "--volumes", &self.name])
            .await
            .ok();
        if let Some(volume) = &self.volume {
            run(&self.runtime, &["volume", "rm", "--force", volume])
                .await
                .ok();
        }
        fs::remove_dir_all(&self.directory).ok();
    }

    /// Stops the server as its image stops it, with a fast shutdown that ends every backend and
    /// writes a checkpoint, and leaves its container stopped.
    ///
    /// A primary's walsenders send what it wrote, its last checkpoint included, before they end,
    /// so a standby streaming from it holds all of it.
    pub(super) async fn stop(&self) {
        run(&self.runtime, &["stop", "--time", "30", &self.name])
            .await
            .expect("stopping the container failed");
    }

    /// The container's name, by which another container on a network it shares reaches it.
    pub(super) fn name(&self) -> &str {
        &self.name
    }

    /// The runtime that runs the container.
    pub(super) fn runtime(&self) -> &OsStr {
        &self.runtime
    }

    /// The named volume the server's data is on, where it has one.
    pub(super) fn volume(&self) -> Option<&str> {
        self.volume.as_deref()
    }

    /// A certificate for the client `name`, which the CA of the server's certificate signed.
    pub(super) fn client(&self, name: &str) -> ClientCertificate {
        tls::client(&self.directory, name)
    }

    /// What the container's runtime prints, run with `arguments`; none where it fails.
    #[cfg(test)]
    pub(super) async fn ask(&self, arguments: &[&str]) -> Option<String> {
        run(&self.runtime, arguments).await.ok()
    }
}

/// The first container runtime that answers: `NURT_CONTAINER_RUNTIME`'s, or else `docker`, or else
/// `podman`.
pub(super) async fn find_runtime() -> Result<OsString, Failure> {
    let candidates: Vec<OsString> = match env::var_os(RUNTIME_VARIABLE) {
        Some(named) => vec![named],
        None => vec!["docker".into(), "podman".into()],
    };
    let mut reasons = Vec::new();
    for candidate in candidates {
        match run_within(&candidate, &["info"], INFO_LIMIT).await {
            Ok(_) => return Ok(candidate),
            Err(reason) => reasons.push(format!("{}: {reason}", candidate.to_string_lossy())),
        }
    }
    Err(Failure::Unavailable(format!(
        "no container runtime answered ({}), and {URL_VARIABLE} is not set",
        reasons.join("; ")
    )))
}

fn image(major: u32) -> Result<String, SetupError> {
    let (_, digest) = IMAGES
        .iter()
        .find(|(known, _)| *known == major)
        .ok_or_else(|| SetupError::NoImage {
            major,
            known: IMAGES.iter().map(|(known, _)| *known).collect(),
        })?;
    Ok(format!("docker.io/library/postgres:{major}@{digest}"))
}

/// The major `NURT_POSTGRES_VERSION` names, 18 where it names none: the major of the image a
/// container is started from, which its server must be.
pub(super) fn requested_major() -> Result<u32, SetupError> {
    match env::var(VERSION_VARIABLE) {
        Ok(text) => text
            .trim()
            .parse()
            .map_err(|_| SetupError::NotAMajor { text }),
        Err(_) => Ok(DEFAULT_MAJOR),
    }
}

/// Refuses a server of the major `served` where the testkit asked for `asked`.
pub(super) fn as_asked(asked: u32, served: u32) -> Result<(), SetupError> {
    if asked == served {
        Ok(())
    } else {
        Err(SetupError::WrongMajor { asked, served })
    }
}

/// Where the image keeps its data: the directory its image declares a volume, which a named
/// volume mounted there takes the place of.
///
/// From 18 on, the images declare the directory above the data, which each keeps under its major's
/// own.
fn data_directory(major: u32) -> &'static str {
    if major >= 18 {
        "/var/lib/postgresql"
    } else {
        "/var/lib/postgresql/data"
    }
}

/// Starts a server for `purpose` in a container of `runtime`'s, alone on the runtime's default
/// network, and waits until it answers.
pub(super) async fn start(
    runtime: OsString,
    purpose: Purpose,
) -> Result<(Target, Container), SetupError> {
    start_in(runtime, purpose, Place::Alone, None).await
}

/// Starts a server for `purpose` in a container of `runtime`'s, where `place` puts it, its
/// superuser's password `password` where it is given, a new one where it is not, and waits until
/// it answers.
///
/// A pair's standby is given its primary's password: it copies the primary's data, the
/// superuser's role among it, as it first starts.
pub(super) async fn start_in(
    runtime: OsString,
    purpose: Purpose,
    place: Place,
    password: Option<&str>,
) -> Result<(Target, Container), SetupError> {
    let major = requested_major()?;
    let image = image(major)?;
    let memory = purpose.memory(requested_memory()?)?;
    let cores = match purpose {
        Purpose::Bench => env::var(SERVER_CORES_VARIABLE).ok(),
        Purpose::Test | Purpose::Tmpfs { .. } | Purpose::Certificates => None,
    };
    let owner = process::id();
    sweep(&runtime).await;

    let directory = private_directory()?;
    let prepared = tls::write(&directory).and_then(|files| {
        fs::write(directory.join("pg_hba.conf"), PG_HBA)
            .map_err(SetupError::HbaFile)
            .map(|()| files)
    });
    let files = match prepared {
        Ok(files) => files,
        Err(reason) => {
            fs::remove_dir_all(&directory).ok();
            return Err(reason);
        }
    };
    let name = format!("{NAME_PREFIX}{owner}-{}", token());
    let container = Container {
        runtime,
        volume: (purpose == Purpose::Bench).then(|| name.clone()),
        name,
        directory,
    };
    let launching = Launching {
        image,
        owner,
        purpose,
        settings: place.settings(purpose.settings(), major),
        data: data_directory(major),
        memory,
        cores,
        place,
    };
    let password = password.map_or_else(token, str::to_owned);
    let started = match watch(&container, owner) {
        Ok(()) => match create_volume(&container, owner).await {
            Ok(()) => launch(&container, &launching, files.ca, password).await,
            Err(reason) => Err(reason),
        },
        Err(reason) => Err(reason),
    };
    match started {
        Ok(target) => Ok((target, container)),
        Err(reason) => {
            container.remove().await;
            Err(reason)
        }
    }
}

/// A directory of this process's own that only its user can enter, made new so that none put there
/// beforehand, or a link in its place, can redirect what is written into it.
///
/// Its name says its owner, as a container's does, so the sweep removes it once the owner is gone.
pub(super) fn private_directory() -> Result<PathBuf, SetupError> {
    let path = env::temp_dir().join(format!("{NAME_PREFIX}{}-{}", process::id(), token()));
    DirBuilder::new()
        .mode(0o700)
        .create(&path)
        .map_err(|source| SetupError::Directory {
            path: path.clone(),
            source,
        })?;
    Ok(path)
}

/// What a container is started from, by whom and for what.
struct Launching {
    image: String,
    owner: u32,
    purpose: Purpose,
    /// The settings the server runs with beyond its image's defaults: its purpose's, and its
    /// place's.
    settings: Vec<String>,
    /// Where its image keeps the server's data.
    data: &'static str,
    /// The memory limit of its container, in bytes.
    memory: u64,
    /// The CPUs its container runs on, as a CPU list; every CPU where none is given.
    cores: Option<String>,
    /// The network it joins, and what it is there.
    place: Place,
}

/// Creates the container's named volume, where it has one, labelled with its owner so the
/// watchdog and a later sweep find it.
async fn create_volume(container: &Container, owner: u32) -> Result<(), SetupError> {
    let Some(volume) = container.volume() else {
        return Ok(());
    };
    let label = format!("{LABEL}={owner}");
    run(
        &container.runtime,
        &["volume", "create", "--label", &label, volume],
    )
    .await
    .map(drop)
    .map_err(SetupError::Volume)
}

/// Runs the container, its superuser's password `password`, on a free port, tried again where
/// another process took the port first, and waits for its server.
async fn launch(
    container: &Container,
    launching: &Launching,
    ca: PathBuf,
    password: String,
) -> Result<Target, SetupError> {
    let mut attempt = 1;
    let port = loop {
        let port = free_port()?;
        match run_container(container, launching, port, &password).await {
            Ok(()) => break port,
            Err(reason) if attempt < START_ATTEMPTS && is_port_clash(&reason.to_string()) => {
                attempt += 1;
                run(&container.runtime, &["rm", "--force", &container.name])
                    .await
                    .ok();
            }
            Err(reason) => return Err(SetupError::Launch(reason)),
        }
    };
    let target = Target {
        host: "localhost".to_owned(),
        port,
        superuser: Credentials {
            user: "postgres".to_owned(),
            password,
        },
        ca,
    };
    wait_ready(&target, container).await?;
    Ok(target)
}

async fn run_container(
    container: &Container,
    launching: &Launching,
    port: u16,
    password: &str,
) -> Result<(), CommandError> {
    let mut command = Command::new(&container.runtime);
    // A standby's copy and its stream log in as the primary's superuser, whose password is the
    // standby's own: the runtime passes both from its own environment, never from its arguments.
    command
        .args(run_arguments(container, launching, port))
        .env("POSTGRES_PASSWORD", password)
        .env("PGPASSWORD", password);
    output(command, PULL_LIMIT).await.map(drop)
}

fn is_port_clash(reason: &str) -> bool {
    let reason = reason.to_lowercase();
    reason.contains("port is already allocated")
        || reason.contains("address already in use")
        || reason.contains("address in use")
}

/// A port nothing listens on now, which the container then publishes.
///
/// Another process can take it in between; the start is tried again then.
fn free_port() -> Result<u16, SetupError> {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map(|address| address.port())
        .map_err(SetupError::FreePort)
}

/// Runs the runtime with `arguments`; its standard output, or its standard error where it fails.
async fn run(runtime: &OsStr, arguments: &[&str]) -> Result<String, CommandError> {
    run_within(runtime, arguments, COMMAND_LIMIT).await
}

async fn run_within(
    runtime: &OsStr,
    arguments: &[&str],
    limit: Duration,
) -> Result<String, CommandError> {
    let mut command = Command::new(runtime);
    command.args(arguments);
    output(command, limit).await
}

/// Runs the command to its end, which it must reach within `limit`.
///
/// A runtime that does not answer is a failure to report, not a wait without end.
async fn output(mut command: Command, limit: Duration) -> Result<String, CommandError> {
    let waited = command.stdin(Stdio::null()).kill_on_drop(true).output();
    let output = time::timeout(limit, waited)
        .await
        .map_err(|_| CommandError::TimedOut { limit })?
        .map_err(CommandError::Spawn)?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
    } else {
        Err(CommandError::Failed {
            status: output.status,
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        })
    }
}
