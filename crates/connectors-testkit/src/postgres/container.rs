//! The container a Postgres server of the testkit runs in: finding a runtime, starting it, waiting
//! for the server and removing it.

use std::{
    env,
    ffi::{OsStr, OsString},
    fs::{self, DirBuilder},
    net::TcpListener,
    os::unix::{fs::DirBuilderExt as _, process::CommandExt as _},
    path::{Path, PathBuf},
    process::{self, Stdio},
    time::Duration,
};

use tokio::{
    process::Command,
    time::{self, Instant},
};

use super::{
    Credentials, Failure, Target, URL_VARIABLE, connect,
    error::{CommandError, SetupError},
    tls, token,
};

#[cfg(test)]
mod tests;

const RUNTIME_VARIABLE: &str = "NURT_CONTAINER_RUNTIME";
pub(super) const VERSION_VARIABLE: &str = "NURT_POSTGRES_VERSION";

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
/// image's own entrypoint.
const START_SCRIPT: &str = "install -m 600 -o postgres -g postgres /testkit/server.key /tmp/server.key \
    && install -m 644 -o postgres -g postgres /testkit/server.pem /tmp/server.pem \
    && install -m 644 -o postgres -g postgres /testkit/pg_hba.conf /tmp/pg_hba.conf \
    && exec docker-entrypoint.sh postgres -c listen_addresses=* -c ssl=on \
    -c ssl_cert_file=/tmp/server.pem -c ssl_key_file=/tmp/server.key \
    -c hba_file=/tmp/pg_hba.conf -c fsync=off -c max_connections=500";

/// Where a server's tmpfs is mounted, and the directory on it that its tablespace keeps its files
/// in: the `postgres` user's, as a tablespace's directory must be its server's user's, where the
/// tmpfs itself is root's.
const TMPFS_MOUNT: &str = "/nurt-tmpfs";
pub(super) const TMPFS_DIRECTORY: &str = "/nurt-tmpfs/tablespace";

/// The roles whose members the server asks for an MD5 digest and for the password in the clear,
/// where its default is `scram-sha-256`.
pub(super) const MD5_GROUP: &str = "nurt_testkit_md5";
pub(super) const PASSWORD_GROUP: &str = "nurt_testkit_password";

/// One `host` line covers connections with TLS and without, which tests of both rely on.
///
/// The first line that matches decides, so the two of the groups come before the general one.
const PG_HBA: &str = "local all all trust\n\
    host all +nurt_testkit_md5 all md5\n\
    host all +nurt_testkit_password all password\n\
    host all all all scram-sha-256\n";

/// Waits for the owning process to end, then removes what it left: its containers and its files.
const WATCHDOG: &str = r#"while kill -0 "$1" 2>/dev/null; do sleep 1; done
for id in $("$2" ps -aq --filter "label=$3"); do "$2" rm -f -v "$id" >/dev/null 2>&1; done
rm -rf "$4""#;

/// A container the testkit started.
#[derive(Debug)]
pub(super) struct Container {
    runtime: OsString,
    name: String,
    directory: PathBuf,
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

    /// Removes the container and its files.
    pub(super) async fn remove(&self) {
        run(&self.runtime, &["rm", "--force", "--volumes", &self.name])
            .await
            .ok();
        fs::remove_dir_all(&self.directory).ok();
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

fn requested_major() -> Result<u32, SetupError> {
    match env::var(VERSION_VARIABLE) {
        Ok(text) => text
            .trim()
            .parse()
            .map_err(|_| SetupError::NotAMajor { text }),
        Err(_) => Ok(DEFAULT_MAJOR),
    }
}

/// Starts a server in a container of `runtime`'s, with a tmpfs of `tmpfs` bytes where it gives a
/// size, and waits until it answers.
pub(super) async fn start(
    runtime: OsString,
    tmpfs: Option<u64>,
) -> Result<(Target, Container), SetupError> {
    let image = image(requested_major()?)?;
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
        name,
        directory,
    };
    let started = match watch(&container, owner) {
        Ok(()) => launch(&container, &image, owner, files.ca, tmpfs).await,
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
fn private_directory() -> Result<PathBuf, SetupError> {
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

async fn launch(
    container: &Container,
    image: &str,
    owner: u32,
    ca: PathBuf,
    tmpfs: Option<u64>,
) -> Result<Target, SetupError> {
    let password = token();
    let mut attempt = 1;
    let port = loop {
        let port = free_port()?;
        match run_container(container, image, port, &password, owner, tmpfs).await {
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
    image: &str,
    port: u16,
    password: &str,
    owner: u32,
    tmpfs: Option<u64>,
) -> Result<(), CommandError> {
    let mount = format!("{}:/testkit:ro,z", container.directory.display());
    let publish = format!("127.0.0.1:{port}:5432");
    let label = format!("{LABEL}={owner}");
    let mut command = Command::new(&container.runtime);
    command
        .args([
            "run",
            "--detach",
            "--rm",
            "--name",
            &container.name,
            "--label",
            &label,
        ])
        .args([
            "--publish",
            &publish,
            "--volume",
            &mount,
            "--env",
            "POSTGRES_PASSWORD",
        ]);
    let script = match tmpfs {
        Some(bytes) => {
            command.args(["--tmpfs", &format!("{TMPFS_MOUNT}:size={bytes}")]);
            format!(
                "install -d -m 700 -o postgres -g postgres {TMPFS_DIRECTORY} \
                 && {START_SCRIPT} -c autovacuum=off"
            )
        }
        None => START_SCRIPT.to_owned(),
    };
    command
        .args(["--entrypoint", "sh", image, "-c", &script])
        .env("POSTGRES_PASSWORD", password);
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

/// Starts a process that removes the container and the files once this one has ended, however it
/// ended.
///
/// It is in a process group of its own, so an interrupt of the terminal's does not reach it.
fn watch(container: &Container, owner: u32) -> Result<(), SetupError> {
    process::Command::new("sh")
        .args(["-c", WATCHDOG, "sh", &owner.to_string()])
        .arg(&container.runtime)
        .arg(format!("{LABEL}={owner}"))
        .arg(&container.directory)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .map(drop)
        .map_err(SetupError::Watchdog)
}

/// Removes the containers of processes that are gone, which their own cleanup did not.
async fn sweep(runtime: &OsStr) {
    let filter = format!("label={LABEL}");
    let Ok(listing) = run(
        runtime,
        &[
            "ps",
            "--all",
            "--filter",
            &filter,
            "--format",
            "{{.ID}} {{.Names}}",
        ],
    )
    .await
    else {
        return;
    };
    for line in listing.lines() {
        let Some((id, name)) = line.split_once(' ') else {
            continue;
        };
        let Some(owner) = owner_of(name) else {
            continue;
        };
        if owner == process::id() || is_alive(owner).await {
            continue;
        }
        run(runtime, &["rm", "--force", "--volumes", id]).await.ok();
    }
}

/// The process a container's name says started it.
fn owner_of(name: &str) -> Option<u32> {
    let (owner, _) = name.strip_prefix(NAME_PREFIX)?.split_once('-')?;
    owner.parse().ok()
}

/// Whether the process is running.
///
/// Where that cannot be told, it is: a container is never removed on a guess.
async fn is_alive(owner: u32) -> bool {
    if Path::new("/proc/self").exists() {
        return Path::new(&format!("/proc/{owner}")).exists();
    }
    let status = Command::new("sh")
        .args(["-c", "kill -0 \"$1\"", "sh", &owner.to_string()])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status()
        .await;
    status.map_or(true, |status| status.success())
}

/// Waits until the server answers on its port, which it does only after the image has set it up.
async fn wait_ready(target: &Target, container: &Container) -> Result<(), SetupError> {
    let deadline = Instant::now() + READY_LIMIT;
    loop {
        let attempt = time::timeout(ATTEMPT_LIMIT, connect(target, "postgres")).await;
        let reason = match attempt {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(error)) => error.to_string(),
            Err(_) => format!("no answer in {ATTEMPT_LIMIT:?}"),
        };
        if Instant::now() >= deadline {
            let logs = run(
                &container.runtime,
                &["logs", "--tail", "30", &container.name],
            )
            .await
            .unwrap_or_default();
            return Err(SetupError::NotReady {
                limit: READY_LIMIT,
                last: reason,
                logs,
            });
        }
        time::sleep(Duration::from_millis(250)).await;
    }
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
