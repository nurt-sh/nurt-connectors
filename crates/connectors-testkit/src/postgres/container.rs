//! The container a Postgres server of the testkit runs in: finding a runtime, starting it, waiting
//! for the server and removing it.

use std::{
    env,
    ffi::{OsStr, OsString},
    fs,
    net::TcpListener,
    os::unix::process::CommandExt as _,
    path::PathBuf,
    process::{self, Stdio},
    time::Duration,
};

use tokio::{
    process::Command,
    time::{self, Instant},
};

use super::{Credentials, Target, URL_VARIABLE, Unavailable, connect, tls, token};

#[cfg(test)]
mod tests;

const RUNTIME_VARIABLE: &str = "NURT_CONTAINER_RUNTIME";
const VERSION_VARIABLE: &str = "NURT_POSTGRES_VERSION";

const DEFAULT_MAJOR: u32 = 18;

/// The images, by major version, each pinned to the digest of its multi-platform index.
const IMAGES: &[(u32, &str)] = &[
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

/// Marks the containers of this testkit; its value is the process that owns one.
const LABEL: &str = "sh.nurt.connectors-testkit";

const READY_LIMIT: Duration = Duration::from_secs(90);
const ATTEMPT_LIMIT: Duration = Duration::from_secs(5);
const START_ATTEMPTS: u32 = 3;

/// Runs as root so it can hand the key to the `postgres` user, which refuses a key it does not
/// own, then becomes the image's own entrypoint.
const START_SCRIPT: &str = "install -m 600 -o postgres -g postgres /testkit/server.key /tmp/server.key \
    && exec docker-entrypoint.sh postgres -c listen_addresses=* -c ssl=on \
    -c ssl_cert_file=/testkit/server.pem -c ssl_key_file=/tmp/server.key \
    -c hba_file=/testkit/pg_hba.conf -c fsync=off";

/// One `host` line covers connections with TLS and without, which tests of both rely on.
const PG_HBA: &str = "local all all trust\nhost all all all scram-sha-256\n";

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
    /// Stops the container and starts it again, keeping its data, and waits for the server.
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

/// The first container runtime that answers: the one `NURT_CONTAINER_RUNTIME` names, or else
/// `docker`, or else `podman`.
pub(super) async fn find_runtime() -> Result<OsString, Unavailable> {
    let candidates: Vec<OsString> = match env::var_os(RUNTIME_VARIABLE) {
        Some(named) => vec![named],
        None => vec!["docker".into(), "podman".into()],
    };
    let mut reasons = Vec::new();
    for candidate in candidates {
        match run(&candidate, &["info"]).await {
            Ok(_) => return Ok(candidate),
            Err(reason) => reasons.push(format!("{}: {reason}", candidate.to_string_lossy())),
        }
    }
    Err(Unavailable(format!(
        "no container runtime answered ({}), and {URL_VARIABLE} is not set",
        reasons.join("; ")
    )))
}

fn image(major: u32) -> Result<String, String> {
    let (_, digest) = IMAGES
        .iter()
        .find(|(known, _)| *known == major)
        .ok_or_else(|| {
            let known: Vec<String> = IMAGES.iter().map(|(known, _)| known.to_string()).collect();
            format!(
                "{VERSION_VARIABLE}={major} has no image pinned; the majors are {}",
                known.join(", ")
            )
        })?;
    Ok(format!("docker.io/library/postgres:{major}@{digest}"))
}

fn requested_major() -> Result<u32, String> {
    match env::var(VERSION_VARIABLE) {
        Ok(text) => text
            .trim()
            .parse()
            .map_err(|_| format!("{VERSION_VARIABLE} is {text:?}, which is not a major version")),
        Err(_) => Ok(DEFAULT_MAJOR),
    }
}

pub(super) async fn start(runtime: OsString) -> Result<(Target, Container), String> {
    let image = image(requested_major()?)?;
    let owner = process::id();
    sweep(&runtime).await;

    let directory = env::temp_dir().join(format!("nurt-connectors-testkit-{owner}"));
    let files = tls::write(&directory)?;
    fs::write(directory.join("pg_hba.conf"), PG_HBA)
        .map_err(|error| format!("writing pg_hba.conf failed: {error}"))?;
    let name = format!("nurt-connectors-testkit-{owner}-{}", token());
    let container = Container {
        runtime,
        name,
        directory,
    };
    watch(&container, owner)?;

    let password = token();
    let mut attempt = 1;
    let port = loop {
        let port = free_port()?;
        match run_container(&container, &image, port, &password, owner).await {
            Ok(()) => break port,
            Err(reason) if attempt < START_ATTEMPTS && is_port_clash(&reason) => {
                attempt += 1;
                run(&container.runtime, &["rm", "--force", &container.name])
                    .await
                    .ok();
            }
            Err(reason) => return Err(format!("starting the Postgres container failed: {reason}")),
        }
    };
    let target = Target {
        host: "localhost".to_owned(),
        port,
        superuser: Credentials {
            user: "postgres".to_owned(),
            password,
        },
        ca: files.ca,
    };
    wait_ready(&target, &container).await?;
    Ok((target, container))
}

async fn run_container(
    container: &Container,
    image: &str,
    port: u16,
    password: &str,
    owner: u32,
) -> Result<(), String> {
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
        ])
        .args(["--entrypoint", "sh", image, "-c", START_SCRIPT])
        .env("POSTGRES_PASSWORD", password);
    output(command).await.map(drop)
}

fn is_port_clash(reason: &str) -> bool {
    let reason = reason.to_lowercase();
    reason.contains("port is already allocated")
        || reason.contains("address already in use")
        || reason.contains("address in use")
}

/// A port nothing listens on now, which the container then publishes. Another process can take
/// it in between; the start is tried again then.
fn free_port() -> Result<u16, String> {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .map(|address| address.port())
        .map_err(|error| format!("finding a free port failed: {error}"))
}

/// Starts a process that removes the container and the files once this one has ended, however it
/// ended. It is in a process group of its own, so an interrupt of the terminal's does not reach it.
fn watch(container: &Container, owner: u32) -> Result<(), String> {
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
        .map_err(|error| format!("starting the process that cleans up failed: {error}"))
}

/// Removes the containers of processes that are gone, which their own cleanup did not.
async fn sweep(runtime: &OsStr) {
    let format = format!("{{{{.ID}}}} {{{{.Label \"{LABEL}\"}}}}");
    let filter = format!("label={LABEL}");
    let Ok(listing) = run(
        runtime,
        &["ps", "--all", "--filter", &filter, "--format", &format],
    )
    .await
    else {
        return;
    };
    for line in listing.lines() {
        let Some((id, owner)) = line.split_once(' ') else {
            continue;
        };
        if owner == process::id().to_string() || is_alive(owner).await {
            continue;
        }
        run(runtime, &["rm", "--force", "--volumes", id]).await.ok();
    }
}

async fn is_alive(owner: &str) -> bool {
    let mut command = Command::new("kill");
    command.args(["-0", owner]);
    output(command).await.is_ok()
}

/// Waits until the server answers on its port, which it does only after the image has set it up.
async fn wait_ready(target: &Target, container: &Container) -> Result<(), String> {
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
            return Err(format!(
                "the Postgres server did not answer in {READY_LIMIT:?} (last: {reason})\n{logs}"
            ));
        }
        time::sleep(Duration::from_millis(250)).await;
    }
}

/// Runs the runtime with `arguments`; its standard output, or its standard error where it fails.
async fn run(runtime: &OsStr, arguments: &[&str]) -> Result<String, String> {
    let mut command = Command::new(runtime);
    command.args(arguments);
    output(command).await
}

async fn output(mut command: Command) -> Result<String, String> {
    let output = command
        .stdin(Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|error| format!("{error}"))?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
    } else {
        Err(format!(
            "{}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}
