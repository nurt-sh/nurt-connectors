//! A Postgres server tests share: a container the testkit starts, or one it is told of.

use std::{
    collections::hash_map::RandomState,
    env,
    ffi::{OsStr, OsString},
    fs,
    hash::BuildHasher as _,
    net::TcpListener,
    os::unix::process::CommandExt as _,
    path::{Path, PathBuf},
    process::{self, Stdio},
    time::Duration,
};

use tokio::{
    process::Command,
    sync::OnceCell,
    time::{self, Instant},
};
use tokio_postgres::{Client, Config, NoTls, config::Host};

mod tls;

#[cfg(test)]
mod tests;

/// The names of the variables that steer the testkit.
const URL_VARIABLE: &str = "NURT_TEST_POSTGRES_URL";
const CA_VARIABLE: &str = "NURT_TEST_POSTGRES_CA";
const RUNTIME_VARIABLE: &str = "NURT_CONTAINER_RUNTIME";
const VERSION_VARIABLE: &str = "NURT_POSTGRES_VERSION";
const REQUIRE_VARIABLE: &str = "NURT_REQUIRE_POSTGRES";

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

static SHARED: OnceCell<Option<Postgres>> = OnceCell::const_new();

/// A running Postgres server tests share.
///
/// The server speaks TLS and plain connections on one port. Its certificate is for the name
/// `localhost` alone, so a client dialing `127.0.0.1` with verification on is refused.
#[derive(Debug)]
pub struct Postgres {
    target: Target,
    major: u32,
    container: Option<Container>,
}

/// One database of a [`Postgres`] and how to reach it.
#[derive(Debug, Clone)]
pub struct Database {
    /// The host to dial.
    pub host: String,
    /// The port to dial.
    pub port: u16,
    /// The database's name.
    pub name: String,
    /// A role that holds only what a destination needs.
    pub user: String,
    /// The role's password.
    pub password: String,
    /// The CA that signed the server's certificate, as a PEM file.
    pub ca: PathBuf,
    superuser: Credentials,
}

#[derive(Debug, Clone)]
struct Credentials {
    user: String,
    password: String,
}

/// How to reach a server as its superuser.
#[derive(Debug, Clone)]
struct Target {
    host: String,
    port: u16,
    superuser: Credentials,
    ca: PathBuf,
}

/// A container the testkit started.
#[derive(Debug)]
struct Container {
    runtime: OsString,
    name: String,
    directory: PathBuf,
}

/// Why no server can run here, which makes a test return early unless a server is required.
struct Unavailable(String);

impl Postgres {
    /// The server of this test process, started on first use; `None` where none can run.
    ///
    /// # Panics
    ///
    /// Where `NURT_REQUIRE_POSTGRES=1` and no server can run, and where a server that should
    /// start or be reached does not.
    pub async fn shared() -> Option<&'static Self> {
        SHARED
            .get_or_init(|| async {
                match open().await {
                    Ok(postgres) => Some(postgres),
                    Err(Unavailable(reason)) => {
                        assert!(
                            env::var(REQUIRE_VARIABLE).as_deref() != Ok("1"),
                            "{REQUIRE_VARIABLE}=1 and no Postgres can run: {reason}"
                        );
                        say(&format!("skipped, no Postgres can run: {reason}"));
                        None
                    }
                }
            })
            .await
            .as_ref()
    }

    /// The server's major version.
    pub fn major(&self) -> u32 {
        self.major
    }

    /// A connection URL for the server's superuser, which `NURT_TEST_POSTGRES_URL` takes.
    pub fn url(&self) -> String {
        let Target {
            host,
            port,
            superuser,
            ..
        } = &self.target;
        format!(
            "postgres://{}:{}@{host}:{port}/postgres",
            superuser.user, superuser.password
        )
    }

    /// The PEM file of the CA that signed the server's certificate.
    pub fn ca(&self) -> &Path {
        &self.target.ca
    }

    /// A new, empty database with a role of its own that holds only what a destination needs:
    /// CONNECT, and USAGE and CREATE on schema `public`.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached or refuses the setup.
    pub async fn database(&self) -> Database {
        let id = token();
        let (name, user, password) = (format!("nurt_{id}"), format!("nurt_{id}"), token());
        let maintenance = self.superuser_client("postgres").await;
        setup(
            &maintenance,
            &format!("CREATE ROLE \"{user}\" LOGIN PASSWORD '{password}'"),
        )
        .await;
        setup(&maintenance, &format!("CREATE DATABASE \"{name}\"")).await;
        setup(
            &maintenance,
            &format!("REVOKE ALL ON DATABASE \"{name}\" FROM PUBLIC"),
        )
        .await;
        setup(
            &maintenance,
            &format!("GRANT CONNECT ON DATABASE \"{name}\" TO \"{user}\""),
        )
        .await;
        let own = self.superuser_client(&name).await;
        setup(
            &own,
            &format!("GRANT USAGE, CREATE ON SCHEMA public TO \"{user}\""),
        )
        .await;
        Database {
            host: self.target.host.clone(),
            port: self.target.port,
            name,
            user,
            password,
            ca: self.target.ca.clone(),
            superuser: self.target.superuser.clone(),
        }
    }

    /// Ends every connection of `database`, but the one this call makes, as
    /// `pg_terminate_backend` does.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached.
    pub async fn terminate(&self, database: &Database) {
        let maintenance = self.superuser_client("postgres").await;
        maintenance
            .query(
                "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity \
                 WHERE datname = $1 AND pid <> pg_backend_pid()",
                &[&database.name],
            )
            .await
            .expect("ending the connections of a database failed");
    }

    /// Whether the testkit started this server, and so can restart it.
    pub fn restartable(&self) -> bool {
        self.container.is_some()
    }

    /// Stops the server and starts it again, keeping its data; panics where it is not
    /// [`restartable`](Self::restartable).
    ///
    /// # Panics
    ///
    /// Where the server is not restartable, and where it does not come back.
    pub async fn restart(&self) {
        let container = self
            .container
            .as_ref()
            .expect("restart needs a server the testkit started: test `restartable` first");
        let restarted = run(
            &container.runtime,
            &["restart", "--time", "30", &container.name],
        )
        .await;
        restarted.expect("restarting the container failed");
        wait_ready(&self.target, Some(container))
            .await
            .expect("the server did not come back");
    }

    /// Removes the container of a server the testkit started, and its files; where it did not
    /// start the server, nothing.
    ///
    /// The server's container is removed when the process that started it ends, whether or not
    /// this is called.
    pub async fn remove(&self) {
        if let Some(container) = &self.container {
            run(
                &container.runtime,
                &["rm", "--force", "--volumes", &container.name],
            )
            .await
            .ok();
            fs::remove_dir_all(&container.directory).ok();
        }
    }

    async fn superuser_client(&self, database: &str) -> Client {
        connect(&self.target, database)
            .await
            .unwrap_or_else(|error| panic!("connecting to the Postgres server failed: {error}"))
    }
}

impl Database {
    /// A superuser client of this database, for a test's own setup and checks.
    ///
    /// The client's connection is not encrypted.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached.
    pub async fn admin(&self) -> Client {
        let target = Target {
            host: self.host.clone(),
            port: self.port,
            superuser: self.superuser.clone(),
            ca: self.ca.clone(),
        };
        connect(&target, &self.name)
            .await
            .unwrap_or_else(|error| panic!("connecting to the database failed: {error}"))
    }
}

async fn setup(client: &Client, statement: &str) {
    client
        .batch_execute(statement)
        .await
        .unwrap_or_else(|error| panic!("setting up a test database failed: {error}"));
}

async fn open() -> Result<Postgres, Unavailable> {
    let (target, container) = if let Ok(url) = env::var(URL_VARIABLE) {
        let target =
            attached(&url, env::var_os(CA_VARIABLE)).unwrap_or_else(|reason| panic!("{reason}"));
        (target, None)
    } else {
        let runtime = find_runtime().await?;
        let (target, container) = start(runtime)
            .await
            .unwrap_or_else(|reason| panic!("{reason}"));
        (target, Some(container))
    };
    let client = connect(&target, "postgres")
        .await
        .unwrap_or_else(|error| panic!("connecting to the Postgres server failed: {error}"));
    let row = client
        .query_one(
            "SELECT current_setting('server_version_num')::int / 10000",
            &[],
        )
        .await
        .unwrap_or_else(|error| panic!("reading the server's version failed: {error}"));
    let major: i32 = row.get(0);
    let major = u32::try_from(major).expect("a server version is positive");
    Ok(Postgres {
        target,
        major,
        container,
    })
}

/// The server `NURT_TEST_POSTGRES_URL` names. It never prints the URL, which holds a password.
fn attached(url: &str, ca: Option<OsString>) -> Result<Target, String> {
    let Some(ca) = ca else {
        return Err(format!(
            "{URL_VARIABLE} names a server, and {CA_VARIABLE} must name the PEM file of the CA that \
             signed its certificate; it is not set"
        ));
    };
    let ca = PathBuf::from(ca);
    if !ca.is_file() {
        return Err(format!(
            "{CA_VARIABLE} names {}, which is not a file",
            ca.display()
        ));
    }
    let config: Config = url
        .parse()
        .map_err(|error| format!("{URL_VARIABLE} is not a connection URL: {error}"))?;
    let Some(Host::Tcp(host)) = config.get_hosts().first() else {
        return Err(format!("{URL_VARIABLE} names no host to dial over TCP"));
    };
    let port = config.get_ports().first().copied().unwrap_or(5432);
    let user = config
        .get_user()
        .ok_or_else(|| format!("{URL_VARIABLE} names no user"))?;
    let password = config.get_password().map_or_else(String::new, |bytes| {
        String::from_utf8_lossy(bytes).into_owned()
    });
    Ok(Target {
        host: host.clone(),
        port,
        superuser: Credentials {
            user: user.to_owned(),
            password,
        },
        ca,
    })
}

/// The first container runtime that answers: the one `NURT_CONTAINER_RUNTIME` names, or else
/// `docker`, or else `podman`.
async fn find_runtime() -> Result<OsString, Unavailable> {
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

async fn start(runtime: OsString) -> Result<(Target, Container), String> {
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
    wait_ready(&target, Some(&container)).await?;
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
async fn wait_ready(target: &Target, container: Option<&Container>) -> Result<(), String> {
    let deadline = Instant::now() + READY_LIMIT;
    loop {
        let attempt = time::timeout(ATTEMPT_LIMIT, connect(target, "postgres")).await;
        let reason = match attempt {
            Ok(Ok(_)) => return Ok(()),
            Ok(Err(error)) => error.to_string(),
            Err(_) => format!("no answer in {ATTEMPT_LIMIT:?}"),
        };
        if Instant::now() >= deadline {
            let logs = match container {
                Some(container) => run(
                    &container.runtime,
                    &["logs", "--tail", "30", &container.name],
                )
                .await
                .unwrap_or_default(),
                None => String::new(),
            };
            return Err(format!(
                "the Postgres server did not answer in {READY_LIMIT:?} (last: {reason})\n{logs}"
            ));
        }
        time::sleep(Duration::from_millis(250)).await;
    }
}

async fn connect(target: &Target, database: &str) -> Result<Client, tokio_postgres::Error> {
    let mut config = Config::new();
    config
        .host(&target.host)
        .port(target.port)
        .user(&target.superuser.user)
        .password(&target.superuser.password)
        .dbname(database);
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(async move {
        connection.await.ok();
    });
    Ok(client)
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

/// Sixteen random hex digits.
fn token() -> String {
    format!("{:016x}", RandomState::new().hash_one(process::id()))
}

#[expect(
    clippy::print_stderr,
    reason = "the reason a test skipped is for whoever runs it"
)]
fn say(message: &str) {
    eprintln!("connectors-testkit: {message}");
}
