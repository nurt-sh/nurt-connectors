//! A Postgres server tests share, a container the testkit starts or one it is told of, and one a
//! test or a bench starts for itself alone.

use std::{
    collections::hash_map::RandomState,
    env,
    ffi::OsString,
    fmt,
    hash::BuildHasher as _,
    path::{Path, PathBuf},
    process,
};

use tokio::sync::OnceCell;
use tokio_postgres::{Client, Config, NoTls, config::Host};

pub use self::certificates::ClientCertificate;
pub(crate) use self::container::Purpose;
use self::container::{Container, find_runtime, requested_major, start};
use self::error::SetupError;
pub use self::{
    error::Refused,
    proxy::{Armed, Cut, Proxy},
};

mod certificates;
mod container;
mod error;
mod proxy;
mod tls;
mod tmpfs;

#[cfg(test)]
mod tests;

/// The names of the variables that steer the testkit.
const URL_VARIABLE: &str = "NURT_TEST_POSTGRES_URL";
const CA_VARIABLE: &str = "NURT_TEST_POSTGRES_CA";
const REQUIRE_VARIABLE: &str = "NURT_REQUIRE_POSTGRES";

/// What starting the shared server came to, kept so a start that failed is not tried again by each
/// test that follows.
static SHARED: OnceCell<Result<Postgres, Failure>> = OnceCell::const_new();

/// A running Postgres server, which the tests of a process share or a test holds alone.
///
/// The server speaks TLS and plain connections on one port. Its certificate is for the name
/// `localhost` alone, so a client dialing `127.0.0.1` with verification on is refused.
#[derive(Debug)]
pub struct Postgres {
    target: Target,
    major: u32,
    container: Option<Container>,
    /// Whether each database the server makes keeps its tables on its tmpfs.
    on_tmpfs: bool,
}

/// The way a server asks a role to log in, where it is not its default, `scram-sha-256`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Login {
    /// An MD5 digest of the password, which the role's password is also stored as.
    Md5,
    /// The password itself, in the clear.
    Password,
    /// Over TLS, a certificate for the role's name that the server's CA signed, in place of a
    /// password, which only a server [asking for certificates](Postgres::asking_for_certificates)
    /// can check.
    Certificate,
}

impl Login {
    /// The role whose members the server's `pg_hba.conf` asks to log in this way.
    pub(super) const fn group(self) -> &'static str {
        match self {
            Self::Md5 => container::MD5_GROUP,
            Self::Password => container::PASSWORD_GROUP,
            Self::Certificate => container::CERTIFICATE_GROUP,
        }
    }
}

/// One database of a [`Postgres`] and how to reach it.
#[derive(Clone)]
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

#[derive(Clone)]
struct Credentials {
    user: String,
    password: String,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Credentials")
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .finish()
    }
}

impl fmt::Debug for Database {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Database")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("name", &self.name)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("ca", &self.ca)
            .field("superuser", &self.superuser)
            .finish()
    }
}

/// How to reach a server as its superuser.
#[derive(Debug, Clone)]
struct Target {
    host: String,
    port: u16,
    superuser: Credentials,
    ca: PathBuf,
}

/// Why there is no server to share.
pub(super) enum Failure {
    /// None can run here, which makes a test return early unless a server is required.
    Unavailable(String),
    /// One that should run did not, or could not be reached.
    Broken(SetupError),
}

impl Postgres {
    /// The server of this test process, started on first use; `None` where none can run.
    ///
    /// # Panics
    ///
    /// Where `NURT_REQUIRE_POSTGRES=1` and no server can run, and where a server that should
    /// start or be reached does not.
    pub async fn shared() -> Option<&'static Self> {
        match SHARED.get_or_init(open).await {
            Ok(postgres) => Some(postgres),
            Err(failure) => {
                missing(failure);
                None
            }
        }
    }

    /// A server of the caller's own, which the testkit starts whatever `NURT_TEST_POSTGRES_URL`
    /// says, so a test may [`restart`](Self::restart) it without disturbing another's; `None`
    /// where none can run.
    ///
    /// Its major is what `NURT_POSTGRES_VERSION` names, 18 where it names none, whatever server
    /// `NURT_TEST_POSTGRES_URL` names. Its container is removed by [`remove`](Self::remove), or
    /// when the process that started it ends.
    ///
    /// # Panics
    ///
    /// Where `NURT_REQUIRE_POSTGRES=1` and no server can run, and where a server that should
    /// start does not.
    pub async fn dedicated() -> Option<Self> {
        match started(Purpose::Test).await {
            Ok(postgres) => Some(postgres),
            Err(failure) => {
                missing(&failure);
                None
            }
        }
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
    /// `CONNECT`, and `USAGE` and `CREATE` on schema `public`.
    ///
    /// On a server [on a tmpfs](Self::on_tmpfs), the database keeps its tables on the tmpfs, and
    /// the role may create them there.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached or refuses the setup.
    pub async fn database(&self) -> Database {
        self.create(None)
            .await
            .expect("a role the server's default login method asks for is always created")
    }

    /// Like [`database`](Self::database), with a role whose login the server asks for in the
    /// way `login` says, where the server the testkit started is concerned: it keeps one line
    /// of its `pg_hba.conf` for each, which matches the members of a role of its own.
    ///
    /// The server's message is the error where it refuses to make the role, as a server that
    /// no longer stores MD5 passwords does for [`Login::Md5`]; a test returns early then.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached or refuses any other part of the setup.
    pub async fn database_with(&self, login: Login) -> Result<Database, Refused> {
        self.create(Some(login)).await
    }

    async fn create(&self, login: Option<Login>) -> Result<Database, Refused> {
        let id = token();
        let (name, user, password) = (format!("nurt_{id}"), format!("nurt_{id}"), token());
        let maintenance = self.superuser_client("postgres").await;
        let create = match login {
            None => format!("CREATE ROLE \"{user}\" LOGIN PASSWORD '{password}'"),
            Some(login) => format!(
                "CREATE ROLE \"{user}\" LOGIN PASSWORD '{password}' IN ROLE {}",
                login.group()
            ),
        };
        if login == Some(Login::Md5) {
            maintenance
                .batch_execute("SET password_encryption = 'md5'")
                .await
                .map_err(|error| Refused::of(&error))?;
        }
        let created = maintenance.batch_execute(&create).await;
        if login == Some(Login::Md5) {
            maintenance
                .batch_execute("RESET password_encryption")
                .await
                .expect("resetting the password encryption failed");
        }
        if let Err(error) = created {
            return Err(Refused::of(&error));
        }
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
        if self.on_tmpfs {
            tmpfs::kept(&maintenance, &name, &user).await;
        }
        Ok(Database {
            host: self.target.host.clone(),
            port: self.target.port,
            name,
            user,
            password,
            ca: self.target.ca.clone(),
            superuser: self.target.superuser.clone(),
        })
    }

    /// Ends every connection of `database` but this call's own, as `pg_terminate_backend` does.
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
        container.restart(&self.target).await;
    }

    /// Removes the container of a server the testkit started, and its files; where it did not
    /// start the server, nothing.
    ///
    /// The server's container is removed when the process that started it ends, whether or not
    /// this is called.
    pub async fn remove(&self) {
        if let Some(container) = &self.container {
            container.remove().await;
        }
    }

    /// The named volume the server's data is on, where the testkit started it with one.
    #[cfg(test)]
    pub(crate) fn volume(&self) -> Option<&str> {
        self.container.as_ref().and_then(Container::volume)
    }

    /// What the runtime of the server's container prints, run with `arguments`; none where it
    /// fails, or where the testkit did not start the server.
    #[cfg(test)]
    pub(crate) async fn ask_runtime(&self, arguments: &[&str]) -> Option<String> {
        self.container.as_ref()?.ask(arguments).await
    }

    pub(crate) async fn superuser_client(&self, database: &str) -> Client {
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

    /// This database's role, server and CA, for the database named `name`.
    pub(crate) fn named(&self, name: String) -> Self {
        Self {
            name,
            ..self.clone()
        }
    }
}

pub(crate) async fn setup(client: &Client, statement: &str) {
    client
        .batch_execute(statement)
        .await
        .unwrap_or_else(|error| panic!("setting up a test database failed: {error}"));
}

/// Says why a test has no server and returns, where none can run and none is required; panics
/// where one is required, or should have run.
pub(crate) fn missing(failure: &Failure) {
    match failure {
        Failure::Unavailable(reason) => {
            assert!(
                env::var(REQUIRE_VARIABLE).as_deref() != Ok("1"),
                "{REQUIRE_VARIABLE}=1 and no Postgres can run: {reason}"
            );
            say(&format!("skipped, no Postgres can run: {reason}"));
        }
        Failure::Broken(reason) => panic!("{reason}"),
    }
}

/// The server `NURT_TEST_POSTGRES_URL` names, or else one the testkit starts.
async fn open() -> Result<Postgres, Failure> {
    let (target, container) = if let Ok(url) = env::var(URL_VARIABLE) {
        (
            attached(&url, env::var_os(CA_VARIABLE)).map_err(Failure::Broken)?,
            None,
        )
    } else {
        let runtime = find_runtime().await?;
        let (target, container) = start(runtime, Purpose::Test)
            .await
            .map_err(Failure::Broken)?;
        (target, Some(container))
    };
    prepared(target, container).await
}

/// A server the testkit starts for `purpose`, whatever `NURT_TEST_POSTGRES_URL` says, with its
/// tablespace on the tmpfs where `purpose` gives it one.
pub(crate) async fn started(purpose: Purpose) -> Result<Postgres, Failure> {
    let runtime = find_runtime().await?;
    let (target, container) = start(runtime, purpose).await.map_err(Failure::Broken)?;
    let mut postgres = prepared(target, Some(container)).await?;
    if let Purpose::Tmpfs { .. } = purpose {
        tmpfs::tablespace(&mut postgres).await?;
    }
    Ok(postgres)
}

/// The server `target` reaches, which `container` holds where the testkit started it, once its
/// major version is read, and found to be the major asked for where the testkit started it, and
/// the roles of [`Login`] are made.
///
/// A container whose server is of another major is removed: the table of images names the wrong
/// image for the major asked for.
async fn prepared(target: Target, container: Option<Container>) -> Result<Postgres, Failure> {
    let broken = |what: &'static str, source: tokio_postgres::Error| {
        Failure::Broken(SetupError::Server { what, source })
    };
    let client = connect(&target, "postgres")
        .await
        .map_err(|error| broken("connecting to the Postgres server", error))?;
    let row = client
        .query_one(
            "SELECT current_setting('server_version_num')::int / 10000",
            &[],
        )
        .await
        .map_err(|error| broken("reading the server's version", error))?;
    let major: i32 = row.get(0);
    let major = u32::try_from(major).expect("a server version is positive");
    if let Some(container) = &container
        && let Err(refused) = requested_major().and_then(|asked| as_asked(asked, major))
    {
        container.remove().await;
        return Err(Failure::Broken(refused));
    }
    // The roles whose members log in the ways of `Login`; a server not started by the testkit
    // has no `pg_hba.conf` lines for them, which only a test of `database_with` would find.
    for group in [
        container::MD5_GROUP,
        container::PASSWORD_GROUP,
        container::CERTIFICATE_GROUP,
    ] {
        client
            .batch_execute(&format!(
                "DO $$ BEGIN CREATE ROLE {group} NOLOGIN; \
                 EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$"
            ))
            .await
            .map_err(|error| broken("making a role of the testkit", error))?;
    }
    Ok(Postgres {
        target,
        major,
        container,
        on_tmpfs: false,
    })
}

/// Refuses a server of the major `served` where the testkit asked for `asked`.
fn as_asked(asked: u32, served: u32) -> Result<(), SetupError> {
    if asked == served {
        Ok(())
    } else {
        Err(SetupError::WrongMajor { asked, served })
    }
}

/// The server `NURT_TEST_POSTGRES_URL` names.
///
/// It never prints the URL, which holds a password.
fn attached(url: &str, ca: Option<OsString>) -> Result<Target, SetupError> {
    let Some(ca) = ca else {
        return Err(SetupError::NoCa);
    };
    let ca = PathBuf::from(ca);
    if !ca.is_file() {
        return Err(SetupError::CaNotFile { path: ca });
    }
    let config: Config = url
        .parse()
        .map_err(|source| SetupError::NotAUrl { source })?;
    let Some(Host::Tcp(host)) = config.get_hosts().first() else {
        return Err(SetupError::NoHost);
    };
    let port = config.get_ports().first().copied().unwrap_or(5432);
    let user = config.get_user().ok_or(SetupError::NoUser)?;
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

/// Sixteen random hex digits.
pub(crate) fn token() -> String {
    format!("{:016x}", RandomState::new().hash_one(process::id()))
}

#[expect(
    clippy::print_stderr,
    reason = "the reason a test skipped is for whoever runs it"
)]
fn say(message: &str) {
    eprintln!("connectors-testkit: {message}");
}
