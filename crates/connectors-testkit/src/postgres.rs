//! A Postgres server tests share, a container the testkit starts or one it is told of, and one a
//! test or a bench starts for itself alone: a server a test silences among them, and a primary
//! and a standby that streams from it.

use std::collections::hash_map::RandomState;
use std::ffi::OsString;
use std::hash::BuildHasher as _;
use std::path::Path;
use std::{env, process};

use tokio::sync::OnceCell;
use tokio_postgres::Client;

pub use self::certificates::ClientCertificate;
pub(crate) use self::container::Purpose;
use self::container::{
    Container, Network, Place, as_asked, find_runtime, requested_major, start, start_in,
};
pub use self::database::{Database, Login};
pub use self::error::Refused;
use self::error::{SetupError, quoted, told};
pub use self::proxy::{Armed, Counts, Cut, Held, Proxy};
pub use self::standby::StandbyPair;
use self::target::{Credentials, Target, attached, connect};

mod certificates;
mod container;
mod database;
mod dropping;
mod error;
mod proxy;
mod silence;
mod standby;
mod target;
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
    /// Whether the server is a test's own, which the testkit started for it alone, rather than
    /// the server the tests of a process share.
    own: bool,
    /// The network of its own a test may cut the server from, where it was started on one.
    network: Option<Network>,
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

    /// Ends every connection of `database` but this call's own, as `pg_terminate_backend` does.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached.
    pub async fn terminate(&self, database: &Database) {
        let maintenance = self.superuser_client("postgres").await;
        let ended = maintenance
            .query(
                "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity \
                 WHERE datname = $1 AND pid <> pg_backend_pid()",
                &[&database.name],
            )
            .await;
        ended.unwrap_or_else(|error| {
            let told = told(&error, &self.target.parts(&database.name));
            panic!("ending the connections of a database failed: {told}")
        });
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

    /// Stops the server at once, at the point the caller chooses, as `pg_ctl stop -m immediate`
    /// does, and starts it again: the server answers again as this returns, its data kept.
    ///
    /// It is a crash of the server's processes, not of the machine: each backend ends without a
    /// word to its client but the server's last message, no checkpoint is written, and the
    /// server recovers from its write-ahead log as it starts. The system's page cache keeps what
    /// the processes wrote, so a server that syncs nothing to disk, as a test's does, loses no
    /// transaction it answered was committed; one it had not answered may have landed or not.
    /// What the server counted, as `pg_stat_user_tables` shows it, is lost with the crash, where
    /// a [`restart`](Self::restart) keeps it.
    ///
    /// # Panics
    ///
    /// Where the server is not the caller's own, as the server [`shared`](Self::shared) gives is
    /// not, and where it does not come back.
    pub async fn crash(&self) {
        assert!(
            self.own,
            "crash needs a server of the test's own, which `dedicated` starts: the shared \
             server's other tests would lose their sessions with it"
        );
        let container = self
            .container
            .as_ref()
            .expect("a server of the test's own is one the testkit started");
        container.crash(&self.target).await;
    }

    /// Removes the container of a server the testkit started, and its files, and then the network
    /// of its own where it has one; where it did not start the server, nothing.
    ///
    /// The server's container and its network are removed when the process that started them
    /// ends, whether or not this is called.
    pub async fn remove(&self) {
        if let Some(container) = &self.container {
            container.remove().await;
        }
        if let Some(network) = &self.network {
            network.remove().await;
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
            .unwrap_or_else(|error| {
                let told = told(&error, &self.target.parts(database));
                panic!("connecting to the Postgres server failed: {told}")
            })
    }

    /// Runs `statement`, a step of a test database's setup, on `client`, this server's
    /// superuser's, as [`setup`] does.
    pub(crate) async fn setup(&self, client: &Client, statement: &str) {
        setup(client, &self.target, statement).await;
    }
}

/// Runs `statement`, a step of a test database's setup, on `client`, a superuser's of the server
/// `target` reaches.
///
/// # Panics
///
/// Where the server refuses it, with its `SQLSTATE` and message, leaving out the parts of the
/// target and the names and the password the statement quotes.
async fn setup(client: &Client, target: &Target, statement: &str) {
    client
        .batch_execute(statement)
        .await
        .unwrap_or_else(|error| {
            let mut parts = target.parts("");
            parts.extend(quoted(statement));
            let told = told(&error, &parts);
            panic!("setting up a test database failed: {told}")
        });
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
    let mut postgres = started_in(runtime, purpose, Place::Alone, None).await?;
    if let Purpose::Tmpfs { .. } = purpose {
        tmpfs::tablespace(&mut postgres).await?;
    }
    Ok(postgres)
}

/// A server of the caller's own, which the testkit starts in a container of `runtime`'s for
/// `purpose` where `place` puts it, its superuser's password `password` where it is given, a new
/// one where it is not.
async fn started_in(
    runtime: OsString,
    purpose: Purpose,
    place: Place,
    password: Option<&str>,
) -> Result<Postgres, Failure> {
    let (target, container) = start_in(runtime, purpose, place, password)
        .await
        .map_err(Failure::Broken)?;
    let mut postgres = prepared(target, Some(container)).await?;
    postgres.own = true;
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
        let told = told(&source, &target.parts("postgres"));
        Failure::Broken(SetupError::Server { what, told })
    };
    let client = connect(&target, "postgres")
        .await
        .map_err(|error| broken("connecting to the Postgres server", error))?;
    let row = client
        .query_one(
            "SELECT current_setting('server_version_num')::int / 10000, pg_is_in_recovery()",
            &[],
        )
        .await
        .map_err(|error| broken("reading the server's version", error))?;
    let (major, standby): (i32, bool) = row
        .try_get(0)
        .and_then(|major| Ok((major, row.try_get(1)?)))
        .map_err(|error| broken("reading the server's version", error))?;
    let major = u32::try_from(major).expect("a server version is positive");
    if let Some(container) = &container
        && let Err(refused) = requested_major().and_then(|asked| as_asked(asked, major))
    {
        container.remove().await;
        return Err(Failure::Broken(refused));
    }
    // The roles whose members log in the ways of `Login`; a server not started by the testkit
    // has no `pg_hba.conf` lines for them, which only a test of `database_with` would find. A
    // standby holds its primary's, which it takes no write to make.
    let groups: &[&str] = if standby {
        &[]
    } else {
        &[
            container::MD5_GROUP,
            container::PASSWORD_GROUP,
            container::CERTIFICATE_GROUP,
        ]
    };
    for group in groups {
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
        own: false,
        network: None,
    })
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
