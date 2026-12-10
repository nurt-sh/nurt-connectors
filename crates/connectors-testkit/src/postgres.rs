//! A Postgres server tests share, a container the testkit starts or one it is told of, and one a
//! test or a bench starts for itself alone.

use std::{
    collections::hash_map::RandomState,
    env, fmt,
    hash::BuildHasher as _,
    path::{Path, PathBuf},
    process,
    sync::Arc,
};

use tokio::sync::OnceCell;
use tokio_postgres::Client;

pub use self::certificates::ClientCertificate;
pub(crate) use self::container::Purpose;
use self::container::{Container, as_asked, find_runtime, requested_major, start};
use self::dropping::Dropping;
use self::error::{SetupError, left_out, quoted, told};
use self::target::{Credentials, Target, attached, connect};
pub use self::{
    error::Refused,
    proxy::{Armed, Counts, Cut, Held, Proxy},
};

mod certificates;
mod container;
mod dropping;
mod error;
mod proxy;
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
///
/// The database is dropped as its last clone is, as a test that made it ends, so a server that
/// many runs reuse does not keep every database each made; and with it each role whose name
/// starts with the database's: its own, each [grantee](Self::grantee), and each a test names after
/// it, as `{name}_keeper`.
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
    /// What drops the database, which every clone holds.
    dropping: Arc<Dropping>,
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
            .finish_non_exhaustive()
    }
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
        self.create(None, None)
            .await
            .expect("a role the server's default login method asks for is always created")
    }

    /// Like [`database`](Self::database), made from `template0` in `UTF8` with `locale`, the
    /// locale clauses of `CREATE DATABASE`, so its default collation, and the order of its text,
    /// is that locale's rather than the server's.
    ///
    /// `locale` is written into the statement as it is, a test's own literal: one clause or
    /// several, as `LOCALE 'C'`, `LC_COLLATE 'C' LC_CTYPE 'en_US.utf8'`,
    /// `LOCALE_PROVIDER icu ICU_LOCALE 'en' LOCALE 'C'`, with `ICU_RULES` on 16 and later, or
    /// `LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'` on 17 and later. The role holds what
    /// [`database`](Self::database)'s holds, and no more: an extension a test needs, as `citext`,
    /// the test makes through [`Database::execute`].
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached or refuses the setup, as it refuses a locale it does not
    /// have or a clause its major does not know.
    pub async fn database_in(&self, locale: &str) -> Database {
        self.create(None, Some(locale))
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
        self.create(Some(login), None).await
    }

    /// A database as [`database`](Self::database) makes one, its role logging in as `login`
    /// says where it is given, made in `locale` where it is given.
    ///
    /// What drops the database is taken as soon as its role is made, so a step that fails after
    /// it, as the making of the database in a locale the server lacks, drops the role, and the
    /// database where it was made, as its panic unwinds.
    async fn create(
        &self,
        login: Option<Login>,
        locale: Option<&str>,
    ) -> Result<Database, Refused> {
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
        let mut parts = self.target.parts(&name);
        parts.extend(quoted(&create));
        if login == Some(Login::Md5) {
            maintenance
                .batch_execute("SET password_encryption = 'md5'")
                .await
                .map_err(|error| Refused::of(&error, &parts))?;
        }
        let created = maintenance
            .batch_execute(&create)
            .await
            .map(|()| Dropping::of(&self.target, &name));
        if login == Some(Login::Md5) {
            let reset = maintenance.batch_execute("RESET password_encryption").await;
            reset.unwrap_or_else(|error| {
                let told = told(&error, &parts);
                panic!("resetting the password encryption failed: {told}")
            });
        }
        let dropping = created.map_err(|error| Refused::of(&error, &parts))?;
        let target = &self.target;
        made(&maintenance, target, &name, locale).await;
        let revoke = format!("REVOKE ALL ON DATABASE \"{name}\" FROM PUBLIC");
        setup(&maintenance, target, &revoke).await;
        let grant = format!("GRANT CONNECT ON DATABASE \"{name}\" TO \"{user}\"");
        setup(&maintenance, target, &grant).await;
        let own = self.superuser_client(&name).await;
        let granted = format!("GRANT USAGE, CREATE ON SCHEMA public TO \"{user}\"");
        setup(&own, target, &granted).await;
        if self.on_tmpfs {
            tmpfs::kept(&maintenance, target, &name, &user).await;
        }
        Ok(Database {
            host: self.target.host.clone(),
            port: self.target.port,
            name,
            user,
            password,
            ca: self.target.ca.clone(),
            superuser: self.target.superuser.clone(),
            dropping,
        })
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
        connect(&target, &self.name).await.unwrap_or_else(|error| {
            let mut parts = target.parts(&self.name);
            parts.push(self.user.clone());
            let told = told(&error, &parts);
            panic!("connecting to the database failed: {told}")
        })
    }

    /// Runs `statements`, one or more of a test's own, as the server's superuser in this database.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached, and where it refuses a statement, as
    /// [`refused`](Self::refused) words it.
    pub async fn execute(&self, statements: &str) {
        let admin = self.admin().await;
        if let Err(error) = admin.batch_execute(statements).await {
            panic!("{}", self.refused(statements, &error));
        }
    }

    /// What the server said of `error`, its `SQLSTATE` and message, or, where it did not answer,
    /// the client's words and their causes, with this database's secrets left out: the server's
    /// host, port, superuser and password, the database's name, and its role and the role's
    /// password, and so each role a test names after the database.
    pub fn said(&self, error: &tokio_postgres::Error) -> String {
        told(error, &self.parts())
    }

    /// What a test shows of `statements`, which the server refused with `error`: the statements
    /// and what the server said, as [`said`](Self::said) words it, with each name and literal the
    /// statements quote also left out, as a password a statement sets is.
    pub fn refused(&self, statements: &str, error: &tokio_postgres::Error) -> String {
        let mut parts = self.parts();
        parts.extend(quoted(statements));
        let shown = left_out(statements.to_owned(), &parts);
        format!("{shown}: {}", told(error, &parts))
    }

    /// What names this database and its secrets: the server's host, port, superuser and password,
    /// the database's name, and its role and the role's password.
    fn parts(&self) -> Vec<String> {
        let mut parts = self.dropping.target.parts(&self.name);
        parts.extend([self.user.clone(), self.password.clone()]);
        parts
    }

    /// Makes the schema `name`, owned by this database's role, which may then create in it.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached or refuses the schema.
    pub async fn schema(&self, name: &str) {
        let schema = format!(
            "CREATE SCHEMA {} AUTHORIZATION {}",
            identifier(name),
            identifier(&self.user)
        );
        self.execute(&schema).await;
    }

    /// This database, reached as a new role that logs in to it and holds nothing else: it owns
    /// nothing, so it reads only what a test grants it, and row-level security binds it.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached or refuses the role.
    pub async fn grantee(&self) -> Self {
        // Named after the database, so the database's drop drops the role.
        let (user, password) = (format!("{}_grantee_{}", self.name, token()), token());
        let target = Target {
            host: self.host.clone(),
            port: self.port,
            superuser: self.superuser.clone(),
            ca: self.ca.clone(),
        };
        let admin = self.admin().await;
        let role = format!("CREATE ROLE \"{user}\" LOGIN PASSWORD '{password}'");
        setup(&admin, &target, &role).await;
        let grant = format!("GRANT CONNECT ON DATABASE \"{}\" TO \"{user}\"", self.name);
        setup(&admin, &target, &grant).await;
        Self {
            user,
            password,
            ..self.clone()
        }
    }

    /// This database's role, server and CA, for the database named `name`, which is dropped as
    /// the last clone of what this returns is.
    pub(crate) fn named(&self, name: String) -> Self {
        let dropping = Dropping::of(&self.dropping.target, &name);
        Self {
            name,
            dropping,
            ..self.clone()
        }
    }
}

/// `name` as one quoted identifier.
fn identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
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

/// Makes the database `name`, from `template0` in `UTF8` with `locale` where it is given, through
/// `maintenance`, a superuser's client of the server `target` reaches.
///
/// # Panics
///
/// Where the server refuses it, as [`setup`] does, leaving out the parts of the target and the
/// database's name alone: the locale's literals are a test's own, and say what was refused.
async fn made(maintenance: &Client, target: &Target, name: &str, locale: Option<&str>) {
    let made = match locale {
        None => format!("CREATE DATABASE \"{name}\""),
        Some(locale) => {
            format!("CREATE DATABASE \"{name}\" TEMPLATE template0 ENCODING 'UTF8' {locale}")
        }
    };
    maintenance
        .batch_execute(&made)
        .await
        .unwrap_or_else(|error| {
            let told = told(&error, &target.parts(name));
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
        let told = told(&source, &target.parts("postgres"));
        Failure::Broken(SetupError::Server { what, told })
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
