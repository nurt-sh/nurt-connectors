//! The databases a server makes for tests, each with a role of its own, the ways that role may log
//! in, and what a test does with them.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use tokio_postgres::Client;

use super::dropping::Dropping;
use super::error::{Refused, left_out, quoted, told};
use super::target::{Credentials, Target, connect};
use super::{Postgres, container, setup, tmpfs, token};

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
    const fn group(self) -> &'static str {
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
    pub(super) superuser: Credentials,
    /// What drops the database, which every clone holds.
    pub(super) dropping: Arc<Dropping>,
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

impl Postgres {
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
