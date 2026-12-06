//! How a server is reached as its superuser: where it listens, the superuser's credentials, and
//! the connection, from a URL `NURT_TEST_POSTGRES_URL` gives or from what the testkit started.

use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;

use tokio_postgres::{Client, Config, NoTls, config::Host};

use super::error::SetupError;

/// A role and its password.
#[derive(Clone)]
pub(super) struct Credentials {
    pub(super) user: String,
    pub(super) password: String,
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

/// How to reach a server as its superuser.
///
/// Its `Debug` names the server, its host, port and superuser's role, though never the
/// password: no error or log line formats it.
#[derive(Debug, Clone)]
pub(super) struct Target {
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) superuser: Credentials,
    pub(super) ca: PathBuf,
}

impl Target {
    /// What names a connection of this target's superuser to `database`, and its secret: its
    /// host, port, role, password and database.
    pub(super) fn parts(&self, database: &str) -> Vec<String> {
        vec![
            self.host.clone(),
            self.port.to_string(),
            self.superuser.user.clone(),
            self.superuser.password.clone(),
            database.to_owned(),
        ]
    }
}

/// The server `NURT_TEST_POSTGRES_URL` names.
///
/// It never prints the URL, which holds a password.
pub(super) fn attached(url: &str, ca: Option<OsString>) -> Result<Target, SetupError> {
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

/// A plain connection of `target`'s superuser to `database`, its connection driven on the
/// caller's runtime.
pub(super) async fn connect(
    target: &Target,
    database: &str,
) -> Result<Client, tokio_postgres::Error> {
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
