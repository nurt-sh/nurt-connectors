//! The Postgres of a CLI example: the connection string its README exports, held to the server its
//! compose file starts, and the SQL its `psql` runs, which the harness runs on its own server.

#[cfg(test)]
mod tests;

use std::path::Path;

use connectors_testkit::Database;
use tokio_postgres::{NoTls, SimpleQueryMessage};

use crate::Failure;
use crate::command::Psql;
use crate::compose::Compose;

/// The parts of a connection string of the form `postgres://user:password@host:port/database`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Parts {
    user: String,
    password: String,
    host: String,
    port: String,
    database: String,
}

impl Parts {
    /// The parts of `url`, where it is a connection string of that form.
    pub(crate) fn parse(url: &str) -> Option<Self> {
        let rest = url.strip_prefix("postgres://")?;
        let (login, server) = rest.split_once('@')?;
        let (user, password) = login.split_once(':')?;
        let (address, database) = server.split_once('/')?;
        let (host, port) = address.split_once(':')?;
        Some(Self {
            user: user.to_owned(),
            password: password.to_owned(),
            host: host.to_owned(),
            port: port.to_owned(),
            database: database.to_owned(),
        })
    }

    /// The parts of the server `compose` starts, reached on this machine's loopback.
    pub(crate) fn of(compose: &Compose) -> Result<Self, Failure> {
        Ok(Self {
            user: Compose::field(compose.user.as_deref(), "POSTGRES_USER")?.to_owned(),
            password: Compose::field(compose.password.as_deref(), "POSTGRES_PASSWORD")?.to_owned(),
            host: "127.0.0.1".to_owned(),
            port: Compose::field(compose.port.as_deref(), "a port of the loopback")?.to_owned(),
            database: Compose::field(compose.database.as_deref(), "POSTGRES_DB")?.to_owned(),
        })
    }

    /// The name of the first part in which these differ from `other`, none where none does.
    pub(crate) fn differing(&self, other: &Self) -> Option<&'static str> {
        [
            ("user", self.user == other.user),
            ("password", self.password == other.password),
            ("host", self.host == other.host),
            ("port", self.port == other.port),
            ("database", self.database == other.database),
        ]
        .into_iter()
        .find_map(|(part, same)| (!same).then_some(part))
    }
}

/// The connection string of `database`, reached in the clear, as an example's document reaches
/// the server its compose file starts.
pub(crate) fn connection_string(database: &Database) -> String {
    format!(
        "postgres://{}:{}@{}:{}/{}",
        database.user, database.password, database.host, database.port, database.name
    )
}

/// What each secret part of `database` is named where a failure would hold it, beside the part.
pub(crate) fn secrets(database: &Database) -> [(&'static str, &str); 3] {
    [
        ("password", database.password.as_str()),
        ("user", database.user.as_str()),
        ("database", database.name.as_str()),
    ]
}

/// `text` with each part of `database`'s connection string replaced by the part's name.
pub(crate) fn scrubbed(text: &str, database: &Database) -> String {
    let mut text = text.to_owned();
    for (part, value) in secrets(database) {
        text = text.replace(value, &format!("<{part}>"));
    }
    let server = format!("{}:{}", database.host, database.port);
    text.replace(&server, "<server>")
}

/// What `psql` prints running its statements, or its file of the directory `work`, on `database`:
/// each row's columns, as the server writes them, joined by `|`, a null empty.
pub(crate) async fn psql(
    database: &Database,
    psql: &Psql,
    compose: &Compose,
    work: &Path,
) -> Result<Vec<String>, Failure> {
    let parts = Parts::of(compose)?;
    if psql.user != parts.user || psql.database != parts.database {
        return Err(Failure::new(
            "psql logs in as a role or to a database other than compose's",
        ));
    }
    let mut queries = psql.statements.clone();
    if let Some(file) = &psql.file {
        let text = std::fs::read_to_string(work.join(file))
            .map_err(|error| Failure::new(format!("reading {file}: {error}")))?;
        queries.push(text);
    }
    let said = |error: tokio_postgres::Error| Failure::new(database.said(&error));
    let (client, connection) = tokio_postgres::connect(&connection_string(database), NoTls)
        .await
        .map_err(said)?;
    let connection = tokio::spawn(connection);
    let mut printed = Vec::new();
    for query in &queries {
        for message in client.simple_query(query).await.map_err(said)? {
            if let SimpleQueryMessage::Row(row) = message {
                if !psql.rows {
                    return Err(Failure::new(
                        "psql prints rows here only as -tA prints them",
                    ));
                }
                let columns: Vec<&str> = (0..row.len())
                    .map(|index| row.get(index).unwrap_or(""))
                    .collect();
                printed.push(columns.join("|"));
            }
        }
    }
    drop(client);
    connection
        .await
        .map_err(|error| Failure::new(format!("the connection's task: {error}")))?
        .map_err(said)?;
    Ok(printed)
}
