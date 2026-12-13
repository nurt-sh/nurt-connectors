//! What an example's `compose.yaml` says of the server it starts.

#[cfg(test)]
mod tests;

use crate::Failure;

/// The project and the Postgres service an example's compose file starts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Compose {
    /// The project's name, its top-level `name:`.
    pub(crate) name: Option<String>,
    /// The services it starts, by name.
    pub(crate) services: Vec<String>,
    /// The role the server makes, `POSTGRES_USER`.
    pub(crate) user: Option<String>,
    /// That role's password, `POSTGRES_PASSWORD`.
    pub(crate) password: Option<String>,
    /// The database the server makes, `POSTGRES_DB`.
    pub(crate) database: Option<String>,
    /// The port of this machine's loopback the server is published on.
    pub(crate) port: Option<String>,
}

impl Compose {
    /// What `text`, a compose file, says, line by line: the forms the examples write.
    pub(crate) fn parse(text: &str) -> Self {
        let mut compose = Self::default();
        let mut in_services = false;
        for line in text.lines() {
            let trimmed = line.trim();
            if !line.starts_with(' ') {
                in_services = trimmed == "services:";
                if let Some(name) = trimmed.strip_prefix("name:") {
                    compose.name = Some(name.trim().to_owned());
                }
                continue;
            }
            let indent = line.len() - line.trim_start().len();
            if in_services
                && indent == 2
                && let Some(service) = trimmed.strip_suffix(':')
            {
                compose.services.push(service.to_owned());
            }
            let value = |key: &str| Some(trimmed.strip_prefix(key)?.trim().to_owned());
            compose.user = compose.user.or_else(|| value("POSTGRES_USER:"));
            compose.password = compose.password.or_else(|| value("POSTGRES_PASSWORD:"));
            compose.database = compose.database.or_else(|| value("POSTGRES_DB:"));
            if let Some(published) = trimmed.strip_prefix("- \"127.0.0.1:") {
                compose.port = published.split_once(':').map(|(port, _)| port.to_owned());
            }
        }
        compose
    }

    /// The value of `field`, which compose sets as `name`.
    pub(crate) fn field<'a>(field: Option<&'a str>, name: &str) -> Result<&'a str, Failure> {
        field.ok_or_else(|| Failure::new(format!("compose.yaml sets no {name}")))
    }
}
