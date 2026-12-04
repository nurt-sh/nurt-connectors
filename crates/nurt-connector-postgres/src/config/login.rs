//! What the connector accepts of the server's way of logging a client in.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Whether the login binds to the TLS channel it runs over.
// `Serialize` lets the schema write the default as a document writes it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum ChannelBinding {
    /// Bind where the server offers it, and log in without where it does not.
    #[default]
    Prefer,
    /// Refuse a server that does not offer it.
    Require,
    /// Never bind.
    Disable,
}

/// Which ways of logging in the connector accepts; a server that asks for another is refused.
///
/// `SCRAM-SHA-256` is always accepted. The two weaker ways, which send a secret a listener on the
/// network could use, are accepted only where the configuration says so.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct Login {
    /// Whether the login binds to the TLS channel.
    pub channel_binding: ChannelBinding,
    /// Accept a server that asks for an MD5 login.
    pub allow_md5: bool,
    /// Accept a server that asks for the password in the clear.
    pub allow_cleartext: bool,
}
