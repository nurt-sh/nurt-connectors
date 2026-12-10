//! How the connection is secured, and the PEM material it is secured with.

use nurt_connector::{ConnectorError, Secret};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{TLS_MATERIAL_INVALID, refusal};

/// How far the connection checks the server it reaches.
// `Serialize` lets the schema write the default as a document writes it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum TlsMode {
    /// Encrypt, and check the server's certificate against the trusted roots and its host name.
    #[default]
    VerifyFull,
    /// Encrypt, and check the server's certificate against `tls.ca` alone, which it needs.
    VerifyCa,
    /// Encrypt, and trust whatever certificate the server shows.
    Require,
    /// Send everything in the clear; `allow_plaintext` must say so too.
    Disable,
}

/// The connection's TLS: its mode and the certificates it trusts and presents.
///
/// Material is PEM text, never a path: the host resolves a reference such as
/// `"${file:/etc/nurt/pg-ca.pem}"` before the connector sees its configuration.
#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, default)]
pub struct TlsConfig {
    /// How far the server is checked.
    pub mode: TlsMode,
    /// PEM text of the CA certificates to trust; the system's roots where absent, which only
    /// `verify-full` takes.
    pub ca: Option<String>,
    /// PEM text of the client's certificate chain.
    pub client_cert: Option<String>,
    /// PEM text of the client's key.
    pub client_key: Option<Secret<String>>,
}

impl TlsConfig {
    /// Refuses material that the mode would not use, `verify-ca` without the CA it needs, a
    /// client certificate without its key or the reverse, and any material that is not PEM of the
    /// kind its field holds.
    pub(super) fn validate(&self) -> Result<(), ConnectorError> {
        if self.mode == TlsMode::Disable
            && (self.ca.is_some() || self.client_cert.is_some() || self.client_key.is_some())
        {
            return Err(refusal(
                super::CONNECTION_AMBIGUOUS,
                "TLS material is set but tls.mode is disable, which uses none",
            ));
        }
        if self.client_cert.is_some() != self.client_key.is_some() {
            return Err(refusal(
                super::CLIENT_IDENTITY_INCOMPLETE,
                "tls.client_cert and tls.client_key are given together or not at all",
            ));
        }
        if self.mode == TlsMode::Require && self.ca.is_some() {
            return Err(refusal(
                super::CONNECTION_AMBIGUOUS,
                "tls.ca is set but tls.mode is require, which trusts any certificate",
            )
            .with_hint("use verify-ca or verify-full"));
        }
        // Any root of the system's signs a certificate for a name its holder controls, so where
        // the name is not checked, those roots would authenticate no server.
        if self.mode == TlsMode::VerifyCa && self.ca.is_none() {
            return Err(refusal(
                super::TLS_CA_MISSING,
                "tls.mode verify-ca checks no host name, so it needs tls.ca: the system's roots \
                 would trust a certificate of any name they signed",
            )
            .with_hint("set tls.ca, or use verify-full"));
        }
        let invalid = |field| {
            refusal(
                TLS_MATERIAL_INVALID,
                format!("tls.{field} is not PEM text of the kind it holds"),
            )
        };
        if let Some(ca) = &self.ca
            && !is_pem(ca, |label| label == "CERTIFICATE")
        {
            return Err(invalid("ca"));
        }
        if let Some(cert) = &self.client_cert
            && !is_pem(cert, |label| label == "CERTIFICATE")
        {
            return Err(invalid("client_cert"));
        }
        if let Some(key) = &self.client_key
            && !is_pem(key.expose(), |label| label.ends_with("PRIVATE KEY"))
        {
            return Err(invalid("client_key"));
        }
        Ok(())
    }
}

/// Whether `text` is PEM: one block or more, each a `BEGIN` line, base64 and a matching `END`
/// line, and each block's label one `label` accepts.
///
/// A line outside the blocks is text that explains them, as RFC 7468 allows and the reader the
/// dial uses skips: a CA bundle's `# label` before each certificate, or the attributes
/// `openssl pkcs12` writes before a key. A line that starts a block must be a whole `BEGIN` line.
fn is_pem(text: &str, label: impl Fn(&str) -> bool) -> bool {
    let mut lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
    let mut blocks = 0;
    while let Some(line) = lines.next() {
        let Some(begin) = line.strip_prefix("-----BEGIN ") else {
            continue;
        };
        let Some(name) = begin.strip_suffix("-----") else {
            return false;
        };
        if !label(name) {
            return false;
        }
        let mut body = String::new();
        loop {
            match lines.next() {
                None => return false,
                Some(line) if line.starts_with("-----END ") => {
                    if line
                        .strip_prefix("-----END ")
                        .and_then(|r| r.strip_suffix("-----"))
                        != Some(name)
                    {
                        return false;
                    }
                    break;
                }
                Some(line) => body.push_str(line),
            }
        }
        if !is_base64(&body) {
            return false;
        }
        blocks += 1;
    }
    blocks > 0
}

/// Whether `body` is standard base64 with its padding, and not empty.
fn is_base64(body: &str) -> bool {
    let data = body.trim_end_matches('=');
    let padding = body.len() - data.len();
    !data.is_empty()
        && body.len().is_multiple_of(4)
        && padding <= 2
        && data
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'+' || byte == b'/')
}
