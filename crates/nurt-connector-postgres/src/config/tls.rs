//! How the connection is secured, and the PEM material it is secured with.

use nurt_connector::{ConnectorError, Secret};
use rustls::pki_types::pem::{PemObject, SectionKind};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{TLS_MATERIAL_INVALID, refusal};

/// The kind of block `tls.ca` and `tls.client_cert` hold.
const CERTIFICATES: [SectionKind; 1] = [SectionKind::Certificate];

/// The kinds of block `tls.client_key` holds, each a key the dial reads, none encrypted: `PKCS #8`,
/// `PKCS #1` and `SEC1`.
const KEYS: [SectionKind; 3] = [
    SectionKind::PrivateKey,
    SectionKind::RsaPrivateKey,
    SectionKind::EcPrivateKey,
];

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
            && !is_pem(ca, &CERTIFICATES)
        {
            return Err(invalid("ca"));
        }
        if let Some(cert) = &self.client_cert
            && !is_pem(cert, &CERTIFICATES)
        {
            return Err(invalid("client_cert"));
        }
        if let Some(key) = &self.client_key
            && !is_pem(key.expose(), &KEYS)
        {
            return Err(invalid("client_key"));
        }
        Ok(())
    }
}

/// Whether `text` is PEM the dial reads, by the reader it reads with: one block or more, each of
/// a kind `kinds` holds and of bytes, and none the reader cannot read.
///
/// The reader skips text outside the blocks, as RFC 7468 allows, such as a CA bundle's `# label`
/// before each certificate or the attributes `openssl pkcs12` writes before a key, and a block of
/// a label it does not know, such as the parameters `openssl ecparam` writes before a key. It
/// cannot read a block whose `BEGIN` line does not start its line or ends in more than spaces after
/// its dashes, whose `END` line does not start its line or is missing, or whose body is not
/// base64. A block of a kind the field does not hold, as a key in `tls.ca`, is refused, as no use
/// of the field reads it.
fn is_pem(text: &str, kinds: &[SectionKind]) -> bool {
    let mut blocks = 0;
    for block in <(SectionKind, Vec<u8>)>::pem_slice_iter(text.as_bytes()) {
        match block {
            Ok((kind, bytes)) if kinds.contains(&kind) && !bytes.is_empty() => blocks += 1,
            _ => return false,
        }
    }
    blocks > 0
}
