//! A server that asks its clients for certificates, and the certificates its CA signs for them.

use std::fmt;

use super::{Postgres, Purpose, missing, started};

/// A client's certificate and its key, both PEM.
#[derive(Clone)]
pub struct ClientCertificate {
    /// The certificate.
    pub certificate: String,
    /// The certificate's key.
    pub key: String,
}

impl fmt::Debug for ClientCertificate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ClientCertificate")
            .field("certificate", &self.certificate)
            .field("key", &"<redacted>")
            .finish()
    }
}

impl Postgres {
    /// A server of the caller's own, as [`dedicated`](Self::dedicated) starts one, that asks each
    /// client over TLS for a certificate and refuses one its CA did not sign; `None` where none
    /// can run.
    ///
    /// A client that presents none is not refused for it, but a role made by
    /// [`database_with`](Self::database_with) for [`Login::Certificate`](super::Login) logs in
    /// over TLS by a certificate for its name alone: one that
    /// [`client_certificate`](Self::client_certificate) gives.
    ///
    /// # Panics
    ///
    /// As [`dedicated`](Self::dedicated) panics.
    pub async fn asking_for_certificates() -> Option<Self> {
        match started(Purpose::Certificates).await {
            Ok(postgres) => Some(postgres),
            Err(failure) => {
                missing(&failure);
                None
            }
        }
    }

    /// A certificate for a client that logs in as `user`, which the server's CA signed, and its
    /// key; `None` where the testkit did not start the server, and so holds no key of its CA.
    ///
    /// # Panics
    ///
    /// Where the certificate cannot be made.
    pub fn client_certificate(&self, user: &str) -> Option<ClientCertificate> {
        Some(self.container.as_ref()?.client(user))
    }
}
