//! The TLS a connection runs over: the roots it trusts, how far it checks the server, and the
//! handshake whose failure says which of the two it was.

use std::error::Error;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::{fmt, io};

use nurt_connector::{ConnectorError, Secret};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{WebPkiSupportedAlgorithms, aws_lc_rs};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{
    AlertDescription, CertificateError, ClientConfig, DigitallySignedStruct, Error as RustlsError,
    RootCertStore, SignatureScheme,
};
use tokio::net::TcpStream;
use tokio_postgres::tls::{MakeTlsConnect, TlsConnect};
use tokio_postgres_rustls::MakeRustlsConnect;

use super::watch::{Watch, Watched};
use crate::config::{TLS_MATERIAL_INVALID, TlsConfig, TlsMode};

#[cfg(test)]
mod tests;

/// The TLS client of one connection configuration, which dials with a handshake of its own.
#[derive(Clone)]
pub(super) struct Tls {
    make: MakeRustlsConnect,
}

impl fmt::Debug for Tls {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Tls").finish_non_exhaustive()
    }
}

/// The stream a handshake over a TCP stream makes.
pub(super) type Stream =
    <<MakeRustlsConnect as MakeTlsConnect<TcpStream>>::TlsConnect as TlsConnect<TcpStream>>::Stream;

/// Why a handshake did not complete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Cause {
    /// The server's certificate does not verify.
    Certificate,
    /// The server ended the handshake with an alert: it refused the client's certificate, or
    /// shares no protocol version with it.
    Alert(AlertDescription),
    /// The handshake failed for another reason of TLS's: the server's messages are not TLS's.
    Protocol,
    /// The connection failed under the handshake.
    Io,
}

/// A handshake that did not complete, and why.
#[derive(Debug)]
pub(super) struct Refused {
    pub(super) cause: Cause,
}

impl fmt::Display for Refused {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self.cause {
            Cause::Certificate => "the server's certificate does not verify",
            Cause::Alert(_) => "the server ended the TLS handshake with an alert",
            Cause::Protocol => "the TLS handshake failed",
            Cause::Io => "the connection failed during the TLS handshake",
        })
    }
}

impl Error for Refused {}

/// A handshake over one TCP stream, to be given to the driver.
pub(super) struct Secured {
    watch: Watch,
    connect: <MakeRustlsConnect as MakeTlsConnect<TcpStream>>::TlsConnect,
}

impl TlsConnect<TcpStream> for Secured {
    type Stream = Watched<Stream>;
    type Error = Refused;
    type Future = Pin<Box<dyn Future<Output = Result<Watched<Stream>, Refused>> + Send>>;

    fn connect(self, stream: TcpStream) -> Self::Future {
        Box::pin(async move {
            let stream = self
                .connect
                .connect(stream)
                .await
                .map_err(|error| Refused {
                    cause: match rustls_error(&error) {
                        Some(RustlsError::InvalidCertificate(_)) => Cause::Certificate,
                        Some(RustlsError::AlertReceived(alert)) => Cause::Alert(*alert),
                        Some(_) => Cause::Protocol,
                        None => Cause::Io,
                    },
                })?;
            Ok(self.watch.over(stream))
        })
    }
}

/// The rustls error an I/O error wraps, which `source` would skip.
fn rustls_error(error: &io::Error) -> Option<&RustlsError> {
    error.get_ref()?.downcast_ref::<RustlsError>()
}

impl Tls {
    /// The client that checks the server as `tls.mode` says, trusting `tls.ca` or the system's
    /// roots, and presenting `tls.client_cert` where there is one.
    pub(super) fn new(tls: &TlsConfig) -> Result<Self, ConnectorError> {
        let provider = Arc::new(aws_lc_rs::default_provider());
        let invalid = |field: &str| {
            ConnectorError::config(format!(
                "tls.{field} is not usable PEM of the kind it holds"
            ))
            .with_code(TLS_MATERIAL_INVALID)
        };
        let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(|_| invalid("mode"))?;
        let no_roots = || {
            ConnectorError::config(
                "tls.ca is not set and the system holds no trusted roots to check the server with",
            )
            .with_code(TLS_MATERIAL_INVALID)
        };
        let wanted = match tls.mode {
            TlsMode::Require => None,
            TlsMode::Disable | TlsMode::VerifyCa | TlsMode::VerifyFull => Some(Arc::new(
                roots(tls.ca.as_deref()).map_err(|bad| match bad {
                    Roots::Invalid => invalid("ca"),
                    Roots::Empty => no_roots(),
                })?,
            )),
        };
        let builder = match (tls.mode, wanted) {
            (TlsMode::VerifyFull | TlsMode::Disable, Some(roots)) => {
                builder.with_root_certificates((*roots).clone())
            }
            (TlsMode::VerifyCa, Some(roots)) => {
                let inner = WebPkiServerVerifier::builder_with_provider(roots, provider)
                    .build()
                    .map_err(|_| no_roots())?;
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(IgnoreName { inner }))
            }
            _ => {
                let algorithms = provider.signature_verification_algorithms;
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(AnyCertificate { algorithms }))
            }
        };
        let config = match (&tls.client_cert, &tls.client_key) {
            (Some(certificate), Some(key)) => {
                let chain = certificates(certificate).ok_or_else(|| invalid("client_cert"))?;
                let key = private_key(key).ok_or_else(|| invalid("client_key"))?;
                builder
                    .with_client_auth_cert(chain, key)
                    .map_err(|_| invalid("client_key"))?
            }
            _ => builder.with_no_client_auth(),
        };
        Ok(Self {
            make: MakeRustlsConnect::new(config),
        })
    }

    /// The handshake with the server `host`, whose name verification checks.
    pub(super) fn connector(&self, host: &str, watch: Watch) -> Secured {
        let mut make = self.make.clone();
        match MakeTlsConnect::<TcpStream>::make_tls_connect(&mut make, host) {
            Ok(connect) => Secured { watch, connect },
            Err(never) => match never {},
        }
    }
}

/// Why there are no roots to trust.
enum Roots {
    /// The PEM text configured is not certificates rustls accepts.
    Invalid,
    /// None is configured, and the system holds none.
    Empty,
}

/// The certificates `pem` holds, or the system's where there is none.
fn roots(pem: Option<&str>) -> Result<RootCertStore, Roots> {
    let mut roots = RootCertStore::empty();
    if let Some(pem) = pem {
        for certificate in certificates(pem).ok_or(Roots::Invalid)? {
            roots.add(certificate).map_err(|_| Roots::Invalid)?;
        }
        if roots.is_empty() {
            return Err(Roots::Invalid);
        }
    } else {
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        if roots.is_empty() {
            return Err(Roots::Empty);
        }
    }
    Ok(roots)
}

/// The certificates `pem` holds, in order, as the dial reads `tls.ca` and `tls.client_cert`: none
/// where a block of them does not read.
fn certificates(pem: &str) -> Option<Vec<CertificateDer<'static>>> {
    CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<Result<_, _>>()
        .ok()
}

/// The private key `pem` holds, in any form rustls reads.
fn private_key(pem: &Secret<String>) -> Option<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_slice(pem.expose().as_bytes()).ok()
}

/// A verifier that checks the chain and the signatures as the default does, and accepts a
/// certificate that is not for the name dialed.
#[derive(Debug)]
struct IgnoreName {
    inner: Arc<WebPkiServerVerifier>,
}

impl ServerCertVerifier for IgnoreName {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Err(RustlsError::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

/// A verifier that trusts whatever certificate the server shows, and checks only that the
/// server holds its key.
#[derive(Debug)]
struct AnyCertificate {
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

/// Why the handshake of the login `error` ended failed, where it did.
///
/// Under TLS 1.3 the server checks the client's certificate once the client's side of the
/// handshake is done, so a server that refuses it says so in an alert the login's first read
/// meets: the handshake's failure all the same, not a connection lost.
pub(super) fn cause(error: &tokio_postgres::Error) -> Option<Cause> {
    let mut cause = error.source();
    while let Some(next) = cause {
        if let Some(refused) = next.downcast_ref::<Refused>() {
            return Some(refused.cause);
        }
        let alerted = next.downcast_ref::<io::Error>().and_then(rustls_error);
        if let Some(RustlsError::AlertReceived(alert)) = alerted {
            return Some(Cause::Alert(*alert));
        }
        cause = next.source();
    }
    None
}

/// Whether `error` is the driver's report that the server answered a request for TLS with no.
pub(super) fn unavailable(error: &tokio_postgres::Error) -> bool {
    error
        .source()
        .is_some_and(|cause| cause.to_string() == "server does not support TLS")
}
