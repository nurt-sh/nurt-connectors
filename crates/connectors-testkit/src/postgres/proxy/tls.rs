//! How a proxy's connection begins, before its messages: the client's requests for encryption
//! answered, and, where the proxy ends TLS itself, the client's TLS accepted with the proxy's own
//! certificate and the server's dialed with the server's CA, so its messages are read in the clear
//! either way.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::{fmt, fs, io};

use rustls::crypto::aws_lc_rs;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};

use crate::postgres::container::private_directory;
use crate::postgres::error::SetupError;
use crate::postgres::tls::proxy;

/// The code a client sends in place of its startup message to ask for TLS.
const TLS_REQUEST: u32 = 80_877_103;

/// The code a client sends in place of its startup message to ask for GSS encryption.
const GSS_REQUEST: u32 = 80_877_104;

/// The request for TLS a proxy that ends TLS sends the server: its length, then its code.
const TLS_REQUEST_MESSAGE: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 47];

/// The server a proxy forwards a connection to: where it listens, and the CA its certificate
/// chains to, which a proxy that ends TLS trusts.
#[derive(Clone, Debug)]
pub(super) struct Upstream {
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) ca: PathBuf,
}

/// What a proxy that ends TLS serves its clients with: its own certificate, which its own CA
/// signed, whose file it keeps in a directory of its own until it is dropped.
pub(super) struct Terminating {
    acceptor: TlsAcceptor,
    directory: PathBuf,
}

impl fmt::Debug for Terminating {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Terminating")
            .field("directory", &self.directory)
            .finish_non_exhaustive()
    }
}

impl Terminating {
    /// A CA of the proxy's own and the certificate it signed, served to each client that asks
    /// for TLS.
    ///
    /// # Panics
    ///
    /// Where the directory, the CA or the certificate cannot be made, or the TLS server cannot
    /// take them.
    pub(super) fn new() -> Self {
        let directory = private_directory().unwrap_or_else(|error| panic!("{error}"));
        let served = proxy(&directory).unwrap_or_else(|error: SetupError| {
            fs::remove_dir_all(&directory).ok();
            panic!("{error}")
        });
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(served.key));
        let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()
            .expect("the provider's protocol versions")
            .with_no_client_auth()
            .with_single_cert(vec![CertificateDer::from(served.certificate)], key)
            .expect("the TLS server takes the proxy's certificate");
        Self {
            acceptor: TlsAcceptor::from(Arc::new(config)),
            directory,
        }
    }

    /// The PEM file of the CA that signed the proxy's certificate.
    pub(super) fn ca(&self) -> PathBuf {
        self.directory.join("ca.pem")
    }
}

impl Drop for Terminating {
    /// Removes the CA's file, and its directory.
    fn drop(&mut self) {
        fs::remove_dir_all(&self.directory).ok();
    }
}

/// A connection's stream, either way: the socket itself, or TLS over it, which the proxy reads
/// and writes alike.
pub(super) enum Stream {
    /// The socket itself.
    Clear(TcpStream),
    /// TLS over the socket, a client's the proxy accepted or the server's it dialed.
    Secured(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Clear(stream) => Pin::new(stream).poll_read(context, buffer),
            Self::Secured(stream) => Pin::new(stream.as_mut()).poll_read(context, buffer),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Clear(stream) => Pin::new(stream).poll_write(context, bytes),
            Self::Secured(stream) => Pin::new(stream.as_mut()).poll_write(context, bytes),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Clear(stream) => Pin::new(stream).poll_flush(context),
            Self::Secured(stream) => Pin::new(stream.as_mut()).poll_flush(context),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Clear(stream) => Pin::new(stream).poll_shutdown(context),
            Self::Secured(stream) => Pin::new(stream.as_mut()).poll_shutdown(context),
        }
    }
}

/// The client's stream once its requests for encryption are answered, and the bytes of its
/// startup message, read from it to tell them from a request, which the message path reads first.
///
/// Where the proxy ends TLS, `terminating`, a request for TLS is granted and the handshake made
/// with the proxy's certificate; otherwise it is declined, as a request for GSS encryption always
/// is, as a server that offers neither declines them: the client goes on in the clear, or gives
/// up.
pub(super) async fn negotiated(
    client: TcpStream,
    terminating: Option<&Terminating>,
) -> io::Result<(Stream, Vec<u8>)> {
    let mut stream = Stream::Clear(client);
    loop {
        let message = startup(&mut stream).await?;
        let code = (message.len() == 8)
            .then(|| u32::from_be_bytes([message[4], message[5], message[6], message[7]]));
        stream = match (code, terminating, stream) {
            (Some(TLS_REQUEST), Some(terminating), Stream::Clear(mut socket)) => {
                socket.write_all(b"S").await?;
                let accepted = terminating.acceptor.accept(socket).await?;
                Stream::Secured(Box::new(accepted.into()))
            }
            (Some(TLS_REQUEST | GSS_REQUEST), _, mut stream) => {
                stream.write_all(b"N").await?;
                stream.flush().await?;
                stream
            }
            (_, _, stream) => return Ok((stream, message)),
        };
    }
}

/// The server's stream: the socket itself, or, where the proxy ends TLS, TLS over it, which the
/// server is asked for and which trusts `upstream`'s CA alone, for its host's name.
pub(super) async fn dialed(
    mut server: TcpStream,
    upstream: &Upstream,
    terminating: Option<&Terminating>,
) -> io::Result<Stream> {
    if terminating.is_none() {
        return Ok(Stream::Clear(server));
    }
    server.write_all(&TLS_REQUEST_MESSAGE).await?;
    let mut answer = [0; 1];
    server.read_exact(&mut answer).await?;
    if answer != *b"S" {
        return Err(io::Error::other("the server offers no TLS"));
    }
    let name = ServerName::try_from(upstream.host.clone()).map_err(io::Error::other)?;
    let secured = connector(&upstream.ca)?.connect(name, server).await?;
    Ok(Stream::Secured(Box::new(secured.into())))
}

/// A TLS client that trusts the certificates of the PEM file `ca` alone.
fn connector(ca: &Path) -> io::Result<TlsConnector> {
    let pem = fs::read(ca)?;
    let mut roots = RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(&pem) {
        roots
            .add(certificate.map_err(io::Error::other)?)
            .map_err(io::Error::other)?;
    }
    let config = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(TlsConnector::from(Arc::new(config)))
}

/// Reads one startup message, which has no type byte, or a request for encryption, which has its
/// form: its length, which counts itself, then the rest.
async fn startup(from: &mut Stream) -> io::Result<Vec<u8>> {
    let mut length = [0; 4];
    from.read_exact(&mut length).await?;
    let mut message = length.to_vec();
    message.resize(super::length_of(length, 8)?, 0);
    from.read_exact(&mut message[4..]).await?;
    Ok(message)
}
