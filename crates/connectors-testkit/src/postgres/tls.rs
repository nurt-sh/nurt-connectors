//! The test CA and the server certificate a container's Postgres serves TLS with, the
//! certificates of clients the CA signs, and the CA and certificate a proxy that ends TLS serves
//! its clients with.

use std::path::{Path, PathBuf};
use std::{fs, io};

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};

use super::ClientCertificate;
use super::error::SetupError;

/// The files of one CA and the certificate it signed for `localhost`, all PEM.
#[derive(Debug)]
pub(super) struct Files {
    pub(super) ca: PathBuf,
}

/// The file of the CA's key, beside its certificate, from which it signs its clients'.
const CA_KEY: &str = "ca.key";

/// A certificate for the client `name`, which the CA whose files [`write`] put in `directory`
/// signed for client authentication alone.
///
/// # Panics
///
/// Where the CA's key cannot be read, or the certificate cannot be made.
pub(super) fn client(directory: &Path, name: &str) -> ClientCertificate {
    let ca_key = fs::read_to_string(directory.join(CA_KEY)).expect("the CA's key is read");
    let ca_key = KeyPair::from_pem(&ca_key).expect("the CA's key is a key");
    let issuer = Issuer::new(authority().expect("the CA's parameters"), ca_key);
    let key = KeyPair::generate().expect("a client's key");
    let mut params = CertificateParams::new(Vec::new()).expect("a client's parameters");
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    params.distinguished_name.push(DnType::CommonName, name);
    let certificate = params
        .signed_by(&key, &issuer)
        .expect("a client's certificate the CA signed");
    ClientCertificate {
        certificate: certificate.pem(),
        key: key.serialize_pem(),
    }
}

/// Makes a CA and a server certificate valid for the name `localhost` and no IP address, and
/// writes `ca.pem`, `ca.key`, `server.pem` and `server.key` into `directory`.
pub(super) fn write(directory: &Path) -> Result<Files, SetupError> {
    let made = make().map_err(SetupError::Certificates)?;
    fs::create_dir_all(directory)
        .and_then(|()| {
            fs::write(directory.join("ca.pem"), &made.ca)?;
            write_private(&directory.join(CA_KEY), &made.ca_key)?;
            fs::write(directory.join("server.pem"), &made.certificate)?;
            write_private(&directory.join("server.key"), &made.key)
        })
        .map_err(|source| SetupError::CertificateFiles {
            directory: directory.to_owned(),
            source,
        })?;
    Ok(Files {
        ca: directory.join("ca.pem"),
    })
}

struct Made {
    ca: String,
    ca_key: String,
    certificate: String,
    key: String,
}

/// The certificate a proxy that ends TLS serves its clients with, and its key, both DER.
pub(super) struct Served {
    pub(super) certificate: Vec<u8>,
    pub(super) key: Vec<u8>,
}

/// Makes a CA of a proxy's own, writes its certificate into `directory` as `ca.pem`, and returns
/// the certificate it signed for the name `localhost` and the address `127.0.0.1`, where the
/// proxy listens.
///
/// The keys are P-256 elliptic-curve keys, as a server's and a middlebox's are: a client that
/// binds its login to the certificate it sees binds it to this one, which the server, holding
/// another, refuses.
pub(super) fn proxy(directory: &Path) -> Result<Served, SetupError> {
    let made = || -> Result<(String, Served), rcgen::Error> {
        let ca_key = KeyPair::generate()?;
        let ca_params = authority()?;
        let ca = ca_params.self_signed(&ca_key)?;
        let issuer = Issuer::new(ca_params, ca_key);
        let key = KeyPair::generate()?;
        let mut params =
            CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])?;
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        params
            .distinguished_name
            .push(DnType::CommonName, "nurt-connectors testkit proxy");
        let certificate = params.signed_by(&key, &issuer)?;
        let served = Served {
            certificate: certificate.der().to_vec(),
            key: key.serialize_der(),
        };
        Ok((ca.pem(), served))
    };
    let (ca, served) = made().map_err(SetupError::Certificates)?;
    fs::write(directory.join("ca.pem"), ca).map_err(|source| SetupError::CertificateFiles {
        directory: directory.to_owned(),
        source,
    })?;
    Ok(served)
}

/// What the CA's certificate says of it, which an issuer of its key signs with.
fn authority() -> Result<CertificateParams, rcgen::Error> {
    let mut params = CertificateParams::new(Vec::new())?;
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    params
        .distinguished_name
        .push(DnType::CommonName, "nurt-connectors testkit CA");
    Ok(params)
}

fn make() -> Result<Made, rcgen::Error> {
    let ca_key = KeyPair::generate()?;
    let ca_params = authority()?;
    let ca = ca_params.self_signed(&ca_key)?;
    let ca_key_pem = ca_key.serialize_pem();
    let issuer = Issuer::new(ca_params, ca_key);

    let server_key = KeyPair::generate()?;
    let mut params = CertificateParams::new(vec!["localhost".to_owned()])?;
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    params
        .distinguished_name
        .push(DnType::CommonName, "localhost");
    let server = params.signed_by(&server_key, &issuer)?;

    Ok(Made {
        ca: ca.pem(),
        ca_key: ca_key_pem,
        certificate: server.pem(),
        key: server_key.serialize_pem(),
    })
}

#[cfg(unix)]
fn write_private(path: &Path, contents: &str) -> io::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(contents.as_bytes())
}

#[cfg(not(unix))]
fn write_private(path: &Path, contents: &str) -> io::Result<()> {
    fs::write(path, contents)
}
