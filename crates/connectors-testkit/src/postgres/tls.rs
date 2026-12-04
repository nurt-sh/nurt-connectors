//! The test CA and the server certificate a container's Postgres serves TLS with.

use std::{
    fs, io,
    path::{Path, PathBuf},
};

use super::error::SetupError;

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};

/// The files of one CA and the certificate it signed for `localhost`, all PEM.
#[derive(Debug)]
pub(super) struct Files {
    pub(super) ca: PathBuf,
}

/// Makes a CA and a server certificate valid for the name `localhost` and no IP address, and
/// writes `ca.pem`, `server.pem` and `server.key` into `directory`.
pub(super) fn write(directory: &Path) -> Result<Files, SetupError> {
    let made = make().map_err(SetupError::Certificates)?;
    fs::create_dir_all(directory)
        .and_then(|()| {
            fs::write(directory.join("ca.pem"), &made.ca)?;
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
    certificate: String,
    key: String,
}

fn make() -> Result<Made, rcgen::Error> {
    let ca_key = KeyPair::generate()?;
    let mut ca_params = CertificateParams::new(Vec::new())?;
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "nurt-connectors testkit CA");
    let ca = ca_params.self_signed(&ca_key)?;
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
        certificate: server.pem(),
        key: server_key.serialize_pem(),
    })
}

#[cfg(unix)]
fn write_private(path: &Path, contents: &str) -> io::Result<()> {
    use std::{io::Write as _, os::unix::fs::OpenOptionsExt as _};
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
