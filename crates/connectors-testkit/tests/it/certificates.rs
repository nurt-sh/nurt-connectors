//! A server that asks its clients for certificates, and the certificates its CA signs for them.

use std::sync::Arc;

use connectors_testkit::{ClientCertificate, Database, Login, Postgres};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ClientConfig, RootCertStore};
use tokio_postgres::config::SslMode;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Config};
use tokio_postgres_rustls::MakeRustlsConnect;

/// A connection to `database` over TLS that trusts the server's CA, presenting `certificate`
/// where there is one, and no password.
async fn connect(
    database: &Database,
    certificate: Option<&ClientCertificate>,
) -> Result<Client, tokio_postgres::Error> {
    let ca = std::fs::read(&database.ca).expect("the CA file");
    let mut roots = RootCertStore::empty();
    for found in CertificateDer::pem_slice_iter(&ca) {
        roots
            .add(found.expect("a PEM certificate"))
            .expect("a certificate rustls accepts");
    }
    let builder = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("versions")
    .with_root_certificates(roots);
    let tls = match certificate {
        Some(certificate) => {
            let chain = CertificateDer::pem_slice_iter(certificate.certificate.as_bytes())
                .collect::<Result<Vec<_>, _>>()
                .expect("a PEM certificate");
            let key = PrivateKeyDer::from_pem_slice(certificate.key.as_bytes()).expect("a key");
            builder
                .with_client_auth_cert(chain, key)
                .expect("a client identity")
        }
        None => builder.with_no_client_auth(),
    };
    let mut config = Config::new();
    config
        .host(&database.host)
        .port(database.port)
        .dbname(&database.name)
        .user(&database.user)
        .ssl_mode(SslMode::Require);
    let (client, connection) = config.connect(MakeRustlsConnect::new(tls)).await?;
    tokio::spawn(connection);
    Ok(client)
}

#[tokio::test]
async fn a_role_made_for_certificates_logs_in_by_a_certificate_its_ca_signed() {
    let Some(postgres) = Postgres::asking_for_certificates().await else {
        return;
    };
    let database = postgres
        .database_with(Login::Certificate)
        .await
        .expect("a role that logs in by certificate");
    let signed = postgres
        .client_certificate(&database.user)
        .expect("a certificate of the CA of a server the testkit started");
    let shown = format!("{signed:?}");
    assert!(shown.starts_with("ClientCertificate {"), "{shown}");
    assert!(!shown.contains(&signed.key), "the key is shown: {shown}");
    let client = connect(&database, Some(&signed))
        .await
        .expect("a login by the role's certificate");
    let row = client
        .query_one(
            "SELECT client_dn FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
        .expect("the session's TLS");
    assert_eq!(row.get::<_, String>(0), format!("/CN={}", database.user));
    let Err(error) = connect(&database, None).await else {
        panic!("a role that logs in by its certificate alone logged in without one");
    };
    assert_eq!(
        error.code(),
        Some(&SqlState::INVALID_AUTHORIZATION_SPECIFICATION),
        "{error}"
    );
    postgres.remove().await;
}

/// Only a server the testkit started has a CA whose key it holds, to sign a client's certificate.
#[tokio::test]
async fn a_certificate_is_signed_by_a_server_the_testkit_started() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    assert_eq!(
        postgres.client_certificate("nurt_someone").is_some(),
        postgres.restartable()
    );
}
