//! A proxy that ends TLS itself: it grants a client's TLS with its own CA's certificate, speaks
//! TLS to the server, and every arm of the proxy's falls on the messages between as in the clear;
//! a login bound to the certificate its client sees, the proxy's, the server refuses.

use std::fs;
use std::path::Path;
use std::pin::pin;
use std::time::Duration;

use connectors_testkit::{Counts, Cut, Database, Postgres, Proxy};
use futures_util::SinkExt as _;
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject as _;
use rustls::{ClientConfig, RootCertStore};
use tokio::time;
use tokio_postgres::config::{ChannelBinding, SslMode};
use tokio_postgres::{Client, Config, Error, NoTls, SimpleQueryMessage};
use tokio_postgres_rustls::MakeRustlsConnect;

/// The longest a test waits for the proxy to take a hold.
const PATIENCE: Duration = Duration::from_secs(60);

/// A TLS client that trusts the CA of the PEM file `ca` alone.
fn trusting(ca: &Path) -> MakeRustlsConnect {
    let pem = fs::read(ca).expect("the CA's file");
    let mut roots = RootCertStore::empty();
    for certificate in CertificateDer::pem_slice_iter(&pem) {
        roots.add(certificate.expect("a certificate")).unwrap();
    }
    MakeRustlsConnect::new(
        ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

/// The configuration of a client of `database` that requires TLS and binds its login as
/// `binding` says.
fn config(database: &Database, binding: ChannelBinding) -> Config {
    let mut config = Config::new();
    config
        .host(&database.host)
        .port(database.port)
        .dbname(&database.name)
        .user(&database.user)
        .password(&database.password)
        .ssl_mode(SslMode::Require)
        .channel_binding(binding);
    config
}

/// A client of `database` over TLS that trusts its CA and binds its login as `binding` says.
async fn bound(database: &Database, binding: ChannelBinding) -> Result<Client, Error> {
    let (client, connection) = config(database, binding)
        .connect(trusting(&database.ca))
        .await?;
    tokio::spawn(connection);
    Ok(client)
}

/// A client of `database` over TLS that trusts its CA and binds no login, as a client through a
/// proxy that ends TLS must.
async fn connect(database: &Database) -> Result<Client, Error> {
    bound(database, ChannelBinding::Disable).await
}

/// The first column of each row `messages` hold.
fn answered(messages: &[SimpleQueryMessage]) -> Vec<String> {
    messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
            _ => None,
        })
        .collect()
}

/// Whether `client`'s connection reaches the server over TLS, as the server says.
async fn secured(client: &Client) -> String {
    let ssl = client
        .simple_query("SELECT ssl::text FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
        .await
        .expect("an answer");
    answered(&ssl).concat()
}

#[tokio::test]
async fn a_terminating_proxy_grants_tls_with_its_own_ca_and_speaks_tls_to_the_server() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::terminating(&database).await;
    let through = proxy.database();
    assert_ne!(through.ca, database.ca, "the proxy's own CA");
    // Dialled at its address, which its certificate names.
    assert_eq!(through.host, "127.0.0.1");
    let client = connect(&through).await.expect("a client of the proxy's CA");
    assert_eq!(secured(&client).await, "true", "the server's end is TLS");
    // The end a client reaches is not the server's: one that trusts the server's CA alone is
    // refused.
    let server_s = config(&through, ChannelBinding::Disable)
        .connect(trusting(&database.ca))
        .await;
    assert!(
        server_s.is_err(),
        "a client of the server's CA trusted the proxy"
    );
    // One that asks for no TLS goes on in the clear to the proxy, and over TLS past it.
    let mut plain = config(&through, ChannelBinding::Disable);
    plain.ssl_mode(SslMode::Disable);
    let (client, connection) = plain.connect(NoTls).await.expect("a plain client");
    tokio::spawn(connection);
    assert_eq!(secured(&client).await, "true", "the server's end is TLS");
}

/// Binding binds a login to the certificate its client sees, which through the proxy is the
/// proxy's: the server, holding another, refuses the login whether the client prefers binding or
/// requires it, which is binding finding the man in the middle; one that binds nothing logs in.
#[tokio::test]
async fn a_login_bound_through_a_terminating_proxy_is_refused_by_the_server() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::terminating(&database).await;
    let through = proxy.database();
    for binding in [ChannelBinding::Prefer, ChannelBinding::Require] {
        let Err(refused) = bound(&through, binding).await else {
            panic!("{binding:?}: a login bound to the proxy's certificate logged in");
        };
        let refused = refused.as_db_error().map(|db| db.code().code().to_owned());
        assert_eq!(refused.as_deref(), Some("28000"), "{binding:?}");
    }
    let client = connect(&through).await.expect("a login that binds nothing");
    client.batch_execute("SELECT 1").await.expect("an answer");
}

/// A proxy that ends TLS before a new database, and a client of it through the proxy that made
/// table `t`.
async fn proxied(postgres: &Postgres) -> (Database, Proxy, Client) {
    let database = postgres.database().await;
    let proxy = Proxy::terminating(&database).await;
    let client = connect(&proxy.database()).await.expect("a client");
    client
        .batch_execute("CREATE TABLE t (n integer)")
        .await
        .expect("the table");
    (database, proxy, client)
}

#[tokio::test]
async fn a_terminating_proxy_counts_and_cuts_as_in_the_clear() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (_database, proxy, client) = proxied(postgres).await;
    // The counts.
    let before = proxy.counts();
    client.simple_query("SELECT 1").await.expect("an answer");
    let counted = proxy.counts().since(before);
    assert_eq!(
        counted,
        Counts {
            trips: 1,
            statements: 1,
            parses: 0
        }
    );
    // A cut before a query keeps it from the server.
    client
        .batch_execute("BEGIN; INSERT INTO t VALUES (1)")
        .await
        .expect("the row");
    let armed = proxy.cut_when(Cut::Before("COMMIT"));
    let error = client.batch_execute("COMMIT").await.expect_err("the cut");
    assert!(error.is_closed(), "{error}");
    assert!(armed.fired());
    // A cut of every connection open now ends a TLS one.
    let open = connect(&proxy.database()).await.expect("a client");
    proxy.cut_now();
    let error = open.batch_execute("SELECT 1").await.expect_err("the cut");
    assert!(error.is_closed(), "{error}");
}

#[tokio::test]
async fn a_terminating_proxy_holds_and_delays_as_in_the_clear() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (database, proxy, client) = proxied(postgres).await;
    // A hold of a COPY's data lands nothing until released.
    let held = proxy.hold_copy();
    let copying = tokio::spawn(async move {
        let sink = client
            .copy_in::<_, &'static [u8]>("COPY t FROM STDIN")
            .await?;
        let mut sink = pin!(sink);
        sink.send(&b"2\n"[..]).await?;
        sink.as_mut().finish().await
    });
    time::timeout(PATIENCE, held.taken())
        .await
        .expect("the proxy holds the COPY's data");
    let admin = database.admin().await;
    let rows = async || -> i64 {
        admin
            .query_one("SELECT count(*) FROM t", &[])
            .await
            .unwrap()
            .get(0)
    };
    assert_eq!(rows().await, 0, "landed while held");
    held.release();
    assert_eq!(copying.await.unwrap().expect("the COPY"), 1);
    assert_eq!(rows().await, 1, "landed once released");
    // A delay holds each message, and so a trip, past twice its length.
    proxy.delay(Duration::from_millis(20));
    let delayed = connect(&proxy.database()).await.expect("a client");
    let started = time::Instant::now();
    delayed.simple_query("SELECT 1").await.expect("an answer");
    assert!(
        started.elapsed() >= Duration::from_millis(40),
        "a delayed trip"
    );
}
