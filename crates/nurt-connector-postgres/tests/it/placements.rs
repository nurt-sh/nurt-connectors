//! One load, a merge of ten thousand generated rows, through each placement of the destination,
//! landing every row once.
//!
//! The placements: in process; the shipped binary spawned, in the sandbox granted the network and
//! trusted; and the shipped binary listening over mutual TLS.

use std::path::Path;

use connectors_testkit::{Database, Postgres};
use nurt::{Access, Connector, Host, Pipeline, Placement, Side, Stream, Tls, WriteMode};
use nurt_connector_postgres::PostgresDestination;
use nurt_connector_reference::GeneratorSource;
use nurt_host::Bubblewrap;
use nurt_testkit::tls::Pki;
use tempfile::TempDir;

use super::config;
use super::loads::{destination, generated, generated_rows, generator, within};

/// The id the destination answers to, in process and from its binary.
const ID: &str = "sh.nurt.postgres";

/// The shipped binary, as the test build builds it.
const SHIPPED: &str = env!("CARGO_BIN_EXE_nurt-connector-postgres");

/// The rows each placement loads.
const ROWS: u64 = 10_000;

/// The generator's seed.
const SEED: u64 = 14;

/// A directory holding the shipped binary alone, under the name a host finds it by: a copy of one
/// name, where the build's output links it under a second, among other binaries.
pub(super) fn found() -> TempDir {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let copy = directory.path().join("nurt-connector-postgres");
    std::fs::copy(SHIPPED, copy).expect("the binary is copied");
    directory
}

/// Merges the generated rows into `database` on `host`, through `destination`, placed as `placed`
/// says, and checks that every row landed once.
async fn loaded(
    host: &Host,
    destination: Side,
    database: &Database,
    placed: fn(&Placement) -> bool,
) {
    let merge = Stream::new("events").write(WriteMode::merge(["id"]));
    let source = generator(SEED, &[("events", ROWS)]);
    let built = Pipeline::builder("placed", source, destination)
        .stream(merge)
        .build(host);
    let pipeline = within(built).await.expect("the pipeline builds");
    assert_eq!(pipeline.source().placement, Placement::InProcess);
    let placement = &pipeline.destination().placement;
    assert!(placed(placement), "the destination runs {placement:?}");
    let outcome = within(pipeline.start()).await;
    assert!(outcome.error.is_none(), "{:?}", outcome.error);
    let counted = database
        .admin()
        .await
        .query_one("SELECT count(*), count(DISTINCT id) FROM events", &[])
        .await
        .expect("the table reads");
    let (rows, keys): (i64, i64) = (counted.get(0), counted.get(1));
    let loaded = i64::try_from(ROWS).expect("the rows loaded fit 64 bits");
    assert_eq!((rows, keys), (loaded, loaded));
    assert_eq!(
        generated_rows(database, "events").await,
        generated(SEED, 0..ROWS)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_lands_every_row_once_in_process() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = Host::new()
        .source::<GeneratorSource>()
        .destination::<PostgresDestination>();
    let in_process = |placement: &Placement| *placement == Placement::InProcess;
    loaded(&host, destination(&database), &database, in_process).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_lands_every_row_once_spawned_in_the_sandbox() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    if let Err(unusable) = Bubblewrap::new().usable() {
        nurt_testkit::process::without_sandbox(&unusable);
        return;
    }
    let database = postgres.database().await;
    let found = found();
    // The server is reached over the network, which the host lets the pipeline grant.
    let host = Host::new()
        .source::<GeneratorSource>()
        .connectors(found.path())
        .allow_network();
    let granted = destination(&database).access(Access::new().network());
    let spawned = |placement: &Placement| matches!(placement, Placement::Process { .. });
    loaded(&host, granted, &database, spawned).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_lands_every_row_once_spawned_trusted() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let found = found();
    let host = Host::new()
        .source::<GeneratorSource>()
        .trust_binaries()
        .connectors(found.path());
    let spawned = |placement: &Placement| matches!(placement, Placement::Process { .. });
    loaded(&host, destination(&database), &database, spawned).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_merge_lands_every_row_once_listening_over_mutual_tls() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let pki = Pki::new("ca");
    // Killed when dropped, at the test's end, as its process group is however the test ends.
    let (_listening, endpoint) =
        within(nurt_testkit::tls::listening(&pki, Path::new(SHIPPED))).await;
    let client = pki.client("host");
    let tls = Tls::from_files(&client.cert, &client.key, pki.ca())
        .await
        .expect("the host's TLS files open");
    let host = Host::new().source::<GeneratorSource>().remote(tls);
    let reached = Side::new(Connector::new(ID).endpoint(&endpoint)).config(config(&database));
    let remote = |placement: &Placement| matches!(placement, Placement::Remote { .. });
    loaded(&host, reached, &database, remote).await;
}
