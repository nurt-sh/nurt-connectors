//! Certification over the wire: the binaries spawned for each connection, as a host spawns them,
//! and listening over mutual TLS; what the certify binary published read back through the binary
//! itself, and nothing read back through the shipped one.

use std::path::Path;

use connectors_testkit::{Database, Postgres, certify};
use nurt_certify::{
    Outcome, Probe, ReadBackProbe, Report, Target, Unprobed, Verdict, certify_destination,
    read_back,
};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::{BoxFuture, Result, TableRef};
use serde_json::Value;

use super::certify::drop_column;
use super::config;

/// The id both binaries answer to.
const ID: &str = "sh.nurt.postgres";

/// The shipped binary, which serves the destination and nothing else.
const SHIPPED: &str = env!("CARGO_BIN_EXE_nurt-connector-postgres");

/// The certify binary, whose destination also reads back what it published.
const CERTIFYING: &str = env!("CARGO_BIN_EXE_nurt-connector-postgres-certify");

/// A probe that reads back through the binary a target reaches, over the wire, and drops a column
/// as the database's superuser.
struct Dropping<'a> {
    read_back: ReadBackProbe<'a>,
    database: Database,
}

impl Probe for Dropping<'_> {
    fn published<'a>(&'a self, table: &'a TableRef) -> BoxFuture<'a, Result<Vec<RecordBatch>>> {
        self.read_back.published(table)
    }

    fn drops_columns(&self) -> bool {
        true
    }

    fn drop_column<'a>(
        &'a self,
        table: &'a TableRef,
        column: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(drop_column(&self.database, table, column))
    }
}

/// The probe of `database` through the binary `target` reaches with `config`, which must read
/// back what it published.
async fn dropping<'a>(target: &'a Target, config: &Value, database: &Database) -> Dropping<'a> {
    let read_back = read_back(target, config)
        .await
        .expect("the certify binary reads back what it published");
    Dropping {
        read_back,
        database: database.clone(),
    }
}

/// Asserts that every clause of `report` that applies to a destination passed, and that only
/// `K-DESTINATION` is noted, as passed on loads that were `ended`: `killed` or `cut`.
fn assert_certified(report: &Report, ended: &str) {
    report.assert_passed();
    let not_passed: Vec<_> = report
        .results
        .iter()
        .filter(|result| result.outcome != Outcome::Passed)
        .map(|result| result.clause.id)
        .collect();
    // A destination grants credit, and spends none.
    assert_eq!(not_passed, ["P-CREDIT"], "{report}");
    let credit = report.outcome("P-CREDIT");
    assert!(matches!(credit, Some(Outcome::Inapplicable(_))), "{report}");
    let noted: Vec<_> = report
        .results
        .iter()
        .filter(|result| result.note.is_some())
        .map(|result| result.clause.id)
        .collect();
    assert_eq!(noted, ["K-DESTINATION"], "{report}");
    let note = report
        .note("K-DESTINATION")
        .expect("K-DESTINATION is noted");
    assert!(note.starts_with(&format!("{ended}: ")), "{report}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_destination_is_certified_spawned() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    if !certify::spawnable() {
        return;
    }
    let database = postgres.database().await;
    let config = config(&database);
    // Sandboxed, granted the network its server is reached over; on macOS, trusted.
    let target = certify::spawned(Path::new(CERTIFYING), ID, true);
    let probe = dropping(&target, &config, &database).await;
    let report = certify_destination(&target, config, &probe).await;
    // A process of its own for each connection, which each kill ends outright.
    assert_certified(&report, "killed");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_destination_is_certified_listening() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let config = config(&database);
    let (target, _listening) = certify::listening(Path::new(CERTIFYING), ID).await;
    let probe = dropping(&target, &config, &database).await;
    let report = certify_destination(&target, config, &probe).await;
    // No process is seen to stop: a host cuts the connections of a connector it cannot kill.
    assert_certified(&report, "cut");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_shipped_binary_serves_no_probe() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    if !certify::spawnable() {
        return;
    }
    let database = postgres.database().await;
    let config = config(&database);
    let target = certify::spawned(Path::new(SHIPPED), ID, true);
    // A handshake that succeeds without the read-back gives none; one that fails gives a probe.
    assert!(
        read_back(&target, &config).await.is_none(),
        "the shipped binary offers a read-back, or failed its handshake"
    );
    // Nothing reads what it published: what needs that is not observed, and nothing fails.
    let report = certify_destination(&target, config, &Unprobed).await;
    report.assert_none_failed();
    assert_eq!(report.verdict(), Verdict::Incomplete, "{report}");
    let killed = report.outcome("K-DESTINATION");
    assert!(matches!(killed, Some(Outcome::Unobserved(_))), "{report}");
}
