//! Certification over the wire: the binaries spawned for each connection, as a host spawns them,
//! and listening over mutual TLS.
//!
//! Each binary serves both roles. The destination is certified through the certify binary, which
//! reads back what it published, and nothing is read back through the shipped one; the source,
//! which needs no read-back, through the shipped binary, so what is certified is what ships.

use std::path::Path;

use connectors_testkit::{Database, Postgres, certify};
use nurt_certify::{
    Outcome, Probe, ReadBackProbe, Report, Target, Unprobed, Verdict, certify_destination,
    certify_source, read_back,
};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::{BoxFuture, Result, TableRef};
use serde_json::Value;

use super::certify::{
    SOURCE_INAPPLICABLE, assert_inapplicable, drop_column, source_config, source_database,
};
use super::config;

/// The id both binaries answer to.
const ID: &str = "sh.nurt.postgres";

/// The shipped binary, which serves the source and the destination, and reads back nothing.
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

/// What a certification of the destination finds does not apply to it, each clause with why: the
/// binary serves the source too, and a destination grants credit, and spends none.
const DESTINATION_INAPPLICABLE: [(&str, &str); 2] = [
    ("P-ROLE", "the connector serves the source role too"),
    ("P-CREDIT", "a destination grants credit, and spends none"),
];

/// What a certification of the source finds does not apply to it, each clause with why, in the
/// report's order: the binary serves the destination too, and what the source clauses find in
/// process.
fn source_inapplicable() -> Vec<(&'static str, &'static str)> {
    let mut inapplicable = vec![("P-ROLE", "the connector serves the destination role too")];
    inapplicable.extend(SOURCE_INAPPLICABLE);
    inapplicable
}

/// Asserts that every clause of `report` that applies passed, that those of `inapplicable`, and
/// they alone, do not apply, each for the reason beside it, and that those of `noted`, and they
/// alone, are noted: the role's kill clause, `kill`, among them, as passed on loads that were
/// `ended`, `killed` or `cut`.
fn assert_certified(
    report: &Report,
    inapplicable: &[(&str, &str)],
    noted: &[&str],
    kill: &str,
    ended: &str,
) {
    report.assert_passed();
    let not_passed: Vec<_> = report
        .results
        .iter()
        .filter(|result| result.outcome != Outcome::Passed)
        .map(|result| result.clause.id)
        .collect();
    let expected: Vec<&str> = inapplicable.iter().map(|(clause, _)| *clause).collect();
    assert_eq!(not_passed, expected, "{report}");
    assert_inapplicable(report, inapplicable);
    let found: Vec<_> = report
        .results
        .iter()
        .filter(|result| result.note.is_some())
        .map(|result| result.clause.id)
        .collect();
    assert_eq!(found, noted, "{report}");
    let note = report.note(kill).expect("the kill clause is noted");
    assert!(note.starts_with(&format!("{ended}: ")), "{report}");
}

/// What a certification of the destination notes: its kill clause alone.
const DESTINATION_NOTED: [&str; 1] = ["K-DESTINATION"];

/// What a certification of the source notes: `S-STOP`, which passes with no read followed, as
/// no stream plans an unbounded partition, and its kill clause.
const SOURCE_NOTED: [&str; 2] = ["S-STOP", "K-SOURCE"];

/// Asserts that `S-STOP` of `report` passed with no read followed, as its note says.
fn assert_unfollowed(report: &Report) {
    let note = report.note("S-STOP").expect("S-STOP is noted");
    assert!(note.starts_with("unfollowed: "), "{report}");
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
    assert_certified(
        &report,
        &DESTINATION_INAPPLICABLE,
        &DESTINATION_NOTED,
        "K-DESTINATION",
        "killed",
    );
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
    assert_certified(
        &report,
        &DESTINATION_INAPPLICABLE,
        &DESTINATION_NOTED,
        "K-DESTINATION",
        "cut",
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_source_is_certified_spawned() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    if !certify::spawnable() {
        return;
    }
    let database = source_database(postgres).await;
    let target = certify::spawned(Path::new(SHIPPED), ID, true);
    let report = certify_source(&target, source_config(&database)).await;
    // A process of its own for each connection, which each kill ends outright.
    assert_certified(
        &report,
        &source_inapplicable(),
        &SOURCE_NOTED,
        "K-SOURCE",
        "killed",
    );
    assert_unfollowed(&report);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_source_is_certified_listening() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = source_database(postgres).await;
    let (target, _listening) = certify::listening(Path::new(SHIPPED), ID).await;
    let report = certify_source(&target, source_config(&database)).await;
    // No process is seen to stop: a host cuts the connections of a connector it cannot kill.
    assert_certified(
        &report,
        &source_inapplicable(),
        &SOURCE_NOTED,
        "K-SOURCE",
        "cut",
    );
    assert_unfollowed(&report);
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
