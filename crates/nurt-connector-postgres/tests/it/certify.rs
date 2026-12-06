//! Certification in process: the engine's destination clauses, run against a database of the
//! testkit's server, with what was published read back through the destination's own
//! read-back.

use connectors_testkit::certify::ReadingProbe;
use connectors_testkit::{Database, Postgres};
use nurt_connector::testing::{Outcome, certify_destination};
use nurt_connector::{BoxFuture, ConnectorError, Result, TableRef};
use nurt_connector_postgres::PostgresDestination;

use super::config;

/// `name` as one quoted identifier.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Drops `column` of `table` with `ALTER TABLE … DROP COLUMN` as the superuser of `database`, as
/// someone outside the pipeline would.
pub(super) async fn drop_column(database: &Database, table: &TableRef, column: &str) -> Result<()> {
    let statement = format!(
        "ALTER TABLE public.{} DROP COLUMN {}",
        quoted(&table.name),
        quoted(column)
    );
    database
        .admin()
        .await
        .batch_execute(&statement)
        .await
        .map_err(|error| ConnectorError::internal(format!("dropping a column: {error}")))
}

/// A probe of `database` that reads back through the destination's `ReadBack`, and drops a
/// column as its superuser.
async fn probe(database: &Database) -> ReadingProbe<PostgresDestination> {
    let superuser = database.clone();
    let drop = move |table: &TableRef, column: &str| -> BoxFuture<'static, Result<()>> {
        let (database, table, column) = (superuser.clone(), table.clone(), column.to_owned());
        Box::pin(async move { drop_column(&database, &table, &column).await })
    };
    ReadingProbe::connect(config(database), drop)
        .await
        .expect("the destination connects")
}

#[tokio::test]
async fn the_destination_is_certified_in_process() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let probe = probe(&database).await; // `ReadBack`, and `ALTER TABLE .. DROP COLUMN` as admin
    // Certified again, the database it certified before passes alike.
    for _ in 0..2 {
        let report = certify_destination::<PostgresDestination>(config(&database), &probe).await;
        report.assert_passed();
        let not_passed: Vec<_> = report
            .results
            .iter()
            .filter(|result| !matches!(result.outcome, Outcome::Passed))
            .map(|result| result.clause.id)
            .collect();
        assert_eq!(not_passed, [] as [&str; 0], "{report}");
        assert_eq!(report.note("D-TABLES"), None, "{report}");
    }
}
