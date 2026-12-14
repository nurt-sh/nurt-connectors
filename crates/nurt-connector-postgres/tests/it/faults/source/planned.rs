//! Faults as the source plans and as it discovers: its connection cut on the client's side as a
//! plan from empty state reads the histogram of a table's key, and as it ranks the histogram's
//! bounds, and as `connect` reads the relations discovery finds.
//!
//! Each fails as a connection lost, `Transient` coded `connection_lost`, which the engine's next
//! attempt mends: the next plan names the same ranges, the next `connect` finds the table, and the
//! source then leaves no session in a transaction, no lock and no more sessions than its readers.
//! The table's statistics hold still between the plans, as `items` makes it, analysed and never
//! again by autovacuum: a plan from empty state splits at bounds of its histogram, which another
//! analysis would move.
//!
//! The proxy cuts the connection as the statement's Parse comes, before it reaches the server: the
//! aim is the statement itself, by the start of its text, so it falls where it is meant to however
//! fast the call runs.

use connectors_testkit::{Cut, Postgres, Proxy};
use nurt_connector::codes::CONNECTION_LOST;
use nurt_connector::{
    ConnectContext, ConnectorError, ConnectorErrorKind, Source, StreamName, StreamState,
    source_factory,
};
use nurt_connector_postgres::PostgresSource;
use serde_json::Value;

use super::{items, settings};
use crate::source::settled;

/// The start of the text of the statement a plan from empty state reads the histogram of a table's
/// key and the table's size with.
const HISTOGRAM: &str = "SELECT (SELECT s.histogram_bounds";

/// The start of the text of the statement a plan ranks the bounds of a histogram with, in the
/// order of the key's type.
const RANKING: &str = "SELECT s.place, pg_catalog.dense_rank()";

/// The start of the text of the statement discovery reads the relations of the schemas with.
const RELATIONS: &str = "SELECT c.oid, n.nspname";

/// The connections the source reads with, as [`settings`] configure it.
const READERS: i64 = 2;

/// The source `config` configures.
async fn connect(config: Value) -> Result<Box<dyn Source>, ConnectorError> {
    source_factory::<PostgresSource>()
        .connect(config, ConnectContext::new())
        .await
}

/// The ids of the partitions a plan of `shop.items` from empty state names, by `source`.
async fn planned(source: &dyn Source) -> Result<Vec<String>, ConnectorError> {
    let items = StreamName::with_namespace("shop", "items").expect("a stream name");
    let plan = source.plan(&items, &StreamState::default()).await?;
    let ids = plan.partitions.iter();
    Ok(ids
        .map(|partition| partition.id().as_str().to_owned())
        .collect())
}

/// Asserts that `error` is a connection lost, which a new attempt mends.
#[track_caller]
fn lost(error: &ConnectorError, what: &str) {
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Transient, Some(CONNECTION_LOST)),
        "{what}: {error}"
    );
}

#[tokio::test]
async fn a_plan_cut_as_it_reads_or_ranks_the_histogram_is_lost_and_plans_again() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    items(&database).await;
    let proxy = Proxy::before(&database).await;
    let source = connect(settings(&proxy.database()))
        .await
        .expect("the source connects");
    let ranges = planned(&*source).await.expect("a plan");
    let admin = database.admin().await;
    for statement in [HISTOGRAM, RANKING] {
        let armed = proxy.cut_when(Cut::Before(statement));
        let error = planned(&*source)
            .await
            .expect_err("a plan whose connection is cut");
        assert!(armed.fired(), "{statement}: the cut fell on no Parse");
        lost(&error, statement);
        let again = planned(&*source).await.expect("a plan again");
        assert_eq!(again, ranges, "{statement}: the ranges planned again");
        settled(&admin, &database, READERS).await;
    }
}

#[tokio::test]
async fn a_connect_cut_as_it_discovers_is_lost_and_connects_again() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.schema("shop").await;
    database
        .execute(&format!(
            "CREATE TABLE shop.items (id bigint PRIMARY KEY); \
             ALTER TABLE shop.items OWNER TO \"{}\"",
            database.user
        ))
        .await;
    let proxy = Proxy::before(&database).await;
    let armed = proxy.cut_when(Cut::Before(RELATIONS));
    let error = connect(settings(&proxy.database()))
        .await
        .err()
        .expect("a connect whose connection is cut");
    assert!(armed.fired(), "the cut fell on no Parse");
    lost(&error, "discovery");
    let source = connect(settings(&proxy.database()))
        .await
        .expect("the source connects again");
    let catalog = source.discover().await.expect("a catalog");
    let named: Vec<String> = catalog.iter().map(|spec| spec.name().to_string()).collect();
    assert_eq!(named, ["shop.items"], "what discovery finds");
    settled(&database.admin().await, &database, READERS).await;
}
