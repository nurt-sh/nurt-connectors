use nurt_connector::sqlgen::SqlPlanner;

use super::ordered;
use crate::destination::dialect::Postgres;

#[test]
fn the_catalog_s_tables_are_given_their_identity_last() {
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    let identity = |table| planner.identity(table).expect("an identity");
    let identities = ["_nurt_segments", "orders", "_nurt_staging__orders"].map(identity);
    let tables: Vec<String> = ordered(&planner, identities.to_vec())
        .into_iter()
        .map(|identity| identity.table)
        .collect();
    assert_eq!(
        tables,
        ["orders", "_nurt_staging__orders", "_nurt_segments"]
    );
}
