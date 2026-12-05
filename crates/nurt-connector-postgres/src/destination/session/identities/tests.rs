use nurt_connector::sqlgen::{Identity, SqlPlanner, Statement};

use super::{READ, ordered};
use crate::destination::dialect::Postgres;

/// The identity of `table`, with a statement that names it.
fn identity(table: &str) -> Identity {
    Identity {
        table: table.to_owned(),
        statement: Statement {
            sql: format!("ALTER TABLE \"{table}\" REPLICA IDENTITY FULL"),
            params: Vec::new(),
        },
    }
}

#[test]
fn the_tables_the_plan_reads_are_catalog_tables() {
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    for table in READ {
        assert!(planner.catalog().contains(&table), "{table}");
    }
}

#[test]
fn the_catalog_s_tables_are_given_their_identity_last() {
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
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
