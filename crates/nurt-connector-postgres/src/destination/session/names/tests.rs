use nurt_connector::sqlgen::SqlPlanner;

use super::{EPOCHS, GENERATIONS, OWNERS, SEGMENTS, STATE, TABLES};
use crate::destination::dialect::Postgres;

#[test]
fn the_names_are_the_planner_s_catalog() {
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    let mut catalog = planner.catalog().to_vec();
    catalog.sort_unstable();
    let mut named = [EPOCHS, STATE, TABLES, OWNERS, GENERATIONS, SEGMENTS];
    named.sort_unstable();
    assert_eq!(catalog, named);
}
