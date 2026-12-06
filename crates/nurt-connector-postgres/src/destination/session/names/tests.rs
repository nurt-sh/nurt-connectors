use std::time::UNIX_EPOCH;

use nurt_connector::sqlgen::SqlPlanner;
use nurt_connector::{CommitKey, Epoch, PipelineId, Receipt, TablePath};

use super::{EPOCHS, GENERATIONS, OWNERS, TABLES};
use crate::destination::dialect::Postgres;

#[test]
fn each_name_is_the_table_the_planner_reads_or_writes_for_its_role() {
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    let pipeline = PipelineId::parse("p").expect("a pipeline");
    let path = TablePath::new(["t"]).expect("a table path");
    let receipt = Receipt {
        key: CommitKey {
            epoch: Epoch(1),
            seq: 1,
        },
        committed_at: UNIX_EPOCH,
        rows: 0,
        bytes: 0,
    };
    for (name, statement) in [
        (EPOCHS, planner.land(&pipeline, &receipt)),
        (TABLES, planner.table_name(&pipeline, &path)),
        (OWNERS, planner.owned_by(&pipeline)),
        (GENERATIONS, planner.generation_tables()),
    ] {
        assert!(planner.catalog().contains(&name), "{name}");
        let named = format!(" {name} ");
        assert!(statement.sql.contains(&named), "{name}: {}", statement.sql);
    }
}
