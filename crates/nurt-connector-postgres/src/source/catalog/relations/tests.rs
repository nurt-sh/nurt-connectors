use nurt_connector::{ConnectorErrorKind, RESERVED_PREFIX};

use super::super::TableKind;
use super::{LeftOut, kind};

#[test]
fn each_relkind_discovery_asks_for_is_its_kind_and_any_other_the_catalogs_mistake() {
    assert_eq!(kind("r").unwrap(), TableKind::Table);
    assert_eq!(kind("p").unwrap(), TableKind::Partitioned);
    assert_eq!(kind("v").unwrap(), TableKind::View);
    assert_eq!(kind("m").unwrap(), TableKind::Materialized);
    for other in ["f", "S", "i", ""] {
        let error = kind(other).expect_err("a kind discovery does not ask for");
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{other}");
    }
}

#[test]
fn each_reason_says_why_in_words_of_its_own() {
    let reasons = [
        LeftOut::Reserved,
        LeftOut::Schema,
        LeftOut::Select,
        LeftOut::RowSecurity,
        LeftOut::Partition,
        LeftOut::Unpopulated,
        LeftOut::View("the view's own words".to_owned()),
        LeftOut::Gone,
    ];
    let mut said: Vec<&str> = reasons.iter().map(LeftOut::why).collect();
    said.sort_unstable();
    said.dedup();
    assert_eq!(said.len(), reasons.len());
}

#[test]
fn a_reserved_name_is_left_out_for_the_prefix_the_engine_keeps() {
    let why = LeftOut::Reserved.why();
    assert!(why.contains(&format!("with {RESERVED_PREFIX},")), "{why}");
}
