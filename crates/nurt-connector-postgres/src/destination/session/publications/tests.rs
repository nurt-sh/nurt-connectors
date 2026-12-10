use nurt_connector::ConnectorErrorKind;
use nurt_connector::sqlgen::{SqlPlanner, SqlValue};

use super::{Exposed, UPDATED, exposures, publishing, replicable, taken_from};
use crate::destination::dialect::Postgres;

/// The table `table`, taken by the publication `publication`, with the default identity where
/// `pending` says, which an open gives it one in place of.
fn exposed(publication: &str, table: &str, pending: bool) -> Exposed {
    Exposed {
        publication: publication.to_owned(),
        table: table.to_owned(),
        pending,
    }
}

#[test]
fn a_refusal_names_each_publication_once() {
    let one = ["every".to_owned()];
    assert_eq!(publishing(&one), "the publication \"every\" publishes");
    let repeated = ["named".to_owned(), "named".to_owned()];
    assert_eq!(publishing(&repeated), "the publication \"named\" publishes");
    let two = ["named".to_owned(), "every".to_owned(), "named".to_owned()];
    assert_eq!(
        publishing(&two),
        "the publications \"every\", \"named\" publish"
    );
}

/// The refusal names each publication and table once, and its hint each statement that gives
/// a table its identity once.
#[test]
fn a_table_whose_identity_was_taken_is_told_the_statement_that_gives_it_one() {
    let taken = [
        exposed("every", "_nurt_segments", false),
        exposed("named", "_nurt_segments", false),
        exposed("every", "_nurt_staging__t", false),
    ];
    let taken: Vec<&Exposed> = taken.iter().collect();
    let refusal = taken_from(Postgres::default(), "loads", &taken);
    assert_eq!(
        (refusal.kind(), refusal.code()),
        (
            ConnectorErrorKind::Config,
            Some("publication_needs_identity")
        )
    );
    let message = refusal.to_string();
    for named in [
        "\"every\"",
        "\"named\"",
        "_nurt_segments",
        "_nurt_staging__t",
    ] {
        assert_eq!(message.matches(named).count(), 1, "{named}: {message}");
    }
    assert!(!message.contains("ALTER TABLE"), "{message}");
    assert_eq!(
        refusal.hint(),
        Some(
            "give each one, as ALTER TABLE \"loads\".\"_nurt_segments\" REPLICA IDENTITY FULL; \
             ALTER TABLE \"loads\".\"_nurt_staging__t\" REPLICA IDENTITY FULL does"
        )
    );
}

#[test]
fn only_a_table_of_the_destination_s_own_whose_identity_was_taken_is_refused() {
    let dialect = Postgres::default();
    // One an open gives an identity, and a target, which its table writer checks.
    let passed = [
        exposed("every", "_nurt_staging__t", true),
        exposed("every", "t", false),
    ];
    assert!(replicable(dialect, "loads", &passed).is_ok());
    let taken = [exposed("every", "_nurt_staging__t", false)];
    let refused = replicable(dialect, "loads", &taken).expect_err("a refusal");
    assert_eq!(refused.code(), Some("publication_needs_identity"));
}

#[test]
fn a_published_table_is_read_from_its_row() {
    let row = |pending: i64| {
        vec![
            SqlValue::Text("every".to_owned()),
            SqlValue::Text("t".to_owned()),
            SqlValue::Integer(pending),
        ]
    };
    let read = exposures(&[row(1), row(0)]).expect("the rows read");
    let pending: Vec<bool> = read.iter().map(|table| table.pending).collect();
    assert_eq!(pending, [true, false]);
    assert!(exposures(&[vec![SqlValue::Null]]).is_err());
}

#[test]
fn the_tables_the_destination_updates_are_catalog_tables() {
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    for table in UPDATED {
        assert!(planner.catalog().contains(&table), "{table}");
    }
}
