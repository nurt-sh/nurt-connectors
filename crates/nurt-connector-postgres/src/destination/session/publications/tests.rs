use super::{Unidentified, publishing, replicable, taken_away};
use crate::destination::dialect::Postgres;

/// The table `table`, taken by the publication `publication`, with the default identity where
/// `pending` says, which an open gives it one in place of.
fn taken(publication: &str, table: &str, pending: bool) -> Unidentified {
    Unidentified {
        publication: publication.to_owned(),
        table: table.to_owned(),
        pending,
    }
}

#[test]
fn a_refusal_names_each_publication_quoted_once() {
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

#[test]
fn a_table_whose_identity_was_taken_is_told_the_statement_that_gives_it_one() {
    let segments = taken("every", "_nurt_segments", false);
    let named = taken("named", "_nurt_segments", false);
    let staging = taken("every", "_nurt_staging__t", false);
    let refusal = taken_away(Postgres::default(), "loads", &[&segments, &named, &staging])
        .expect("a refusal");
    assert!(
        refusal.starts_with(
            "the publications \"every\", \"named\" publish deletes from tables the destination \
             keeps in the schema \"loads\""
        ),
        "{refusal}"
    );
    assert!(
        refusal.ends_with(
            "give each one, as ALTER TABLE \"loads\".\"_nurt_segments\" REPLICA IDENTITY FULL; \
             ALTER TABLE \"loads\".\"_nurt_staging__t\" REPLICA IDENTITY FULL does"
        ),
        "{refusal}"
    );
    assert_eq!(taken_away(Postgres::default(), "loads", &[]), None);
}

#[test]
fn only_a_table_of_the_destination_s_own_whose_identity_was_taken_is_refused() {
    let dialect = Postgres::default();
    // One an open gives an identity, and a target, which its table writer checks.
    let passed = [
        taken("every", "_nurt_staging__t", true),
        taken("every", "t", false),
    ];
    assert!(replicable(dialect, "loads", &passed).is_ok());
    let taken = [taken("every", "_nurt_staging__t", false)];
    let refused = replicable(dialect, "loads", &taken).expect_err("a refusal");
    assert_eq!(refused.code(), Some("publication_needs_identity"));
}
