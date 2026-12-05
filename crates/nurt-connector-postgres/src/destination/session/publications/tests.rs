use super::{publishing, unreplicable};
use crate::destination::dialect::Postgres;

#[test]
fn a_refusal_names_each_publication_quoted_once() {
    let one = ["every".to_owned()];
    assert_eq!(publishing(&one), "the publication \"every\" publishes");
    let repeated = ["named".to_owned(), "named".to_owned()];
    assert_eq!(publishing(&repeated), "the publication \"named\" publishes");
    let two = ["every".to_owned(), "named".to_owned(), "named".to_owned()];
    assert_eq!(
        publishing(&two),
        "the publications \"every\", \"named\" publish"
    );
}

#[test]
fn a_publication_of_every_table_is_told_to_publish_another_way() {
    let named = [("named".to_owned(), "_nurt_segments".to_owned())];
    let refusal = unreplicable(Postgres::default(), "loads", &["every".to_owned()], &named)
        .expect("a refusal");
    assert!(
        refusal.starts_with("the publication \"every\" publishes deletes from every table"),
        "{refusal}"
    );
    assert!(
        refusal.ends_with(
            "publish the tables to replicate by name, or by schemas that leave \"loads\" out, or \
             publish no deletes"
        ),
        "{refusal}"
    );
}

#[test]
fn a_publication_of_a_table_of_the_destination_s_is_told_to_drop_it() {
    let named = [
        ("named".to_owned(), "_nurt_segments".to_owned()),
        ("named".to_owned(), "_nurt_staging__t".to_owned()),
    ];
    let refusal = unreplicable(Postgres::default(), "loads", &[], &named).expect("a refusal");
    assert!(
        refusal.starts_with("the publication \"named\" publishes deletes from tables"),
        "{refusal}"
    );
    assert!(
        refusal.ends_with(
            "drop each from its publication, as ALTER PUBLICATION \"named\" DROP TABLE \
             \"loads\".\"_nurt_segments\"; ALTER PUBLICATION \"named\" DROP TABLE \
             \"loads\".\"_nurt_staging__t\" does"
        ),
        "{refusal}"
    );
}

#[test]
fn no_publication_is_no_refusal() {
    assert_eq!(unreplicable(Postgres::default(), "loads", &[], &[]), None);
}
