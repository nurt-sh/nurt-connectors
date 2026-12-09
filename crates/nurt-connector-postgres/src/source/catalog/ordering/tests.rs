//! A column's ordering apart from a server: what of the catalog's operators makes one, and how a
//! statement names each.

use super::{Operator, Ordering, assembled, nameable};

/// The rows the catalog gives for the column `c` of the relation 7, each operator a strategy and
/// a name of `schema`.
fn rows(schema: &str, operators: &[(i32, &str)]) -> Vec<(u32, String, i32, String, String)> {
    operators
        .iter()
        .map(|(strategy, name)| {
            (
                7,
                "c".to_owned(),
                *strategy,
                schema.to_owned(),
                (*name).to_owned(),
            )
        })
        .collect()
}

/// An ordering holds the operators of strategies 1, 3, 4 and 5, whatever their names, each of its
/// schema; strategy 2, which no read names, changes nothing.
#[test]
fn an_ordering_takes_each_operator_by_its_strategy() {
    let found = assembled(rows(
        "ext",
        &[(1, "~<~"), (2, "~<=~"), (3, "~=~"), (4, "~>=~"), (5, "~>~")],
    ));
    let operator = |name: &str| Operator {
        schema: "ext".to_owned(),
        name: name.to_owned(),
    };
    assert_eq!(
        found.get(&(7, "c".to_owned())),
        Some(&Ordering {
            less: operator("~<~"),
            equal: operator("~=~"),
            at_least: operator("~>=~"),
            greater: operator("~>~"),
        })
    );
    assert_eq!(
        Ordering::of("ext").greater.sql(),
        "OPERATOR(\"ext\".>)",
        "the schema quoted, the name as it stands"
    );
}

/// A column whose operators lack a strategy a read names, or bear a name a statement cannot hold
/// as it stands, has no ordering.
#[test]
fn a_column_without_every_strategy_or_a_nameable_operator_has_none() {
    for operators in [
        &[(1, "<"), (3, "="), (4, ">=")][..],
        &[(3, "="), (4, ">="), (5, ">")][..],
        &[(1, "<"), (3, "="), (4, ">="), (5, ">) OR (true")][..],
        &[(1, "<"), (3, "\""), (4, ">="), (5, ">")][..],
    ] {
        assert!(assembled(rows("s", operators)).is_empty(), "{operators:?}");
    }
    let found = assembled(rows("s", &[(1, "<"), (3, "="), (4, ">="), (5, ">")]));
    assert_eq!(found.len(), 1);
}

/// An operator's name a statement holds as it stands is of 1 to 63 of the characters Postgres
/// lets an operator's name hold, and holds no `--` or `/*`, which would start a comment there, as
/// `CREATE OPERATOR` refuses them.
#[test]
fn an_operator_s_name_holds_only_operator_characters() {
    for name in [
        "<",
        "=",
        ">=",
        "~>~",
        "@@",
        "#-",
        "|/",
        "?|",
        "!~*",
        "*/",
        "-/",
        "/-",
        "-*",
        &"<".repeat(63),
    ] {
        assert!(nameable(name), "{name}");
    }
    for name in [
        "",
        " >",
        "a",
        ">'",
        "\"",
        "-- ",
        ")",
        ";",
        &"<".repeat(64),
        "--",
        "<--",
        "--<",
        "/*",
        "</*",
        "/*<",
        "+/*-",
    ] {
        assert!(!nameable(name), "{name}");
    }
}
