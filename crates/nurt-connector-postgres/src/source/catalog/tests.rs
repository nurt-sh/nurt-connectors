pub(crate) mod server;

use nurt_connector::ConnectorErrorKind;

use super::named;
use super::queries::Collated;

#[test]
fn a_table_is_named_by_its_schema_and_its_name_each_quoted_as_the_sdk_quotes_a_name() {
    assert_eq!(named("public", "orders"), r#""public"."orders""#);
    // Each names its one text: a quote within one is escaped, and so is a run of spaces.
    assert_eq!(
        named("a.b", "say \"hi\"  now"),
        r#""a.b"."say \"hi\" \u{20}now""#
    );
}

/// What a row of the columns holds of a column of `default`, on Postgres `major`, the provider
/// `provider` and the libc locale `C`.
fn of_default(major: i32, provider: Option<&str>) -> Collated {
    Collated {
        schema: "public".to_owned(),
        table: "t".to_owned(),
        column: "c".to_owned(),
        major,
        name: Some("pg_catalog.\"default\"".to_owned()),
        fields: [provider, Some("true"), Some("C"), Some("C"), None, None]
            .map(|field| field.map(str::to_owned)),
    }
}

/// A column of no collation names none, and has none.
#[test]
fn a_column_of_no_collation_has_none() {
    let none = Collated {
        schema: "public".to_owned(),
        table: "t".to_owned(),
        column: "k".to_owned(),
        major: 18,
        ..Collated::default()
    };
    assert_eq!(none.collation().expect("no collation"), None);
}

/// A column that names a collation whose provider the catalog holds no value of, as Postgres 14's
/// holds none of the database's default, is refused as `Internal`, naming its table, the column
/// and the server's major: never taken as one of no collation, which no tag or check would tell
/// from one.
#[test]
fn a_collation_of_no_provider_is_refused_never_taken_as_none() {
    let error = of_default(14, None)
        .collation()
        .expect_err("a collation of no provider");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert_eq!(
        error.to_string(),
        "the column \"c\" of \"public\".\"t\" is of the collation pg_catalog.\"default\", whose \
         provider the catalog of this server, of Postgres 14, does not hold where the source \
         reads it: the source reads Postgres 15 to 19"
    );
    let collation = of_default(18, Some("c"))
        .collation()
        .expect("a collation")
        .expect("of libc");
    assert_eq!(
        (collation.provider.as_str(), collation.collate.as_str()),
        ("c", "C")
    );
}

/// `LC_COLLATE` and `LC_CTYPE` are held of libc's collations alone: an ICU or a builtin
/// collation's, as a database of either gives its `default` beside its own locale, are empty, so
/// the `default` is its named twin.
#[test]
fn a_collation_holds_lc_collate_and_lc_ctype_of_libc_alone() {
    for (provider, libc) in [("c", "C"), ("i", ""), ("b", "")] {
        let mut collated = of_default(18, Some(provider));
        collated.fields[4] = Some("en".to_owned());
        let collation = collated
            .collation()
            .expect("a collation")
            .expect("of a provider");
        assert_eq!(
            (
                collation.collate.as_str(),
                collation.ctype.as_str(),
                collation.locale.as_str()
            ),
            (libc, libc, "en"),
            "{provider}"
        );
    }
}
