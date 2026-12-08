pub(crate) mod server;

use super::named;

#[test]
fn a_table_is_named_by_its_schema_and_its_name_each_quoted_as_the_sdk_quotes_a_name() {
    assert_eq!(named("public", "orders"), r#""public"."orders""#);
    // Each names its one text: a quote within one is escaped, and so is a run of spaces.
    assert_eq!(
        named("a.b", "say \"hi\"  now"),
        r#""a.b"."say \"hi\" \u{20}now""#
    );
}
