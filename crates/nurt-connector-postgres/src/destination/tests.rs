mod server;

use std::collections::BTreeSet;
use std::num::NonZeroU16;

use nurt_connector::sqlgen::STAGING_COLUMNS;
use nurt_connector::{LogicalType, RESERVED_PREFIX, TimeUnit, TypeKind};

use crate::JsonColumn;
use crate::destination;

fn writers(count: u16) -> NonZeroU16 {
    NonZeroU16::new(count).expect("a non-zero count")
}

#[test]
fn the_destination_declares_what_postgres_stores() {
    use TypeKind as K;
    for json in [JsonColumn::Jsonb, JsonColumn::Json] {
        let declared = destination::capabilities(json, writers(4));
        assert!(declared.write_modes.append);
        assert!(declared.write_modes.replace);
        assert!(declared.write_modes.merge);
        assert!(declared.write_modes.history);
        assert!(declared.delete_modes.hard);
        assert!(declared.delete_modes.soft);
        assert!(declared.partial_updates);
        assert!(declared.merge_changes);
        assert!(declared.drop_tables);
        assert!(!declared.nested.structs);
        assert!(!declared.nested.lists);
        assert!(declared.nested.json);
        assert_eq!(
            declared.types,
            BTreeSet::from([
                K::Bool,
                K::Int8,
                K::Int16,
                K::Int32,
                K::Int64,
                K::Float32,
                K::Float64,
                K::Decimal,
                K::Utf8,
                K::Binary,
                K::Date,
                K::Time,
                K::Timestamp,
                K::Uuid,
                K::Json,
            ])
        );
        assert_eq!(declared.max_parallel_writers, writers(4));
    }
    assert_eq!(
        destination::capabilities(JsonColumn::default(), writers(1)).max_parallel_writers,
        writers(1)
    );
}

#[test]
fn what_is_declared_is_what_the_table_stores() {
    // A kind is declared exactly where the table stores the types of it the engine lowers to.
    let declared = destination::capabilities(JsonColumn::Jsonb, writers(1));
    let stored = |logical: LogicalType| declared.types.contains(&logical.kind());
    assert!(stored(LogicalType::Time(TimeUnit::Microsecond)));
    assert!(stored(LogicalType::Timestamp(TimeUnit::Microsecond, None)));
    assert!(!stored(LogicalType::Null));
    assert!(!stored(LogicalType::Duration(TimeUnit::Second)));
}

#[test]
fn the_widenings_are_the_exact_ones() {
    use TypeKind as K;
    let declared = destination::capabilities(JsonColumn::Jsonb, writers(1));
    assert!(declared.schema_changes.add_column);
    assert_eq!(
        declared.schema_changes.widenings,
        BTreeSet::from([
            (K::Int8, K::Int16),
            (K::Int8, K::Int32),
            (K::Int8, K::Int64),
            (K::Int16, K::Int32),
            (K::Int16, K::Int64),
            (K::Int32, K::Int64),
            (K::Float32, K::Float64),
            (K::Decimal, K::Decimal),
        ])
    );
    assert!(!declared.schema_changes.widens(K::Int64, K::Int32));
    assert!(!declared.schema_changes.widens(K::Int32, K::Float64));
    assert!(!declared.schema_changes.widens(K::Float64, K::Float32));
    assert!(!declared.schema_changes.widens(K::Date, K::Timestamp));
}

#[test]
fn identifiers_are_kept_as_given() {
    use nurt_connector::{IdentifierCase, IdentifierChars};
    let rules = destination::capabilities(JsonColumn::Jsonb, writers(1)).identifiers;
    assert_eq!(rules.case, IdentifierCase::Preserve);
    assert_eq!(rules.max_len.get(), 63);
    assert_eq!(rules.chars, IdentifierChars::Any);
    let words: BTreeSet<String> = STAGING_COLUMNS
        .iter()
        .map(|&word| word.to_owned())
        .collect();
    assert_eq!(rules.reserved, words);
    assert_eq!(
        rules.reserved_table_prefixes,
        BTreeSet::from([RESERVED_PREFIX.to_owned(), "pg_".to_owned()])
    );
    rules.validate().expect("the engine accepts these rules");
}
