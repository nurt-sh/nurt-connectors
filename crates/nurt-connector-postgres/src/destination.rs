//! The Postgres destination: what it declares, and the dialect of the statements it runs.

mod database;
mod dialect;
#[cfg(test)]
mod server_tests;
#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::num::NonZeroU16;

use nurt_connector::sqlgen::{STAGING_COLUMNS, TABLE_PREFIX};
use nurt_connector::{
    Capabilities, DecimalType, DeleteModes, IdentifierCase, IdentifierChars, IdentifierRules,
    LogicalType, NestedSupport, SchemaChanges, TimeUnit, TypeKind, WriteModes,
};

use crate::JsonColumn;
use crate::types;

/// The longest identifier Postgres keeps, in bytes.
pub(crate) const MAX_IDENTIFIER: NonZeroU16 = NonZeroU16::new(63).expect("63 is non-zero");

/// What the destination stores: every type of the native type table, widened in place only where
/// no value changes, with names kept as given.
pub(crate) fn capabilities(json: JsonColumn, writers: NonZeroU16) -> Capabilities {
    Capabilities {
        write_modes: WriteModes {
            append: true,
            replace: true,
            merge: true,
            history: true,
        },
        delete_modes: DeleteModes {
            hard: true,
            soft: true,
        },
        partial_updates: true,
        merge_changes: true,
        drop_tables: true,
        nested: NestedSupport {
            structs: false,
            lists: false,
            json: true,
        },
        types: stored_kinds(json),
        schema_changes: SchemaChanges {
            add_column: true,
            widenings: widenings(),
        },
        identifiers: IdentifierRules {
            case: IdentifierCase::Preserve,
            max_len: MAX_IDENTIFIER,
            chars: IdentifierChars::Any,
            reserved: STAGING_COLUMNS
                .iter()
                .map(|&name| name.to_owned())
                .collect(),
            reserved_table_prefixes: [TABLE_PREFIX, "pg_"].map(str::to_owned).into(),
        },
        max_parallel_writers: writers,
    }
}

/// The kinds the native type table stores, found by asking it about one type of each kind the
/// engine knows.
fn stored_kinds(json: JsonColumn) -> BTreeSet<TypeKind> {
    let decimal = DecimalType::new(1, 0).expect("a valid decimal");
    let micro = TimeUnit::Microsecond;
    let kinds = [
        LogicalType::Null,
        LogicalType::Bool,
        LogicalType::Int8,
        LogicalType::Int16,
        LogicalType::Int32,
        LogicalType::Int64,
        LogicalType::Float32,
        LogicalType::Float64,
        LogicalType::Decimal(decimal),
        LogicalType::Utf8,
        LogicalType::Binary,
        LogicalType::Date,
        LogicalType::Time(micro),
        LogicalType::Timestamp(micro, None),
        LogicalType::Duration(micro),
        LogicalType::Uuid,
        LogicalType::Json,
    ];
    kinds
        .iter()
        .filter(|logical| types::native(logical, json).is_some())
        .map(LogicalType::kind)
        .collect()
}

/// The widenings that change no value: a wider integer, `real` to `double precision`, and a
/// numeric that keeps its digits on both sides of the point. `Int8` and `Int16` are both
/// `smallint`, so widening one to the other changes nothing.
fn widenings() -> BTreeSet<(TypeKind, TypeKind)> {
    use TypeKind as K;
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
}
