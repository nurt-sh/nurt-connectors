//! The tables, keys and columns the tests share, and the database each takes.

use connectors_testkit::{Database, Postgres as Server};
use nurt_connector::{
    Field, GenerationId, LogicalType, MergeKey, SchemaVersion, TablePath, TableRef, TableSchema,
    TimeUnit,
};

/// A table of `name`, merging as `merge` says.
pub(super) fn table(name: &str, merge: Option<MergeKey>) -> TableRef {
    TableRef {
        path: TablePath::new([name]).expect("a table path"),
        name: name.into(),
        version: SchemaVersion(1),
        generation: None,
        merge,
    }
}

pub(super) fn key(columns: &[&str]) -> MergeKey {
    MergeKey {
        columns: columns.iter().map(|&column| column.into()).collect(),
        seq: "seq".into(),
        root: None,
        changes: None,
        history: None,
    }
}

pub(super) fn generation(of: &TableRef, number: u64) -> TableRef {
    TableRef {
        generation: Some(GenerationId(number)),
        ..of.clone()
    }
}

pub(super) type Fields<'a> = &'a [(&'a str, LogicalType, bool)];

pub(super) fn schema(fields: Fields<'_>) -> TableSchema {
    let fields = fields
        .iter()
        .map(|(name, logical, nullable)| Field::new(*name, logical.clone(), *nullable))
        .collect();
    TableSchema::new(fields).expect("a schema")
}

pub(super) fn timestamp() -> LogicalType {
    LogicalType::Timestamp(TimeUnit::Microsecond, None)
}

pub(super) async fn database() -> Option<Database> {
    Some(Server::shared().await?.database().await)
}

/// The id and name fields of a table of rows to stage as `(id, name)`.
pub(super) const ORDERS: Fields<'static> = &[
    ("id", LogicalType::Int64, false),
    ("name", LogicalType::Utf8, true),
];

/// The columns of a keyed table of `name`s, each row with its sequence.
pub(super) const KEYED: Fields<'static> = &[
    ("id", LogicalType::Int64, false),
    ("name", LogicalType::Utf8, true),
    ("seq", LogicalType::Binary, false),
];

/// The seconds of a timestamp column since 2000-01-01, as an integer.
pub(super) fn seconds(column: &str) -> String {
    format!("(EXTRACT(EPOCH FROM {column}) - 946684800)::bigint")
}
