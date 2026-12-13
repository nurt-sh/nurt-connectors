//! What a fuzz target reaches of the source: a read started from the state a stream stored, its
//! partition's id and its cursor, against a table of each way the source reads one, as a read
//! starts before it asks anything of the server.
//!
//! Built only with the `fuzzing` feature, as [`crate::fuzzing`] is, whose surface this serves.

use nurt_connector::{Cursor, Partition, PartitionId, ReadStream, Result, StreamName};

use super::PostgresSource;
use super::catalog::ordering::Ordering;
use super::catalog::{self, CursorColumn, TableKind};
use super::cursor::Position;
use super::part::Part;
use super::stream::QueriedTable;
use crate::fuzzing::Table;
use crate::types::{CatalogColumn, Order, Tree, Typed, reading};

pub(crate) use super::part::PARTITION_INVALID;

/// The format of the cursors of a table's stream, which a stored cursor is decoded in.
const VERSION: u16 = <QueriedTable as ReadStream<PostgresSource>>::CURSOR_VERSION;

/// Starts a read of `table` from a stored state, as a read of it starts before it asks anything
/// of the server: `cursor`, where there is one, decoded as the SDK decodes a stream's cursor, the
/// part of the table the partition `id` reads, and where the read starts in it.
///
/// None where the SDK refuses the id or the cursor before a source is given either: an id that is
/// empty, longer than 256 bytes or holds a control character, or a cursor of more than 4 MiB.
pub(crate) fn started(table: Table, id: &str, cursor: Option<&[u8]>) -> Option<Result<()>> {
    let partition = Partition::new(PartitionId::parse(id).ok()?);
    let cursor = cursor
        .map(|bytes| Cursor::new(VERSION, bytes))
        .transpose()
        .ok()?;
    Some(start(&made(table), &partition, cursor.as_ref()))
}

/// Starts a read of `table`'s `partition` from `cursor`, as the SDK and the stream's read take
/// them, in turn: the cursor decoded, the part the partition reads, and where the read starts.
fn start(table: &catalog::Table, partition: &Partition, cursor: Option<&Cursor>) -> Result<()> {
    let from = match cursor {
        Some(cursor) => cursor.decode::<Position>(VERSION)?,
        None => Position::default(),
    };
    let part = Part::of(table, partition)?;
    from.starts(table, &part)
}

/// A type as discovery finds a column of it: as `format_type` prints it, and its name in
/// `pg_catalog`, whose ordering the source holds.
#[derive(Clone, Copy, Debug)]
struct Type {
    declared: &'static str,
    name: &'static str,
}

/// `bigint`.
const BIGINT: Type = Type {
    declared: "bigint",
    name: "int8",
};

/// `integer`.
const INTEGER: Type = Type {
    declared: "integer",
    name: "int4",
};

/// `timestamptz`.
const TIMESTAMPTZ: Type = Type {
    declared: "timestamp with time zone",
    name: "timestamptz",
};

/// The table `table` names, as discovery would find it in `public`.
fn made(table: Table) -> catalog::Table {
    match table {
        Table::Keyless => described("log", &[("n", BIGINT)], &[], None),
        Table::Keyed => described("t", &[("k", BIGINT), ("n", BIGINT)], &[0], None),
        Table::Composite => described(
            "orders",
            &[("id", BIGINT), ("line", INTEGER)],
            &[0, 1],
            None,
        ),
        Table::Cursor => described(
            "events",
            &[("n", BIGINT), ("at", TIMESTAMPTZ)],
            &[0],
            Some(1),
        ),
    }
}

/// The table `name` of `public`, of `columns`, each named and of a type, none of which holds a
/// null; keyed by the columns `key` places, in its order, and read by the cursor column `cursor`
/// places, where it places one.
fn described(
    name: &str,
    columns: &[(&str, Type)],
    key: &[usize],
    cursor: Option<usize>,
) -> catalog::Table {
    let columns = columns
        .iter()
        .map(|&(column, typed)| {
            let column = CatalogColumn {
                name: column.to_owned(),
                declared: typed.declared.to_owned(),
                typtype: b'b',
                array: false,
                tree: Tree {
                    order: Order::Held,
                    ..Tree::default()
                },
                not_null: true,
                domain: false,
                collation: None,
                typed: Typed {
                    schema: "pg_catalog".to_owned(),
                    name: typed.name.to_owned(),
                    typmod: -1,
                },
            };
            let read = reading(&column, false);
            (column, read)
        })
        .collect();
    catalog::Table {
        schema: "public".to_owned(),
        name: name.to_owned(),
        oid: 1,
        stream: StreamName::with_namespace("public", name).expect("a table's name is a stream's"),
        kind: TableKind::Table,
        columns,
        key: key.to_vec(),
        compared: key.iter().map(|_| Ordering::of("pg_catalog")).collect(),
        cursor: cursor.map(|column| CursorColumn {
            column,
            ordering: Ordering::of("pg_catalog"),
        }),
    }
}
