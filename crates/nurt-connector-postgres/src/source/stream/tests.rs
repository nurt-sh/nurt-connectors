//! What a table's stream declares, from tables made here.

use nurt_connector::{ColumnPath, ConnectorErrorKind, ReadMode, ReadStream, StreamName};

use super::QueriedTable;
use crate::source::PostgresSource;
use crate::source::catalog::ordering::Ordering;
use crate::source::catalog::{CursorColumn, Table, TableKind};
use crate::types::{CatalogColumn, Order, Tree, Typed, reading};

/// A table `t` of `public` whose columns are each of `names`, `integer`s that hold no nulls.
fn table(names: &[&str], key: Vec<usize>, cursor: Option<usize>) -> Table {
    let columns = names
        .iter()
        .map(|name| {
            let column = CatalogColumn {
                name: (*name).to_owned(),
                declared: "integer".to_owned(),
                typtype: b'b',
                array: false,
                tree: Tree {
                    order: Order::Held,
                    ..Tree::default()
                },
                not_null: true,
                domain: false,
                collation: None,
                typed: Typed::default(),
            };
            let read = reading(&column, false);
            (column, read)
        })
        .collect();
    Table {
        schema: "public".to_owned(),
        name: "t".to_owned(),
        oid: 1,
        stream: StreamName::with_namespace("public", "t").unwrap(),
        kind: TableKind::Table,
        compared: key.iter().map(|_| Ordering::of("pg_catalog")).collect(),
        columns,
        key,
        cursor: cursor.map(|column| CursorColumn {
            column,
            ordering: Ordering::of("pg_catalog"),
        }),
    }
}

/// A stream declares its key in the key's own order, a full read, and an incremental one where
/// the configuration gives the table a cursor column, keyed or not.
#[test]
fn a_key_is_declared_in_its_own_order_and_a_cursor_reads_incrementally() {
    let stream = QueriedTable::new(table(&["a", "b", "c"], vec![2, 0], Some(1))).unwrap();
    let spec = <QueriedTable as ReadStream<PostgresSource>>::spec(&stream);
    assert_eq!(
        spec.primary_key(),
        Some([ColumnPath::from("c"), ColumnPath::from("a")].as_slice())
    );
    assert_eq!(spec.read_modes(), [ReadMode::Full, ReadMode::Incremental]);
    assert_eq!(stream.table().columns.len(), 3);
    let keyed = QueriedTable::new(table(&["a", "b"], vec![0], None)).unwrap();
    let spec = <QueriedTable as ReadStream<PostgresSource>>::spec(&keyed);
    assert_eq!(spec.read_modes(), [ReadMode::Full]);
    let keyless = QueriedTable::new(table(&["a"], Vec::new(), None)).unwrap();
    let spec = <QueriedTable as ReadStream<PostgresSource>>::spec(&keyless);
    assert_eq!(spec.primary_key(), None);
    assert_eq!(spec.read_modes(), [ReadMode::Full]);
    let cursored = QueriedTable::new(table(&["a"], Vec::new(), Some(0))).unwrap();
    let spec = <QueriedTable as ReadStream<PostgresSource>>::spec(&cursored);
    assert_eq!(spec.read_modes(), [ReadMode::Full, ReadMode::Incremental]);
}

/// Postgres keeps a table's column names distinct; a catalog that repeats one makes no stream.
#[test]
fn columns_that_repeat_a_name_make_no_stream() {
    let error = QueriedTable::new(table(&["a", "a"], Vec::new(), None)).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    assert!(error.to_string().contains("public.t"), "{error}");
}
