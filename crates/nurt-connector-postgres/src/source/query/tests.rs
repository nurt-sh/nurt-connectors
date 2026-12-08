//! The statements a read runs, as text: what each selects, from where, and the lock it takes.

mod server;

use nurt_connector::arrow_schema::DataType;
use nurt_connector::{ConnectorErrorKind, Exclusion, Partition, PartitionId, StreamName};
use tokio_postgres::types::{Format, IsNull, ToSql, Type};

use super::{PARTITION_INVALID, Part, Untyped, lock, query};
use crate::source::catalog::{Table, TableKind};
use crate::types::{CatalogColumn, Tree, reading};

/// A column `name` of `declared`, a base type, that holds no nulls where `not_null` says.
fn column(name: &str, declared: &str, not_null: bool) -> CatalogColumn {
    CatalogColumn {
        name: name.to_owned(),
        declared: declared.to_owned(),
        typtype: b'b',
        array: false,
        tree: Tree::default(),
        not_null,
    }
}

/// The relation `schema`.`name` of `kind`, of `columns`, each read as the type table reads it
/// or, where `as_text` lists it, as its text.
fn table(
    schema: &str,
    name: &str,
    kind: TableKind,
    columns: Vec<CatalogColumn>,
    as_text: &[&str],
) -> Table {
    let columns = columns
        .into_iter()
        .map(|column| {
            let read = reading(&column, as_text.contains(&column.name.as_str()));
            (column, read)
        })
        .collect();
    Table {
        schema: schema.to_owned(),
        name: name.to_owned(),
        oid: 1,
        stream: StreamName::with_namespace(schema, name).unwrap(),
        kind,
        columns,
        key: Vec::new(),
        cursor: None,
    }
}

/// A table `t` of `public`: `k` an `integer` key, `v` text, `at` a `timestamptz`.
fn keyed() -> Table {
    let mut keyed = table(
        "public",
        "t",
        TableKind::Table,
        vec![
            column("k", "integer", true),
            column("v", "text", false),
            column("at", "timestamp with time zone", true),
        ],
        &[],
    );
    keyed.key = vec![0];
    keyed
}

/// The text of `name`'s value, a key's or a cursor's, as a read selects it: its type's output.
fn text_of(name: &str) -> String {
    format!(
        "CASE WHEN \"{name}\" IS NOT DISTINCT FROM NULL THEN NULL ELSE format('%s', \"{name}\") END"
    )
}

fn nothing() -> Exclusion {
    Exclusion::default()
}

#[test]
fn a_keyless_table_selects_each_column_from_itself_alone() {
    let keyless = table(
        "public",
        "log",
        TableKind::Table,
        vec![column("at", "date", false), column("said", "text", false)],
        &[],
    );
    let query = query(&keyless, &Part::Whole, &nothing());
    assert_eq!(
        query.sql,
        "COPY (SELECT \"at\", \"said\" FROM ONLY \"public\".\"log\") TO STDOUT (FORMAT binary)"
    );
    assert!(query.params.is_empty());
    assert_eq!((query.hidden, query.key.as_slice()), (0, [].as_slice()));
    let fields: Vec<(&str, &DataType)> = query
        .columns
        .iter()
        .map(|column| (column.field.name().as_str(), column.field.data_type()))
        .collect();
    assert_eq!(
        fields,
        [("at", &DataType::Date32), ("said", &DataType::Utf8)]
    );
}

/// A key's columns come first, each as its text, which names a refused row and which a read
/// drops before it pushes.
#[test]
fn a_keyed_table_selects_its_key_as_text_first() {
    let query = query(&keyed(), &Part::Whole, &nothing());
    assert_eq!(
        query.sql,
        format!(
            "COPY (SELECT {}, \"k\", \"v\", \"at\" FROM ONLY \"public\".\"t\") TO STDOUT \
             (FORMAT binary)",
            text_of("k")
        )
    );
    assert_eq!((query.hidden, query.key.as_slice()), (1, [0].as_slice()));
    let first = &query.columns[0];
    assert_eq!(
        (first.field.name().as_str(), first.field.data_type()),
        ("k", &DataType::Utf8)
    );
    assert_eq!(query.columns.len(), 4);
}

/// A key of two columns, in the key's own order, and the cursor's text after them, each hidden.
#[test]
fn a_key_of_two_columns_and_a_cursor_are_each_hidden_in_order() {
    let mut table = table(
        "public",
        "t",
        TableKind::Table,
        vec![
            column("a", "text", true),
            column("b", "integer", true),
            column("c", "timestamp with time zone", true),
        ],
        &[],
    );
    table.key = vec![1, 0];
    table.cursor = Some(2);
    let query = query(&table, &Part::Whole, &nothing());
    assert_eq!(
        query.sql,
        format!(
            "COPY (SELECT {}, \"a\", {}, \"a\", \"b\", \"c\" FROM ONLY \"public\".\"t\") TO \
             STDOUT (FORMAT binary)",
            text_of("b"),
            text_of("c"),
        )
    );
    assert_eq!((query.hidden, query.key.as_slice()), (3, [0, 1].as_slice()));
}

#[test]
fn an_excluded_column_is_not_selected() {
    let query = query(&keyed(), &Part::Whole, &Exclusion::new(["v", "none"]));
    assert_eq!(
        query.sql,
        format!(
            "COPY (SELECT {}, \"k\", \"at\" FROM ONLY \"public\".\"t\") TO STDOUT (FORMAT \
             binary)",
            text_of("k")
        )
    );
    assert_eq!(query.columns.len(), 3);
}

/// A keyless table with every column excluded still selects its rows, each of no column.
#[test]
fn every_column_excluded_selects_rows_of_none() {
    let keyless = table(
        "public",
        "log",
        TableKind::Table,
        vec![column("said", "text", false)],
        &[],
    );
    let query = query(&keyless, &Part::Whole, &Exclusion::new(["said"]));
    assert_eq!(
        query.sql,
        "COPY (SELECT FROM ONLY \"public\".\"log\") TO STDOUT (FORMAT binary)"
    );
    assert!(query.columns.is_empty());
}

#[test]
fn a_column_as_text_is_selected_as_its_text() {
    let table = table(
        "public",
        "t",
        TableKind::Table,
        vec![column("n", "numeric(10,2)", false)],
        &["n"],
    );
    let query = query(&table, &Part::Whole, &nothing());
    assert_eq!(
        query.sql,
        format!(
            "COPY (SELECT {} FROM ONLY \"public\".\"t\") TO STDOUT (FORMAT binary)",
            text_of("n")
        )
    );
    assert_eq!(query.columns[0].field.data_type(), &DataType::Utf8);
}

/// Every name is a quoted identifier, whatever it holds: quotes, upper case, a dot, a keyword.
#[test]
fn names_are_quoted_identifiers() {
    let table = table(
        "a.b",
        "Quoted \"Name\"",
        TableKind::Table,
        vec![column("select", "integer", false)],
        &[],
    );
    let query = query(&table, &Part::Whole, &nothing());
    assert_eq!(
        query.sql,
        "COPY (SELECT \"select\" FROM ONLY \"a.b\".\"Quoted \"\"Name\"\"\") TO STDOUT (FORMAT \
         binary)"
    );
    assert_eq!(
        lock(&table).as_deref(),
        Some("LOCK TABLE ONLY \"a.b\".\"Quoted \"\"Name\"\"\" IN ACCESS SHARE MODE")
    );
}

/// A table is read alone, `ONLY`; a partitioned table with its partitions, and a view or a
/// materialized view as it is, which Postgres does not lock.
#[test]
fn a_table_alone_is_read_and_locked_only_and_the_rest_whole() {
    let columns = || vec![column("i", "integer", false)];
    for (kind, from, locked) in [
        (
            TableKind::Table,
            "ONLY \"public\".\"r\"",
            Some("LOCK TABLE ONLY \"public\".\"r\" IN ACCESS SHARE MODE"),
        ),
        (
            TableKind::Partitioned,
            "\"public\".\"r\"",
            Some("LOCK TABLE \"public\".\"r\" IN ACCESS SHARE MODE"),
        ),
        (
            TableKind::View,
            "\"public\".\"r\"",
            Some("LOCK TABLE \"public\".\"r\" IN ACCESS SHARE MODE"),
        ),
        (TableKind::Materialized, "\"public\".\"r\"", None),
    ] {
        let table = table("public", "r", kind, columns(), &[]);
        let query = query(&table, &Part::Whole, &nothing());
        assert_eq!(
            query.sql,
            format!("COPY (SELECT \"i\" FROM {from}) TO STDOUT (FORMAT binary)"),
            "{kind:?}"
        );
        assert_eq!(lock(&table).as_deref(), locked, "{kind:?}");
    }
}

/// A table is planned as one partition that ends, `whole`; any other id is no partition of it.
#[test]
fn the_whole_table_is_one_partition_that_ends() {
    let partition = Part::Whole.partition();
    assert_eq!(partition.id(), &PartitionId::whole());
    assert!(!partition.is_unbounded());
    let table = keyed();
    assert_eq!(Part::of(&table, &partition).unwrap(), Part::Whole);
    assert_eq!(
        Part::of(&table, &Partition::single()).unwrap(),
        Part::Whole,
        "the id decides, not whether it ends"
    );
    let other = Partition::new(PartitionId::parse("r:1:2").unwrap());
    let error = Part::of(&table, &other).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some(PARTITION_INVALID), "{error}");
    assert_eq!(
        error.to_string(),
        "the table \"public\".\"t\" has no partition \"r:1:2\": it is read whole, as the \
         partition \"whole\""
    );
}

/// A value is bound as its text, of no type the statement states: the server types it as its
/// place in the statement asks, and reads it by that type's input function.
#[test]
fn a_value_is_bound_as_its_text_of_any_type() {
    let value = Untyped("4f1c-2a");
    for ty in [Type::TEXT, Type::UUID, Type::NUMERIC, Type::INT4_ARRAY] {
        assert!(<Untyped<'_> as ToSql>::accepts(&ty), "{ty}");
        assert!(matches!(value.encode_format(&ty), Format::Text), "{ty}");
        let mut out = bytes::BytesMut::new();
        let null = value.to_sql_checked(&ty, &mut out).unwrap();
        assert!(matches!(null, IsNull::No));
        assert_eq!(&out[..], b"4f1c-2a");
    }
}
