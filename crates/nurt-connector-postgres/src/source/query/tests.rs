//! The statements a read runs, as text: what each selects, from where, and the lock it takes;
//! and how a refusal of the texts they read by their columns' types is told.

use nurt_connector::arrow_schema::DataType;
use nurt_connector::{ConnectorError, ConnectorErrorKind, Exclusion, StreamName};

use super::{Base, ByCursor, array, key_kept, lock, nulls, query, refusing_values, typed, within};
use crate::connect::VALUE_REFUSED;
use crate::source::catalog::ordering::Ordering;
use crate::source::catalog::{CursorColumn, Table, TableKind};
use crate::source::cursor::Position;
use crate::source::part::{Part, Range};
use crate::types::{CatalogColumn, Tree, Typed, reading};

/// A column `name` of `declared`, a base type, that holds no nulls where `not_null` says.
fn column(name: &str, declared: &str, not_null: bool) -> CatalogColumn {
    CatalogColumn {
        name: name.to_owned(),
        declared: declared.to_owned(),
        typtype: b'b',
        array: false,
        tree: Tree::default(),
        not_null,
        domain: false,
        collation: None,
        typed: Typed::default(),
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
        compared: Vec::new(),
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
    keyed.compared = vec![Ordering::of("pg_catalog")];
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
    let query = query(
        &keyless,
        &Part::Whole,
        &Position::Start,
        &nothing(),
        Base::Null,
    );
    assert_eq!(
        query.sql,
        "COPY (SELECT \"at\", \"said\" FROM ONLY \"public\".\"log\") TO STDOUT (FORMAT binary)"
    );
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

/// A table keyed by an array, which a read reads whole as a table with no key, is read in no
/// order: its key's text names a refused row, but no `ORDER BY` names its column.
#[test]
fn a_table_keyed_by_an_array_is_read_in_no_order() {
    let mut arrayed = keyed();
    arrayed.columns[0].0.array = true;
    let read = query(
        &arrayed,
        &Part::Whole,
        &Position::Start,
        &nothing(),
        Base::Null,
    );
    assert!(!read.sql.contains("ORDER BY"), "{}", read.sql);
    assert_eq!((read.hidden, read.key.as_slice()), (1, [0].as_slice()));
}

/// A key's columns come first, each as its text, which names a refused row and which a read
/// drops before it pushes; a table read by its key is read in its key's order, each column of
/// it named with its relation, and from its start, reads no bound.
#[test]
fn a_keyed_table_selects_its_key_as_text_first_in_its_order() {
    let query = query(
        &keyed(),
        &Part::Whole,
        &Position::Start,
        &nothing(),
        Base::Null,
    );
    assert_eq!(
        query.sql,
        format!(
            "COPY (SELECT {}, \"k\", \"v\", \"at\" FROM ONLY \"public\".\"t\" ORDER BY \
             \"public\".\"t\".\"k\") TO STDOUT (FORMAT binary)",
            text_of("k")
        )
    );
    assert_eq!(query.bounds, None);
    assert_eq!((query.hidden, query.key.as_slice()), (1, [0].as_slice()));
    let first = &query.columns[0];
    assert_eq!(
        (first.field.name().as_str(), first.field.data_type()),
        ("k", &DataType::Utf8)
    );
    assert_eq!(query.columns.len(), 4);
}

/// The cursor column `index` of a table, its type ordered by operators of `schema`.
fn cursor(index: usize, schema: &str) -> CursorColumn {
    CursorColumn {
        column: index,
        ordering: Ordering::of(schema),
    }
}

/// A table `t` of `public` keyed by `b` and then `a`, with the cursor column `c`, a `citext`, whose
/// type's operators are of the schema `ext`.
fn cursored() -> Table {
    let mut table = table(
        "public",
        "t",
        TableKind::Table,
        vec![
            column("a", "text", true),
            column("b", "integer", true),
            column("c", "citext", true),
        ],
        &[],
    );
    table.key = vec![1, 0];
    table.compared = vec![Ordering::of("pg_catalog"); 2];
    table.cursor = Some(cursor(2, "ext"));
    table
}

/// The rank of each row's value in a read by a cursor column, by its column's ordering, which
/// rows of one value share in whatever order they come: by the column as the subquery the read
/// sorts its rows in selects it.
const RANK: &str = "pg_catalog.dense_rank() OVER (ORDER BY \"nurt_sorted\".\"nurt_by_0\")";

/// `places` of the subquery `nurt_sorted` a read by a cursor column selects from, each as the
/// read's `SELECT` selects it, `"nurt_sorted"."nurt_<place>"`, and the rank in place of `rank`.
fn outer(places: usize, rank: usize) -> String {
    (0..places)
        .map(|place| {
            if place == rank {
                RANK.to_owned()
            } else {
                format!("\"nurt_sorted\".\"nurt_{place}\"")
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// A read by a cursor column selects the key's columns, in the key's own order, the cursor's text
/// and the rank of each row's value, each hidden, and reads in the cursor's order and then the
/// key's, each column named with its relation; from its start, it reads no bound.
///
/// It reads its rows in that order in a subquery, `nurt_sorted`, which selects each expression and
/// each column it orders by, and ranks them over it and orders them again by the same columns, so
/// the server sorts once.
#[test]
fn a_read_by_a_cursor_reads_in_its_order_and_marks_the_last_row_of_each_value() {
    let query = query(
        &cursored(),
        &Part::Cursor,
        &Position::Start,
        &nothing(),
        Base::Null,
    );
    assert_eq!(
        query.sql,
        format!(
            "COPY (SELECT {} FROM (SELECT {} AS \"nurt_0\", \"a\" AS \"nurt_1\", {} AS \"nurt_2\", \
             \"a\" AS \"nurt_4\", \"b\" AS \"nurt_5\", {} AS \"nurt_6\", \"public\".\"t\".\"c\" AS \
             \"nurt_by_0\", \"public\".\"t\".\"b\" AS \"nurt_by_1\", \"public\".\"t\".\"a\" AS \
             \"nurt_by_2\" FROM ONLY \"public\".\"t\" ORDER BY \"public\".\"t\".\"c\", \
             \"public\".\"t\".\"b\", \"public\".\"t\".\"a\") AS \"nurt_sorted\" ORDER BY \
             \"nurt_sorted\".\"nurt_by_0\", \"nurt_sorted\".\"nurt_by_1\", \
             \"nurt_sorted\".\"nurt_by_2\") TO STDOUT (FORMAT binary)",
            outer(7, 3),
            text_of("b"),
            text_of("c"),
            text_of("c"),
        )
    );
    assert_eq!((query.hidden, query.key.as_slice()), (4, [0, 1].as_slice()));
    assert_eq!(query.by_cursor, Some(ByCursor { text: 2, rank: 3 }));
    assert_eq!(query.columns[3].field.data_type(), &DataType::Int64);
    assert_eq!((query.bounds, query.check), (None, None));
}

/// A read past a cursor value reads the rows whose value is greater, by the operator `>` of the
/// column's type named with its schema.
///
/// It compares the column, named with its relation, with the value the `COPY` reads from the
/// bounds by the column's type; and the check a read runs first reads that value alone. The
/// statement holds no value.
#[test]
fn a_read_past_a_cursor_value_reads_the_values_after_it_by_its_type() {
    let from = Position::Value("A\"b".to_owned());
    let past = query(&cursored(), &Part::Cursor, &from, &nothing(), Base::Null);
    let with = with(&["from"], "\"public\".\"t\"");
    assert!(
        past.sql.starts_with(&format!("COPY ({with}SELECT ")),
        "{}",
        past.sql
    );
    assert!(
        past.sql.contains(
            " FROM ONLY \"public\".\"t\" WHERE (\"public\".\"t\".\"c\") OPERATOR(\"ext\".>) \
             (SELECT (\"nurt_bounds\".\"from\").\"c\" FROM \"nurt_bounds\") ORDER BY "
        ),
        "{}",
        past.sql
    );
    assert!(past.sql.contains(RANK), "{}", past.sql);
    assert!(!past.sql.contains("A\"b"), "{}", past.sql);
    assert_eq!(
        past.bounds.as_deref(),
        Some(r#"{"from":{"row":{"c":"A\"b"},"texts":["A\"b"]}}"#)
    );
    assert_eq!(
        past.check,
        Some(format!(
            "{with}SELECT (\"nurt_bounds\".\"from\").\"c\" FROM \"nurt_bounds\""
        ))
    );
    // Only a read by the cursor column reads past a value, and checks it.
    let keyed = query(&keyed(), &Part::Whole, &from, &nothing(), Base::Null);
    assert_eq!((keyed.bounds, keyed.check), (None, None));
}

/// A table with no key is read by its cursor column alone, and its bounds populated over a row of
/// it, as where a column of it is of a domain, take its first by its cursor column, whose index
/// finds it, each named with the row's alias; a column named as the statement's own outputs or
/// functions, `format`, is named with its relation wherever the statement orders or compares by
/// it.
#[test]
fn a_keyless_table_is_read_by_its_cursor_alone_and_based_on_its_first_row_by_it() {
    let mut table = table(
        "public",
        "log",
        TableKind::Table,
        vec![
            column("format", "bigint", true),
            column("note", "text", false),
        ],
        &[],
    );
    table.cursor = Some(cursor(0, "pg_catalog"));
    let from = Position::Value("7".to_owned());
    let query = query(&table, &Part::Cursor, &from, &nothing(), Base::Row);
    assert!(
        query.sql.starts_with(&format!(
            "COPY (WITH \"nurt_bounds\" AS MATERIALIZED (SELECT {} FROM ONLY \"public\".\"log\" AS \
             \"nurt_row\" ORDER BY \"nurt_row\".\"format\" LIMIT 1) SELECT {} FROM (SELECT {} AS \
             \"nurt_0\", \"format\" AS \"nurt_2\", \"note\" AS \"nurt_3\", \"public\".\"log\".\
             \"format\" AS \"nurt_by_0\" FROM ONLY \"public\".\"log\" WHERE \
             (\"public\".\"log\".\"format\") OPERATOR(\"pg_catalog\".>) (SELECT \
             (\"nurt_bounds\".\"from\").\"format\" FROM \"nurt_bounds\") ORDER BY \
             \"public\".\"log\".\"format\") AS \"nurt_sorted\" ORDER BY \
             \"nurt_sorted\".\"nurt_by_0\") TO STDOUT (FORMAT binary)",
            populated(&["from"], "\"nurt_row\".*"),
            outer(4, 1),
            text_of("format"),
        )),
        "{}",
        query.sql
    );
    assert_eq!((query.hidden, query.key.as_slice()), (2, [].as_slice()));
    assert_eq!(query.by_cursor, Some(ByCursor { text: 0, rank: 1 }));
}

/// A read by a cursor column asks whether the column holds a null anywhere in the table, the
/// column named with its relation, which a read whose column may hold nulls as it stands runs; a
/// table with no cursor column has no such question.
#[test]
fn a_read_by_a_cursor_asks_for_a_null_in_the_whole_table() {
    assert_eq!(
        nulls(&cursored()).as_deref(),
        Some(
            "SELECT EXISTS (SELECT 1 FROM ONLY \"public\".\"t\" WHERE \"public\".\"t\".\"c\" IS \
             NULL)"
        )
    );
    assert_eq!(nulls(&keyed()), None, "a table with no cursor column");
}

/// A key of columns whose operators are of other schemas, or bear other names, is compared past a
/// key column by column, each by its own operators, its leading column's bound first, which the
/// key's index takes; one whose every column compares by one operator is compared as a row.
#[test]
fn a_key_of_columns_of_two_orderings_is_compared_column_by_column() {
    let mut mixed = table(
        "public",
        "m",
        TableKind::Table,
        vec![column("a", "integer", true), column("b", "citext", true)],
        &[],
    );
    mixed.key = vec![0, 1];
    mixed.compared = vec![Ordering::of("pg_catalog"), Ordering::of("ext")];
    let from = Position::Key(vec!["1".to_owned(), "x".to_owned()]);
    let past = query(&mixed, &Part::Whole, &from, &nothing(), Base::Null);
    let a = "\"public\".\"m\".\"a\"";
    let b = "\"public\".\"m\".\"b\"";
    let x = "(SELECT (\"nurt_bounds\".\"from\").\"a\" FROM \"nurt_bounds\")";
    let y = "(SELECT (\"nurt_bounds\".\"from\").\"b\" FROM \"nurt_bounds\")";
    assert!(
        past.sql.contains(&format!(
            " WHERE {a} OPERATOR(\"pg_catalog\".>=) {x} AND ({a} OPERATOR(\"pg_catalog\".>) {x} OR \
             ({a} OPERATOR(\"pg_catalog\".=) {x} AND ({b} OPERATOR(\"ext\".>) {y}))) ORDER BY "
        )),
        "{}",
        past.sql
    );
    // One schema, one name: a row.
    mixed.compared = vec![Ordering::of("pg_catalog"); 2];
    let row = query(&mixed, &Part::Whole, &from, &nothing(), Base::Null);
    assert!(
        row.sql.contains(&format!(
            " WHERE ({a}, {b}) OPERATOR(\"pg_catalog\".>) (SELECT "
        )),
        "{}",
        row.sql
    );
}

/// A keyed table whose key's operators no statement can name is read whole, with no bound and in
/// no order: a key it is given to resume past, which [`Position::starts`] refuses first, bounds
/// nothing.
#[test]
fn a_key_of_no_ordering_a_read_can_name_bounds_nothing() {
    let mut unnamed = table(
        "public",
        "m",
        TableKind::Table,
        vec![column("a", "integer", true)],
        &[],
    );
    unnamed.key = vec![0];
    unnamed.compared = Vec::new();
    let from = Position::Key(vec!["1".to_owned()]);
    let past = query(&unnamed, &Part::Whole, &from, &nothing(), Base::Null);
    assert_eq!(past.bounds, None);
    assert!(
        !past.sql.contains(" WHERE ") && !past.sql.contains(" ORDER BY "),
        "{}",
        past.sql
    );
}

/// A cursor column the stream excludes is still selected as its text, ordered and compared by,
/// and marked: only its value as a column of the batch is left out.
#[test]
fn an_excluded_cursor_column_is_read_by_and_not_pushed() {
    let query = query(
        &cursored(),
        &Part::Cursor,
        &Position::Value("x".to_owned()),
        &Exclusion::new(["c"]),
        Base::Null,
    );
    assert!(query.sql.contains(RANK), "{}", query.sql);
    assert!(
        query
            .sql
            .contains(", \"a\" AS \"nurt_4\", \"b\" AS \"nurt_5\", \"public\".\"t\".\"c\" AS"),
        "{}",
        query.sql
    );
    assert_eq!((query.hidden, query.columns.len()), (4, 6));
}

/// The engine excludes no key column, and an exclusion comes from a host that may be another's
/// over the wire: one that excludes a column of the key is refused as the engine's mistake,
/// naming the column, never read around.
#[test]
fn an_excluded_key_column_is_refused_as_the_engine_s_mistake() {
    let error = key_kept(&keyed(), &Exclusion::new(["v", "k"])).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert_eq!(
        error.to_string(),
        "the engine excludes the column \"k\" of the key of \"public\".\"t\", which a stream's \
         key keeps"
    );
    key_kept(&keyed(), &Exclusion::new(["v", "at"])).expect("columns of no key");
}

#[test]
fn an_excluded_column_is_not_selected() {
    let query = query(
        &keyed(),
        &Part::Whole,
        &Position::Start,
        &Exclusion::new(["v", "none"]),
        Base::Null,
    );
    assert_eq!(
        query.sql,
        format!(
            "COPY (SELECT {}, \"k\", \"at\" FROM ONLY \"public\".\"t\" ORDER BY \
             \"public\".\"t\".\"k\") TO STDOUT (FORMAT binary)",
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
    let query = query(
        &keyless,
        &Part::Whole,
        &Position::Start,
        &Exclusion::new(["said"]),
        Base::Null,
    );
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
    let query = query(
        &table,
        &Part::Whole,
        &Position::Start,
        &nothing(),
        Base::Null,
    );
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
    let query = query(
        &table,
        &Part::Whole,
        &Position::Start,
        &nothing(),
        Base::Null,
    );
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
    ] {
        let table = table("public", "r", kind, columns(), &[]);
        let query = query(
            &table,
            &Part::Whole,
            &Position::Start,
            &nothing(),
            Base::Null,
        );
        assert_eq!(
            query.sql,
            format!("COPY (SELECT \"i\" FROM {from}) TO STDOUT (FORMAT binary)"),
            "{kind:?}"
        );
        assert_eq!((query.hidden, query.relation), (0, None), "{kind:?}");
        assert_eq!(lock(&table).as_deref(), locked, "{kind:?}");
    }
}

/// A materialized view, which Postgres does not lock, is read with the relation each row comes
/// from, hidden, which a read holds to the view the source found.
#[test]
fn a_materialized_view_is_read_with_the_relation_each_row_comes_from() {
    let view = table(
        "public",
        "r",
        TableKind::Materialized,
        vec![column("i", "integer", false)],
        &[],
    );
    let query = query(
        &view,
        &Part::Whole,
        &Position::Start,
        &nothing(),
        Base::Null,
    );
    assert_eq!(
        query.sql,
        "COPY (SELECT \"tableoid\"::bigint, \"i\" FROM \"public\".\"r\") TO STDOUT (FORMAT \
         binary)"
    );
    assert_eq!((query.hidden, query.relation), (1, Some(0)));
    let relation = &query.columns[0];
    assert_eq!(
        (relation.field.data_type(), relation.field.is_nullable()),
        (&DataType::Int64, false)
    );
    assert_eq!(lock(&view), None);
}

fn range(low: Option<&str>, high: Option<&str>) -> Range {
    Range {
        low: low.map(ToOwned::to_owned),
        high: high.map(ToOwned::to_owned),
    }
}

/// Each bound of `names` populated over `base`, as the common table expression that reads the
/// bounds selects it.
fn populated(names: &[&str], base: &str) -> String {
    let populated: Vec<String> = names
        .iter()
        .map(|name| {
            format!(
                "pg_catalog.json_populate_record({base}, \
                 pg_catalog.current_setting('nurt.bounds')::pg_catalog.json -> '{name}' -> \
                 'row') AS \"{name}\""
            )
        })
        .collect();
    populated.join(", ")
}

/// The common table expression that reads the bounds `names` over a null of the row type of
/// `relation`, which reads no row of it.
fn with(names: &[&str], relation: &str) -> String {
    format!(
        "WITH \"nurt_bounds\" AS MATERIALIZED (SELECT {}) ",
        populated(names, &format!("NULL::{relation}"))
    )
}

/// A range reads its rows from its low bound and before its high one, each the key's leading
/// column's value, which the `COPY` reads from the bounds by the column's type; the statement
/// holds no value, and the bounds name each value the statement reads.
#[test]
fn a_range_reads_its_rows_between_its_bounds_by_the_key_s_type() {
    let part = Part::Range(range(Some("1"), Some("20")));
    let ranged = query(&keyed(), &part, &Position::Start, &nothing(), Base::Null);
    assert_eq!(
        ranged.sql,
        format!(
            "COPY ({}SELECT {}, \"k\", \"v\", \"at\" FROM ONLY \"public\".\"t\" WHERE \
             (\"public\".\"t\".\"k\") OPERATOR(\"pg_catalog\".>=) (SELECT \
             (\"nurt_bounds\".\"low\").\"k\" FROM \"nurt_bounds\") AND (\"public\".\"t\".\"k\") \
             OPERATOR(\"pg_catalog\".<) (SELECT \
             (\"nurt_bounds\".\"high\").\"k\" FROM \"nurt_bounds\") ORDER BY \
             \"public\".\"t\".\"k\") TO STDOUT (FORMAT binary)",
            with(&["low", "high"], "\"public\".\"t\""),
            text_of("k")
        )
    );
    assert_eq!(
        ranged.bounds.as_deref(),
        Some(r#"{"high":{"row":{"k":"20"},"texts":["20"]},"low":{"row":{"k":"1"},"texts":["1"]}}"#)
    );
    // An open end bounds nothing.
    let part = Part::Range(range(None, Some("20")));
    let open = query(&keyed(), &part, &Position::Start, &nothing(), Base::Null);
    assert!(!open.sql.contains("'low'"), "{}", open.sql);
    assert!(!open.sql.contains(">="), "{}", open.sql);
    assert_eq!(
        open.bounds.as_deref(),
        Some(r#"{"high":{"row":{"k":"20"},"texts":["20"]}}"#)
    );
}

/// A read past a key reads the rows after it, by the key's own order: a row comparison of each
/// of the key's columns, in the key's order, within its range.
#[test]
fn a_read_past_a_key_reads_the_rows_after_it_as_a_row() {
    let mut table = table(
        "s",
        "t",
        TableKind::Partitioned,
        vec![
            column("a", "text", true),
            column("b", "integer", true),
            column("v", "text", false),
        ],
        &[],
    );
    table.key = vec![1, 0];
    table.compared = vec![Ordering::of("pg_catalog"); 2];
    let from = Position::Key(vec!["7".to_owned(), "x\"y".to_owned()]);
    let part = Part::Range(range(Some("5"), None));
    let ranged = query(&table, &part, &from, &nothing(), Base::Null);
    assert_eq!(
        ranged.sql,
        format!(
            "COPY ({}SELECT {}, \"a\", \"a\", \"b\", \"v\" FROM \"s\".\"t\" WHERE \
             (\"s\".\"t\".\"b\") OPERATOR(\"pg_catalog\".>=) (SELECT \
             (\"nurt_bounds\".\"low\").\"b\" FROM \"nurt_bounds\") AND (\"s\".\"t\".\"b\", \
             \"s\".\"t\".\"a\") OPERATOR(\"pg_catalog\".>) \
             (SELECT (\"nurt_bounds\".\"from\").\"b\", (\"nurt_bounds\".\"from\").\"a\" FROM \
             \"nurt_bounds\") ORDER BY \"s\".\"t\".\"b\", \"s\".\"t\".\"a\") TO STDOUT (FORMAT \
             binary)",
            with(&["low", "from"], "\"s\".\"t\""),
            text_of("b")
        )
    );
    assert_eq!(
        ranged.bounds.as_deref(),
        Some(
            r#"{"from":{"row":{"a":"x\"y","b":"7"},"texts":["7","x\"y"]},"low":{"row":{"b":"5"},"texts":["5"]}}"#
        )
    );
    assert!(!ranged.sql.contains("x\\\"y"), "{}", ranged.sql);
    // The whole table past a key reads every row after it.
    let whole = query(&table, &Part::Whole, &from, &nothing(), Base::Null);
    assert!(whole.sql.contains(
        " WHERE (\"s\".\"t\".\"b\", \"s\".\"t\".\"a\") OPERATOR(\"pg_catalog\".>) (SELECT "
    ));
    assert!(!whole.sql.contains("'low'"), "{}", whole.sql);
}

/// Bounds populated over a row of the table, as where a column of it is of a domain, whose input
/// may refuse the null a row populated over a null reads each column the bound does not name as,
/// are populated over its first row by its key, each column of the key named with the row's
/// alias, which no output of the expression takes.
#[test]
fn bounds_over_a_row_are_over_the_first_row_by_the_key() {
    let mut table = table(
        "public",
        "t",
        TableKind::Table,
        vec![
            column("low", "integer", true),
            column("from", "text", true),
            column("note", "text", false),
        ],
        &[],
    );
    table.key = vec![0, 1];
    table.compared = vec![Ordering::of("pg_catalog"); 2];
    let from = Position::Key(vec!["7".to_owned(), "x".to_owned()]);
    let query = query(&table, &Part::Whole, &from, &nothing(), Base::Row);
    assert!(
        query.sql.starts_with(&format!(
            "COPY (WITH \"nurt_bounds\" AS MATERIALIZED (SELECT {} FROM ONLY \"public\".\"t\" AS \
             \"nurt_row\" ORDER BY \"nurt_row\".\"low\", \"nurt_row\".\"from\" LIMIT 1) SELECT ",
            populated(&["from"], "\"nurt_row\".*")
        )),
        "{}",
        query.sql
    );
}

/// A `jsonb` key's value is read by a cast of its text, which a row populated from JSON would
/// hold as a JSON string, and its JSON `null` as no value: the row its bound populates is given
/// none of it.
#[test]
fn a_jsonb_key_is_read_by_a_cast_of_its_text() {
    let mut table = table(
        "public",
        "j",
        TableKind::Table,
        vec![column("k", "jsonb", true), column("n", "integer", true)],
        &[],
    );
    table.key = vec![0, 1];
    table.compared = vec![Ordering::of("pg_catalog"); 2];
    let from = Position::Key(vec!["null".to_owned(), "3".to_owned()]);
    let query = query(&table, &Part::Whole, &from, &nothing(), Base::Null);
    assert!(
        query.sql.contains(
            "(\"public\".\"j\".\"k\", \"public\".\"j\".\"n\") OPERATOR(\"pg_catalog\".>) (SELECT \
             (pg_catalog.current_setting('nurt.bounds')::\
             pg_catalog.json -> 'from' -> 'texts' ->> 0)::pg_catalog.jsonb, \
             (\"nurt_bounds\".\"from\").\"n\" FROM \"nurt_bounds\")"
        ),
        "{}",
        query.sql
    );
    assert_eq!(
        query.bounds.as_deref(),
        Some(r#"{"from":{"row":{"n":"3"},"texts":["null","3"]}}"#)
    );
}

/// A parameter is typed by its column, as an array of it, from the relation the column is of,
/// which it reads no row of.
#[test]
fn a_parameter_is_typed_by_its_column() {
    let table = keyed();
    assert_eq!(
        typed(&table, 2, 3),
        "CASE WHEN false THEN ARRAY[(SELECT \"at\" FROM ONLY \"public\".\"t\" LIMIT 0)] ELSE $3 \
         END"
    );
}

/// Texts go to Postgres as the text of an array: each element quoted, its quotes and backslashes
/// escaped, so the array's input gives each text back as it was.
#[test]
fn texts_are_sent_as_the_text_of_an_array() {
    assert_eq!(array(&[]), "{}");
    assert_eq!(
        array(&["a", "", "b,c", "d\"e", "f\\g", "{h}", "NULL"]),
        r#"{"a","","b,c","d\"e","f\\g","{h}","NULL"}"#
    );
}

/// Whether a read may resume past a key: each of its texts read by its column's type, and its
/// leading column within the range, from the bounds that follow the key's texts.
#[test]
fn a_key_a_read_resumes_past_is_held_to_its_types_and_its_range() {
    let mut table = keyed();
    table.key = vec![0, 1];
    table.compared = vec![Ordering::of("pg_catalog"); 2];
    let k = |n| format!("({})[1]", typed(&table, 0, n));
    let v = |n| format!("({})[1]", typed(&table, 1, n));
    assert_eq!(
        within(&table, &Part::Whole),
        format!("SELECT pg_catalog.num_nulls({}, {}) = 0", k(1), v(2))
    );
    assert_eq!(
        within(&table, &Part::Range(range(Some("1"), Some("9")))),
        format!(
            "SELECT pg_catalog.num_nulls({}, {}) = 0 AND {} OPERATOR(\"pg_catalog\".>=) {} AND {} \
             OPERATOR(\"pg_catalog\".<) {}",
            k(1),
            v(2),
            k(1),
            k(3),
            k(1),
            k(4)
        )
    );
    assert_eq!(
        within(&table, &Part::Range(range(None, Some("9")))),
        format!(
            "SELECT pg_catalog.num_nulls({}, {}) = 0 AND {} OPERATOR(\"pg_catalog\".<) {}",
            k(1),
            v(2),
            k(1),
            k(3)
        )
    );
}

/// A statement that read texts a read was given, by their columns' types, failed with the
/// server's refusal of one of them, `value_refused`, gives the read's own refusal of them; any
/// other failure, as a lost connection or a lock not had, is its own.
#[test]
fn a_refused_value_gives_the_read_s_refusal_and_another_failure_its_own() {
    let refusal = || ConnectorError::data("a key no read sends").with_code("cursor_invalid");
    let value = ConnectorError::data("22P02").with_code(VALUE_REFUSED);
    assert_eq!(
        refusing_values(value, refusal).code(),
        Some("cursor_invalid")
    );
    for (kind, code) in [
        (ConnectorErrorKind::Transient, Some("connection_lost")),
        (ConnectorErrorKind::Transient, Some("lock_timeout")),
        (ConnectorErrorKind::Config, Some("permission_denied")),
        (ConnectorErrorKind::Internal, None),
    ] {
        let mut failure = ConnectorError::new(kind, "a failure");
        if let Some(code) = code {
            failure = failure.with_code(code);
        }
        let failed = refusing_values(failure, refusal);
        assert_eq!((failed.kind(), failed.code()), (kind, code));
    }
}
