//! The statements a read of a table runs: the lock it takes first, and the `COPY` of what it
//! selects, each name in them a quoted identifier and no value in their text.
//!
//! A read selects the text of the table's key first, then of its cursor column where it has one,
//! each its type's own output, which its input function reads back; a read names a refused row by
//! the key's, and drops both before it pushes. A read by the cursor column selects next the rank of
//! each row's value among the values it reads, hidden too. A materialized view, which Postgres does
//! not lock, is read with the relation each row comes from, hidden too. Then it selects each column
//! its stream does not exclude, as the type table reads it.
//!
//! A table read by its key is read in its key's order, and one read by its cursor column in that
//! column's order and then its key's. A read of a range, or one that resumes past a key or a
//! cursor value, holds its rows to bounds a `COPY` cannot take as parameters. The read sets them,
//! as one JSON object of the columns' texts, as the transaction's `nurt.bounds`, and the `COPY`
//! reads each back as its column's own type: through the table's row type, populated over a null
//! of it, or over the table's first row by its key, or by its cursor column where it has no key,
//! where a column of the table is of a domain as the read finds it, by each type's input
//! function, and a `jsonb`'s by a cast of its text.
//!
//! A key's values and a cursor column's are compared by the operators of their type's default
//! btree ordering, named with their schema, `OPERATOR("s".>)`: a bare operator is found through
//! the session's `search_path`, `pg_catalog` alone, where Postgres takes a type of an extension, as
//! `citext`, by an operator of the type it casts to, which tells apart values the type holds equal.
//! Every column a statement orders or compares by is named with its relation.

mod bounded;
mod parameters;
#[cfg(test)]
mod tests;

use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{ConnectorError, Exclusion, Result, text};

use super::catalog::{self, CursorColumn, Table, TableKind};
use super::cursor::Position;
use super::part::Part;
use crate::connect;
use crate::types::{CatalogColumn, Column, Tree, Typed, reading, selected};
use bounded::{bounded, bounds};
pub(crate) use parameters::{Text, array, refusing_values, typed, within};

/// What sets a read's bounds, `$1`, as the setting `nurt.bounds`, for its transaction alone.
pub(crate) const SET_BOUNDS: &str = "SELECT pg_catalog.set_config('nurt.bounds', $1, true)";

/// What a read populates the rows of its bounds over, the table's row type's values of the
/// columns a bound does not name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Base {
    /// A null of the table's row type, which reads no row of the table: where no column of it is
    /// of a domain.
    Null,
    /// The table's first row by its key, which the key's index finds, or by its cursor column
    /// where it has no key: where a column of it is of a domain, whose input may refuse the null a
    /// column is read as over a null.
    Row,
}

impl Base {
    /// The base of a table a column of which is of a domain where `domained` says.
    pub(crate) fn of(domained: bool) -> Self {
        if domained { Self::Row } else { Self::Null }
    }
}

/// The `COPY` a read runs, and how its rows are read.
#[derive(Debug)]
pub(crate) struct Query {
    /// The statement: binary `COPY` of a `SELECT`.
    pub sql: String,
    /// The bounds the statement reads, as the JSON object a read sets with [`SET_BOUNDS`] before it
    /// runs it; none where it reads none.
    pub bounds: Option<String>,
    /// Each column the statement selects, in its order, as the decoder reads it.
    pub columns: Vec<Column>,
    /// How many of the first columns are hidden, the key's and the cursor's text, the rank of a
    /// row's cursor value, and the relation's oid, which a read drops before it pushes.
    pub hidden: usize,
    /// The column that holds the oid of the relation each row comes from, as a `bigint`: a
    /// materialized view's, which a read holds to the view the source found, since Postgres
    /// locks none.
    pub relation: Option<usize>,
    /// The columns that hold the key's text, which name a refused row, and where a read of a
    /// table by its key stands after it.
    pub key: Vec<usize>,
    /// Where a read by a cursor column finds what it checkpoints by; none for any other read.
    pub by_cursor: Option<ByCursor>,
    /// The statement that reads the bounds alone, which a read resumed past a cursor value runs
    /// before its `COPY`, so that a value the column's type does not read is refused before any
    /// row; none for any other read.
    pub check: Option<String>,
}

/// The columns of a read by a cursor column that say where it may checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ByCursor {
    /// The column that holds each row's cursor value as its text.
    pub text: usize,
    /// The column that holds the rank of each row's cursor value among the values the read reads,
    /// `dense_rank`, which rows of one value by the type's own equality share, in whatever order
    /// they come.
    pub rank: usize,
}

/// The cursor column a read of `part` of `table` reads by: the table's, where `part` is the
/// partition such a table is read in, its only one.
fn by_cursor<'a>(table: &'a Table, part: &Part) -> Option<&'a CursorColumn> {
    table.cursor.as_ref().filter(|_| *part == Part::Cursor)
}

/// The column `index` of `table`, named with its relation, `"s"."t"."c"`.
fn qualified(table: &Table, index: usize) -> String {
    format!(
        "{}.{}",
        catalog::in_sql(&table.schema, &table.name),
        connect::quoted(&table.columns[index].0.name)
    )
}

/// Refuses `excluded` as `Internal`, naming the column, where it names a column of `table`'s key,
/// which the engine never excludes: an exclusion comes from a host, which may be another's over
/// the wire.
pub(crate) fn key_kept(table: &Table, excluded: &Exclusion) -> Result<()> {
    for &index in &table.key {
        let column = &table.columns[index].0.name;
        if excluded.contains(column) {
            return Err(ConnectorError::internal(format!(
                "the engine excludes the column {} of the key of {}, which a stream's key keeps",
                text::quoted(column, QUOTED_BYTES),
                catalog::named(&table.schema, &table.name),
            )));
        }
    }
    Ok(())
}

/// The `COPY` that reads `part` of `table` from `from`, without the columns `excluded` names,
/// which keeps the key, as [`key_kept`] holds it, and with its bounds populated over `base`.
///
/// A table read by its key is read in its key's order, and one read by its cursor column in that
/// column's order and then its key's, each row with the rank of its value. Each bound compares
/// the columns it bounds with their values, which the `COPY` reads from the bounds once, each by
/// its column's type, by the operators of each column's ordering, as [`bounded`] writes it.
pub(crate) fn query(
    table: &Table,
    part: &Part,
    from: &Position,
    excluded: &Exclusion,
    base: Base,
) -> Query {
    let cursor = by_cursor(table, part);
    let ordered = ordered_by(table, cursor);
    let selection = selection(table, cursor, excluded);
    // Rows of no column still count, as a keyless table with every column excluded has.
    let list = if selection.list.is_empty() {
        String::new()
    } else {
        format!(" {}", selection.list.join(", "))
    };
    let from_table = format!(
        "{}{}",
        only(table),
        catalog::in_sql(&table.schema, &table.name)
    );
    let bounds = bounds(table, part, from);
    let (with, filter, set, check) = if bounds.is_empty() {
        (String::new(), String::new(), None, None)
    } else {
        let held = bounded(table, &bounds, &from_table, base);
        let check = match from {
            Position::Value(_) => held
                .past
                .map(|fields| format!("{}SELECT {fields} FROM \"nurt_bounds\"", held.with)),
            Position::Start | Position::Key(_) => None,
        };
        (held.with, held.filter, Some(held.object), check)
    };
    let order = if ordered.is_empty() {
        String::new()
    } else {
        format!(" ORDER BY {}", ordered.join(", "))
    };
    let select = match selection.by_cursor {
        Some(by) => sorted(&selection.list, by.rank, &ordered, &from_table, &filter),
        None => format!("SELECT{list} FROM {from_table}{filter}{order}"),
    };
    Query {
        sql: format!("COPY ({with}{select}) TO STDOUT (FORMAT binary)"),
        bounds: set,
        columns: selection.columns,
        hidden: selection.hidden,
        relation: selection.relation,
        key: (0..table.key.len()).collect(),
        by_cursor: selection.by_cursor,
        check,
    }
}

/// The `SELECT` of a read by a cursor column: of `list`, the expressions it selects, from
/// `from_table`, its rows held by `filter`, ordered by `ordered`, the cursor column and then the
/// key, and with the rank of each row's value at `rank` in place of what `list` holds there.
///
/// The rows are read in that order in a subquery, `nurt_sorted`, which selects each expression,
/// as `nurt_0` and on, and each column it orders by, as `nurt_by_0` and on; the rank is taken
/// over it, by the cursor column, whose order the subquery's serves as a prefix, and the rows
/// are ordered by the same columns again, which the subquery's order serves whole. Probed on 15
/// and 19, Postgres sorts once, and not at all where an index on the cursor column and then the
/// key reads the rows in order, where a window by the cursor column beside an `ORDER BY` of the
/// cursor and the key sorted each run of equal values again above the window. The rank is still
/// the value's alone, as its peers are by the cursor column.
fn sorted(
    list: &[String],
    rank: usize,
    ordered: &[String],
    from_table: &str,
    filter: &str,
) -> String {
    let inner: Vec<String> = list
        .iter()
        .enumerate()
        .filter(|&(place, _)| place != rank)
        .map(|(place, expression)| format!("{expression} AS \"nurt_{place}\""))
        .chain(
            ordered
                .iter()
                .enumerate()
                .map(|(place, column)| format!("{column} AS \"nurt_by_{place}\"")),
        )
        .collect();
    let by = |place: usize| format!("\"nurt_sorted\".\"nurt_by_{place}\"");
    let outer: Vec<String> = (0..list.len())
        .map(|place| {
            if place == rank {
                format!("pg_catalog.dense_rank() OVER (ORDER BY {})", by(0))
            } else {
                format!("\"nurt_sorted\".\"nurt_{place}\"")
            }
        })
        .collect();
    let order: Vec<String> = (0..ordered.len()).map(by).collect();
    format!(
        "SELECT {} FROM (SELECT {} FROM {from_table}{filter} ORDER BY {}) AS \"nurt_sorted\" \
         ORDER BY {}",
        outer.join(", "),
        inner.join(", "),
        ordered.join(", "),
        order.join(", ")
    )
}

/// The statement that answers whether the cursor column of `table` holds a null anywhere in the
/// table, which no read past a value reads, and which a read refuses before its `COPY`; none for a
/// table with no cursor column.
pub(crate) fn nulls(table: &Table) -> Option<String> {
    let cursor = table.cursor.as_ref()?;
    Some(format!(
        "SELECT EXISTS (SELECT 1 FROM {}{} WHERE {} IS NULL)",
        only(table),
        catalog::in_sql(&table.schema, &table.name),
        qualified(table, cursor.column)
    ))
}

/// What a read's `SELECT` selects, and how its rows are read.
struct Selection {
    /// Each expression it selects, in its order.
    list: Vec<String>,
    /// Each column it selects, as the decoder reads it.
    columns: Vec<Column>,
    /// How many of the first columns are hidden.
    hidden: usize,
    /// The column that holds the oid of the relation each row comes from, where one does.
    relation: Option<usize>,
    /// Where a read by a cursor column finds what it checkpoints by.
    by_cursor: Option<ByCursor>,
}

/// What a read of `table` selects, without the columns `excluded` names: the text of the key's
/// columns and of the cursor's, then, where it reads by `cursor`, the rank of each row's value by
/// the column's ordering, then a materialized view's relation, each hidden, then each column
/// `excluded` does not name.
fn selection(table: &Table, cursor: Option<&CursorColumn>, excluded: &Exclusion) -> Selection {
    let mut list = Vec::with_capacity(table.columns.len());
    let mut columns = Vec::with_capacity(table.columns.len());
    let texts = table.cursor.as_ref().map(|cursor| cursor.column);
    for index in table.key.iter().copied().chain(texts) {
        let (column, _) = &table.columns[index];
        let as_text = reading(column, true);
        list.push(selected(&connect::quoted(&column.name), &as_text));
        columns.push(as_text.column());
    }
    let by_cursor = cursor.map(|cursor| {
        let ranked = reading(&rank(), false);
        list.push(format!(
            "pg_catalog.dense_rank() OVER (ORDER BY {})",
            qualified(table, cursor.column)
        ));
        columns.push(ranked.column());
        ByCursor {
            text: table.key.len(),
            rank: columns.len() - 1,
        }
    });
    let relation = (table.kind == TableKind::Materialized).then(|| {
        let oid = reading(&relation(), false);
        list.push(selected(&connect::quoted(RELATION), &oid));
        columns.push(oid.column());
        columns.len() - 1
    });
    let hidden = columns.len();
    for (column, read) in &table.columns {
        if excluded.contains(&column.name) {
            continue;
        }
        list.push(selected(&connect::quoted(&column.name), read));
        columns.push(read.column());
    }
    Selection {
        list,
        columns,
        hidden,
        relation,
        by_cursor,
    }
}

/// The columns a read of `table` orders its rows by, each named with its relation: `cursor`, the
/// cursor column it reads by, and then the key, or the key alone where it reads by its key; none
/// otherwise.
///
/// Each column is named with its relation, `"s"."t"."k"`: Postgres takes a bare name in an
/// `ORDER BY` for an output of the `SELECT` first, and the read names its outputs after the
/// columns they read, as `"k"::numeric::text` is named `k`, or after a function, `format` and
/// `to_json`, so a bare column would order the rows by another output's values, or be ambiguous
/// with one. A read by a cursor column selects each as its own output of the subquery it sorts
/// its rows in, and ranks and orders its rows by those, as [`sorted`] says.
fn ordered_by(table: &Table, cursor: Option<&CursorColumn>) -> Vec<String> {
    let columns: Vec<usize> = match cursor {
        Some(cursor) => [cursor.column]
            .into_iter()
            .chain(table.key.iter().copied())
            .collect(),
        None if table.ranged() => table.key.clone(),
        None => Vec::new(),
    };
    columns
        .into_iter()
        .map(|index| qualified(table, index))
        .collect()
}

/// `ONLY ` where a read reads `table` alone, as it reads a table; nothing otherwise.
fn only(table: &Table) -> &'static str {
    if table.only() { "ONLY " } else { "" }
}

/// The system column that holds the oid of the relation a row comes from.
const RELATION: &str = "tableoid";

/// The system column [`RELATION`], as the catalog would state it: an `oid` that holds no nulls,
/// which the type table reads as a `bigint`.
fn relation() -> CatalogColumn {
    CatalogColumn {
        name: RELATION.to_owned(),
        declared: "oid".to_owned(),
        typtype: b'b',
        array: false,
        tree: Tree::default(),
        not_null: true,
        domain: false,
        collation: None,
        typed: Typed::default(),
    }
}

/// The hidden column of a read by a cursor column that holds the rank of a row's value, as the
/// catalog would state a column of it: a `bigint` that holds no nulls.
fn rank() -> CatalogColumn {
    CatalogColumn {
        name: "nurt_rank".to_owned(),
        declared: "bigint".to_owned(),
        typtype: b'b',
        array: false,
        tree: Tree::default(),
        not_null: true,
        domain: false,
        collation: None,
        typed: Typed::default(),
    }
}

/// The lock a read takes of `table` before it reads the catalog, which keeps any change to the
/// table's columns from coming between that read and its `COPY`; none for a materialized view,
/// which Postgres does not lock.
pub(crate) fn lock(table: &Table) -> Option<String> {
    match table.kind {
        TableKind::Table | TableKind::Partitioned | TableKind::View => Some(format!(
            "LOCK TABLE {}{} IN ACCESS SHARE MODE",
            only(table),
            catalog::in_sql(&table.schema, &table.name)
        )),
        TableKind::Materialized => None,
    }
}
