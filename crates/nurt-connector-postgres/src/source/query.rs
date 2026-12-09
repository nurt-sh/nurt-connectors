//! The statements a read of a table runs: the lock it takes first, and the `COPY` of what it
//! selects, each name in them a quoted identifier and no value in their text.
//!
//! A read selects the text of the table's key first, then of its cursor column where it has one,
//! each its type's own output, which its input function reads back; a read names a refused row by
//! the key's, and drops both before it pushes. A read by the cursor column selects next whether
//! each row is the last of its value, hidden too. A materialized view, which Postgres does not
//! lock, is read with the relation each row comes from, hidden too. Then it selects each column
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
//! A cursor column's values are compared by the operators of its type's default btree ordering,
//! named with their schema, `OPERATOR("s".>)`: a bare operator is found through the session's
//! `search_path`, `pg_catalog` alone, where Postgres takes a type of an extension, as `citext`,
//! by an operator of the type it casts to, which tells apart values the type holds equal. Every
//! column a statement orders or compares by is named with its relation.

#[cfg(test)]
mod tests;

use std::error::Error;

use bytes::{BufMut as _, BytesMut};
use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{ConnectorError, Exclusion, Result, text};
use serde_json::{Map, Value};
use tokio_postgres::types::{Format, IsNull, ToSql, Type, to_sql_checked};

use super::catalog::{self, CursorColumn, Table, TableKind};
use super::cursor::Position;
use super::part::Part;
use crate::connect::{self, VALUE_REFUSED};
use crate::types::{CatalogColumn, Column, Tree, reading, selected};

/// What sets a read's bounds, `$1`, as the setting `nurt.bounds`, for its transaction alone.
pub(crate) const SET_BOUNDS: &str = "SELECT pg_catalog.set_config('nurt.bounds', $1, true)";

/// The bounds a `COPY` reads, the setting [`SET_BOUNDS`] sets, as JSON.
const SETTING: &str = "pg_catalog.current_setting('nurt.bounds')::pg_catalog.json";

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
    /// How many of the first columns are hidden, the key's and the cursor's text, whether a row is
    /// the last of its cursor value, and the relation's oid, which a read drops before it pushes.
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
    /// The column that holds whether each row is the last of its cursor value: whether the next
    /// row's value differs from it by the type's own equality, or no row follows.
    pub last: usize,
}

/// A bound a read holds its rows to: of some of the key's columns, or of the cursor column, by
/// their texts.
struct Bound<'a> {
    /// Its name in the bounds' JSON object.
    name: &'static str,
    /// What the columns are to it, in the row comparison it is.
    operator: String,
    /// Each column it bounds, an index of the table's columns, and its text.
    columns: Vec<(usize, &'a str)>,
}

/// The bounds a read of `part` of `table` from `from` holds its rows to: from its range's low
/// bound, before its high one, and past the key, or the cursor value, it resumes from.
fn bounds<'a>(table: &Table, part: &'a Part, from: &'a Position) -> Vec<Bound<'a>> {
    let mut bounds = Vec::new();
    if let (Part::Range(range), Some(&lead)) = (part, table.key.first()) {
        let ends = [("low", ">=", &range.low), ("high", "<", &range.high)];
        for (name, operator, end) in ends {
            if let Some(end) = end {
                bounds.push(Bound {
                    name,
                    operator: operator.to_owned(),
                    columns: vec![(lead, end.as_str())],
                });
            }
        }
    }
    match (from, by_cursor(table, part)) {
        (Position::Key(key), _) => {
            let columns = table
                .key
                .iter()
                .copied()
                .zip(key.iter().map(String::as_str));
            bounds.push(Bound {
                name: "from",
                operator: ">".to_owned(),
                columns: columns.collect(),
            });
        }
        (Position::Value(value), Some(cursor)) => bounds.push(Bound {
            name: "from",
            operator: compared(cursor, ">"),
            columns: vec![(cursor.column, value.as_str())],
        }),
        (Position::Start | Position::Value(_), _) => {}
    }
    bounds
}

/// The cursor column a read of `part` of `table` reads by: the table's, where `part` is the
/// partition such a table is read in, its only one.
fn by_cursor<'a>(table: &'a Table, part: &Part) -> Option<&'a CursorColumn> {
    table.cursor.as_ref().filter(|_| *part == Part::Cursor)
}

/// The operator `symbol`, `=` or `>`, of the default btree ordering of `cursor`'s type, named with
/// its schema, which the catalog gave `cursor`.
fn compared(cursor: &CursorColumn, symbol: &str) -> String {
    format!("OPERATOR({}.{symbol})", connect::quoted(&cursor.schema))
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
/// column's order and then its key's, each row with whether it is the last of its value. Each
/// bound is the row comparison of the columns it bounds with their values, which the `COPY` reads
/// from the bounds once, each by its column's type.
pub(crate) fn query(
    table: &Table,
    part: &Part,
    from: &Position,
    excluded: &Exclusion,
    base: Base,
) -> Query {
    let cursor = by_cursor(table, part);
    let ordered = ordered_by(table, cursor);
    let selection = selection(table, cursor, &ordered, excluded);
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
    Query {
        sql: format!(
            "COPY ({with}SELECT{list} FROM {from_table}{filter}{order}) TO STDOUT (FORMAT binary)"
        ),
        bounds: set,
        columns: selection.columns,
        hidden: selection.hidden,
        relation: selection.relation,
        key: (0..table.key.len()).collect(),
        by_cursor: selection.by_cursor,
        check,
    }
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
/// columns and of the cursor's, then, where it reads by `cursor`, ordered by `ordered`, whether
/// each row is the last of its value, by the `=` of the column's type in that order, then a
/// materialized view's relation, each hidden, then each column `excluded` does not name.
fn selection(
    table: &Table,
    cursor: Option<&CursorColumn>,
    ordered: &[String],
    excluded: &Exclusion,
) -> Selection {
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
        let marked = reading(&last(), false);
        list.push(format!(
            "({column} {equal} pg_catalog.lead({column}) OVER (ORDER BY {ordered})) IS NOT TRUE",
            column = qualified(table, cursor.column),
            equal = compared(cursor, "="),
            ordered = ordered.join(", "),
        ));
        columns.push(marked.column());
        ByCursor {
            text: table.key.len(),
            last: columns.len() - 1,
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
/// with one. The window that finds the last row of each cursor value orders by the same.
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

/// What a `COPY` of a table holds its rows to its bounds by.
struct Held {
    /// The common table expression that reads the bounds, `nurt_bounds`.
    with: String,
    /// The `WHERE` that compares each row with each bound.
    filter: String,
    /// The JSON object the expression reads the bounds from.
    object: String,
    /// The values of the bound `from`, as the `WHERE` reads them from the expression, a list a
    /// `SELECT` selects; none where no bound is past a key or a cursor value.
    past: Option<String>,
}

/// What a `COPY` of `from_table`, `table` named as it is read, holds its rows to `bounds` by.
///
/// The expression `nurt_bounds` populates the table's row type from each bound's object over
/// `base`. Over a null, each column the bound does not name is read by its type's input as a
/// null, which a domain may refuse; over a row of the table, its first by its key, or by its
/// cursor column where it has no key, which that column's index finds, its columns named with the
/// row's alias, as [`ordered_by`] names them with the relation's, and none of a table that holds
/// none, which then reads no bound, and no row.
fn bounded(table: &Table, bounds: &[Bound<'_>], from_table: &str, base: Base) -> Held {
    let (over, from) = over(table, from_table, base);
    let mut populated = Vec::with_capacity(bounds.len());
    let mut conditions = Vec::with_capacity(bounds.len());
    let mut object = Map::new();
    let mut past = None;
    for bound in bounds {
        let name = bound.name;
        populated.push(format!(
            "pg_catalog.json_populate_record({over}, {SETTING} -> '{name}' -> 'row') AS \"{name}\""
        ));
        let mut keys = Vec::with_capacity(bound.columns.len());
        let mut fields = Vec::with_capacity(bound.columns.len());
        let mut row = Map::new();
        let mut texts = Vec::with_capacity(bound.columns.len());
        for (place, &(index, value)) in bound.columns.iter().enumerate() {
            let column = &table.columns[index].0;
            keys.push(qualified(table, index));
            fields.push(field(column, name, place));
            if !cast(column) {
                row.insert(column.name.clone(), Value::from(value));
            }
            texts.push(Value::from(value));
        }
        let fields = fields.join(", ");
        conditions.push(format!(
            "({}) {} (SELECT {fields} FROM \"nurt_bounds\")",
            keys.join(", "),
            bound.operator,
        ));
        if name == "from" {
            past = Some(fields);
        }
        let mut entry = Map::new();
        entry.insert("row".to_owned(), Value::Object(row));
        entry.insert("texts".to_owned(), Value::Array(texts));
        object.insert(name.to_owned(), Value::Object(entry));
    }
    let populated = populated.join(", ");
    Held {
        with: format!("WITH \"nurt_bounds\" AS MATERIALIZED (SELECT {populated}{from}) "),
        filter: format!(" WHERE {}", conditions.join(" AND ")),
        object: Value::Object(object).to_string(),
        past,
    }
}

/// What the expression `nurt_bounds` populates `table`'s row type over, `base`, and the `FROM` it
/// reads that from: none for a null; `from_table` for a row of it, its first by its key, or by its
/// cursor column where it has no key, each column named with the row's alias.
fn over(table: &Table, from_table: &str, base: Base) -> (String, String) {
    match base {
        Base::Null => (
            format!("NULL::{}", catalog::in_sql(&table.schema, &table.name)),
            String::new(),
        ),
        Base::Row => {
            let cursor = table.cursor.as_ref().map(|cursor| cursor.column);
            let by: Vec<usize> = if table.key.is_empty() {
                cursor.into_iter().collect()
            } else {
                table.key.clone()
            };
            let first: Vec<String> = by
                .into_iter()
                .map(|index| {
                    format!(
                        "\"nurt_row\".{}",
                        connect::quoted(&table.columns[index].0.name)
                    )
                })
                .collect();
            let order = if first.is_empty() {
                String::new()
            } else {
                format!(" ORDER BY {}", first.join(", "))
            };
            (
                "\"nurt_row\".*".to_owned(),
                format!(" FROM {from_table} AS \"nurt_row\"{order} LIMIT 1"),
            )
        }
    }
}

/// The value of `column`, the `place`th the bound `name` holds, as the `COPY` reads it from the
/// bounds: the field of the row the bound populated, read by its type's input; or, where
/// [`cast`] says, its text cast to `jsonb`.
fn field(column: &CatalogColumn, name: &str, place: usize) -> String {
    if cast(column) {
        format!("({SETTING} -> '{name}' -> 'texts' ->> {place})::pg_catalog.jsonb")
    } else {
        format!(
            "(\"nurt_bounds\".\"{name}\").{}",
            connect::quoted(&column.name)
        )
    }
}

/// Whether a bound's value of `column` is read by a cast of its text to `jsonb`, not through the
/// row it populates: a column of `jsonb`, or of a domain over it, which a row populated from JSON
/// holds as the JSON value it is given, so its text would be a JSON string, and its JSON `null`
/// no value at all.
fn cast(column: &CatalogColumn) -> bool {
    column.declared == "jsonb"
}

/// `ONLY ` where a read reads `table` alone, as it reads a table; nothing otherwise.
fn only(table: &Table) -> &'static str {
    if table.only() { "ONLY " } else { "" }
}

/// A parameter `$n`, an array of the type of `table`'s column `column`, as Postgres infers it from
/// the column: the text of an array, as [`array`] writes it and bound as [`Text`], is read by the
/// input function of the column's own type, a domain's constraints among it.
///
/// A parameter of the column's type alone would be read as the type a domain is over: Postgres
/// takes a domain as its base type where it infers a type in common with another.
pub(crate) fn typed(table: &Table, column: usize, n: usize) -> String {
    format!(
        "CASE WHEN false THEN ARRAY[(SELECT {} FROM {}{} LIMIT 0)] ELSE ${n} END",
        connect::quoted(&table.columns[column].0.name),
        only(table),
        catalog::in_sql(&table.schema, &table.name)
    )
}

/// `texts` as the text of an array: each element quoted, its `"` and `\` escaped by a `\`, which
/// an array's input reads back as it was.
pub(crate) fn array(texts: &[&str]) -> String {
    let mut array = String::from("{");
    for (index, text) in texts.iter().enumerate() {
        if index > 0 {
            array.push(',');
        }
        array.push('"');
        for character in text.chars() {
            if matches!(character, '"' | '\\') {
                array.push('\\');
            }
            array.push(character);
        }
        array.push('"');
    }
    array.push('}');
    array
}

/// The statement that answers whether a read of `part` of `table` may resume past the key whose
/// texts are `$1` to `$n`, the key's columns', each the text of an array of it alone: true where
/// the key's leading column lies in the range, from the low bound that follows them to the high
/// one that follows it, as the range has them.
///
/// Each text is read by its column's type, which refuses one it does not read.
pub(crate) fn within(table: &Table, part: &Part) -> String {
    let element = |column: usize, n: usize| format!("({})[1]", typed(table, column, n));
    let keys: Vec<String> = table
        .key
        .iter()
        .enumerate()
        .map(|(place, &column)| element(column, place + 1))
        .collect();
    let mut conditions = vec![format!("pg_catalog.num_nulls({}) = 0", keys.join(", "))];
    if let (Part::Range(range), Some(&lead)) = (part, table.key.first()) {
        let mut next = keys.len();
        for (end, operator) in [(&range.low, ">="), (&range.high, "<")] {
            if end.is_some() {
                next += 1;
                conditions.push(format!("{} {operator} {}", keys[0], element(lead, next)));
            }
        }
    }
    format!("SELECT {}", conditions.join(" AND "))
}

/// `error`, the failure of a statement that read texts a read was given by their columns' types; or
/// `refusal`, where it is the server's refusal of one of them, `value_refused`: a data exception,
/// or a constraint, as a domain's, the value broke.
pub(crate) fn refusing_values(
    error: ConnectorError,
    refusal: impl FnOnce() -> ConnectorError,
) -> ConnectorError {
    if error.code() == Some(VALUE_REFUSED) {
        refusal()
    } else {
        error
    }
}

/// A text bound as a parameter of whatever type the server infers for it, sent as text, which
/// that type's own input function reads.
#[derive(Debug)]
pub(crate) struct Text<'a>(pub &'a str);

impl ToSql for Text<'_> {
    fn to_sql(&self, _: &Type, out: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        out.put_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    fn encode_format(&self, _: &Type) -> Format {
        Format::Text
    }

    to_sql_checked!();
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
    }
}

/// The hidden column of a read by a cursor column that says whether a row is the last of its
/// value, as the catalog would state a column of it: a `boolean` that holds no nulls.
fn last() -> CatalogColumn {
    CatalogColumn {
        name: "nurt_last".to_owned(),
        declared: "boolean".to_owned(),
        typtype: b'b',
        array: false,
        tree: Tree::default(),
        not_null: true,
        domain: false,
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
