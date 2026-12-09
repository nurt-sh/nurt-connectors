//! How a read holds its rows to its bounds: a range's, and the key or the cursor value it resumes
//! past.
//!
//! A `COPY` reads them once, from the transaction's `nurt.bounds`, in a materialized common table
//! expression that populates the table's row type from each bound's object, and compares each
//! column with its value by the operators of the column's ordering, each named with its schema.

use serde_json::{Map, Value};

use super::{Base, by_cursor, qualified};
use crate::connect;
use crate::source::catalog::ordering::{Operator, Ordering};
use crate::source::catalog::{self, Table};
use crate::source::cursor::Position;
use crate::source::part::Part;
use crate::types::CatalogColumn;

/// The bounds a `COPY` reads, the setting [`SET_BOUNDS`](super::SET_BOUNDS) sets, as JSON.
const SETTING: &str = "pg_catalog.current_setting('nurt.bounds')::pg_catalog.json";

/// What the columns of a bound are to its values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Compared {
    /// Greater than or equal: a range's low bound.
    AtLeast,
    /// Less: a range's high bound.
    Less,
    /// Greater, as a row: past the key, or the cursor value, a read resumes from.
    Greater,
}

/// A bound a read holds its rows to: of some of the key's columns, or of the cursor column, by
/// their texts.
pub(super) struct Bound<'a> {
    /// Its name in the bounds' JSON object.
    name: &'static str,
    /// What the columns are to its values.
    compared: Compared,
    /// Each column it bounds, an index of the table's columns, how Postgres compares its values,
    /// and its text.
    columns: Vec<(usize, &'a Ordering, &'a str)>,
}

/// The bounds a read of `part` of `table` from `from` holds its rows to: from its range's low
/// bound, before its high one, and past the key, or the cursor value, it resumes from.
///
/// A key bounds only a table read by its key, as [`Table::ranged`] says, whose key's operators a
/// statement can name: any other table is read whole, from its start, as
/// [`Position::starts`] holds it.
pub(super) fn bounds<'a>(table: &'a Table, part: &'a Part, from: &'a Position) -> Vec<Bound<'a>> {
    let mut bounds = Vec::new();
    let lead = table.key.first().zip(table.compared.first());
    if let (Part::Range(range), Some((&lead, ordering))) = (part, lead) {
        let ends = [
            ("low", Compared::AtLeast, &range.low),
            ("high", Compared::Less, &range.high),
        ];
        for (name, compared, end) in ends {
            if let Some(end) = end {
                bounds.push(Bound {
                    name,
                    compared,
                    columns: vec![(lead, ordering, end.as_str())],
                });
            }
        }
    }
    match (from, by_cursor(table, part)) {
        (Position::Key(key), _) if table.ranged() => {
            let columns = table
                .key
                .iter()
                .copied()
                .zip(&table.compared)
                .zip(key.iter().map(String::as_str))
                .map(|((index, ordering), text)| (index, ordering, text));
            bounds.push(Bound {
                name: "from",
                compared: Compared::Greater,
                columns: columns.collect(),
            });
        }
        (Position::Value(value), Some(cursor)) => bounds.push(Bound {
            name: "from",
            compared: Compared::Greater,
            columns: vec![(cursor.column, &cursor.ordering, value.as_str())],
        }),
        (Position::Start | Position::Key(_) | Position::Value(_), _) => {}
    }
    bounds
}

/// The condition that holds `keys`, columns each named with its relation and compared by its
/// ordering of `orderings`, to `values`, theirs as a statement reads them, as `compared` says.
///
/// A row past a key or a value is compared as a row, `(k1, k2) OPERATOR(s.>) (v1, v2)`, where
/// every column's `>` is one operator of one schema and name, which a key's index takes as one
/// condition; otherwise column by column, its leading column's bound first, which the index
/// takes, `k1 >= v1 AND (k1 > v1 OR (k1 = v1 AND k2 > v2))`, each operator the column's own.
fn condition(
    compared: Compared,
    keys: &[String],
    orderings: &[&Ordering],
    values: &[String],
) -> String {
    let value = |place: usize| format!("(SELECT {} FROM \"nurt_bounds\")", values[place]);
    let single = |operator: &Operator| format!("({}) {} {}", keys[0], operator.sql(), value(0));
    match compared {
        Compared::AtLeast => single(&orderings[0].at_least),
        Compared::Less => single(&orderings[0].less),
        Compared::Greater if orderings.iter().all(|o| o.greater == orderings[0].greater) => {
            format!(
                "({}) {} (SELECT {} FROM \"nurt_bounds\")",
                keys.join(", "),
                orderings[0].greater.sql(),
                values.join(", ")
            )
        }
        Compared::Greater => {
            let last = keys.len() - 1;
            let mut tail = format!(
                "{} {} {}",
                keys[last],
                orderings[last].greater.sql(),
                value(last)
            );
            for place in (0..last).rev() {
                tail = format!(
                    "{key} {greater} {value} OR ({key} {equal} {value} AND ({tail}))",
                    key = keys[place],
                    greater = orderings[place].greater.sql(),
                    equal = orderings[place].equal.sql(),
                    value = value(place),
                );
            }
            format!(
                "{} {} {} AND ({tail})",
                keys[0],
                orderings[0].at_least.sql(),
                value(0)
            )
        }
    }
}

/// What a `COPY` of a table holds its rows to its bounds by.
pub(super) struct Held {
    /// The common table expression that reads the bounds, `nurt_bounds`.
    pub with: String,
    /// The `WHERE` that compares each row with each bound.
    pub filter: String,
    /// The JSON object the expression reads the bounds from.
    pub object: String,
    /// The values of the bound `from`, as the `WHERE` reads them from the expression, a list a
    /// `SELECT` selects; none where no bound is past a key or a cursor value.
    pub past: Option<String>,
}

/// What a `COPY` of `from_table`, `table` named as it is read, holds its rows to `bounds` by.
///
/// The expression `nurt_bounds` populates the table's row type from each bound's object over
/// `base`. Over a null, each column the bound does not name is read by its type's input as a
/// null, which a domain may refuse; over a row of the table, its first by its key, or by its
/// cursor column where it has no key, which that column's index finds, its columns named with the
/// row's alias, as [`ordered_by`](super::ordered_by) names them with the relation's, and none of a table that holds
/// none, which then reads no bound, and no row.
pub(super) fn bounded(table: &Table, bounds: &[Bound<'_>], from_table: &str, base: Base) -> Held {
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
        let mut orderings = Vec::with_capacity(bound.columns.len());
        let mut fields = Vec::with_capacity(bound.columns.len());
        let mut row = Map::new();
        let mut texts = Vec::with_capacity(bound.columns.len());
        for (place, &(index, ordering, value)) in bound.columns.iter().enumerate() {
            let column = &table.columns[index].0;
            keys.push(qualified(table, index));
            orderings.push(ordering);
            fields.push(field(column, name, place));
            if !cast(column) {
                row.insert(column.name.clone(), Value::from(value));
            }
            texts.push(Value::from(value));
        }
        conditions.push(condition(bound.compared, &keys, &orderings, &fields));
        if name == "from" {
            past = Some(fields.join(", "));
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
