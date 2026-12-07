//! Discovery: the tables of a database a source reads, each with its columns, its key and the
//! settings its configuration gives it, all read from the system's catalog in one snapshot.
//!
//! A table is found where the role may select from it and use its schema, in the schemas the
//! configuration names, or in every schema but the system's. Each entry of the configuration's
//! `tables` must find its table, and each column an entry names must be one of its table's.

mod queries;
#[cfg(test)]
pub(crate) mod tests;

use std::collections::BTreeMap;

use nurt_connector::text::shown;
use nurt_connector::{COLUMN_MISSING, ConnectorError, ConnectorErrorKind, Result, StreamName};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, GenericClient, IsolationLevel, Row, Transaction};

use super::{PostgresSourceConfig, TableConfig};
use crate::connect::{PERMISSION_DENIED, SCHEMA_MISSING, failed, quoted};
use crate::types::{CatalogColumn, LIMIT_EXCEEDED, Reading, Tree, reading};

/// The code of a table the configuration's `tables` names that discovery did not find.
pub(crate) const TABLE_MISSING: &str = "table_missing";
/// The code of a cursor column that may hold nulls.
pub(crate) const CURSOR_NULLABLE: &str = "cursor_nullable";
/// The code of a cursor column of a type Postgres does not order.
pub(crate) const CURSOR_UNORDERED: &str = "cursor_unordered";
/// The code of a table whose name no stream can take.
pub(crate) const STREAM_NAME_INVALID: &str = "stream_name_invalid";
/// The code of a table that changed since the source connected, which a new attempt discovers
/// again.
pub(crate) const STREAM_CHANGED: &str = "stream_changed";

/// The most bytes of a table's name an error shows.
const NAME_BYTES: usize = 512;

/// What a relation is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TableKind {
    /// A table, `relkind` `r`.
    Table,
    /// A partitioned table, `p`, read with its partitions.
    Partitioned,
    /// A view, `v`.
    View,
    /// A materialized view, `m`.
    Materialized,
}

/// A table discovery found, as the catalog states it, and how a read reads each of its columns.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Table {
    /// The schema the table is in.
    pub schema: String,
    /// The table's name.
    pub name: String,
    /// The table's oid.
    pub oid: u32,
    /// The stream the table is: its name in its schema.
    pub stream: StreamName,
    /// What the relation is.
    pub kind: TableKind,
    /// Each column, in the order of the table's, as the catalog states it and as it is read.
    pub columns: Vec<(CatalogColumn, Reading)>,
    /// The columns of the primary key, in its order, each an index of `columns`; none for a table
    /// with no primary key.
    pub key: Vec<usize>,
    /// The cursor column the configuration names, an index of `columns`.
    pub cursor: Option<usize>,
}

/// A relation as the catalog names it.
struct Relation {
    oid: u32,
    schema: String,
    name: String,
    kind: TableKind,
}

/// A column of a relation, as the catalog states it.
#[derive(Debug)]
pub(crate) struct Attribute {
    /// The relation's oid.
    pub table: u32,
    /// The column.
    pub column: CatalogColumn,
    /// Where the column stands in the relation's primary key, from 0.
    pub key: Option<i32>,
}

/// A transaction of `client` that reads one snapshot and writes nothing.
pub(crate) async fn snapshot(client: &mut Client) -> Result<Transaction<'_>> {
    client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .map_err(failed("reading the catalog"))
}

/// The tables `config` has the source read, by schema and then name as their bytes order them,
/// read in `tx`, or a `Config` error naming what of `config` the catalog refuses: a schema that is
/// missing or not the role's to use, a `tables` entry that finds no table, or a column it names
/// that is missing, or a cursor that may hold nulls or is of a type Postgres does not order.
///
/// More tables than `most`, the streams a catalog holds, are refused as `limit_exceeded`.
pub(crate) async fn discover(
    tx: &Transaction<'_>,
    config: &PostgresSourceConfig,
    most: usize,
) -> Result<Vec<Table>> {
    if let Some(schemas) = &config.schemas {
        usable(tx, schemas).await?;
    }
    let rows = tx
        .query(queries::RELATIONS, &[&config.schemas])
        .await
        .map_err(failed("discovering the tables"))?;
    let relations: Vec<Relation> = rows.iter().map(relation).collect();
    for (schema, tables) in &config.tables {
        for name in tables.keys() {
            let found = relations
                .iter()
                .any(|relation| relation.schema == *schema && relation.name == *name);
            if !found {
                return Err(missing(schema, name));
            }
        }
    }
    if relations.len() > most {
        return Err(ConnectorError::config(format!(
            "the role may read {} tables, over the {most} streams a catalog holds: list the \
             schemas to read in schemas",
            relations.len()
        ))
        .with_code(LIMIT_EXCEEDED));
    }
    described(tx, relations, &config.tables).await
}

/// Refuses the first of `schemas` that does not exist, or that the role may not use.
async fn usable(tx: &Transaction<'_>, schemas: &[String]) -> Result<()> {
    let rows = tx
        .query(queries::SCHEMAS, &[&schemas])
        .await
        .map_err(failed("reading the schemas"))?;
    for row in rows {
        let (schema, exists, usage): (String, bool, bool) = (row.get(0), row.get(1), row.get(2));
        if !exists {
            return Err(ConnectorError::config(format!(
                "the schema {} that schemas lists does not exist",
                shown(quoted(&schema), NAME_BYTES)
            ))
            .with_code(SCHEMA_MISSING));
        }
        if !usage {
            return Err(denied(format!(
                "the role may not use the schema {schema}: GRANT USAGE ON SCHEMA {schema} to it",
                schema = shown(quoted(&schema), NAME_BYTES)
            )));
        }
    }
    Ok(())
}

/// The relation `row` names in its first columns: oid, schema, name and `relkind`.
fn relation(row: &Row) -> Relation {
    let kind: String = row.get(3);
    Relation {
        oid: row.get(0),
        schema: row.get(1),
        name: row.get(2),
        kind: match kind.as_str() {
            "p" => TableKind::Partitioned,
            "v" => TableKind::View,
            "m" => TableKind::Materialized,
            _ => TableKind::Table,
        },
    }
}

/// The columns of the relations `tables` names, by relation and then in each relation's order,
/// as the catalog states them.
pub(crate) async fn columns<C>(client: &C, tables: &[u32]) -> Result<Vec<Attribute>>
where
    C: GenericClient + Sync,
{
    let rows = client
        .query(queries::COLUMNS, &[&tables])
        .await
        .map_err(failed("reading the columns"))?;
    let mut attributes = Vec::with_capacity(rows.len());
    for row in rows {
        let typtype: String = row.get(3);
        attributes.push(Attribute {
            table: row.get(0),
            column: CatalogColumn {
                name: row.get(1),
                declared: row.get(2),
                typtype: typtype.bytes().next().unwrap_or_default(),
                array: row.get(4),
                tree: Tree {
                    nests_array: row.get(5),
                    casts_to_json: row.get(6),
                    nests_vector: row.get(7),
                },
                not_null: row.get(8),
            },
            key: row.get(9),
        });
    }
    Ok(attributes)
}

/// Each of `relations` as a table, its columns read as `settings` say, in the order given.
async fn described(
    tx: &Transaction<'_>,
    relations: Vec<Relation>,
    settings: &BTreeMap<String, BTreeMap<String, TableConfig>>,
) -> Result<Vec<Table>> {
    let oids: Vec<u32> = relations.iter().map(|relation| relation.oid).collect();
    let mut by_table: BTreeMap<u32, Vec<Attribute>> = BTreeMap::new();
    for attribute in columns(tx, &oids).await? {
        by_table.entry(attribute.table).or_default().push(attribute);
    }
    let mut tables = Vec::with_capacity(relations.len());
    for relation in relations {
        let attributes = by_table.remove(&relation.oid).unwrap_or_default();
        let setting = settings
            .get(&relation.schema)
            .and_then(|tables| tables.get(&relation.name));
        tables.push(table(relation, attributes, setting)?);
    }
    for table in &tables {
        if let Some(cursor) = table.cursor {
            ordered(tx, table, cursor).await?;
        }
    }
    Ok(tables)
}

/// `relation`, of `attributes`, as a table whose columns are read as `setting` says.
fn table(
    relation: Relation,
    attributes: Vec<Attribute>,
    setting: Option<&TableConfig>,
) -> Result<Table> {
    let Relation {
        oid,
        schema,
        name,
        kind,
    } = relation;
    let stream = StreamName::with_namespace(&schema, &name).map_err(|error| {
        ConnectorError::config(format!(
            "the table {} has a name no stream takes, as {error}: rename it, or revoke the role's \
             SELECT on it",
            named(&schema, &name)
        ))
        .with_code(STREAM_NAME_INVALID)
    })?;
    let table = named(&schema, &name);
    let as_text: &[String] = setting.map_or(&[], |setting| &setting.as_text);
    for column in as_text {
        index(&attributes, column, "to read as text of", &table)?;
    }
    let cursor = match setting.and_then(|setting| setting.cursor.as_deref()) {
        Some(column) => Some(index(&attributes, column, "as the cursor of", &table)?),
        None => None,
    };
    if let Some(cursor) = cursor
        && !attributes[cursor].column.not_null
    {
        return Err(ConnectorError::config(format!(
            "the cursor {} of {table} may hold nulls, which a read past a cursor value never \
             reaches: name a column that holds none",
            shown(quoted(&attributes[cursor].column.name), NAME_BYTES),
        ))
        .with_code(CURSOR_NULLABLE));
    }
    let key = key(&attributes);
    let columns = attributes
        .into_iter()
        .map(|attribute| {
            let text = as_text.contains(&attribute.column.name);
            let read = reading(&attribute.column, text);
            (attribute.column, read)
        })
        .collect();
    Ok(Table {
        schema,
        name,
        oid,
        stream,
        kind,
        columns,
        key,
        cursor,
    })
}

/// Where among `attributes`, the columns of `table`, the column `column` is, which `tables`
/// names `as_what` the table; refused as `column_missing` where it is none of them.
fn index(attributes: &[Attribute], column: &str, as_what: &str, table: &str) -> Result<usize> {
    attributes
        .iter()
        .position(|attribute| attribute.column.name == column)
        .ok_or_else(|| {
            ConnectorError::config(format!(
                "the column {} that tables names {as_what} {table} is not one of its columns",
                shown(quoted(column), NAME_BYTES),
            ))
            .with_code(COLUMN_MISSING)
        })
}

/// The columns of the primary key among `attributes`, in the key's order, each an index of
/// `attributes`.
fn key(attributes: &[Attribute]) -> Vec<usize> {
    let mut key: Vec<(i32, usize)> = attributes
        .iter()
        .enumerate()
        .filter_map(|(index, attribute)| attribute.key.map(|place| (place, index)))
        .collect();
    key.sort_unstable();
    key.into_iter().map(|(_, index)| index).collect()
}

/// Refuses the cursor of `table`, the column at `cursor`, where Postgres cannot order it: its type
/// has no default ordering of a btree, as `json`, `xml` and `point` have none, or an array or a
/// composite of it holds such a type.
///
/// Postgres says so as it plans a statement that orders by the column, before it reads any row. A
/// table or a column it no longer finds there, as one dropped since the catalog was read, is
/// `stream_changed`.
async fn ordered(tx: &Transaction<'_>, table: &Table, cursor: usize) -> Result<()> {
    let column = quoted(&table.columns[cursor].0.name);
    let statement = format!(
        "SELECT {column} FROM {}.{} ORDER BY {column} LIMIT 0",
        quoted(&table.schema),
        quoted(&table.name)
    );
    let Err(error) = tx.prepare(&statement).await else {
        return Ok(());
    };
    let named = named(&table.schema, &table.name);
    match error.code() {
        Some(code) if *code == SqlState::UNDEFINED_FUNCTION => {
            Err(ConnectorError::config(format!(
                "the cursor {} of {named} is of a type Postgres does not order: name a column of a \
             type with a default btree ordering",
                shown(&column, NAME_BYTES),
            ))
            .with_code(CURSOR_UNORDERED))
        }
        Some(code) if *code == SqlState::UNDEFINED_TABLE || *code == SqlState::UNDEFINED_COLUMN => {
            Err(changed(&named))
        }
        _ => Err(failed("ordering by the cursor")(error)),
    }
}

/// Refuses what of `held`, the tables a source found as it connected, no longer stands as it found
/// it: a table that is gone or changed, as `stream_changed`, which a new attempt discovers again,
/// or one the role may no longer read, as `permission_denied`, naming the grant.
pub(crate) async fn holds(
    tx: &Transaction<'_>,
    held: &[&Table],
    settings: &BTreeMap<String, BTreeMap<String, TableConfig>>,
) -> Result<()> {
    let oids: Vec<u32> = held.iter().map(|table| table.oid).collect();
    let rows = tx
        .query(queries::STANDING, &[&oids])
        .await
        .map_err(failed("reading the tables"))?;
    let mut relations = Vec::with_capacity(rows.len());
    for (table, row) in held.iter().zip(&rows) {
        let named = named(&table.schema, &table.name);
        if !row.get::<_, bool>(4) {
            return Err(changed(&named));
        }
        if !row.get::<_, bool>(5) {
            let schema = shown(quoted(&table.schema), NAME_BYTES);
            return Err(denied(format!(
                "the role may no longer use the schema of {named}: GRANT USAGE ON SCHEMA {schema} \
                 to it"
            )));
        }
        if !row.get::<_, bool>(6) {
            return Err(denied(format!(
                "the role may no longer select from {named}: GRANT SELECT ON TABLE {named} to it"
            )));
        }
        relations.push(relation(row));
    }
    let standing = described(tx, relations, settings).await?;
    for (table, now) in held.iter().zip(&standing) {
        if *table != now {
            return Err(changed(&named(&table.schema, &table.name)));
        }
    }
    Ok(())
}

/// `schema` and `name` as SQL names the table: each a quoted identifier.
fn named(schema: &str, name: &str) -> String {
    shown(format!("{}.{}", quoted(schema), quoted(name)), NAME_BYTES)
}

/// The refusal of a `tables` entry, `schema` and `name`, that finds no table.
fn missing(schema: &str, name: &str) -> ConnectorError {
    ConnectorError::config(format!(
        "the table {} that tables names is not one discovery found: it does not exist, is a \
         partition, which its partitioned table is read with, lies in a schema schemas does not \
         list, or the role may not select from it or use its schema",
        named(schema, name)
    ))
    .with_code(TABLE_MISSING)
}

/// A `Config` error coded `permission_denied`, saying `message`.
fn denied(message: String) -> ConnectorError {
    ConnectorError::config(message).with_code(PERMISSION_DENIED)
}

/// The refusal of `named`, a table that changed since the source read the catalog.
fn changed(named: &str) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Transient,
        format!(
            "the table {named} changed since the source read the catalog: a new attempt reads it \
             as it stands"
        ),
    )
    .with_code(STREAM_CHANGED)
}
