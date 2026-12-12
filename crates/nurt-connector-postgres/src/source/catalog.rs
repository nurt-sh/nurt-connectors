//! Discovery: the tables of a database a source reads, each with its columns, its key and the
//! settings its configuration gives it, all read from the system's catalog in one snapshot.
//!
//! A table is found where a read can read it whole, in the schemas the configuration names, or
//! in every schema but the system's: the role may use its schema and select from it, row-level
//! security does not bind the role on it, it holds data, and, a view, the role may run its query.
//! A partition is read with its partitioned table, and a name the engine keeps is left out. Each
//! entry of the configuration's `tables` must find its table, and each column an entry names must
//! be one of its table's.

pub(crate) mod ordered;
pub(crate) mod ordering;
mod queries;
mod relations;
mod standing;
#[cfg(test)]
pub(crate) mod tests;

use std::collections::BTreeMap;

use nurt_connector::{
    COLUMN_MISSING, ConnectorError, ConnectorErrorKind, LimitExceeded, PERMISSION_DENIED, Result,
    SCHEMA_MISSING, StreamName, TABLE_MISSING, in_quotes,
};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, GenericClient, IsolationLevel, Transaction};

use super::{PostgresSourceConfig, TableConfig, part};
use crate::connect;
use crate::types::{CatalogColumn, Collation, Order, Reading, Tree, Typed, reading};
use ordering::Ordering;
use relations::{LeftOut, Relation};
pub(crate) use standing::{Stood, holds, stands};

/// The code of a cursor column of a type Postgres does not order.
pub(crate) const CURSOR_UNORDERED: &str = "cursor_unordered";
/// The code of a table that changed since the source connected: the source reads it as it was
/// then, until it is connected again.
pub(crate) const STREAM_CHANGED: &str = "stream_changed";

/// Why a materialized view is no stream, or no longer stands as the source found it, in words a
/// message ends with: it holds no data.
pub(super) const UNPOPULATED: &str = "it is a materialized view that holds no data until refreshed";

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
    /// How Postgres compares the values of each column of the key, in the key's order, as
    /// [`ordering`] finds it; none where it cannot name the operators of one.
    pub compared: Vec<Ordering>,
    /// The cursor column the configuration names.
    pub cursor: Option<CursorColumn>,
}

/// The cursor column a configuration names for a table, and how Postgres compares its values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CursorColumn {
    /// The column, an index of its table's columns.
    pub column: usize,
    /// The operators of its type's default btree ordering, which also orders its values, as
    /// [`ordering`] finds them.
    pub ordering: Ordering,
}

impl Table {
    /// Whether a read reads the relation alone, `FROM ONLY`, as it reads a table.
    ///
    /// A table's rows are its own then, and honour its key, while each table that inherits from it
    /// is a stream of its own. A partitioned table is read whole, its partitions with it, and a
    /// view or a materialized view has nothing that inherits from it.
    pub(crate) fn only(&self) -> bool {
        self.kind == TableKind::Table
    }

    /// Whether a read reads the table by its key: in its key's order, checkpointed at each key it
    /// pushes past, and in ranges of its key's leading column.
    ///
    /// A table with a primary key is, unless the configuration gives it a cursor column, a column
    /// of its key is an array, the operators that compare a column of its key cannot be named, or
    /// the source does not order a column of its key, as [`Order`] says why. A key's text is bound
    /// as an element of an array of its column's type, and an array of arrays is one array of more
    /// dimensions, whose elements are not arrays. What orders a type the source does not order is
    /// none the tag of an id holds, so a state carried to a database whose collations order
    /// otherwise, or past a change of the type under its name, would keep its ids.
    pub(crate) fn ranged(&self) -> bool {
        !self.key.is_empty()
            && self.cursor.is_none()
            && self.compared.len() == self.key.len()
            && self.key.iter().all(|&index| {
                let column = &self.columns[index].0;
                !column.array && column.tree.order == Order::Held
            })
    }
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

/// A transaction of `client` that reads one snapshot and writes nothing, as discovery, `check`, a
/// plan and a read each read in; each names its refusal in its own words.
pub(crate) async fn begin(
    client: &mut Client,
) -> std::result::Result<Transaction<'_>, tokio_postgres::Error> {
    client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
}

/// The tables `config` has the source read, by schema and then name as their bytes order them,
/// read in `tx`, or a `Config` error naming what of `config` the catalog refuses: a schema that is
/// missing, a `tables` entry that finds no table or one discovery leaves out, saying why, or a
/// column it names that is missing, or a cursor of a type Postgres does not order by operators a
/// statement can name; or an `Auth` error naming a schema that is not the role's to use.
///
/// More tables than `most`, the streams a catalog holds, are refused as `limit_exceeded`, with the
/// limit, named by `schemas`, which narrows them. A relation dropped since `tx`'s snapshot began
/// is `stream_changed`, transient, which connecting again mends.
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
        .map_err(connect::source_failed("discovering the tables"))?;
    let mut relations = rows
        .iter()
        .map(relations::relation)
        .collect::<Result<Vec<Relation>>>()?;
    probed(tx, &mut relations).await?;
    for (schema, tables) in &config.tables {
        for name in tables.keys() {
            let found = relations
                .iter()
                .find(|relation| relation.schema == *schema && relation.name == *name);
            let why = match found {
                None => {
                    "it does not exist, or is no table, partitioned table, view or materialized \
                     view of a schema discovery reads"
                }
                Some(relation) => match &relation.left_out {
                    Some(left_out) => left_out.why(),
                    None => continue,
                },
            };
            return Err(missing(schema, name, why));
        }
    }
    relations.retain(|relation| relation.left_out.is_none());
    if relations.len() > most {
        // Named by the setting that narrows what discovery reads.
        let exceeded = LimitExceeded::new("catalog streams", most, relations.len());
        return Err(ConnectorError::config_exceeds(exceeded)
            .context("schemas")
            .with_hint("list fewer schemas in schemas"));
    }
    described(tx, relations, &config.tables).await
}

/// Runs each view of `relations` that nothing else leaves out for no row, and leaves out, warning
/// that it does, each the server refuses to run for a reason of the view's own.
///
/// A relation dropped since `tx`'s snapshot began, as one the server's lookups no longer find or
/// a view dropped before it runs, is `stream_changed`, transient: connecting again finds the
/// catalog without it.
async fn probed(tx: &Transaction<'_>, relations: &mut [Relation]) -> Result<()> {
    for relation in relations {
        let named = named(&relation.schema, &relation.name);
        if relation.left_out == Some(LeftOut::Gone) {
            return Err(vanished(&named));
        }
        if relation.left_out.is_some() || relation.kind != TableKind::View {
            continue;
        }
        if let Some(refusal) = relations::refused(tx, &relation.schema, &relation.name).await? {
            if !relations::exists(tx, relation.oid).await? {
                return Err(vanished(&named));
            }
            tracing::warn!(
                "discovery leaves out the view {named}, whose query the server refuses with an \
                 error of SQLSTATE class {}",
                refusal.class
            );
            relation.left_out = Some(LeftOut::View(refusal.why));
        }
    }
    Ok(())
}

/// Refuses the first of `schemas` that does not exist, or that the role may not use.
async fn usable(tx: &Transaction<'_>, schemas: &[String]) -> Result<()> {
    let reading = connect::source_failed("reading the schemas");
    let rows = tx
        .query(queries::SCHEMAS, &[&schemas])
        .await
        .map_err(&reading)?;
    for row in rows {
        let schema: String = row.try_get(0).map_err(&reading)?;
        let usage: Option<bool> = row.try_get(1).map_err(&reading)?;
        // None where the schema does not exist, or was dropped since the snapshot began.
        let Some(usage) = usage else {
            return Err(ConnectorError::config(format!(
                "the schema {} that schemas lists does not exist",
                in_quotes(&schema)
            ))
            .with_code(SCHEMA_MISSING));
        };
        if !usage {
            return Err(denied(
                format!("the role may not use the schema {}", in_quotes(&schema)),
                &format!(
                    "GRANT USAGE ON SCHEMA {} TO <role>",
                    connect::quoted(&schema)
                ),
            ));
        }
    }
    Ok(())
}

/// The columns of the relations `tables` names, by relation and then in each relation's order,
/// as the catalog states them; refused as `Internal` where it holds no provider of a column's
/// collation, as [`queries::Collated::collation`] says.
pub(crate) async fn columns<C>(client: &C, tables: &[u32]) -> Result<Vec<Attribute>>
where
    C: GenericClient + Sync,
{
    let reading = connect::source_failed("reading the columns");
    let rows = client
        .query(queries::COLUMNS, &[&tables])
        .await
        .map_err(&reading)?;
    let mut attributes = Vec::with_capacity(rows.len());
    for row in rows {
        let collation = queries::Collated::of(&row).map_err(&reading)?.collation()?;
        let by_default = collation
            .as_ref()
            .is_some_and(|collation| collation.name == Collation::DEFAULT);
        let nodes = queries::nodes(&row).map_err(&reading)?;
        let typtype: String = row.try_get(3).map_err(&reading)?;
        attributes.push(Attribute {
            table: row.try_get(0).map_err(&reading)?,
            column: CatalogColumn {
                name: row.try_get(1).map_err(&reading)?,
                declared: row.try_get(2).map_err(&reading)?,
                typtype: typtype.bytes().next().unwrap_or_default(),
                array: row.try_get(4).map_err(&reading)?,
                tree: Tree {
                    nests_array: row.try_get(5).map_err(&reading)?,
                    casts_to_json: row.try_get(6).map_err(&reading)?,
                    nests_vector: row.try_get(7).map_err(&reading)?,
                    order: ordered::order(&nodes, by_default),
                },
                not_null: row.try_get(8).map_err(&reading)?,
                domain: row.try_get(10).map_err(&reading)?,
                collation,
                typed: Typed {
                    schema: row.try_get(12).map_err(&reading)?,
                    name: row.try_get(13).map_err(&reading)?,
                    typmod: row.try_get(14).map_err(&reading)?,
                },
            },
            key: row.try_get(9).map_err(&reading)?,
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
    let mut cursors = Vec::with_capacity(relations.len());
    for relation in relations {
        let attributes = by_table.remove(&relation.oid).unwrap_or_default();
        let setting = settings
            .get(&relation.schema)
            .and_then(|tables| tables.get(&relation.name));
        let (table, cursor) = table(relation, attributes, setting)?;
        tables.push(table);
        cursors.push(cursor);
    }
    let mut asked = Vec::new();
    for (table, cursor) in tables.iter().zip(&cursors) {
        if let Some(column) = *cursor {
            ordered(tx, table, column).await?;
        }
        for index in table.key.iter().chain(cursor) {
            asked.push((table.oid, table.columns[*index].0.name.clone()));
        }
    }
    let orderings = ordering::orderings(tx, &asked).await?;
    for (table, cursor) in tables.iter_mut().zip(cursors) {
        let of = |index: usize| orderings.get(&(table.oid, table.columns[index].0.name.clone()));
        let compared: Option<Vec<Ordering>> =
            table.key.iter().map(|&index| of(index).cloned()).collect();
        let cursor = match cursor {
            Some(column) => {
                // Whether Postgres orders it at all comes first.
                let Some(ordering) = of(column) else {
                    return Err(unordered(table, column));
                };
                let order = table.columns[column].0.tree.order;
                if order != Order::Held {
                    return Err(unheld(table, column, order));
                }
                Some(CursorColumn {
                    column,
                    ordering: ordering.clone(),
                })
            }
            None => None,
        };
        table.compared = compared.unwrap_or_default();
        table.cursor = cursor;
        // A cursor column whose name, escaped, takes no id is refused as the source connects.
        part::cursor(table)?;
    }
    Ok(tables)
}

/// `relation`, of `attributes`, as a table whose columns are read as `setting` says, and the
/// column it names the table's cursor, an index of its columns, which the table is given once
/// Postgres is found to order it.
fn table(
    relation: Relation,
    attributes: Vec<Attribute>,
    setting: Option<&TableConfig>,
) -> Result<(Table, Option<usize>)> {
    let Relation {
        oid,
        schema,
        name,
        kind,
        left_out: _,
    } = relation;
    let stream = StreamName::with_namespace(&schema, &name).map_err(|refused| {
        let table = format!("table {}", named(&schema, &name));
        ConnectorError::stream_name_invalid(table, refused)
            .with_hint("rename it, or revoke the role's SELECT on it")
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
    let key = key(&attributes);
    let columns = attributes
        .into_iter()
        .map(|attribute| {
            let text = as_text.contains(&attribute.column.name);
            let read = reading(&attribute.column, text);
            (attribute.column, read)
        })
        .collect();
    let table = Table {
        schema,
        name,
        oid,
        stream,
        kind,
        columns,
        key,
        compared: Vec::new(),
        cursor: None,
    };
    Ok((table, cursor))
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
                in_quotes(column),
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
///
/// The statement runs in a savepoint that `tx` rolls back to, which releases the lock it took of
/// the table: held to the snapshot's end, it would block an `ALTER TABLE` of the table until
/// discovery ends.
async fn ordered(tx: &Transaction<'_>, table: &Table, cursor: usize) -> Result<()> {
    let column = &table.columns[cursor].0.name;
    let probe = format!(
        "SAVEPOINT nurt_order; SELECT {column} FROM {} ORDER BY {column} LIMIT 0; \
         ROLLBACK TO SAVEPOINT nurt_order; RELEASE SAVEPOINT nurt_order",
        in_sql(&table.schema, &table.name),
        column = connect::quoted(column),
    );
    let Err(error) = tx.batch_execute(&probe).await else {
        return Ok(());
    };
    match error.code() {
        Some(code) if *code == SqlState::UNDEFINED_FUNCTION => Err(unordered(table, cursor)),
        Some(code) if *code == SqlState::UNDEFINED_TABLE || *code == SqlState::UNDEFINED_COLUMN => {
            Err(vanished(&named(&table.schema, &table.name)))
        }
        _ => Err(connect::source_failed("ordering by the cursor")(error)),
    }
}

/// The refusal of the cursor of `table`, the column at `cursor`, whose type Postgres does not
/// order, or orders by operators a statement cannot name as they stand.
fn unordered(table: &Table, cursor: usize) -> ConnectorError {
    ConnectorError::config(format!(
        "the cursor {} of {} is of a type Postgres does not order by operators a read can name",
        in_quotes(&table.columns[cursor].0.name),
        named(&table.schema, &table.name),
    ))
    .with_code(CURSOR_UNORDERED)
    .with_hint("name a column of a type with a default btree ordering")
}

/// The refusal of the cursor of `table`, the column at `cursor`, whose type Postgres orders but the
/// source does not, for the cause `order` names: what orders it is none a stream's state holds,
/// so a value carried to a database whose collations order otherwise, or past a change of the type
/// under its name, would be read past in another order.
fn unheld(table: &Table, cursor: usize, order: Order) -> ConnectorError {
    let why = match order {
        Order::DefaultCollation => {
            "is of a type that orders its strings by the database's default collation, whatever \
             the column's, as jsonb does, which no stream's state of it holds"
        }
        Order::DefaultFolding => {
            "is of a type that lower-cases its strings by the database's default collation, \
             whatever the column's, as citext does, which no stream's state of it holds where the \
             column is of another collation"
        }
        Order::Monetary => {
            "is of a type whose text follows the server's lc_monetary, as money's does, which no \
             stream's state of it holds: under another locale of the same symbol it reads back as \
             another amount"
        }
        Order::CollationInside => {
            "is ordered by a collation inside its type, as a range over text or a composite \
             holding text is, which no stream's state of it holds"
        }
        Order::Defined => {
            "is of a type whose own definition orders it, as a composite's, an enum's and a \
             type's outside pg_catalog do, which can change under its name and no stream's state \
             of it holds"
        }
        Order::Internal => {
            "is of a type of the server's own internals, as pg_node_tree and the planner's \
             statistics, whose form is the server's own"
        }
        Order::Unknown | Order::Held => "is of a type the source does not know the order of",
    };
    ConnectorError::config(format!(
        "the cursor {} of {} {why}",
        in_quotes(&table.columns[cursor].0.name),
        named(&table.schema, &table.name),
    ))
    .with_code(CURSOR_UNORDERED)
    .with_hint("name a column of another type")
}

/// `schema` and `name` as a message names the table: each quoted as the SDK quotes a name.
pub(super) fn named(schema: &str, name: &str) -> String {
    let [schema, name] = [schema, name].map(in_quotes);
    format!("{schema}.{name}")
}

/// `schema` and `name` as SQL names the table, in a statement that runs or in a `GRANT` a hint
/// gives, which leaves the role a placeholder, `<role>`: each a quoted identifier.
pub(super) fn in_sql(schema: &str, name: &str) -> String {
    format!("{}.{}", connect::quoted(schema), connect::quoted(name))
}

/// The refusal of a `tables` entry, `schema` and `name`, that finds no stream, for `why`.
fn missing(schema: &str, name: &str, why: &str) -> ConnectorError {
    ConnectorError::config(format!(
        "the table {} that tables names is no stream of the source's: {why}",
        named(schema, name)
    ))
    .with_code(TABLE_MISSING)
}

/// An `Auth` error coded `permission_denied`, saying `message`, and how to mend it, `hint`: what
/// the role may not do is its credentials', as the SDK defines the code.
fn denied(message: String, hint: &str) -> ConnectorError {
    ConnectorError::auth(message)
        .with_code(PERMISSION_DENIED)
        .with_hint(hint)
}

/// The refusal of `named`, a table or a view, or a column it reads, that vanished while the source
/// read the catalog as it connected: a `Transient` error, since connecting again finds it as it
/// stands.
fn vanished(named: &str) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Transient,
        format!(
            "the table {named} changed as the source connected: it, or a column it reads, is \
             gone; connecting again reads it as it stands"
        ),
    )
    .with_code(STREAM_CHANGED)
}

/// The refusal of `named`, a table that changed as `why` says since the source read the catalog.
///
/// The source reads each table as it was then, whatever attempt reads it, so it is a `Config`
/// error: the source must be connected again, as a new run of its pipeline does.
pub(super) fn changed(named: &str, why: &str) -> ConnectorError {
    ConnectorError::config(format!(
        "the table {named} changed since the source connected: {why}"
    ))
    .with_code(STREAM_CHANGED)
    .with_hint(
        "connect the source again, as a new run of its pipeline does, to read it as it stands",
    )
}
