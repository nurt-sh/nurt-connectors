//! The Postgres dialect of the engine's SQL planner.

#[cfg(test)]
mod tests;

use nurt_connector::LogicalType;
use nurt_connector::sqlgen::{
    POSTGRESQL_MAX_COLUMNS, SqlDialect, SqlValue, Statement, Upserts, ValueAt,
};

use super::MAX_IDENTIFIER;
use crate::JsonColumn;
use crate::types::{self, Native};

/// The most values one statement binds: the protocol counts them in 16 bits.
const MAX_PARAMS: usize = 65_535;

/// The prefix of the names Postgres keeps for its own relations.
const RESERVED_PREFIX: &str = "pg_";

/// The oid of the current schema, which the catalog queries look in and no other.
pub(super) const CURRENT_SCHEMA: &str = "(SELECT _nurt_n.oid FROM pg_catalog.pg_namespace _nurt_n \
                              WHERE _nurt_n.nspname = pg_catalog.current_schema())";

/// Postgres: numbered `$` placeholders, `ON CONFLICT`, transactional DDL, and the column types of
/// the native type table.
///
/// Names are quoted whole, so they compare as written. A statement the dialect writes carries no
/// text the database or the host chose: the catalog queries qualify every object with
/// `pg_catalog` and bind the name they ask about.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Postgres {
    json: JsonColumn,
}

impl Postgres {
    /// The dialect that stores a JSON value as `json` says.
    pub(crate) const fn new(json: JsonColumn) -> Self {
        Self { json }
    }
}

impl SqlDialect for Postgres {
    fn placeholder(&self, index: usize) -> String {
        format!("${index}")
    }

    fn column_type(&self, logical: &LogicalType) -> Option<String> {
        types::native(logical, self.json).map(|native| native.to_string())
    }

    fn holds(&self, declared: &str, logical: &LogicalType) -> bool {
        match (types::declared(declared), types::native(logical, self.json)) {
            (Some(column), Some(wanted)) => column.holds(wanted),
            _ => false,
        }
    }

    fn declares(&self, declared: &str) -> Option<String> {
        types::declared(declared).map(|native| native.to_string())
    }

    fn widen(&self, table: &str, column: &str, declared: &str) -> Option<String> {
        // A column grows to these and to no other type without a value changing; the planner asks
        // for a widen only where the engine's lattice makes one.
        let wider = types::declared(declared)?;
        matches!(
            wider,
            Native::Integer | Native::BigInt | Native::Double | Native::Numeric { .. }
        )
        .then(|| format!("ALTER TABLE {table} ALTER COLUMN {column} TYPE {wider}"))
    }

    fn columns(&self, table: &str) -> Statement {
        Statement {
            sql: format!(
                "SELECT _nurt_a.attname::pg_catalog.text, \
                 pg_catalog.format_type(_nurt_a.atttypid, _nurt_a.atttypmod) \
                 FROM pg_catalog.pg_attribute _nurt_a \
                 JOIN pg_catalog.pg_class _nurt_c ON _nurt_c.oid = _nurt_a.attrelid \
                 WHERE _nurt_c.relname = $1::pg_catalog.text \
                 AND _nurt_c.relnamespace = {CURRENT_SCHEMA} \
                 AND _nurt_c.relkind IN ('r', 'p') \
                 AND _nurt_a.attnum > 0 AND NOT _nurt_a.attisdropped \
                 ORDER BY _nurt_a.attnum"
            ),
            params: vec![SqlValue::Text(table.to_owned())],
        }
    }

    /// The query for what the database takes `name` for.
    ///
    /// A table, a view, an index and a sequence are rows of `pg_class`, a composite type is one
    /// of it and of `pg_type`, and an enum or a domain is one of `pg_type` alone: each of them
    /// takes the name, once, whichever catalog says it. The array type made beside a table or a
    /// type is left out, since creating a table of its name moves it aside.
    fn resolves(&self, name: &str) -> Statement {
        Statement {
            sql: format!(
                "SELECT _nurt_c.relname::pg_catalog.text FROM pg_catalog.pg_class _nurt_c \
                 WHERE _nurt_c.relname = $1::pg_catalog.text \
                 AND _nurt_c.relnamespace = {CURRENT_SCHEMA} \
                 UNION \
                 SELECT _nurt_t.typname::pg_catalog.text FROM pg_catalog.pg_type _nurt_t \
                 WHERE _nurt_t.typname = $1::pg_catalog.text \
                 AND _nurt_t.typnamespace = {CURRENT_SCHEMA} \
                 AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_type _nurt_e \
                                 WHERE _nurt_e.typarray = _nurt_t.oid) \
                 ORDER BY 1"
            ),
            params: vec![SqlValue::Text(name.to_owned())],
        }
    }

    fn transactional_ddl(&self) -> bool {
        true
    }

    fn upserts(&self) -> Upserts {
        Upserts::OnConflict
    }

    fn value_at(&self) -> ValueAt {
        // Postgres reads `NTH_VALUE`'s number from each row, so every flagged column is read in
        // one pass rather than a sort each.
        ValueAt::NthValue
    }

    fn max_identifier(&self) -> Option<usize> {
        Some(usize::from(MAX_IDENTIFIER.get()))
    }

    fn max_params(&self) -> usize {
        MAX_PARAMS
    }

    fn max_columns(&self) -> usize {
        // Postgres's limit of a select list's columns and of a row a select sorts, which a change
        // stream's merge is planned within.
        POSTGRESQL_MAX_COLUMNS
    }

    fn reserves_table(&self, name: &str) -> bool {
        // Postgres cuts a longer name, so two names may become one. Its own relations are named
        // in lower case, and a quoted name compares as written, so the prefix compares with its
        // case, as the engine compares the prefix it escapes.
        name.len() > usize::from(MAX_IDENTIFIER.get()) || name.starts_with(RESERVED_PREFIX)
    }
}
