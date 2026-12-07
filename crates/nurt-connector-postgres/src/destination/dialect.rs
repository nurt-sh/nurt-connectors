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

/// The most columns a table holds, its dropped ones among them.
const MAX_TABLE_COLUMNS: usize = 1_600;

/// The prefix of the names Postgres keeps for its own relations.
const RESERVED_PREFIX: &str = "pg_";

/// The oid of the current schema, which the catalog queries look in and no other.
pub(super) const CURRENT_SCHEMA: &str = "(SELECT _nurt_n.oid FROM pg_catalog.pg_namespace _nurt_n \
                              WHERE _nurt_n.nspname = pg_catalog.current_schema())";

/// Whether the relation `_nurt_c` is an ordinary table whose replica identity is the default and
/// that has no primary key, so has none: as a table the destination created before it gave each
/// one all its columns holds, which an open gives that identity.
pub(super) const DEFAULT_IDENTITY: &str = "(_nurt_c.relkind = 'r' AND _nurt_c.relreplident = 'd' \
                                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_index _nurt_k \
                                WHERE _nurt_k.indrelid = _nurt_c.oid AND _nurt_k.indisprimary))";

/// What a column of a table is declared as, which a query of its columns selects beside its name.
const DECLARED: &str = "pg_catalog.format_type(_nurt_a.atttypid, _nurt_a.atttypmod)";

/// Where a query of a table's columns reads them from: `_nurt_c`, the tables, and `_nurt_a`, their
/// columns.
const COLUMNS_FROM: &str = "FROM pg_catalog.pg_attribute _nurt_a \
                            JOIN pg_catalog.pg_class _nurt_c ON _nurt_c.oid = _nurt_a.attrelid";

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

    /// The query for the columns of each of `tables` at once, as rows of a table's name, a
    /// column's name and what the column is declared as, by table and then in the table's order:
    /// for each table, the rows [`SqlDialect::columns`] returns.
    pub(crate) fn columns_of<const N: usize>(self, tables: [&str; N]) -> Statement {
        let placeholders: Vec<String> = (1..=N)
            .map(|index| format!("{}::pg_catalog.text", self.placeholder(index)))
            .collect();
        Statement {
            sql: format!(
                "SELECT _nurt_c.relname::pg_catalog.text, _nurt_a.attname::pg_catalog.text, \
                 {DECLARED} {COLUMNS_FROM} WHERE _nurt_c.relname IN ({}) AND {} \
                 ORDER BY _nurt_c.relname, _nurt_a.attnum",
                placeholders.join(", "),
                columns_listed()
            ),
            params: tables
                .iter()
                .map(|table| SqlValue::Text((*table).to_owned()))
                .collect(),
        }
    }

    /// The query answering 1 where the table `table` of the current schema has what may change
    /// the rows an insert into it counts, and 0 where it has none: a trigger of a user's that is
    /// not disabled and fires before each row inserted, which may skip the row, or a rule on
    /// insert that is not disabled, which may do something else instead.
    ///
    /// A trigger that fires after each row, or once a statement, changes no count, and no
    /// trigger or rule can be made, enabled or disabled while a transaction holds the table
    /// locked as an insert locks it.
    pub(crate) fn inserts_otherwise(self, table: &str) -> Statement {
        // A trigger's type holds a bit for each row, for before and for an insert.
        Statement {
            sql: format!(
                "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_catalog.pg_class _nurt_c \
                 WHERE _nurt_c.relname = {}::pg_catalog.text \
                 AND _nurt_c.relnamespace = {CURRENT_SCHEMA} \
                 AND (EXISTS (SELECT 1 FROM pg_catalog.pg_trigger _nurt_t \
                 WHERE _nurt_t.tgrelid = _nurt_c.oid AND NOT _nurt_t.tgisinternal \
                 AND _nurt_t.tgenabled <> 'D' AND (_nurt_t.tgtype & 7) = 7) \
                 OR EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite _nurt_r \
                 WHERE _nurt_r.ev_class = _nurt_c.oid AND _nurt_r.ev_type = '3' \
                 AND _nurt_r.ev_enabled <> 'D'))) THEN 1 ELSE 0 END",
                self.placeholder(1)
            ),
            params: vec![SqlValue::Text(table.to_owned())],
        }
    }
}

/// Which of a table's columns, `_nurt_a`, of the tables `_nurt_c`, a query of its columns
/// lists: those of a table or a partitioned table of the current schema that are not dropped or
/// the system's own.
fn columns_listed() -> String {
    format!(
        "_nurt_c.relnamespace = {CURRENT_SCHEMA} AND _nurt_c.relkind IN ('r', 'p') \
         AND _nurt_a.attnum > 0 AND NOT _nurt_a.attisdropped"
    )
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
                "SELECT _nurt_a.attname::pg_catalog.text, {DECLARED} {COLUMNS_FROM} \
                 WHERE _nurt_c.relname = $1::pg_catalog.text AND {} \
                 ORDER BY _nurt_a.attnum",
                columns_listed()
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

    fn empty_table(&self, table: &str) -> Option<String> {
        // A new file for the table, which the transaction's end keeps or throws away.
        Some(format!("TRUNCATE {table}"))
    }

    fn lock_alone(&self, table: &str) -> Option<String> {
        Some(format!(
            "LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE NOWAIT"
        ))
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

    fn max_table_columns(&self) -> Option<usize> {
        // Postgres's limit of a table's columns, which a staging's own columns count toward. A
        // column dropped from a table still counts in Postgres, and the planner does not see it.
        Some(MAX_TABLE_COLUMNS)
    }

    fn identify(&self, table: &str) -> Option<String> {
        // All its columns: the planner gives none of its tables a key, and a key added for this
        // would cost every load at every `wal_level` (ADR 0028).
        Some(format!("ALTER TABLE {table} REPLICA IDENTITY FULL"))
    }

    /// The query of the ordinary tables of the current schema whose replica identity is the
    /// default and that have no primary key, as rows of each one's name: the catalog alone, so it
    /// waits for no lock on a table.
    fn unidentified(&self) -> Option<Statement> {
        Some(Statement {
            sql: format!(
                "SELECT _nurt_c.relname::pg_catalog.text FROM pg_catalog.pg_class _nurt_c \
                 WHERE _nurt_c.relnamespace = {CURRENT_SCHEMA} AND {DEFAULT_IDENTITY} \
                 ORDER BY _nurt_c.relname"
            ),
            params: Vec::new(),
        })
    }

    /// The query of the indexes of the tables of the current schema whose first column is named
    /// `column`, as rows of each index's name and its table's: the catalog alone, so it waits for
    /// no lock on a table.
    ///
    /// It binds nothing, so an open reads it as a simple query beside the tables without an
    /// identity, in one round trip: `column` is the planner's own name for a staging column,
    /// which it writes as a quoted literal.
    fn indexes_and_tables_led_by(&self, column: &str) -> Option<Statement> {
        let column = column.replace('\'', "''");
        Some(Statement {
            sql: format!(
                "SELECT _nurt_i.relname::pg_catalog.text, _nurt_c.relname::pg_catalog.text \
                 FROM pg_catalog.pg_index _nurt_x \
                 JOIN pg_catalog.pg_class _nurt_i ON _nurt_i.oid = _nurt_x.indexrelid \
                 JOIN pg_catalog.pg_class _nurt_c ON _nurt_c.oid = _nurt_x.indrelid \
                 JOIN pg_catalog.pg_attribute _nurt_a ON _nurt_a.attrelid = _nurt_c.oid \
                 AND _nurt_a.attnum = _nurt_x.indkey[0] \
                 WHERE _nurt_c.relnamespace = {CURRENT_SCHEMA} \
                 AND _nurt_a.attname = '{column}' ORDER BY 1"
            ),
            params: Vec::new(),
        })
    }

    fn reserves_table(&self, name: &str) -> bool {
        // Postgres cuts a longer name, so two names may become one. Its own relations are named
        // in lower case, and a quoted name compares as written, so the prefix compares with its
        // case, as the engine compares the prefix it escapes.
        name.len() > usize::from(MAX_IDENTIFIER.get()) || name.starts_with(RESERVED_PREFIX)
    }
}
