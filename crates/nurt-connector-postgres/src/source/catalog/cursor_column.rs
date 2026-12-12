//! The cursor column a configuration names for a table: whether Postgres orders its type, by
//! operators a read can name, and whether the source does, as discovery checks it before the
//! table is a stream.

use nurt_connector::{ConnectorError, Result, in_quotes};
use tokio_postgres::Transaction;
use tokio_postgres::error::SqlState;

use super::ordering::Ordering;
use super::{CURSOR_UNORDERED, Table, in_sql, named, vanished};
use crate::connect;
use crate::types::Order;

/// The cursor column a configuration names for a table, and how Postgres compares its values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CursorColumn {
    /// The column, an index of its table's columns.
    pub column: usize,
    /// The operators of its type's default btree ordering, which also orders its values, as
    /// [`ordering`](super::ordering) finds them.
    pub ordering: Ordering,
}

/// The cursor of `table`, its column at `column`, which Postgres compares by `ordering`, as
/// [`ordering`](super::ordering) finds it; refused where `ordering` is none, as Postgres then
/// orders the column by no operators a statement can name, or where the source does not order it.
///
/// Whether Postgres orders it at all comes first.
pub(super) fn cursor(
    table: &Table,
    column: usize,
    ordering: Option<&Ordering>,
) -> Result<CursorColumn> {
    let Some(ordering) = ordering else {
        return Err(unordered(table, column));
    };
    let order = table.columns[column].0.tree.order;
    if order != Order::Held {
        return Err(unheld(table, column, order));
    }
    Ok(CursorColumn {
        column,
        ordering: ordering.clone(),
    })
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
pub(super) async fn ordered(tx: &Transaction<'_>, table: &Table, cursor: usize) -> Result<()> {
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
