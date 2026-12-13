//! How a read tells that its table changed under it: a statement of the read refused as it starts,
//! in words true of each cause the server's code may have, and a relation its name finds no more.
//!
//! A relation no lock holds, a materialized view, may be gone, made again or emptied as a read
//! reads it, which the server's refusal of the read's statement says. An operator of an ordering a
//! statement names may have moved to another schema, which no lock holds off either: the server's
//! refusal, 42883, may say so, and the read asks the catalog again before it says it.

use nurt_connector::{ConnectorError, ContextExt as _, Result, in_quotes};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Transaction};

use crate::connect::source_failed;
use crate::source::catalog::ordering::{self, ColumnKey, Ordering};
use crate::source::catalog::{self, Table, UNPOPULATED};
use crate::source::query;

/// Why the relation a read's `COPY` read is not the relation it checked: a materialized view,
/// which Postgres does not lock, dropped and made again under its name.
pub(super) const MADE_AGAIN: &str =
    "it was dropped since the read checked it, and another stands under its name";

/// Why the relation a read reads is not the relation it checked: none bears its name, as `check`
/// says of a table it no longer finds.
const GONE: &str = "it is gone";

/// Why the relation a read's `COPY` found by its name is not the relation the read checked, where
/// a column it selects is not one of the found relation's: a materialized view made again without
/// it, a view made under its name, or the column renamed.
const COLUMN_GONE: &str = "a column the read selects is gone from the relation its name finds";

/// Which relation a name, bound as SQL names a table, finds as the server stands: its oid, or
/// none.
const RESOLVED: &str = "SELECT pg_catalog.to_regclass($1)::pg_catalog.oid";

/// What the server's refusal of a statement of a read as it starts may say of its table.
///
/// It may say the table is not the relation the read checked, as [`lost`] says; or, of a
/// statement that names an operator of an ordering of its columns, that one of them is not where
/// the statement names it, 42883, which [`confirmed`] asks before the read says so. Any other
/// refusal says nothing of it: 42883 of a statement that names no operator of an ordering, as of a
/// function a domain calls, is never a moved operator.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Changed {
    /// The table is not the relation the read checked, for the reason given.
    Lost(&'static str),
    /// An operator or a function the statement names is not where it names it.
    Unnamed,
}

/// What `code`, the server's refusal of a statement of a read of `table`, may say of the table,
/// as [`Changed`] says, where the statement names an operator of an ordering, `named`, or not.
pub(super) fn changed(table: &Table, code: Option<&SqlState>, named: bool) -> Option<Changed> {
    if let Some(why) = lost(table, code) {
        return Some(Changed::Lost(why));
    }
    (named && code? == &SqlState::UNDEFINED_FUNCTION).then_some(Changed::Unnamed)
}

/// The refusal of a read of `table` whose statement naming an operator of its columns' orderings
/// the server refused as naming none, `unnamed`: `stream_changed`, naming the column, where the
/// orderings of the columns the read is bounded or positioned by, read again in a fresh
/// transaction of `client`, stand otherwise than the source found them, as where an operator
/// moved to another schema, which no lock of the table holds off; otherwise `unnamed`, the
/// server's own refusal, which a failure to read them leaves as it is.
pub(super) async fn confirmed(
    client: &mut Client,
    table: &Table,
    unnamed: ConnectorError,
) -> ConnectorError {
    let held: Vec<(usize, &Ordering)> = table
        .key
        .iter()
        .copied()
        .zip(&table.compared)
        .chain(
            table
                .cursor
                .iter()
                .map(|cursor| (cursor.column, &cursor.ordering)),
        )
        .collect();
    let asked: Vec<ColumnKey> = held
        .iter()
        .map(|&(index, _)| (table.oid, table.columns[index].0.name.clone()))
        .collect();
    let Ok(tx) = catalog::begin(client).await else {
        return unnamed;
    };
    let found = ordering::orderings(&tx, &asked).await;
    drop(tx.rollback().await);
    let Ok(found) = found else {
        return unnamed;
    };
    for (&(index, ordering), column) in held.iter().zip(&asked) {
        if found.get(column) != Some(ordering) {
            let name = in_quotes(&table.columns[index].0.name);
            return catalog::changed(
                &catalog::named(&table.schema, &table.name),
                &format!(
                    "an operator of the ordering of its column {name} is no longer where the \
                     source found it"
                ),
            );
        }
    }
    unnamed
}

/// Why `table`, a relation no lock holds, as none holds a materialized view, is not the relation
/// the read checked, where `code`, the server's refusal of a statement of the read that reads it,
/// its `COPY` as it starts or one before it, says so, in words true of every change that refuses
/// it with that code: its name finds none, a column it selects is not one of the relation's its
/// name finds, or it holds no data, in `check`'s words; none for a relation a lock holds, or
/// another refusal.
pub(super) fn lost(table: &Table, code: Option<&SqlState>) -> Option<&'static str> {
    if query::lock(table).is_some() {
        return None;
    }
    match code? {
        code if *code == SqlState::UNDEFINED_TABLE => Some(GONE),
        code if *code == SqlState::UNDEFINED_COLUMN => Some(COLUMN_GONE),
        code if *code == SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE => Some(UNPOPULATED),
        _ => None,
    }
}

/// Refuses `table` where its name, by which the read's `COPY` found it, finds another relation
/// now than the source found, or none, as `stream_changed`, never a table reported empty.
///
/// So is a materialized view made again since the read's check, whose rows the read's snapshot
/// does not hold, or which holds none. A failure to ask is about `subject`. The name is bound, as
/// SQL names the table, and the server looks it up as it stands.
pub(super) async fn resolved(tx: &Transaction<'_>, table: &Table, subject: &str) -> Result<()> {
    let finding = source_failed("finding the table by its name");
    let row = tx
        .query_one(RESOLVED, &[&catalog::in_sql(&table.schema, &table.name)])
        .await
        .map_err(&finding)
        .about(subject)?;
    let named = catalog::named(&table.schema, &table.name);
    let found = row.try_get::<_, Option<u32>>(0).map_err(&finding);
    match found.about(subject)? {
        Some(oid) if oid == table.oid => Ok(()),
        Some(_) => Err(catalog::changed(&named, MADE_AGAIN)),
        None => Err(catalog::changed(&named, GONE)),
    }
}
