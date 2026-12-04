//! The planner's statements, one transaction at a time: the steps a session takes, and the
//! queries that read their effects back.

use std::collections::{BTreeMap, BTreeSet};

use nurt_connector::sqlgen::{self, Column, Owned, SqlPlanner, SqlValue, Staged, Standing};
use nurt_connector::sqlgen::{Statement, merge_key};
use nurt_connector::{CommitMeta, Epoch, Fence, GenerationId, PipelineId, SegmentSet, TableRef};
use tokio_postgres::Transaction;

use crate::destination::database::{columns, integer, query, run, text};
use crate::destination::dialect::Postgres;

/// The columns a table's rows were staged with, by table and generation.
pub(super) type Noted = BTreeMap<(String, Option<GenerationId>), BTreeSet<String>>;

/// The rows `rows` holds, each as its values in a line: text quoted, null spelled out.
pub(super) fn shown(rows: &[Vec<SqlValue>]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            let values: Vec<String> = row
                .iter()
                .map(|value| match value {
                    SqlValue::Null => "NULL".to_owned(),
                    SqlValue::Integer(integer) => integer.to_string(),
                    SqlValue::Text(text) => format!("'{text}'"),
                    SqlValue::Blob(blob) => format!("{blob:?}"),
                })
                .collect();
            values.join(", ")
        })
        .collect()
}

/// Runs `statements`, naming the statement the database refuses.
pub(super) async fn execute(tx: &Transaction<'_>, statements: &[Statement]) {
    for statement in statements {
        if let Err(error) = run(tx, statement).await {
            panic!("{error:?}\n{}", statement.sql);
        }
    }
}

/// The rows `statement` answers, naming it where the database refuses it.
pub(super) async fn answers(tx: &Transaction<'_>, statement: &Statement) -> Vec<Vec<SqlValue>> {
    match query(tx, statement).await {
        Ok(rows) => rows,
        Err(error) => panic!("{error:?}\n{}", statement.sql),
    }
}

pub(super) async fn described(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    name: &str,
) -> Vec<Column> {
    columns(tx, planner.dialect(), name)
        .await
        .expect("the catalog answers")
}

/// How the table `name` stands in `tx`: who owns it and what the database takes its name for.
pub(super) async fn standing<'t>(
    tx: &'t Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    name: &str,
) -> Standing<'t> {
    let check = planner.check(name).expect("a name a table may take");
    let owner = answers(tx, check.owner()).await;
    let resolved = answers(tx, check.resolved()).await;
    check.answered(tx, &owner, &resolved).expect("an answer")
}

pub(super) async fn owned<'t>(
    tx: &'t Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    name: &str,
) -> Owned<'t> {
    standing(tx, planner, name)
        .await
        .owned(pipeline)
        .expect("a table the pipeline owns")
}

/// Refuses a database that takes the name of a table derived from `table` for another table.
pub(super) async fn derived(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    table: &TableRef,
) {
    for name in planner.derived(table) {
        let found = answers(tx, &planner.resolves(&name)).await;
        planner.exact(&name, &found).expect("a free name");
    }
}

pub(super) async fn distinct(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    table: &TableRef,
) {
    let owned: Vec<String> = answers(tx, &planner.owned_tables())
        .await
        .iter()
        .map(|row| text(&row[0]).expect("a name"))
        .collect();
    let generations: Vec<(String, String)> = answers(tx, &planner.generation_tables())
        .await
        .iter()
        .map(|row| {
            (
                text(&row[0]).expect("a name"),
                text(&row[1]).expect("a name"),
            )
        })
        .collect();
    planner
        .distinct(table, &owned, &generations)
        .expect("names no other table's derived tables take");
}

pub(super) async fn fence(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
) -> Fence {
    let rows = answers(tx, &planner.fence(pipeline)).await;
    let [epoch, landed @ ..] = &rows[0][..] else {
        panic!("a fence row has an epoch");
    };
    let epoch = Epoch(sqlgen::unsigned(integer(epoch).expect("an integer")));
    let landed = match landed {
        [
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Null,
        ] => None,
        [key, seq, at, rows, bytes] => Some(sqlgen::receipt(
            integer(key).expect("an integer"),
            integer(seq).expect("an integer"),
            integer(at).expect("an integer"),
            integer(rows).expect("an integer"),
            integer(bytes).expect("an integer"),
        )),
        other => panic!("a fence row of {other:?}"),
    };
    Fence { epoch, landed }
}

/// A row of [`SqlPlanner::staged`]: what a table staged, with its rows and bytes.
pub(super) fn staged_segment(row: &[SqlValue]) -> (Staged, u64) {
    let [name, generation, key, seq, count, size] = row else {
        panic!("a staged segment has six fields");
    };
    let generation = match generation {
        SqlValue::Null => None,
        other => Some(GenerationId(sqlgen::unsigned(
            integer(other).expect("an integer"),
        ))),
    };
    let merge = match (key, seq) {
        (SqlValue::Text(key), SqlValue::Text(seq)) => Some(merge_key(key, seq).expect("a key")),
        _ => None,
    };
    let staged = Staged {
        name: text(name).expect("a name"),
        generation,
        merge,
        rows: sqlgen::unsigned(integer(count).expect("an integer")),
    };
    (staged, sqlgen::unsigned(integer(size).expect("an integer")))
}

/// Publishes what the session staged in `meta`'s segments; returns the rows and bytes.
pub(super) async fn publish(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    meta: &CommitMeta,
    noted: &Noted,
) -> (u64, u64) {
    let (mut rows, mut bytes) = (0, 0);
    let mut staged = Vec::new();
    let listed = planner
        .staged(pipeline, epoch, &meta.segments)
        .expect("a query");
    for row in answers(tx, &listed).await {
        let (table, size) = staged_segment(&row);
        rows += table.rows;
        bytes += size;
        staged.push(table);
    }
    let written: Vec<String> = staged.iter().map(|staged| staged.name.clone()).collect();
    for staged in planner.publishing(staged, &meta.child_tables) {
        let target = match staged.generation {
            Some(generation) => planner.generation_table(&staged.name, generation),
            None => staged.name.clone(),
        };
        let standing = standing(tx, planner, &staged.name).await;
        let stage = planner.staging_table(&staged.name);
        let staged_columns = described(tx, planner, &stage).await;
        let columns = described(tx, planner, &target).await;
        if columns.is_empty() && standing.unowned() && !written.contains(&staged.name) {
            continue;
        }
        let table = standing.owned(pipeline).expect("a table the pipeline owns");
        let names = noted.get(&(staged.name.clone(), staged.generation));
        let names: Vec<&str> = names.into_iter().flatten().map(String::as_str).collect();
        let tables = [columns.as_slice(), staged_columns.as_slice()];
        let plan = planner
            .publish(&table, &staged, tables, &names, epoch, &meta.segments)
            .expect("a plan");
        execute(tx, &plan).await;
    }
    let forget = planner
        .forget(pipeline, epoch, &meta.segments)
        .expect("a statement");
    execute(tx, &[forget]).await;
    abandon(tx, planner, (pipeline, epoch), &meta.abandoned).await;
    (rows, bytes)
}

/// Removes what the session staged in `abandoned`.
pub(super) async fn abandon(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    abandoned: &SegmentSet,
) {
    if abandoned.is_empty() {
        return;
    }
    let listed = planner.staged(pipeline, epoch, abandoned).expect("a query");
    for row in answers(tx, &listed).await {
        let (staged, _) = staged_segment(&row);
        let table = owned(tx, planner, pipeline, &staged.name).await;
        let statement = planner
            .abandon(&table, &staged, (pipeline, epoch), abandoned)
            .expect("a statement");
        execute(tx, &[statement]).await;
    }
    let forget = planner
        .forget(pipeline, epoch, abandoned)
        .expect("a statement");
    execute(tx, &[forget]).await;
}

/// The generation tables of `name`, with their generations.
pub(super) async fn generation_tables(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    name: &str,
) -> Vec<(String, GenerationId)> {
    answers(tx, &planner.generations(name))
        .await
        .iter()
        .map(|row| {
            let found = integer(&row[1]).expect("an integer");
            (
                text(&row[0]).expect("a name"),
                GenerationId(sqlgen::unsigned(found)),
            )
        })
        .collect()
}

/// Swaps in each generation `meta` finishes.
pub(super) async fn finish(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    meta: &CommitMeta,
) {
    for (path, generation) in &meta.finish_generations {
        let found = answers(tx, &planner.table_name(pipeline, path)).await;
        let Some(name) = found.first().and_then(|row| row.first()) else {
            continue;
        };
        let table = owned(tx, planner, pipeline, &text(name).expect("a name")).await;
        let generations = generation_tables(tx, planner, table.name()).await;
        let exists = !described(tx, planner, table.name()).await.is_empty();
        let plan = planner
            .swap(&table, exists, *generation, &generations)
            .expect("a plan");
        execute(tx, &plan).await;
        let tombstones = planner.tombstone_table(table.name());
        if !described(tx, planner, &tombstones).await.is_empty() {
            let forget = planner.forget_tombstones(&table).expect("a statement");
            execute(tx, &[forget]).await;
        }
    }
}

/// Drops each table `meta` drops.
pub(super) async fn drop_tables(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    meta: &CommitMeta,
) {
    for dropped in &meta.drop_tables {
        let standing = standing(tx, planner, dropped).await;
        let Some(table) = standing.dropped(pipeline).expect("a table to drop") else {
            continue;
        };
        let generations: Vec<String> = generation_tables(tx, planner, table.name())
            .await
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        let plan = planner.drop_table(&table, &generations).expect("a plan");
        execute(tx, &plan).await;
    }
}
