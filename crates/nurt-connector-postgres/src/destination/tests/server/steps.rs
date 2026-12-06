//! The planner's statements, one transaction at a time: the steps a session takes, and the
//! queries that read their effects back.

use std::collections::{BTreeMap, BTreeSet};

use nurt_connector::sqlgen::{self, Column, Owned, SqlPlanner, SqlValue, Staged, Standing};
use nurt_connector::sqlgen::{Statement, merge_key};
use nurt_connector::{CommitMeta, Epoch, Fence, GenerationId, PipelineId, TableRef};

use crate::destination::database::{Tx, columns, integer, query, run, text};
use crate::destination::dialect::Postgres;
use crate::destination::session::{Change, Changed, changed_by};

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

/// Runs `statements`, naming the statement the database refuses, each once [`read_as_planned`]
/// checked it.
pub(super) async fn execute(tx: &Tx<'_>, statements: &[Statement]) {
    for statement in statements {
        read_as_planned(tx, statement).await;
        if let Err(error) = run(tx, statement).await {
            panic!("{error:?}\n{}", statement.sql);
        }
    }
}

/// Asserts that the table `statement` deletes from or updates, and how, as `EXPLAIN` shows that
/// the database plans it, is what [`changed_by`], which tells a refusal of it, reads from how it
/// begins; a statement `EXPLAIN` does not take changes no row.
///
/// Every statement of the planner's that the harness runs passes here, so a shape of statement the
/// classifier would not read fails the test that plans it.
async fn read_as_planned(tx: &Tx<'_>, statement: &Statement) {
    let read = changed_by(Postgres::default(), &statement.sql);
    if !changes_rows(&statement.sql) {
        assert_eq!(read, None, "{}", statement.sql);
        return;
    }
    let explained = Statement {
        sql: format!("EXPLAIN (COSTS OFF) {}", statement.sql),
        params: statement.params.clone(),
    };
    let planned = modified(&answers(tx, &explained).await);
    let read: Vec<Changed> = read.into_iter().collect();
    assert_eq!(planned, read, "{}", statement.sql);
}

#[test]
fn a_statement_in_any_case_or_behind_a_comment_or_parenthesis_is_explained() {
    for sql in [
        "DELETE FROM t",
        "delete from t",
        " Update t SET a = 1",
        "WITH d AS (DELETE FROM t RETURNING 1) SELECT 1",
        "(SELECT 1)",
        "-- a note\nDELETE FROM t",
        "/* a note */ UPDATE t SET a = 1",
    ] {
        assert!(changes_rows(sql), "{sql}");
    }
    for sql in [
        "SELECT 1 FROM t FOR UPDATE",
        "CREATE TABLE t (a int)",
        "ANALYZE t",
    ] {
        assert!(!changes_rows(sql), "{sql}");
    }
}

/// Whether `sql` may change rows, and so is one `EXPLAIN` takes: its first word, in any case, is
/// one that does, or it starts with a parenthesis or a comment, which may hide one.
fn changes_rows(sql: &str) -> bool {
    let text = sql.trim_start();
    if text.starts_with('(') || text.starts_with("--") || text.starts_with("/*") {
        return true;
    }
    let first = text
        .split(|character: char| !character.is_ascii_alphabetic())
        .next()
        .unwrap_or_default()
        .to_ascii_uppercase();
    matches!(
        first.as_str(),
        "INSERT" | "UPDATE" | "DELETE" | "MERGE" | "WITH"
    )
}

/// Each table a plan, the lines of `EXPLAIN`, deletes from or updates, and how: a delete, an
/// update, or an insert whose conflicts update the rows they meet.
fn modified(lines: &[Vec<SqlValue>]) -> Vec<Changed> {
    let mut modified = Vec::new();
    let mut inserting = None;
    for line in lines {
        let [SqlValue::Text(line)] = &line[..] else {
            panic!("a line of a plan is text: {line:?}");
        };
        let node = line.trim_start().trim_start_matches("->").trim_start();
        let changed = |table: &str, change| Changed {
            table: relation(table),
            change,
        };
        if let Some(table) = node.strip_prefix("Delete on ") {
            modified.push(changed(table, Change::Delete));
        } else if let Some(table) = node.strip_prefix("Update on ") {
            modified.push(changed(table, Change::Update));
        } else if let Some(table) = node.strip_prefix("Insert on ") {
            inserting = Some(relation(table));
        } else if node == "Conflict Resolution: UPDATE" {
            let table = inserting.take().expect("a conflict is an insert's");
            modified.push(Changed {
                table,
                change: Change::Update,
            });
        } else {
            assert!(!node.starts_with("Merge on "), "a merge: {line}");
        }
    }
    modified
}

/// The table `named`, what a line of a plan holds after its operation, starts with: quoted where
/// its name needs it, then any alias.
fn relation(named: &str) -> String {
    let Some(quoted) = named.strip_prefix('"') else {
        let name = named.split_whitespace().next().unwrap_or_default();
        return name.to_owned();
    };
    let mut name = String::new();
    let mut characters = quoted.chars().peekable();
    while let Some(character) = characters.next() {
        if character == '"' {
            if characters.peek() != Some(&'"') {
                break;
            }
            characters.next();
        }
        name.push(character);
    }
    name
}

/// The rows `statement` answers, naming it where the database refuses it.
pub(super) async fn answers(tx: &Tx<'_>, statement: &Statement) -> Vec<Vec<SqlValue>> {
    match query(tx, statement).await {
        Ok(rows) => rows,
        Err(error) => panic!("{error:?}\n{}", statement.sql),
    }
}

pub(super) async fn described(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    name: &str,
) -> Vec<Column> {
    columns(tx, planner.dialect(), name)
        .await
        .expect("the catalog answers")
}

/// How the table `name` stands in `tx`: who owns it and what the database takes its name for.
pub(super) async fn standing<'t>(
    tx: &'t Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    name: &str,
) -> Standing<'t> {
    let check = planner.check(name).expect("a name a table may take");
    let owner = answers(tx, check.owner()).await;
    let resolved = answers(tx, check.resolved()).await;
    check.answered(tx, &owner, &resolved).expect("an answer")
}

pub(super) async fn owned<'t>(
    tx: &'t Tx<'_>,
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
pub(super) async fn derived(tx: &Tx<'_>, planner: &SqlPlanner<Postgres>, table: &TableRef) {
    for name in planner.derived(table) {
        let found = answers(tx, &planner.resolves(&name)).await;
        planner.exact(&name, &found).expect("a free name");
    }
}

pub(super) async fn distinct(tx: &Tx<'_>, planner: &SqlPlanner<Postgres>, table: &TableRef) {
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
    tx: &Tx<'_>,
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

/// Publishes what the session staged in `meta`'s segments, then clears from staging what it
/// published and what its abandoned segments staged, each delete checked against its records;
/// returns the rows and bytes.
pub(super) async fn publish(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    meta: &CommitMeta,
    noted: &Noted,
) -> (u64, u64) {
    let (mut rows, mut bytes) = (0, 0);
    let mut staged = Vec::new();
    let mut cleared: BTreeMap<String, Vec<Staged>> = BTreeMap::new();
    for (segments, published) in [(&meta.segments, true), (&meta.abandoned, false)] {
        if segments.is_empty() {
            continue;
        }
        let listed = planner.staged(pipeline, epoch, segments).expect("a query");
        for row in answers(tx, &listed).await {
            let (table, size) = staged_segment(&row);
            cleared
                .entry(table.name.clone())
                .or_default()
                .push(table.clone());
            if published {
                rows += table.rows;
                bytes += size;
                staged.push(table);
            }
        }
    }
    let written: Vec<String> = staged.iter().map(|staged| staged.name.clone()).collect();
    let publishing = planner.publishing(staged, &meta.child_tables);
    for staged in publishing.expect("one merge key a table and generation") {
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
        execute(tx, &plan.statements).await;
    }
    clear(tx, planner, (pipeline, epoch), meta, &cleared).await;
    (rows, bytes)
}

/// Clears each staging of `cleared`, by the name of its table, of the rows `meta` published and
/// abandoned, each delete checked against its records, then forgets the segments.
async fn clear(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    meta: &CommitMeta,
    cleared: &BTreeMap<String, Vec<Staged>>,
) {
    for (name, staged) in cleared {
        let table = owned(tx, planner, pipeline, name).await;
        let sets = [&meta.segments, &meta.abandoned];
        let clear = planner.clear(&table, staged, epoch, sets).expect("a clear");
        for removal in &clear.delete {
            read_as_planned(tx, &removal.statement).await;
            let removed = match run(tx, &removal.statement).await {
                Ok(removed) => removed,
                Err(error) => panic!("{error:?}\n{}", removal.statement.sql),
            };
            let checked = clear.removed(removal, removed);
            checked.expect("the delete removes the rows the records name");
        }
    }
    for segments in [&meta.segments, &meta.abandoned] {
        if !segments.is_empty() {
            let forget = planner.forget(pipeline, epoch, segments);
            execute(tx, &[forget.expect("a statement")]).await;
        }
    }
}

/// The generation tables of `name`, with their generations.
pub(super) async fn generation_tables(
    tx: &Tx<'_>,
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
    tx: &Tx<'_>,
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
    tx: &Tx<'_>,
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
