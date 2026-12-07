//! The plans of the statements a connection keeps prepared, with their values and without.
//!
//! Under the server's default `plan_cache_mode`, `auto`, a statement run more than five times may
//! be planned once, without its values, from then on. Each statement a flush or a commit keeps
//! prepared is planned alike either way, so none is slowed where the server takes its generic
//! plan.

use std::fmt::Write as _;
use std::sync::Arc;

use bytes::Bytes;
use connectors_testkit::{Database, Postgres as Server};
use nurt_connector::arrow_array::{ArrayRef, Int64Array, RecordBatch};
use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{SqlValue, Statement};
use nurt_connector::{CommitKey, CommitMeta, SegmentId, SegmentSet, StateChange, StateRecord};
use tokio_postgres::{Client, SimpleQueryMessage};

use super::super::PostgresSession;
use super::{context, creates, destination, table};
use crate::connect::Statements;
use crate::connect::tests::server as connect_server;

/// The cycles of a flush and a commit run, each statement kept prepared run at each: more than the
/// five a server plans each value of before it may take a generic plan.
const CYCLES: u64 = 8;

/// The rows of each column `sql`, a simple query, answers on `client`, as text.
async fn rows(client: &Client, sql: &str) -> Vec<Vec<String>> {
    let answer = client.simple_query(sql).await.expect("the query runs");
    answer
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|index| row.get(index).unwrap_or("").to_owned())
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

/// The statements `client`'s session holds prepared, each as its text and how many of its runs
/// took a generic plan and a custom one.
async fn prepared_on(client: &Client) -> Vec<(String, u64, u64)> {
    let listed = rows(
        client,
        "SELECT statement, generic_plans, custom_plans FROM pg_catalog.pg_prepared_statements \
         ORDER BY statement",
    )
    .await;
    listed
        .into_iter()
        .map(|row| {
            let count = |index: usize| row[index].parse().expect("a count");
            (row[0].clone(), count(1), count(2))
        })
        .collect()
}

/// `value` as a literal of SQL.
pub(in crate::destination::session) fn literal(value: &SqlValue) -> String {
    match value {
        SqlValue::Null => "NULL".to_owned(),
        SqlValue::Integer(integer) => integer.to_string(),
        SqlValue::Text(text) => format!("'{}'", text.replace('\'', "''")),
        SqlValue::Blob(blob) => {
            let hex = blob.iter().fold(String::new(), |mut hex, byte| {
                write!(hex, "{byte:02x}").expect("a string takes what is written");
                hex
            });
            format!("'\\x{hex}'::bytea")
        }
    }
}

/// The nodes of the plan `client` makes of `statement`, prepared by SQL, under `mode` of
/// `plan_cache_mode`: each node's line of `EXPLAIN`, its scan, join or sort and the relation or
/// index it reads, with neither its conditions, which hold the values or their placeholders, nor
/// its costs.
async fn planned(client: &Client, statement: &Statement, mode: &str) -> Vec<String> {
    let values: Vec<String> = statement.params.iter().map(literal).collect();
    client
        .batch_execute(&format!(
            "DEALLOCATE ALL; SET plan_cache_mode = {mode}; PREPARE planned AS {}",
            statement.sql
        ))
        .await
        .expect("the statement is prepared");
    let execute = if values.is_empty() {
        "EXECUTE planned".to_owned()
    } else {
        format!("EXECUTE planned({})", values.join(", "))
    };
    let lines = rows(client, &format!("EXPLAIN (COSTS OFF) {execute}")).await;
    lines
        .into_iter()
        .filter_map(|row| row.into_iter().next())
        .filter(|line| {
            let node = line.trim_start();
            line == node || node.starts_with("->") || node.starts_with("InitPlan")
        })
        .collect()
}

/// A batch of `ids`.
fn ids(ids: &[i64]) -> RecordBatch {
    let column: ArrayRef = Arc::new(Int64Array::from(ids.to_vec()));
    RecordBatch::try_from_iter([("id", column)]).expect("a batch")
}

/// A session of the pipeline `planned` in `database` that created the table `t` and ran
/// [`CYCLES`] cycles of a flush and a commit of it, each commit with a state record.
async fn cycled(database: &Database) -> Opened<PostgresSession> {
    let destination = destination(database).await;
    let mut opened = destination
        .open(&context("planned"))
        .await
        .expect("an open");
    opened
        .session
        .apply_schema(&creates("t"))
        .await
        .expect("the table is created");
    let mut writer = opened
        .session
        .writer(&table("t", None))
        .await
        .expect("a table writer");
    let mut landed = opened.landed.as_ref().map(|receipt| receipt.key);
    for cycle in 1..=CYCLES {
        let first = i64::try_from(cycle).expect("a cycle") * 100;
        let batch: Vec<i64> = (first..first + 100).collect();
        writer
            .write(SegmentId(cycle), ids(&batch))
            .await
            .expect("the batch is taken");
        writer.flush().await.expect("the flush stages");
        let meta = CommitMeta {
            key: CommitKey {
                epoch: opened.epoch,
                seq: landed.map_or(1, |key| key.seq + 1),
            },
            after: landed,
            segments: SegmentSet::from_iter([SegmentId(cycle)]),
            abandoned: SegmentSet::new(),
            state_delta: vec![cursor(cycle)],
            finish_generations: Vec::new(),
            child_tables: Vec::new(),
            drop_tables: Vec::new(),
        };
        let receipt = opened.session.commit(&meta).await.expect("a commit");
        landed = Some(receipt.key);
    }
    opened
}

/// The state record of the cursor at `cycle`.
fn cursor(cycle: u64) -> StateChange {
    StateChange::Put(StateRecord {
        key: "cursor".to_owned(),
        value: Bytes::from(cycle.to_string()),
    })
}

/// Prints what the server chose for each statement `client`'s session keeps, `connection` named:
/// how many of each one's runs took a generic plan, and a custom one.
async fn chosen(connection: &str, client: &Client) {
    for (statement, generic, custom) in prepared_on(client).await {
        println!("{connection}: generic {generic}, custom {custom}: {statement}");
    }
}

/// Each statement `kept` holds that the server plans, with the values it was last bound with: all
/// but the utilities, `LOCK` and `COPY`, which name their table at each run.
fn planned_kept(kept: &Statements) -> Vec<Statement> {
    let bound = kept.bound().into_iter();
    let planned = bound.filter(|(sql, _)| !sql.starts_with("LOCK ") && !sql.starts_with("COPY "));
    planned
        .map(|(sql, params)| Statement { sql, params })
        .collect()
}

#[tokio::test]
async fn a_kept_statement_is_planned_alike_with_its_values_and_without() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let opened = cycled(&database).await;
    let session = &opened.session;
    let mut pooled = session
        .staging
        .get()
        .await
        .expect("the writer's connection");
    let (writing, writers) = pooled.split();
    chosen("session", &session.client).await;
    chosen("writer", writing).await;
    // Each connection holds only what it keeps: what is prepared for one use is closed after it,
    // and no lookup of a type the driver prepares for itself is there.
    let held = prepared_on(&session.client).await.len();
    assert_eq!(held, session.kept.count(), "the session's connection");
    assert_eq!(
        prepared_on(writing).await.len(),
        writers.count(),
        "the writer's"
    );
    let mut kept = planned_kept(&session.kept);
    kept.extend(planned_kept(writers));
    // Every class of statement a flush and a commit keep: the locks, the reads of the catalogs,
    // the fence row, what was staged, and the writes of the destination's own values.
    assert!(kept.len() >= 10, "{} kept statements", kept.len());
    let client = connect_server::connected(&database).await;
    let mut differing = Vec::new();
    for statement in kept {
        let generic = planned(&client, &statement, "force_generic_plan").await;
        let custom = planned(&client, &statement, "force_custom_plan").await;
        println!(
            "{}\n  generic {generic:?}\n  custom  {custom:?}",
            statement.sql
        );
        if generic != custom {
            differing.push((statement.sql, generic, custom));
        }
    }
    assert!(differing.is_empty(), "{differing:#?}");
}
