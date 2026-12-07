//! A commit's publish on a server: planned from what the planner knows of the rows it publishes.

use std::sync::Arc;
use std::time::Duration;

use connectors_testkit::{Database, Postgres as Server};
use nurt_connector::arrow_array::{
    ArrayRef, BinaryArray, Int8Array, Int64Array, RecordBatch, StringArray,
};
use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{Clear, SqlPlanner, Statement};
use nurt_connector::{
    ChangeColumns, ChangeOp, CommitKey, CommitMeta, Deletion, Field, MergeKey, Opened, PipelineId,
    SchemaVersion, SegmentId, SegmentSet, TablePath,
};
use tokio::time;
use tokio_postgres::IsolationLevel;

use super::super::super::PostgresSession;
use super::super::super::owners::owned;
use super::super::super::tests::plans::literal;
use super::super::super::tests::{context, destination};
use super::super::{analyses, read, staged_segment};
use crate::connect::Statements;
use crate::connect::tests::server as connect_server;
use crate::destination::database::{Tx, columns, integer, query, run, text};
use crate::destination::dialect::Postgres;

/// The rows the table holds before the merge: enough that, taking the staged rows for one, the
/// planner reads the staging whole for each row the merge replaces, as Postgres 15 and 19 do from
/// about 50,000.
const HELD: i64 = 100_000;

/// The rows the merge stages, a tenth of them of keys the table holds.
const STAGED: i64 = 2_000;

/// The pipeline the tests commit for.
const PIPELINE: &str = "analyzing";

/// The staging table of the tests' table, `t`.
const STAGING: &str = "_nurt_staging__t";

/// The table `t`, merged by `id` in the order of `seq`.
fn merged() -> TableRef {
    TableRef {
        path: TablePath::new(["t"]).expect("a table path"),
        name: "t".into(),
        version: SchemaVersion(1),
        generation: None,
        merge: Some(MergeKey {
            columns: vec!["id".into()],
            seq: "seq".into(),
            root: None,
            changes: None,
            history: None,
        }),
    }
}

/// A row of each of `ids`, named `name`, sequenced by `round` then its id.
fn rows(ids: &[i64], name: &str, round: u8) -> RecordBatch {
    let seq = |id: &i64| {
        let mut seq = [0; 16];
        seq[0] = round;
        seq[8..].copy_from_slice(&id.to_be_bytes());
        seq
    };
    let columns: [(&str, ArrayRef); 3] = [
        ("id", Arc::new(Int64Array::from(ids.to_vec()))),
        (
            "name",
            Arc::new(StringArray::from_iter_values(ids.iter().map(|_| name))),
        ),
        (
            "seq",
            Arc::new(BinaryArray::from_iter_values(ids.iter().map(seq))),
        ),
    ];
    RecordBatch::try_from_iter(columns).expect("a batch")
}

/// Stages `batch` in `segment` of `table`, through a table writer of `session`'s.
async fn stage(session: &mut PostgresSession, table: &TableRef, segment: u64, batch: RecordBatch) {
    let mut writer = session.writer(table).await.expect("a table writer");
    writer
        .write(SegmentId(segment), batch)
        .await
        .expect("the batch is taken");
    writer.flush().await.expect("the rows are staged");
}

/// The commit of `segments` at `key`, after `after`.
fn commit(key: CommitKey, after: Option<CommitKey>, segments: &SegmentSet) -> CommitMeta {
    CommitMeta {
        key,
        after,
        segments: segments.clone(),
        abandoned: SegmentSet::new(),
        state_delta: Vec::new(),
        finish_generations: Vec::new(),
        child_tables: Vec::new(),
        drop_tables: Vec::new(),
    }
}

/// The statistics the database keeps of `table`'s columns.
async fn statistics(database: &Database, table: &str) -> i64 {
    database
        .admin()
        .await
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_statistic \
             WHERE starelid = pg_catalog.to_regclass($1::pg_catalog.text)",
            &[&format!("\"{table}\"")],
        )
        .await
        .expect("the statistics are counted")
        .get(0)
}

/// Whether `plan`, the lines `EXPLAIN` printed, holds a nested loop whose inner side scans `table`
/// sequentially, itself or materialized: one that reads the table whole for each row of its outer
/// side.
fn rescans(plan: &[String], table: &str) -> bool {
    // Each node with the column its arrow starts at; the root's is none, and a line of a node's
    // properties is no node.
    let nodes: Vec<(usize, &str)> = plan
        .iter()
        .filter_map(|line| match line.find("->  ") {
            Some(at) => Some((at + 1, &line[at + 4..])),
            None if !line.starts_with(' ') => Some((0, line.as_str())),
            None => None,
        })
        .collect();
    let nodes = &nodes;
    let below = |at: usize| {
        let depth = nodes[at].0;
        (at + 1..nodes.len()).take_while(move |&next| nodes[next].0 > depth)
    };
    let scan = format!("Seq Scan on {table} ");
    nodes.iter().enumerate().any(|(at, (_, node))| {
        if !node.starts_with("Nested Loop") {
            return false;
        }
        let Some(first) = below(at).next() else {
            return false;
        };
        let children: Vec<usize> = below(at)
            .filter(|&child| nodes[child].0 == nodes[first].0)
            .collect();
        children.get(1).is_some_and(|&inner| {
            [inner]
                .into_iter()
                .chain(below(inner))
                .any(|scanned| format!("{} ", nodes[scanned].1).starts_with(&scan))
        })
    })
}

#[test]
fn a_nested_loop_reading_a_table_whole_for_each_row_is_found() {
    let lines = |plan: &str| -> Vec<String> { plan.lines().map(str::to_owned).collect() };
    let quadratic = lines(
        "Delete on t\n  ->  Nested Loop Semi Join\n        Join Filter: (t.id = _nurt_s.id)\n        \
         ->  Nested Loop\n              ->  Seq Scan on s _nurt_s_1\n              ->  Index Scan \
         using k on t\n        ->  Materialize\n              ->  Seq Scan on s _nurt_s",
    );
    assert!(rescans(&quadratic, "s"));
    // The same loop over the other table, or over an index of this one, reads it once a key.
    assert!(!rescans(&quadratic, "t"));
    let indexed = lines(
        "Delete on t\n  ->  Nested Loop Semi Join\n        ->  Seq Scan on s\n        ->  Index Scan \
         using k on s _nurt_s",
    );
    assert!(!rescans(&indexed, "s"));
    let hashed = lines(
        "Delete on t\n  ->  Hash Semi Join\n        ->  Seq Scan on t\n        ->  Hash\n              \
         ->  Seq Scan on s",
    );
    assert!(!rescans(&hashed, "s"));
    let direct = lines("Nested Loop\n  ->  Seq Scan on t\n  ->  Seq Scan on s");
    assert!(rescans(&direct, "s"));
    assert!(!rescans(&lines("Nested Loop\n  ->  Seq Scan on s"), "s"));
    assert!(!rescans(&lines("Nested Loop"), "s"));
}

/// Creates `table`, of an id, a name and a sequence, in `session`, and readies its staging, which
/// autovacuum then leaves alone, as it does the table: what the planner knows of them is what the
/// test and the destination leave.
async fn created(database: &Database, session: &mut PostgresSession, table: &TableRef) {
    let fields = vec![
        Field::new("id", LogicalType::Int64, false),
        Field::new("name", LogicalType::Utf8, true),
        Field::new("seq", LogicalType::Binary, false),
    ];
    let create = TableChange::Create {
        table: table.clone(),
        schema: TableSchema::new(fields).expect("a schema"),
    };
    session
        .apply_schema(&create)
        .await
        .expect("the table is created");
    drop(session.writer(table).await.expect("a table writer"));
    database
        .admin()
        .await
        .batch_execute(&format!(
            "ALTER TABLE t SET (autovacuum_enabled = off); \
             ALTER TABLE \"{STAGING}\" SET (autovacuum_enabled = off)"
        ))
        .await
        .expect("autovacuum is off for the tables");
}

/// The lines `EXPLAIN` prints of the first statement of the merge `opened` would commit of
/// `segments`, planned as the commit plans it, after what the commit does before it: prepared
/// before the staging is analyzed, as the commit's flights prepare it, then planned as it runs;
/// and, beside it, planned as it is sent once the staging is analyzed.
async fn explained(
    database: &Database,
    opened: &Opened<PostgresSession>,
    segments: &SegmentSet,
) -> [Vec<String>; 2] {
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    let pipeline = PipelineId::parse(PIPELINE).expect("a pipeline id");
    let mut client = connect_server::connected(database).await;
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    let listed = planner
        .staged(&pipeline, opened.epoch, segments)
        .expect("a query");
    let staged: Vec<_> = query(&tx, &listed)
        .await
        .expect("the staged segments")
        .iter()
        .map(|row| staged_segment(row).expect("a staged segment").0)
        .collect();
    let reads = read(&tx, &planner, &staged).await.expect("the reads");
    let merging = staged.iter().map(|staged| staged.name.clone()).collect();
    let analyses =
        analyses(&tx, &planner, &pipeline, (&merging, &staged), &reads).expect("the analyses");
    let owner = owned(&tx, &planner, &pipeline, "t")
        .await
        .expect("the pipeline's table");
    let mut tables = Vec::new();
    for table in ["t", STAGING] {
        tables.push(
            columns(&tx, planner.dialect(), table)
                .await
                .expect("the columns"),
        );
    }
    let noted = opened.session.written.of(segments);
    let names: Vec<&str> = noted[&("t".to_owned(), None)]
        .iter()
        .map(String::as_str)
        .collect();
    let tables = [tables[0].as_slice(), tables[1].as_slice()];
    let plan = planner
        .publish(&owner, &staged[0], tables, &names, opened.epoch, segments)
        .expect("a plan")
        .statements;
    let prepare = format!("PREPARE planned AS {}", plan[0].sql);
    for sql in [prepare].into_iter().chain(analyses) {
        let ran = tx.transaction().batch_execute(&sql).await;
        ran.expect("the merge is prepared, then its staging analyzed");
    }
    let values: Vec<String> = plan[0].params.iter().map(literal).collect();
    let prepared = Statement {
        sql: format!("EXPLAIN (COSTS OFF) EXECUTE planned({})", values.join(", ")),
        params: Vec::new(),
    };
    let sent = Statement {
        sql: format!("EXPLAIN (COSTS OFF) {}", plan[0].sql),
        params: plan[0].params.clone(),
    };
    let explained = [lines(&tx, &prepared).await, lines(&tx, &sent).await];
    tx.rollback().await.expect("the transaction rolls back");
    explained
}

/// The lines `explain` answers in `tx`.
async fn lines(tx: &Tx<'_>, explain: &Statement) -> Vec<String> {
    query(tx, explain)
        .await
        .expect("the plan is explained")
        .iter()
        .map(|row| text(&row[0]).expect("a line"))
        .collect()
}

#[tokio::test]
async fn a_merge_is_planned_from_the_rows_its_commit_staged() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let table = merged();
    let mut opened = destination.open(&context(PIPELINE)).await.expect("an open");
    created(&database, &mut opened.session, &table).await;
    // What a bulk load leaves: the table loaded from empty and never analyzed, its staging empty.
    let admin = database.admin().await;
    admin
        .batch_execute(&format!(
            "INSERT INTO t (id, name, seq) SELECT i, 'a', \
             decode(lpad(to_hex(i), 32, '0'), 'hex') FROM generate_series(0, {}) AS i",
            HELD - 1
        ))
        .await
        .expect("the table is loaded");
    admin
        .batch_execute(&format!("VACUUM \"{STAGING}\""))
        .await
        .expect("the staging is vacuumed");
    let ids: Vec<i64> = (0..STAGED / 10)
        .chain(HELD..HELD + STAGED - STAGED / 10)
        .collect();
    stage(&mut opened.session, &table, 1, rows(&ids, "b", 1)).await;
    let segments = SegmentSet::from_iter([SegmentId(1)]);

    let [plan, sent] = explained(&database, &opened, &segments).await;
    assert!(
        !rescans(&plan, STAGING),
        "the merge reads its staging whole for each row it replaces:\n{}",
        plan.join("\n")
    );
    // Prepared before the analysis, it is planned with the analysis's statistics all the same.
    assert_eq!(plan, sent);
    // The commit takes the statistics itself, and they stay with the staging.
    assert_eq!(statistics(&database, STAGING).await, 0);
    let key = CommitKey {
        epoch: opened.epoch,
        seq: 1,
    };
    opened
        .session
        .commit(&commit(key, None, &segments))
        .await
        .expect("the merge lands");
    assert!(statistics(&database, STAGING).await > 0);
    let counted = admin
        .query_one(
            "SELECT count(*), count(*) FILTER (WHERE name = 'b') FROM t",
            &[],
        )
        .await
        .expect("the table is counted");
    let counts: (i64, i64) = (counted.get(0), counted.get(1));
    assert_eq!(counts, (HELD + STAGED - STAGED / 10, STAGED));
}

#[tokio::test]
async fn an_append_is_published_without_its_staging_analyzed() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let table = TableRef {
        merge: None,
        ..merged()
    };
    let mut opened = destination.open(&context(PIPELINE)).await.expect("an open");
    created(&database, &mut opened.session, &table).await;
    let ids: Vec<i64> = (0..STAGED).collect();
    stage(&mut opened.session, &table, 1, rows(&ids, "a", 1)).await;
    let segments = SegmentSet::from_iter([SegmentId(1)]);
    let key = CommitKey {
        epoch: opened.epoch,
        seq: 1,
    };
    let receipt = opened
        .session
        .commit(&commit(key, None, &segments))
        .await
        .expect("the append lands");
    assert_eq!(receipt.rows, u64::try_from(STAGED).expect("a count"));
    assert_eq!(statistics(&database, STAGING).await, 0);
}

#[tokio::test]
async fn a_change_stream_is_published_with_its_staging_analyzed() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut table = merged();
    if let Some(key) = &mut table.merge {
        key.changes = Some(ChangeColumns {
            op: "op".into(),
            unchanged: None,
            deletion: Deletion::Hard,
        });
    }
    let mut opened = destination.open(&context(PIPELINE)).await.expect("an open");
    created(&database, &mut opened.session, &table).await;
    let ids: Vec<i64> = (0..STAGED).collect();
    let inserted = rows(&ids, "a", 1);
    let names = inserted
        .schema_ref()
        .fields()
        .iter()
        .map(|field| field.name().clone());
    let mut columns: Vec<(String, ArrayRef)> = names.zip(inserted.columns().to_vec()).collect();
    let inserts = Int8Array::from_value(ChangeOp::Insert.code(), ids.len());
    columns.push(("op".to_owned(), Arc::new(inserts)));
    let changes = RecordBatch::try_from_iter(columns).expect("a batch");
    stage(&mut opened.session, &table, 1, changes).await;
    let key = CommitKey {
        epoch: opened.epoch,
        seq: 1,
    };
    let segments = SegmentSet::from_iter([SegmentId(1)]);
    opened
        .session
        .commit(&commit(key, None, &segments))
        .await
        .expect("the changes land");
    assert!(statistics(&database, STAGING).await > 0);
    let held: i64 = database
        .admin()
        .await
        .query_one("SELECT count(*) FROM t", &[])
        .await
        .expect("the table is counted")
        .get(0);
    assert_eq!(held, STAGED);
}

/// The first commit of `opened`'s session, of segment 1, as it answers within a minute.
async fn first_commit(opened: &mut Opened<PostgresSession>) -> Result<Receipt> {
    let key = CommitKey {
        epoch: opened.epoch,
        seq: 1,
    };
    let segments = SegmentSet::from_iter([SegmentId(1)]);
    let meta = commit(key, None, &segments);
    time::timeout(Duration::from_secs(60), opened.session.commit(&meta))
        .await
        .expect("the commit answers without waiting for a lock")
}

/// The clear the commit of `segments` of `t` by `opened`'s session would plan, in `tx`.
async fn clear_of(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    opened: &Opened<PostgresSession>,
    segments: &SegmentSet,
) -> Clear {
    let pipeline = PipelineId::parse(PIPELINE).expect("a pipeline id");
    let listed = planner
        .staged(&pipeline, opened.epoch, segments)
        .expect("a query");
    let staged: Vec<_> = query(tx, &listed)
        .await
        .expect("the staged segments")
        .iter()
        .map(|row| staged_segment(row).expect("a staged segment").0)
        .collect();
    let owner = owned(tx, planner, &pipeline, "t")
        .await
        .expect("the pipeline's table");
    let sets = [segments, &SegmentSet::new()];
    planner
        .clear(&owner, &staged, opened.epoch, sets)
        .expect("a clear")
}

/// What `deciding`, one of a clear's reads, answers in `tx`.
async fn answered(tx: &Tx<'_>, deciding: &Statement) -> i64 {
    let rows = query(tx, deciding).await.expect("the read answers");
    integer(&rows[0][0]).expect("an integer")
}

/// What a clear of segment 1 of `t`, staged by `opened`'s session, comes to at `isolation`,
/// where a flush of segment 2 commits once the clear's transaction took its first snapshot and
/// before it takes the lock: the rows of segment 2 its staging holds after.
async fn cleared_beside_a_flush(
    database: &Database,
    opened: &mut Opened<PostgresSession>,
    table: &TableRef,
    isolation: IsolationLevel,
) -> i64 {
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    let mut client = connect_server::connected(database).await;
    let kept = Statements::default();
    let transaction = client.build_transaction().isolation_level(isolation);
    let transaction = transaction.start().await.expect("a transaction");
    let tx = Tx::new(transaction, &kept);
    let segments = SegmentSet::from_iter([SegmentId(1)]);
    // The clear's first read takes the transaction's snapshot at `REPEATABLE READ`.
    let clear = clear_of(&tx, &planner, opened, &segments).await;
    assert_eq!(answered(&tx, &clear.others).await, 0);
    stage(&mut opened.session, table, 2, rows(&[50, 51], "later", 2)).await;
    let lock = clear.lock.as_ref().expect("a lock");
    run(&tx, lock).await.expect("the lock is granted");
    if clear
        .empties(answered(&tx, &clear.deciding).await)
        .expect("an answer")
    {
        run(&tx, clear.empty.as_ref().expect("an emptying"))
            .await
            .expect("the staging is emptied");
    }
    tx.commit().await.expect("the clear commits");
    let later = format!("SELECT count(*) FROM \"{STAGING}\" WHERE \"_nurt_segment\" = 2");
    database
        .admin()
        .await
        .query_one(&later, &[])
        .await
        .expect("the staging is counted")
        .get(0)
}

#[tokio::test]
async fn at_repeatable_read_a_clear_would_empty_a_flush_that_committed_after_its_first_read() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let table = TableRef {
        merge: None,
        ..merged()
    };
    for (isolation, kept) in [
        (IsolationLevel::ReadCommitted, 2),
        (IsolationLevel::RepeatableRead, 0),
    ] {
        let database = server.database().await;
        let destination = destination(&database).await;
        let mut opened = destination.open(&context(PIPELINE)).await.expect("an open");
        created(&database, &mut opened.session, &table).await;
        stage(&mut opened.session, &table, 1, rows(&[1, 2], "first", 1)).await;
        let held = cleared_beside_a_flush(&database, &mut opened, &table, isolation).await;
        // At `READ COMMITTED` the read under the lock sees the flush's record and empties
        // nothing; at `REPEATABLE READ` its snapshot predates the flush, so it empties the
        // flush's rows, whose record stands for a commit that would lose them.
        assert_eq!(held, kept, "{isolation:?}");
    }
}

#[tokio::test]
async fn an_appends_deciding_read_finds_a_flush_of_its_own_segment_that_landed_after_its_read() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let table = TableRef {
        merge: None,
        ..merged()
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let mut opened = destination.open(&context(PIPELINE)).await.expect("an open");
    created(&database, &mut opened.session, &table).await;
    stage(&mut opened.session, &table, 1, rows(&[1, 2], "first", 1)).await;
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    let mut client = connect_server::connected(&database).await;
    let kept = Statements::default();
    let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
    let segments = SegmentSet::from_iter([SegmentId(1)]);
    let clear = clear_of(&tx, &planner, &opened, &segments).await;
    assert_eq!(answered(&tx, &clear.others).await, 0);
    // A flush of the commit's own segment lands once the commit has read its records: the
    // catalog records no other segment, and the records of the commit's name more rows.
    stage(&mut opened.session, &table, 1, rows(&[3, 4], "late", 1)).await;
    let lock = clear.lock.as_ref().expect("a lock");
    run(&tx, lock).await.expect("the lock is granted");
    // Whether another segment is recorded, read again, would empty the late rows unchecked.
    assert_eq!(answered(&tx, &clear.others).await, 0);
    let decided = answered(&tx, &clear.deciding).await;
    assert_eq!(decided, 1, "the read under the lock deletes");
    assert!(!clear.empties(decided).expect("an answer"));
    // The delete removes the late rows too, which the commit did not read: refused.
    let [removal] = &clear.delete[..] else {
        panic!(
            "one delete, of the table's one generation: {:?}",
            clear.delete
        );
    };
    let removed = run(&tx, &removal.statement).await.expect("the delete runs");
    assert_eq!(removed, 4);
    let refused = clear.removed(removal, removed).expect_err("refused");
    assert_eq!(refused.kind(), ConnectorErrorKind::Internal, "{refused}");
    tx.rollback().await.expect("the clear rolls back");
}

/// The lines `EXPLAIN ANALYZE` prints of `deciding` in `tx`, run without timing.
async fn analyzed(tx: &Tx<'_>, deciding: &Statement) -> Vec<String> {
    let explain = Statement {
        sql: format!(
            "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) {}",
            deciding.sql
        ),
        params: deciding.params.clone(),
    };
    lines(tx, &explain).await
}

#[tokio::test]
async fn a_keyed_staging_is_counted_under_its_lock_only_where_no_other_segment_is_recorded() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let table = merged();
    for ahead in [false, true] {
        let database = server.database().await;
        let destination = destination(&database).await;
        let mut opened = destination.open(&context(PIPELINE)).await.expect("an open");
        created(&database, &mut opened.session, &table).await;
        stage(&mut opened.session, &table, 1, rows(&[1, 2], "first", 1)).await;
        if ahead {
            stage(&mut opened.session, &table, 2, rows(&[3], "later", 2)).await;
        }
        let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
        let mut client = connect_server::connected(&database).await;
        let kept = Statements::default();
        let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
        let segments = SegmentSet::from_iter([SegmentId(1)]);
        let clear = clear_of(&tx, &planner, &opened, &segments).await;
        let plan = analyzed(&tx, &clear.deciding).await;
        let scan = format!("Seq Scan on {STAGING} ");
        let node = |line: &&String| line.trim_start_matches([' ', '-', '>']).starts_with(&scan);
        let scans: Vec<&String> = plan.iter().filter(node).collect();
        assert_eq!(scans.len(), 1, "{}", plan.join("\n"));
        let never = scans[0].contains("never executed");
        assert_eq!(never, ahead, "ahead: {ahead}\n{}", plan.join("\n"));
        tx.rollback().await.expect("the transaction rolls back");
    }
}

#[tokio::test]
async fn a_merge_whose_staging_was_dropped_is_refused_as_unstaged() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let table = merged();
    let mut opened = destination.open(&context(PIPELINE)).await.expect("an open");
    created(&database, &mut opened.session, &table).await;
    stage(&mut opened.session, &table, 1, rows(&[1, 2], "a", 1)).await;
    database
        .admin()
        .await
        .batch_execute(&format!("DROP TABLE \"{STAGING}\""))
        .await
        .expect("the staging is dropped");
    let error = first_commit(&mut opened)
        .await
        .expect_err("the merge has no staging to publish from");
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some("column_unstaged"), "{error}");
}

#[tokio::test]
async fn a_commit_analyzes_no_staging_of_another_pipelines_table() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let destination = destination(&database).await;
    let table = merged();
    let mut opened = destination.open(&context(PIPELINE)).await.expect("an open");
    created(&database, &mut opened.session, &table).await;
    stage(&mut opened.session, &table, 1, rows(&[1, 2], "a", 1)).await;
    let admin = database.admin().await;
    admin
        .batch_execute("UPDATE _nurt_owners SET pipeline = 'other' WHERE name = 't'")
        .await
        .expect("the table changes hands");
    // A lock `ANALYZE` waits for, as a `VACUUM` of the staging holds.
    let holder = database.admin().await;
    holder
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE \"{STAGING}\" IN SHARE UPDATE EXCLUSIVE MODE"
        ))
        .await
        .expect("the staging is locked");
    let error = first_commit(&mut opened)
        .await
        .expect_err("the table is another pipeline's");
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("table_owned"), "{error}");
    assert_eq!(statistics(&database, STAGING).await, 0);
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("the lock is released");
}
