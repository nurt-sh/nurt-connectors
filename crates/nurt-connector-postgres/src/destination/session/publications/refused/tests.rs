use std::time::UNIX_EPOCH;

use nurt_connector::sqlgen::SqlPlanner;
use nurt_connector::{CommitKey, Epoch, PipelineId, Receipt, SegmentId, SegmentSet, StateChange};

use super::super::super::names::{EPOCHS, SEGMENTS, STATE};
use super::{Change, Changed, changed_by};
use crate::destination::dialect::Postgres;

/// The table `sql` changes and how, as [`changed_by`] reads it.
fn read(sql: &str) -> Option<(String, Change)> {
    changed_by(Postgres::default(), sql)
}

/// `table` and `change`, as [`changed_by`] answers them.
fn made(table: &str, change: Change) -> (String, Change) {
    (table.to_owned(), change)
}

#[test]
fn a_statement_s_change_is_read_from_how_it_begins() {
    let delete = Change::Delete;
    let update = Change::Update;
    for (sql, change) in [
        (
            "DELETE FROM \"t\" WHERE \"t\".\"id\" IN (SELECT 1)",
            made("t", delete),
        ),
        ("DELETE FROM \"t\"", made("t", delete)),
        (
            "DELETE FROM _nurt_segments WHERE pipeline = $1",
            made("_nurt_segments", delete),
        ),
        (
            "UPDATE \"t\" SET \"valid_to\" = (SELECT 1)",
            made("t", update),
        ),
        (
            "UPDATE _nurt_epochs SET epoch = epoch + 1",
            made("_nurt_epochs", update),
        ),
        // A name as Postgres quotes it, with a quote, a space and capitals in it.
        (
            "DELETE FROM \"a \"\"b\"\" C\" WHERE true",
            made("a \"b\" C", delete),
        ),
        (
            "INSERT INTO _nurt_tables (pipeline, path, name) VALUES ($1, $2, $3) \
             ON CONFLICT (pipeline, path) DO UPDATE SET name = excluded.name",
            made("_nurt_tables", update),
        ),
    ] {
        assert_eq!(read(sql), Some(change), "{sql}");
    }
}

#[test]
fn a_statement_that_deletes_and_updates_nothing_reads_as_none() {
    for sql in [
        // An insert, as a user's trigger refuses, though it reads the staging table.
        "INSERT INTO \"t\" SELECT * FROM \"_nurt_staging__t\"",
        // An insert that a conflict leaves as it is.
        "INSERT INTO _nurt_owners (name, pipeline) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING",
        // A column whose name holds the words of an update.
        "INSERT INTO \"t\" (\"a ON CONFLICT (\", \") DO UPDATE SET \") SELECT 1, 2",
        // A name that does not end where the statement's next word starts, or a quote not closed.
        "DELETE FROM \"t\"x",
        "DELETE FROM \"t",
        "SELECT 1 FROM \"t\" FOR UPDATE",
        "ANALYZE \"_nurt_staging__t\"",
    ] {
        assert_eq!(read(sql), None, "{sql}");
    }
}

#[test]
fn a_change_is_told_only_where_the_transaction_noted_it() {
    let mut changed = Changed::default();
    changed.note("t", Change::Delete);
    assert!(changed.holds(&("t".to_owned(), Change::Delete)));
    assert!(!changed.holds(&("t".to_owned(), Change::Update)));
    assert!(!changed.holds(&("t2".to_owned(), Change::Delete)));
}

#[test]
fn what_a_commit_and_an_open_change_in_the_catalog_is_read_from_their_statements() {
    let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
    let pipeline = PipelineId::parse("p").expect("a pipeline");
    let epoch = Epoch(2);
    let mut segments = SegmentSet::new();
    segments.insert(SegmentId(1));
    let receipt = Receipt {
        key: CommitKey { epoch, seq: 1 },
        committed_at: UNIX_EPOCH,
        rows: 0,
        bytes: 0,
    };
    let forget = planner
        .forget(&pipeline, epoch, &segments)
        .expect("a statement");
    let mut statements = vec![
        (forget, Some(made(SEGMENTS, Change::Delete))),
        (
            planner.land(&pipeline, &receipt),
            Some(made(EPOCHS, Change::Update)),
        ),
    ];
    let deleted = [StateChange::Delete("k".to_owned())];
    for statement in planner.state_changes(&pipeline, &deleted) {
        statements.push((statement, Some(made(STATE, Change::Delete))));
    }
    // An open writes its fence row where it is missing, which a conflict leaves, then updates it.
    let opened = planner.open(&pipeline);
    let reads = [None, Some(made(EPOCHS, Change::Update))];
    assert_eq!(opened.len(), reads.len());
    statements.extend(opened.into_iter().zip(reads));
    for (statement, change) in statements {
        assert_eq!(read(&statement.sql), change, "{}", statement.sql);
    }
}
