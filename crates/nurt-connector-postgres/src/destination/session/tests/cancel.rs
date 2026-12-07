//! A flush, a commit and an open dropped at each point they wait, as a `select!` or a timeout
//! drops them: the writer and the session go on as their contracts say, nothing a dropped call
//! prepared is left on the server for good, and an open dropped as it gave tables their identity
//! leaves the next to give it.
//!
//! Each is cut by the engine's `nurt_testkit::cancel::at_every_wait`, which runs every cut on a
//! runtime of its own whose clock is real, since each wait is for the server, off that runtime.
//! So the tests that use it are plain tests, the server reached before on a runtime that has
//! ended, and each run's session and connections made in the run.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use connectors_testkit::{Database, Postgres as Server, Proxy};
use nurt_connector::arrow_array::{ArrayRef, Int64Array, RecordBatch};
use nurt_connector::prelude::*;
use nurt_connector::{
    CommitKey, CommitMeta, Epoch, SegmentId, SegmentSet, StateChange, StateRecord,
};
use nurt_testkit::cancel::{Ended, at_every_wait};
use tokio::time;
use tokio_postgres::{Client, SimpleQueryMessage};

use super::super::commit::EMPTIES_FROM;
use super::super::{PostgresSession, PostgresWriter};
use super::{connected, context, count, creates, destination, plain, table};
use crate::destination::PostgresDestination;

/// The rows of each batch.
const ROWS: i64 = 100;

/// How long one run of a call cut, from making its session to the end of its check, may take.
const RUN: Duration = Duration::from_mins(1);

/// The testkit's shared server, reached on a runtime of its own that has ended before the
/// harness, which refuses to run within one, builds its runs'; none where none can run.
fn shared() -> Option<&'static Server> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a current-thread runtime builds")
        .block_on(Server::shared())
}

/// A batch of [`ROWS`] ids from `first`.
fn ids(first: i64) -> RecordBatch {
    many(first, ROWS)
}

/// A batch of `rows` ids from `first`.
fn many(first: i64, rows: i64) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(first..first + rows));
    RecordBatch::try_from_iter([("id", ids)]).expect("a batch")
}

/// The commit of `segment`, after `landed`, with the state record of the cursor at `segment`.
fn commit_of(epoch: Epoch, landed: Option<CommitKey>, segment: u64) -> CommitMeta {
    CommitMeta {
        key: CommitKey {
            epoch,
            seq: landed.map_or(1, |key| key.seq + 1),
        },
        after: landed,
        segments: SegmentSet::from_iter([SegmentId(segment)]),
        abandoned: SegmentSet::new(),
        state_delta: vec![StateChange::Put(StateRecord {
            key: "cursor".to_owned(),
            value: Bytes::from(segment.to_string()),
        })],
        finish_generations: Vec::new(),
        child_tables: Vec::new(),
        drop_tables: Vec::new(),
    }
}

/// How many statements the server holds prepared for `client`'s session, asked by a simple
/// query, which prepares none.
async fn prepared_on(client: &Client) -> usize {
    let answer = client
        .simple_query("SELECT count(*) FROM pg_catalog.pg_prepared_statements")
        .await
        .expect("the prepared statements are counted");
    let counted = answer.iter().find_map(|message| match message {
        SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
        _ => None,
    });
    counted.expect("a count").parse().expect("a number")
}

/// A session of `destination`, of the pipeline `cancelled`, that created `t`, staged and committed
/// its first batch, which leaves its connection keeping a commit's statements, then staged its
/// second, of `second` rows: the session, its table writer, and the second commit.
async fn committing(destination: &PostgresDestination, second: i64) -> Committing {
    let mut opened = destination
        .open(&context("cancelled"))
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
    writer.write(SegmentId(1), ids(0)).await.expect("a batch");
    writer.flush().await.expect("the first flush stages");
    let first = commit_of(opened.epoch, None, 1);
    let receipt = opened.session.commit(&first).await.expect("a commit");
    writer
        .write(SegmentId(2), many(ROWS, second))
        .await
        .expect("a batch");
    writer.flush().await.expect("the second flush stages");
    let rows = ROWS + second;
    let second = commit_of(opened.epoch, Some(receipt.key), 2);
    Committing {
        session: opened.session,
        writer,
        second,
        rows,
    }
}

/// A session that committed its first batch and staged its second.
struct Committing {
    session: PostgresSession,
    writer: PostgresWriter,
    /// The commit of the second batch.
    second: CommitMeta,
    /// The rows of both batches.
    rows: i64,
}

/// What a commit, dropped where it was, leaves its session to do: the commit lands when it is
/// sent again, or answers that it landed, and the session's connection holds the statements it
/// keeps and nothing more.
async fn committed(
    database: &Database,
    committing: &mut Committing,
    ended: Ended<Result<Receipt>>,
) {
    let Committing {
        session,
        second,
        rows: staged,
        ..
    } = committing;
    match ended {
        Ended::Returned(landed) => drop(landed.expect("the commit lands")),
        Ended::Cancelled { at } => {
            let landed = session.commit(second).await;
            landed.unwrap_or_else(|error| panic!("cut at wait {at}, the commit again: {error}"));
        }
    }
    let rows = count(database, "SELECT count(*) FROM t").await;
    assert_eq!(rows, *staged, "each row once");
    let left = count(database, "SELECT count(*) FROM \"_nurt_staging__t\"").await;
    assert_eq!(left, 0, "nothing left staged");
    let state = count(
        database,
        "SELECT count(*) FROM _nurt_state WHERE key = 'cursor' AND value = '\\x32'",
    )
    .await;
    assert_eq!(state, 1, "the second commit's state");
    assert_eq!(
        prepared_on(&session.client).await,
        session.kept.count(),
        "statements left on the server"
    );
}

/// Cuts the second commit of a session that staged `second` rows for it at each wait, and checks
/// what the cut commit leaves; returns how many waits it cut at.
fn cut_at_every_wait(server: &'static Server, second: i64) -> usize {
    at_every_wait(
        RUN,
        async || {
            let database = server.database().await;
            let destination = destination(&database).await;
            let committing = committing(&destination, second).await;
            (database, committing)
        },
        async |(_, committing)| committing.session.commit(&committing.second).await,
        async |(database, committing), ended| committed(database, committing, ended).await,
    )
}

#[test]
fn a_commit_dropped_at_any_wait_lands_when_sent_again() {
    let Some(server) = shared() else {
        return;
    };
    let points = cut_at_every_wait(server, ROWS);
    println!("a commit was cut at each of {points} waits");
}

#[test]
fn an_emptying_commit_dropped_at_any_wait_lands_when_sent_again() {
    let Some(server) = shared() else {
        return;
    };
    // As many rows as a staging alone in a commit must hold to be emptied.
    let rows = i64::try_from(EMPTIES_FROM).expect("a count");
    let points = cut_at_every_wait(server, rows);
    println!("an emptying commit was cut at each of {points} waits");
}

/// What a flush, dropped where it was, leaves its table writer to do: it stages its batch when it
/// flushes again, or, where its `COMMIT` went unanswered, refuses to; either way each row is
/// staged at most once.
async fn flushed(
    database: &Database,
    committing: &mut Committing,
    ended: Ended<Result<WriteStats>>,
) {
    let staged = || count(database, "SELECT count(*) FROM \"_nurt_staging__t\"");
    match ended {
        Ended::Returned(stats) => drop(stats.expect("the flush stages")),
        Ended::Cancelled { at } => match committing.writer.flush().await {
            Ok(_) => {}
            Err(error) => {
                // A flush dropped inside its `COMMIT` cannot tell whether it staged.
                assert_eq!(
                    error.kind(),
                    ConnectorErrorKind::Transient,
                    "cut at {at}: {error}"
                );
                assert!(
                    error.to_string().contains("no answer"),
                    "cut at {at}: {error}"
                );
                let rows = staged().await;
                assert!(rows == 0 || rows == ROWS, "cut at {at}: {rows} rows staged");
                return;
            }
        },
    }
    // The batches before it were published, which left their staging.
    assert_eq!(staged().await, ROWS, "each row staged once");
}

#[test]
fn a_flush_dropped_at_any_wait_stages_its_rows_once() {
    let Some(server) = shared() else {
        return;
    };
    let points = at_every_wait(
        RUN,
        async || {
            let database = server.database().await;
            let destination = destination(&database).await;
            let mut committing = committing(&destination, ROWS).await;
            committing
                .session
                .commit(&committing.second)
                .await
                .expect("the second commit lands");
            committing
                .writer
                .write(SegmentId(3), ids(2 * ROWS))
                .await
                .expect("a batch");
            (database, committing)
        },
        async |(_, committing)| committing.writer.flush().await,
        async |(database, committing), ended| flushed(database, committing, ended).await,
    );
    println!("a flush was cut at each of {points} waits");
    assert!(points >= FLUSH_WAITS, "a flush was cut at {points} waits");
}

/// The fewest waits a flush makes, one for each of its round trips: the pool's probe of its idle
/// connection, `START`, the reads of the staging table, the `COPY`'s start, its data and its
/// record, and `COMMIT`.
const FLUSH_WAITS: usize = 6;

/// A database in which the pipeline `cancelled` created `t` and committed a batch of it, then had
/// its tables set back to the default identity, as a database made before holds them, and a
/// destination of it.
///
/// Autovacuum is off on those tables. A worker that vacuums or analyzes one, as the commit's
/// rows invite it to, holds a lock on it, and an open leaves a table in use to a later open: the
/// next open would leave it without an identity for a reason that is not the cut.
async fn made_before(server: &Server) -> (Database, PostgresDestination) {
    let database = server.database().await;
    let destination = destination(&database).await;
    drop(committing(&destination, ROWS).await);
    database
        .admin()
        .await
        .batch_execute(
            "ALTER TABLE t REPLICA IDENTITY DEFAULT, SET (autovacuum_enabled = false); \
             ALTER TABLE _nurt_staging__t REPLICA IDENTITY DEFAULT, \
             SET (autovacuum_enabled = false); \
             ALTER TABLE _nurt_segments REPLICA IDENTITY DEFAULT, \
             SET (autovacuum_enabled = false)",
        )
        .await
        .expect("the tables are as a database made before holds them");
    (database, destination)
}

/// What an open, dropped where it was, leaves the next to do: give each table of the pipeline its
/// identity, and load.
async fn reopened(
    database: &Database,
    destination: &PostgresDestination,
    ended: Ended<Result<Opened<PostgresSession>>>,
) {
    if let Ended::Returned(opened) = ended {
        drop(opened.expect("the open"));
    }
    let mut opened = destination
        .open(&context("cancelled"))
        .await
        .expect("the open again");
    let left = count(
        database,
        "SELECT count(*) FROM pg_catalog.pg_class \
         WHERE relname IN ('t', '_nurt_staging__t', '_nurt_segments') AND relreplident <> 'f'",
    )
    .await;
    assert_eq!(left, 0, "tables left without their identity");
    let mut writer = opened
        .session
        .writer(&table("t", None))
        .await
        .expect("a table writer");
    writer
        .write(SegmentId(3), ids(2 * ROWS))
        .await
        .expect("a batch");
    writer.flush().await.expect("the flush stages");
    let landed = opened.landed.as_ref().map(|receipt| receipt.key);
    let meta = commit_of(opened.epoch, landed, 3);
    opened
        .session
        .commit(&meta)
        .await
        .expect("the commit lands");
    let rows = count(database, "SELECT count(*) FROM t").await;
    assert_eq!(rows, 2 * ROWS, "each row once");
}

#[test]
fn an_open_dropped_at_any_wait_leaves_the_next_to_give_identities_and_load() {
    let Some(server) = shared() else {
        return;
    };
    let points = at_every_wait(
        RUN,
        async || made_before(server).await,
        async |(_, destination)| destination.open(&context("cancelled")).await,
        async |(database, destination), ended| reopened(database, destination, ended).await,
    );
    println!("an open was cut at each of {points} waits");
    assert!(points >= OPEN_WAITS, "an open was cut at {points} waits");
}

/// The fewest waits an open of a database made before makes, well under its round trips: its
/// login and its session's settings, the read of the tables without an identity, the migration's
/// transaction with its reads and a batch for each of the three tables, and the open's own
/// transaction.
const OPEN_WAITS: usize = 40;

/// A commit dropped while its publish's statements are being prepared leaves them on the server,
/// under names no statement it keeps records: the session's next transaction lets go of every
/// statement its connection holds first, so none stays there for good, and none is asked to be
/// prepared again under a name the server holds.
///
/// The proxy holds the server's answers from the commit's first Parse on, so the commit is dropped
/// with its preparations sent and none of them answered, at whatever pace the server goes.
#[tokio::test]
async fn a_commit_dropped_while_it_prepares_leaves_nothing_prepared_behind() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let database = server.database().await;
    let proxy = Proxy::before(&database).await;
    let destination = connected(plain(&proxy.database())).await;
    let mut committing = committing(&destination, ROWS).await;
    let held = proxy.hold_answers_to_parse();
    let preparing = async {
        while !held.held() {
            time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::select! {
        biased;
        () = preparing => {}
        landed = committing.session.commit(&committing.second) => {
            panic!("the commit ended before it prepared a statement: {landed:?}");
        }
    }
    // The commit is dropped: what it sent reaches the server, and the answers go to no one.
    held.release();
    let session = &committing.session;
    let left = prepared_on(&session.client).await;
    assert!(
        left > session.kept.count(),
        "nothing was left on the server: {left} statements, {} kept",
        session.kept.count()
    );
    let landed = committing.session.commit(&committing.second).await;
    landed.expect("the commit lands when it is sent again");
    let session = &committing.session;
    assert_eq!(prepared_on(&session.client).await, session.kept.count());
    assert_eq!(count(&database, "SELECT count(*) FROM t").await, 2 * ROWS);
}
