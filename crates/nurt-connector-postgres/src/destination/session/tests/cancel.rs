//! A flush and a commit dropped at each point they wait, as a `select!` or a timeout drops them:
//! the writer and the session go on as their contracts say, and nothing a dropped call prepared
//! is left on the server for good.
//!
//! [`at_every_wait`] stands in for the engine's `nurt_testkit::cancel::at_every_point` until this
//! repository builds against an engine whose testkit cuts on a real clock, and goes then. The
//! engine's runs each operation on a runtime whose clock is paused, which cannot drive a real
//! server: a paused clock jumps to its next timer whenever the runtime waits on a socket, which
//! every wait for a server is.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use bytes::Bytes;
use connectors_testkit::{Database, Postgres as Server, Proxy};
use nurt_connector::prelude::*;
use nurt_connector::{
    CommitKey, CommitMeta, Epoch, SegmentId, SegmentSet, StateChange, StateRecord,
};
use nurt_testkit::cancel::Ended;
use tokio::time;
use tokio_postgres::{Client, SimpleQueryMessage};

use super::super::{PostgresSession, PostgresWriter};
use super::{connected, context, count, creates, destination, plain, table};
use crate::destination::PostgresDestination;

/// The rows of each batch.
const ROWS: i64 = 100;

/// Polls `operation` until it returns or, where `cut` names one, until that wait, then drops it;
/// how it ended, and how many times it waited.
async fn run<T>(operation: impl Future<Output = T>, cut: Option<usize>) -> (Ended<T>, usize) {
    let mut operation = pin!(operation);
    let mut waits = 0;
    let ended = poll_fn(|context| match operation.as_mut().poll(context) {
        Poll::Ready(value) => Poll::Ready(Ended::Returned(value)),
        Poll::Pending => {
            waits += 1;
            if cut == Some(waits) {
                Poll::Ready(Ended::Cancelled { at: waits })
            } else {
                Poll::Pending
            }
        }
    })
    .await;
    (ended, waits)
}

/// How many runs to their end the waits to cut at are the median of.
const MEASURING: usize = 3;

/// How many runs a wait is cut at, at most, until one waits that long.
const TRIES: usize = 20;

/// Runs `operation` on what `make` builds to its end, then dropped at each time it waits, and
/// has `check` go on with what each run left; how many waits it was cut at.
///
/// It cuts as the engine's `at_every_point` does, but on the test's own runtime and clock, where a
/// server answers at its own pace: a flight's answers come in one read or in several, so one run
/// waits more or fewer times than another. So the waits cut at are the median of [`MEASURING`]
/// runs to their end, and a run that returns before the wait it is to be cut at is checked, then
/// made and run again, up to [`TRIES`] runs a wait. Every wait counted must be cut: one that no run
/// reaches fails the test.
async fn at_every_wait<S, T>(
    mut make: impl AsyncFnMut() -> S,
    mut operation: impl AsyncFnMut(&mut S) -> T,
    mut check: impl AsyncFnMut(&mut S, Ended<T>),
) -> usize {
    let mut measured = Vec::with_capacity(MEASURING);
    for _ in 0..MEASURING {
        let mut state = make().await;
        let (ended, waits) = run(operation(&mut state), None).await;
        check(&mut state, ended).await;
        measured.push(waits);
    }
    measured.sort_unstable();
    let waits = measured[MEASURING / 2];
    assert!(
        waits > 0,
        "the operation never waited: no point to cut it at"
    );
    let (mut cancelled, mut again) = (0, 0);
    for at in 1..=waits {
        for tries in 1..=TRIES {
            let mut state = make().await;
            let (ended, waited) = run(operation(&mut state), Some(at)).await;
            let cut = matches!(ended, Ended::Cancelled { .. });
            check(&mut state, ended).await;
            if cut {
                cancelled += 1;
                break;
            }
            assert!(
                tries < TRIES,
                "no run of {TRIES} reached wait {at} of {waits}, the median of {measured:?}: the \
                 last returned after {waited} waits"
            );
            again += 1;
        }
    }
    assert_eq!(cancelled, waits, "every wait counted is cut");
    println!(
        "cut at each of {waits} waits, the median of {measured:?}; {again} runs that returned \
         before their cut were run again"
    );
    waits
}

/// A batch of [`ROWS`] ids from `first`.
fn ids(first: i64) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(first..first + ROWS));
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
/// second: the session, its table writer, and the second commit.
async fn committing(destination: &PostgresDestination) -> Committing {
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
        .write(SegmentId(2), ids(ROWS))
        .await
        .expect("a batch");
    writer.flush().await.expect("the second flush stages");
    let second = commit_of(opened.epoch, Some(receipt.key), 2);
    Committing {
        session: opened.session,
        writer,
        second,
    }
}

/// A session that committed its first batch and staged its second.
struct Committing {
    session: PostgresSession,
    writer: PostgresWriter,
    /// The commit of the second batch.
    second: CommitMeta,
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
        session, second, ..
    } = committing;
    match ended {
        Ended::Returned(landed) => drop(landed.expect("the commit lands")),
        Ended::Cancelled { at } => {
            let landed = session.commit(second).await;
            landed.unwrap_or_else(|error| panic!("cut at wait {at}, the commit again: {error}"));
        }
    }
    let rows = count(database, "SELECT count(*) FROM t").await;
    assert_eq!(rows, 2 * ROWS, "each row once");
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

#[tokio::test]
async fn a_commit_dropped_at_any_wait_lands_when_sent_again() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let points = at_every_wait(
        async || {
            let database = server.database().await;
            let destination = destination(&database).await;
            let committing = committing(&destination).await;
            (database, committing)
        },
        async |(_, committing)| committing.session.commit(&committing.second).await,
        async |(database, committing), ended| committed(database, committing, ended).await,
    )
    .await;
    println!("a commit waited {points} times");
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

#[tokio::test]
async fn a_flush_dropped_at_any_wait_stages_its_rows_once() {
    let Some(server) = Server::shared().await else {
        return;
    };
    let points = at_every_wait(
        async || {
            let database = server.database().await;
            let destination = destination(&database).await;
            let mut committing = committing(&destination).await;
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
    )
    .await;
    println!("a flush waited {points} times");
}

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
    let mut committing = committing(&destination).await;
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
