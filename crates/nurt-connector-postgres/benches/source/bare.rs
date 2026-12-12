//! The baselines: the statements the source sends, run bare by `tokio-postgres` on clients
//! connected and set as the source's sessions are before a run's time, each `COPY` drained and
//! discarded.

use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use connectors_testkit::Database;
use futures_util::StreamExt as _;
use nurt_connector_postgres::bench::{Read, SET_BOUNDS, Statements};
use tokio_postgres::Client;

use crate::table;

/// What one bare read's `COPY` sent: its messages, one a row and one for the trailer, and their
/// bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Copied {
    pub(crate) messages: u64,
    pub(crate) bytes: u64,
}

/// `count` clients of `database` as its role, each set as the source's sessions are, by
/// `statements`' session.
pub(crate) async fn clients(
    database: &Database,
    statements: &Statements,
    count: usize,
) -> Vec<Client> {
    let mut clients = Vec::with_capacity(count);
    for _ in 0..count {
        let client = table::client(database).await;
        client
            .batch_execute(&statements.session)
            .await
            .expect("the source's session settings");
        clients.push(client);
    }
    clients
}

/// One read's statements, run bare on `client`: in a transaction of its own, its bounds set where
/// it has some, its `COPY` drained, each message counted and let go of.
async fn bare(client: &mut Client, read: &Read) -> Copied {
    let tx = client.transaction().await.expect("a transaction starts");
    if let Some(bounds) = &read.bounds {
        tx.execute(SET_BOUNDS, &[bounds])
            .await
            .expect("the bounds are set");
    }
    let messages = tx
        .copy_out(read.copy.as_str())
        .await
        .expect("the copy starts");
    let mut messages = pin!(messages);
    let mut copied = Copied::default();
    while let Some(message) = messages.next().await {
        let message = message.expect("a message of the copy");
        copied.messages += 1;
        copied.bytes += u64::try_from(message.len()).expect("a message's bytes");
    }
    tx.commit().await.expect("the transaction ends");
    copied
}

/// Runs `statements`' reads bare on `clients`, each client taking the next read the others have
/// not taken, all at once: how long from the first read's start to the last one's end, the
/// clients, and what each read's `COPY` sent, in the plan's order.
pub(crate) async fn read(
    clients: Vec<Client>,
    statements: &Arc<Statements>,
) -> (Duration, Vec<Client>, Vec<Copied>) {
    let next = Arc::new(AtomicUsize::new(0));
    let started = Instant::now();
    let mut workers = Vec::with_capacity(clients.len());
    for mut client in clients {
        let (next, statements) = (Arc::clone(&next), Arc::clone(statements));
        workers.push(tokio::spawn(async move {
            let mut copied = Vec::new();
            loop {
                let place = next.fetch_add(1, Ordering::Relaxed);
                let Some(read) = statements.reads.get(place) else {
                    break;
                };
                copied.push((place, bare(&mut client, read).await));
            }
            (client, copied)
        }));
    }
    let mut clients = Vec::with_capacity(workers.len());
    let mut copied = vec![Copied::default(); statements.reads.len()];
    for worker in workers {
        let (client, read) = worker.await.expect("a bare reader's task ends");
        clients.push(client);
        for (place, sent) in read {
            copied[place] = sent;
        }
    }
    (started.elapsed(), clients, copied)
}

/// The bytes of a binary `COPY`'s header, its signature, flags and extension's length, which the
/// first message of each bare read holds before its first row.
const HEADER: u64 = 19;

/// The bytes of a binary `COPY`'s trailer, which the last message of each bare read holds alone.
const TRAILER: u64 = 2;

/// The bytes of the rows `copied`, one or more bare reads, sent: their messages' bytes, less each
/// read's header and trailer.
pub(crate) fn data(copied: &[Copied]) -> u64 {
    let bytes: u64 = copied.iter().map(|read| read.bytes).sum();
    let reads = u64::try_from(copied.len()).expect("a few reads");
    bytes
        .checked_sub(reads * (HEADER + TRAILER))
        .expect("each read sends its header and its trailer")
}

/// Holds what a run's bare reads sent to the table of `rows` rows: a message a row and one for each
/// read's trailer; the same rows' bytes as `whole`, those of one `COPY` of the whole table, so
/// ranges that overlap and leave a gap fail; and, where `before` gives what the case's first run
/// sent, the same bytes.
///
/// # Panics
///
/// Where any of it does not hold.
pub(crate) fn check(copied: &[Copied], rows: i64, whole: u64, before: Option<&[Copied]>) {
    let messages: u64 = copied.iter().map(|read| read.messages).sum();
    let trailers = u64::try_from(copied.len()).expect("a few reads");
    let rows = u64::try_from(rows).expect("rows");
    assert_eq!(
        messages,
        rows + trailers,
        "a message a row, and each read's trailer"
    );
    assert_eq!(data(copied), whole, "the reads copy the whole table's rows");
    if let Some(before) = before {
        assert_eq!(copied, before, "every run copies the same bytes");
    }
}
