//! What a proxy counts of what its clients ask: round trips, statements run and statements
//! prepared.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};

/// What the clients of a proxy asked their server, summed over every connection, once each had
/// logged in: [`Proxy::counts`](super::Proxy::counts) reads them.
///
/// A round trip is a wait of the client's: it begins with the first message the client sends while
/// it awaits no answer, and ends once the proxy has returned every answer the client awaits, the
/// answer to each query and to each sync, and the `CopyInResponse` that starts a `COPY`'s data.
/// Messages a client sends before then, as it does when it sends statements at once, belong to
/// the same trip. The close of a prepared statement, with its sync, is no part of any trip: a
/// client sends it as the statement is dropped and awaits no answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    /// The round trips.
    pub trips: u64,
    /// The statements run: each `Execute` of the extended protocol, and each simple query.
    pub statements: u64,
    /// The statements prepared: each `Parse`.
    pub parses: u64,
}

impl Counts {
    /// What was asked since `earlier`, counts this proxy returned before.
    #[must_use]
    pub fn since(self, earlier: Self) -> Self {
        Self {
            trips: self.trips - earlier.trips,
            statements: self.statements - earlier.statements,
            parses: self.parses - earlier.parses,
        }
    }
}

/// The counts of every connection of a proxy, which each adds to as it goes.
#[derive(Debug, Default)]
pub(super) struct Tally {
    trips: AtomicU64,
    statements: AtomicU64,
    parses: AtomicU64,
}

impl Tally {
    /// The counts so far.
    pub(super) fn counts(&self) -> Counts {
        Counts {
            trips: self.trips.load(Ordering::SeqCst),
            statements: self.statements.load(Ordering::SeqCst),
            parses: self.parses.load(Ordering::SeqCst),
        }
    }
}

/// Where a client is in its round trips, as [`Counts`] counts them.
#[derive(Debug)]
pub(super) struct Trip {
    /// Whether the client sent a message whose trip has not ended.
    open: bool,
    /// What the server answers with one `ReadyForQuery` each, or a `COPY`'s start with its
    /// `CopyInResponse`, in the order the client asked: whether the client awaits each answer.
    asks: VecDeque<bool>,
    /// How many of `asks` the client awaits.
    awaited: usize,
    /// Whether the last message was a close, whose sync the client does not await.
    closing: bool,
}

impl Default for Trip {
    /// The trip of a client that sent its startup message, whose login ends it uncounted.
    fn default() -> Self {
        Self {
            open: true,
            asks: VecDeque::from([true]),
            awaited: 1,
            closing: false,
        }
    }
}

impl Trip {
    /// Counts a message of type `kind` the client sends into `tally`.
    pub(super) fn sent(&mut self, kind: u8, tally: &Tally) {
        match kind {
            // A close, and the sync after it: a dropped statement's, which no one awaits.
            b'C' => {
                self.closing = true;
                return;
            }
            b'S' if self.closing => {
                self.closing = false;
                self.asks.push_back(false);
                return;
            }
            // The end of the connection, which nothing answers.
            b'X' => return,
            _ => self.closing = false,
        }
        if !self.open {
            self.open = true;
            tally.trips.fetch_add(1, Ordering::SeqCst);
        }
        if matches!(kind, b'S' | b'Q' | b'F') {
            self.asks.push_back(true);
            self.awaited += 1;
        }
        let counted = match kind {
            b'E' | b'Q' => &tally.statements,
            b'P' => &tally.parses,
            _ => return,
        };
        counted.fetch_add(1, Ordering::SeqCst);
    }

    /// Counts an answer the proxy returned: a `ReadyForQuery`, or the `CopyInResponse` after which
    /// the server ignores the sync that followed the `COPY`.
    pub(super) fn answered(&mut self) {
        if self.asks.pop_front() == Some(true) {
            self.awaited -= 1;
        }
        if self.awaited == 0 {
            self.open = false;
        }
    }
}
