//! What a connection's two directions share of where its cuts fall, and how its client's asks are
//! counted, as the server answers them.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parking_lot::Mutex;

use super::hold::Hold;
use super::trips::Trip;

/// The answers, by number, at which a connection's cuts fall, which its two directions share.
///
/// The server answers the startup message, each query, each sync and each function call with one
/// `ReadyForQuery`, but for a sync it reads in copy-in mode, which it ignores (see [`Asks`]).
#[derive(Debug, Default)]
pub(super) struct Link {
    /// The answer that is held back, after which the connection is cut; 0 for none.
    pub(super) held: AtomicU64,
    /// The answer after which, returned, the connection is cut; 0 for none.
    pub(super) last: AtomicU64,
    /// How many times the server entered copy-in mode, as its `CopyInResponse` says.
    pub(super) copies: AtomicU64,
    /// What the cut that falls on an answer tells once it fires, set where its query is taken,
    /// before the query is forwarded.
    pub(super) fired: Mutex<Option<Arc<AtomicBool>>>,
    /// The round trip the client is in, which its two directions share.
    pub(super) trip: Mutex<Trip>,
    /// The hold of the server's answers its client took with a Parse, which the server's next
    /// message waits for.
    pub(super) answers: Mutex<Option<Arc<Hold>>>,
}

impl Link {
    /// Tells the cut that falls on an answer, where one does, that it fired.
    pub(super) fn fire(&self) {
        if let Some(fired) = self.fired.lock().take() {
            fired.store(true, Ordering::SeqCst);
        }
    }
}

/// What a client asked that the server answers with one `ReadyForQuery` each, counted as the
/// server counts it.
#[derive(Debug)]
pub(super) struct Asks {
    /// The asks so far, the startup message's included, which is answered once the login is done.
    pub(super) asked: u64,
    /// The syncs sent since the last Execute, while nothing else has been.
    pub(super) synced: Option<u64>,
    /// The times the server entered copy-in mode that are counted here.
    pub(super) copies: u64,
}

impl Asks {
    /// Counts a message of type `kind` the client sends.
    ///
    /// A copy-in the extended protocol starts enters copy-in mode at its Execute, so the server
    /// ignores each sync sent right after it. The copy's first data, its end or its failure takes
    /// those syncs back, where the server's `CopyInResponse` says the copy began: a `COPY` that
    /// failed at its Execute entered no copy-in mode and answered them.
    pub(super) fn count(&mut self, kind: u8, link: &Link) {
        match kind {
            b'Q' | b'F' => {
                self.asked += 1;
                self.synced = None;
            }
            b'S' => {
                self.asked += 1;
                self.synced = self.synced.map(|synced| synced + 1);
            }
            b'E' => self.synced = Some(0),
            b'H' => {}
            b'd' | b'c' | b'f' => {
                let entered = link.copies.load(Ordering::SeqCst);
                if entered > self.copies {
                    self.copies = entered;
                    self.asked -= self.synced.unwrap_or(0);
                }
                self.synced = None;
            }
            _ => self.synced = None,
        }
    }
}
