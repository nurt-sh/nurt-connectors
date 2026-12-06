//! A proxy's holds, each of one connection's messages, which the test that armed it releases: a
//! `COPY`'s data, or a server's answers from a Parse on.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use tokio::sync::watch;

use super::Proxy;

/// A hold armed by [`Proxy::hold_copy`] or [`Proxy::hold_answers_to_parse`]: it tells whether it
/// holds a connection's messages back, and lets them go on.
///
/// A hold armed again in its place before any connection took it holds nothing.
#[derive(Clone, Debug)]
pub struct Held(Arc<Hold>);

impl Held {
    /// Whether a connection took the hold: its messages are held back, or were until the hold was
    /// released.
    pub fn held(&self) -> bool {
        self.0.taken.load(Ordering::SeqCst)
    }

    /// Lets the held messages, and those that came after them, go on.
    pub fn release(&self) {
        self.0.released.send_replace(true);
    }
}

/// What a hold and the connection that takes it share.
#[derive(Debug)]
pub(super) struct Hold {
    /// Whether a connection took the hold.
    taken: AtomicBool,
    /// Whether the hold was released.
    released: watch::Sender<bool>,
}

impl Hold {
    /// A hold no connection has taken, armed in `place`, which a connection takes it from.
    fn armed(place: &Mutex<Option<Arc<Self>>>) -> Held {
        let hold = Arc::new(Self {
            taken: AtomicBool::new(false),
            released: watch::Sender::new(false),
        });
        *place.lock() = Some(Arc::clone(&hold));
        Held(hold)
    }

    /// Tells the test that a connection took the hold.
    pub(super) fn take(&self) {
        self.taken.store(true, Ordering::SeqCst);
    }

    /// Waits until the hold is released.
    pub(super) async fn released(&self) {
        // The sender lives as long as `self`, so the wait ends only once it is released.
        self.released
            .subscribe()
            .wait_for(|released| *released)
            .await
            .ok();
    }
}

impl Proxy {
    /// Holds back the data of the next `COPY ... FROM STDIN` a server begins, and whatever its
    /// client sends after it, until the hold is released; once, on that connection alone.
    ///
    /// The server has answered the `COPY` before its client sends data, so it waits inside the
    /// statement while the data is held: every other connection, and a later `COPY`, goes on.
    pub fn hold_copy(&self) -> Held {
        Hold::armed(&self.shared.copy)
    }

    /// Holds back what the server answers on the connection whose client next sends a Parse, from
    /// its answer to that Parse on, until the hold is released; once, on that connection alone.
    ///
    /// The Parse, and what its client sends after it, go on to the server, which prepares and
    /// runs them as they come: a test can drop the call that sent them before it hears any answer.
    /// Every other connection, and a later Parse, goes on.
    pub fn hold_answers_to_parse(&self) -> Held {
        Hold::armed(&self.shared.parse)
    }
}
