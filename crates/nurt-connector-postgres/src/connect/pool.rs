//! A bounded set of connections of one purpose.
//!
//! A connection comes back only where its holder says so, once a `COMMIT` its server answered
//! left it in no transaction: a [`Pooled`] that is dropped, as one is where the future that holds
//! it is cancelled, ends its connection, since nothing says what was left half done on it, a
//! transaction that a later holder's `COMMIT` would commit included.

use std::{
    num::NonZeroU16,
    ops::{Deref, DerefMut},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use nurt_connector::Result;
use parking_lot::Mutex;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time,
};
use tokio_postgres::{Client, Transaction};

use super::statements::Generation;
use super::{Dialer, Purpose, Statements};

/// At most `size` connections of one purpose, dialed when first needed.
#[derive(Clone, Debug)]
pub(crate) struct Pool {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    dialer: Dialer,
    purpose: Purpose,
    places: Arc<Semaphore>,
    /// Each idle connection, with the statements it keeps prepared.
    idle: Mutex<Vec<(Client, Statements)>>,
    /// How many connections the pool has handed out, which numbers each.
    handed: AtomicU64,
    /// What every connection of the destination's keeps prepared was last made stale at, which
    /// its pooled connections and its sessions' share.
    generation: Generation,
}

impl Pool {
    pub(crate) fn new(dialer: Dialer, purpose: Purpose, size: NonZeroU16) -> Self {
        Self {
            shared: Arc::new(Shared {
                dialer,
                purpose,
                places: Arc::new(Semaphore::new(usize::from(size.get()))),
                idle: Mutex::new(Vec::new()),
                handed: AtomicU64::new(0),
                generation: Generation::default(),
            }),
        }
    }

    /// The statements a new connection of the destination's keeps prepared, none yet, made stale
    /// with every other connection's.
    pub(crate) fn statements(&self) -> Statements {
        Statements::of(&self.shared.generation)
    }

    /// Waits for a place, then hands out an idle connection that answers within the connect
    /// timeout, with the statements it keeps prepared, or dials.
    ///
    /// An idle connection that does not answer is ended.
    pub(crate) async fn get(&self) -> Result<Pooled> {
        let place = Arc::clone(&self.shared.places)
            .acquire_owned()
            .await
            .expect("the pool's semaphore is never closed");
        let timeout = self.shared.dialer.connect_timeout();
        loop {
            // The lock is released at the end of this statement, before any await.
            let idle = self.shared.idle.lock().pop();
            let Some((client, kept)) = idle else { break };
            if let Ok(Ok(())) = time::timeout(timeout, client.batch_execute("SELECT 1")).await {
                return Ok(self.pooled(client, kept, place));
            }
        }
        let client = self.shared.dialer.dial(&self.shared.purpose).await?;
        Ok(self.pooled(client, self.statements(), place))
    }

    fn pooled(&self, client: Client, kept: Statements, place: OwnedSemaphorePermit) -> Pooled {
        Pooled {
            client,
            kept,
            handed: self.shared.handed.fetch_add(1, Ordering::Relaxed),
            shared: Arc::clone(&self.shared),
            _place: place,
        }
    }

    /// Puts `client` among the idle connections, as a test's way to make one that is not alive.
    #[cfg(test)]
    pub(super) fn park(&self, client: Client) {
        let kept = self.statements();
        self.shared.idle.lock().push((client, kept));
    }
}

/// A pooled connection, whose connection ends when it is dropped.
///
/// [`release`](Self::release) returns it to the pool.
#[derive(Debug)]
pub(crate) struct Pooled {
    client: Client,
    /// The statements the connection keeps prepared, which go and come back with it.
    kept: Statements,
    /// Which hand-out of its pool this is, which a [`Committed`] of it names.
    handed: u64,
    shared: Arc<Shared>,
    _place: OwnedSemaphorePermit,
}

impl Pooled {
    /// What a `COMMIT` of a transaction on this connection is told apart by, which [`commit`]
    /// takes.
    #[must_use]
    pub(crate) const fn ticket(&self) -> Ticket {
        Ticket {
            handed: self.handed,
        }
    }

    /// Returns the connection to the pool, which `committed`, the answer to the `COMMIT` its holder
    /// sent last on it, says is idle: nothing is asked of it.
    ///
    /// The answer to a `COMMIT` on another connection says nothing of this one, which is ended
    /// instead.
    pub(crate) fn release(self, committed: Committed) {
        let Self {
            client,
            kept,
            handed,
            shared,
            _place,
        } = self;
        let Committed { ticket } = committed;
        if ticket.handed != handed {
            return;
        }
        // The place is released after the connection is in the list.
        shared.idle.lock().push((client, kept));
    }

    /// The connection, and the statements it keeps prepared, each borrowed apart from the other.
    pub(crate) fn split(&mut self) -> (&mut Client, &Statements) {
        (&mut self.client, &self.kept)
    }
}

/// Which hand-out of a pool a connection is, which tells its `COMMIT`'s answer apart from another
/// connection's.
#[derive(Debug)]
pub(crate) struct Ticket {
    handed: u64,
}

/// What a server's answer to a `COMMIT` says of the connection it ran on: that the connection
/// answers, and is in no transaction block, whether the transaction committed or, an error having
/// aborted it, rolled back.
#[derive(Debug)]
#[must_use = "a connection whose COMMIT was answered goes back to its pool"]
pub(crate) struct Committed {
    /// The connection it says so of.
    ticket: Ticket,
}

/// Commits `transaction`, on the connection `ticket` tells: what its answer says of the
/// connection, which [`Pooled::release`] needs to return it to its pool.
///
/// A `COMMIT` the server answered with an error, or did not answer, leaves nothing to say: its
/// connection is dropped, which ends it.
pub(crate) async fn commit(
    transaction: Transaction<'_>,
    ticket: Ticket,
) -> Result<Committed, tokio_postgres::Error> {
    transaction.commit().await.map(|()| Committed { ticket })
}

impl Deref for Pooled {
    type Target = Client;

    fn deref(&self) -> &Client {
        &self.client
    }
}

impl DerefMut for Pooled {
    fn deref_mut(&mut self) -> &mut Client {
        &mut self.client
    }
}
