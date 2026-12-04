//! A bounded set of connections of one purpose.
//!
//! A connection comes back only where its holder says so: a [`Pooled`] that is dropped, as one is
//! where the future that holds it is cancelled, ends its connection, since nothing says what
//! was left half done on it, a transaction that a later holder's `COMMIT` would commit included.

use std::{
    num::NonZeroU16,
    ops::{Deref, DerefMut},
    sync::Arc,
};

use nurt_connector::Result;
use parking_lot::Mutex;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time,
};
use tokio_postgres::{Client, error::SqlState};

use super::{Dialer, Purpose};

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
    idle: Mutex<Vec<Client>>,
}

impl Pool {
    pub(crate) fn new(dialer: Dialer, purpose: Purpose, size: NonZeroU16) -> Self {
        Self {
            shared: Arc::new(Shared {
                dialer,
                purpose,
                places: Arc::new(Semaphore::new(usize::from(size.get()))),
                idle: Mutex::new(Vec::new()),
            }),
        }
    }

    /// Waits for a place, then hands out an idle connection that answers within the connect
    /// timeout, or dials.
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
            let Some(client) = idle else { break };
            if let Ok(Ok(())) = time::timeout(timeout, client.batch_execute("SELECT 1")).await {
                return Ok(self.pooled(client, place));
            }
        }
        let client = self.shared.dialer.dial(&self.shared.purpose).await?;
        Ok(self.pooled(client, place))
    }

    fn pooled(&self, client: Client, place: OwnedSemaphorePermit) -> Pooled {
        Pooled {
            client: Some(client),
            shared: Arc::clone(&self.shared),
            _place: place,
        }
    }

    /// Puts `client` among the idle connections, as a test's way to make one that is not alive.
    #[cfg(test)]
    pub(super) fn park(&self, client: Client) {
        self.shared.idle.lock().push(client);
    }
}

/// A pooled connection, whose connection ends when it is dropped.
///
/// [`release`](Self::release) returns it to the pool.
#[derive(Debug)]
pub(crate) struct Pooled {
    client: Option<Client>,
    shared: Arc<Shared>,
    _place: OwnedSemaphorePermit,
}

impl Pooled {
    /// Returns the connection to the pool, where it is idle: out of any transaction, and
    /// answering within the connect timeout.
    ///
    /// Where it is not, it is ended instead.
    pub(crate) async fn release(mut self) {
        let Some(client) = self.client.take() else {
            return;
        };
        let timeout = self.shared.dialer.connect_timeout();
        if let Ok(true) = time::timeout(timeout, outside_transaction(&client)).await {
            // The place is released after the connection is in the list.
            self.shared.idle.lock().push(client);
        }
    }
}

/// Whether `client` answers and is in no transaction block, which a statement only a
/// transaction block allows says: it is refused there with `no_active_sql_transaction`, and
/// does nothing.
async fn outside_transaction(client: &Client) -> bool {
    match client.batch_execute("SAVEPOINT nurt_probe").await {
        Ok(()) => false,
        Err(error) => error.code() == Some(&SqlState::NO_ACTIVE_SQL_TRANSACTION),
    }
}

impl Deref for Pooled {
    type Target = Client;

    fn deref(&self) -> &Client {
        self.client.as_ref().expect("a client until it is released")
    }
}

impl DerefMut for Pooled {
    fn deref_mut(&mut self) -> &mut Client {
        self.client.as_mut().expect("a client until it is released")
    }
}
