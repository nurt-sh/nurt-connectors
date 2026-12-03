//! A bounded set of connections of one purpose.

use std::{num::NonZeroU16, ops::Deref, sync::Arc};

use nurt_connector::Result;
use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_postgres::Client;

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

    /// Waits for a place, then hands out an idle connection that still answers, or dials.
    pub(crate) async fn get(&self) -> Result<Pooled> {
        let place = Arc::clone(&self.shared.places)
            .acquire_owned()
            .await
            .expect("the pool's semaphore is never closed");
        loop {
            // The lock is released at the end of this statement, before any await.
            let idle = self.shared.idle.lock().pop();
            let Some(client) = idle else { break };
            if !client.is_closed() && client.batch_execute("SELECT 1").await.is_ok() {
                return Ok(self.pooled(client, place));
            }
        }
        let client = self.shared.dialer.dial(&self.shared.purpose).await?;
        Ok(self.pooled(client, place))
    }

    fn pooled(&self, client: Client, place: OwnedSemaphorePermit) -> Pooled {
        Pooled {
            client: Some(client),
            keep: true,
            shared: Arc::clone(&self.shared),
            _place: place,
        }
    }
}

/// A pooled connection; dropped, it returns to the pool unless it was marked broken.
#[derive(Debug)]
pub(crate) struct Pooled {
    client: Option<Client>,
    keep: bool,
    shared: Arc<Shared>,
    _place: OwnedSemaphorePermit,
}

impl Pooled {
    /// Ends this connection instead of returning it to the pool.
    pub(crate) fn broken(mut self) {
        self.keep = false;
    }
}

impl Deref for Pooled {
    type Target = Client;

    fn deref(&self) -> &Client {
        self.client.as_ref().expect("a client until it is dropped")
    }
}

impl Drop for Pooled {
    fn drop(&mut self) {
        if let Some(client) = self.client.take()
            && self.keep
            && !client.is_closed()
        {
            self.shared.idle.lock().push(client);
        }
    }
}
