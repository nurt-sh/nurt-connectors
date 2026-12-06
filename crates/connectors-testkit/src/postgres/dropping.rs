//! What drops a test's database as the last clone of its [`Database`](super::Database) goes, so a
//! server that many runs reuse does not keep every database each made.

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use tokio::time;

use super::error::{SetupError, told};
use super::{Target, connect, say};

/// How long dropping a test's database may take.
const DROP_LIMIT: Duration = Duration::from_secs(60);

/// What the dropping of a test's database is.
const DROPPING: &str = "dropping a test database";

/// The database `name` on the server `target` reaches, which is dropped as this is.
pub(super) struct Dropping {
    pub(super) target: Target,
    name: String,
}

impl Dropping {
    /// What drops the database `name` on the server `target` reaches, for every clone of the
    /// [`Database`](super::Database) of it to hold.
    pub(super) fn of(target: &Target, name: &str) -> Arc<Self> {
        Arc::new(Self {
            target: target.clone(),
            name: name.to_owned(),
        })
    }
}

impl Drop for Dropping {
    /// Drops the database, ending every connection to it first, and waits for it: a test's
    /// process may end as soon as the test does.
    ///
    /// The test's runtime may be the thread's own, which a call cannot block on, so the drop runs
    /// on a thread and a runtime of its own. A drop that fails, or takes past [`DROP_LIMIT`], is
    /// said, and the test goes on: a server the test removed has no database left to drop.
    fn drop(&mut self) {
        let dropped = thread::scope(|scope| {
            scope
                .spawn(|| {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(SetupError::Runtime)?;
                    runtime.block_on(async {
                        let dropping = drop_database(&self.target, &self.name);
                        time::timeout(DROP_LIMIT, dropping)
                            .await
                            .unwrap_or_else(|_| {
                                Err(SetupError::Server {
                                    what: DROPPING,
                                    told: format!("no end in {DROP_LIMIT:?}"),
                                })
                            })
                    })
                })
                .join()
        });
        match dropped {
            Ok(Ok(())) => {}
            Ok(Err(error)) => say(&error.to_string()),
            Err(_) => say(&format!("{DROPPING} panicked")),
        }
    }
}

/// Drops the database `name` of the server `target` reaches, ending every connection to it.
async fn drop_database(target: &Target, name: &str) -> Result<(), SetupError> {
    let parts = target.parts(name);
    let refused = |error: tokio_postgres::Error| SetupError::Server {
        what: DROPPING,
        told: told(&error, &parts),
    };
    let client = connect(target, "postgres").await.map_err(refused)?;
    let drop = format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)");
    client.batch_execute(&drop).await.map_err(refused)
}
