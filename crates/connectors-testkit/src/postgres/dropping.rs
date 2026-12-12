//! What drops a test's database as the last clone of its [`Database`](super::Database) goes, so a
//! server that many runs reuse does not keep every database each made.

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use tokio::time;
use tokio_postgres::error::SqlState;

use super::error::{SetupError, told};
use super::{Target, connect, say};

/// How long dropping a test's database may take.
const DROP_LIMIT: Duration = Duration::from_secs(60);

/// How long the end of the drop's runtime may wait for a task of its blocking pool, such as a
/// lookup of a host's name that hangs.
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(5);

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
    /// said, and the test goes on: a server the test removed has no database left to drop. Where
    /// no thread can be started, nothing is dropped, and that is said: a panic here, while a
    /// failing test unwinds, would abort its process.
    fn drop(&mut self) {
        let dropped = thread::scope(|scope| {
            let dropping = thread::Builder::new()
                .name("dropping a test database".to_owned())
                .spawn_scoped(scope, || self.dropped());
            dropping.map(thread::ScopedJoinHandle::join)
        });
        match dropped {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => say(&error.to_string()),
            Ok(Err(_)) => say(&format!("{DROPPING} panicked")),
            Err(error) => say(&format!(
                "{DROPPING} could not start a thread, so it is left: {error}"
            )),
        }
    }
}

impl Dropping {
    /// Drops the database on a runtime of its own, bounded by [`DROP_LIMIT`]; the end of the
    /// runtime, which waits for its blocking pool, where a host's name is resolved, is bounded by
    /// [`SHUTDOWN_LIMIT`].
    fn dropped(&self) -> Result<(), SetupError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(SetupError::Runtime)?;
        let dropped = runtime.block_on(async {
            let dropping = drop_database(&self.target, &self.name);
            time::timeout(DROP_LIMIT, dropping)
                .await
                .unwrap_or_else(|_| {
                    Err(SetupError::Server {
                        what: DROPPING,
                        told: format!("no end in {DROP_LIMIT:?}"),
                    })
                })
        });
        runtime.shutdown_timeout(SHUTDOWN_LIMIT);
        dropped
    }
}

/// Drops the database `name` of the server `target` reaches, ending every connection to it, and
/// then each role whose name starts with the database's: its own, each grantee's, and each a test
/// named after it.
///
/// A role that still owns what another database holds, as a bench's copies of the database it
/// made them from do, is left to the server, which refuses to drop it (`2BP01`).
async fn drop_database(target: &Target, name: &str) -> Result<(), SetupError> {
    let parts = target.parts(name);
    let refused = |error: tokio_postgres::Error| SetupError::Server {
        what: DROPPING,
        told: told(&error, &parts),
    };
    let client = connect(target, "postgres").await.map_err(refused)?;
    let drop = format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)");
    client.batch_execute(&drop).await.map_err(refused)?;
    let roles = client
        .query(
            "SELECT rolname::pg_catalog.text FROM pg_catalog.pg_roles \
             WHERE pg_catalog.starts_with(rolname::pg_catalog.text, $1)",
            &[&name],
        )
        .await
        .map_err(refused)?;
    for role in roles {
        let role: String = role.try_get(0).map_err(refused)?;
        let drop = format!("DROP ROLE IF EXISTS \"{}\"", role.replace('"', "\"\""));
        match client.batch_execute(&drop).await {
            Err(error) if error.code() == Some(&SqlState::DEPENDENT_OBJECTS_STILL_EXIST) => {}
            dropped => dropped.map_err(refused)?,
        }
    }
    Ok(())
}
