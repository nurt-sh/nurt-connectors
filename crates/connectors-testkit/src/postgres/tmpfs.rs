//! A server whose databases keep their tables on a small tmpfs, a disk a load can fill.

use std::env;

use tokio_postgres::Client;

use super::container::TMPFS_DIRECTORY;
use super::error::{SetupError, told};
use super::{Database, Failure, Postgres, Purpose, Target, connect, missing, say, setup, started};

/// The variable that, set to `1`, lets a test start a server on a tmpfs.
const TMPFS_VARIABLE: &str = "NURT_TEST_POSTGRES_TMPFS";

/// The tablespace on the tmpfs.
const TABLESPACE: &str = "nurt_tmpfs";

impl Postgres {
    /// A server of the caller's own, as [`dedicated`](Self::dedicated) starts one, with a
    /// tablespace on a tmpfs of `bytes` bytes, where each [`database`](Self::database) it makes
    /// keeps its tables, a disk a load can fill; `None` unless `NURT_TEST_POSTGRES_TMPFS=1` asks
    /// for one, and where none can run.
    ///
    /// Only the tables are on the tmpfs: the server's catalogs and its write-ahead log are on the
    /// container's own disk, so a full tmpfs fails what writes a table, and nothing else. A read
    /// is such a write where it prunes a page and marks it in the table's visibility map, as a
    /// server of major 19 does: read a table once it is [off the tmpfs](Self::off_tmpfs).
    /// The server's autovacuum is off, so what a load takes of the tmpfs does not hang on when a
    /// vacuum runs: a table keeps the space of the rows it deleted. A
    /// [`restart`](Self::restart) loses what the tmpfs held.
    ///
    /// # Panics
    ///
    /// Where `NURT_TEST_POSTGRES_TMPFS=1`, as [`dedicated`](Self::dedicated) panics, and where the
    /// server refuses the tablespace.
    pub async fn on_tmpfs(bytes: u64) -> Option<Self> {
        if env::var(TMPFS_VARIABLE).as_deref() != Ok("1") {
            say(&format!(
                "skipped, a server on a tmpfs starts only where {TMPFS_VARIABLE}=1"
            ));
            return None;
        }
        match started(Purpose::Tmpfs { bytes }).await {
            Ok(postgres) => Some(postgres),
            Err(failure) => {
                missing(&failure);
                None
            }
        }
    }

    /// Moves every table and index of `database` off the tmpfs onto the server's own disk, where
    /// the database keeps its tables from then on: room for a load that filled the tmpfs.
    ///
    /// Each table is locked while it moves, so a connection that holds one waits it out.
    ///
    /// # Panics
    ///
    /// Where the server is not [on a tmpfs](Self::on_tmpfs), cannot be reached, or refuses a
    /// move.
    pub async fn off_tmpfs(&self, database: &Database) {
        assert!(
            self.on_tmpfs,
            "off_tmpfs needs a server on a tmpfs, which `on_tmpfs` starts"
        );
        let own = self.superuser_client(&database.name).await;
        for kind in ["TABLE", "INDEX"] {
            let moved =
                format!("ALTER {kind} ALL IN TABLESPACE {TABLESPACE} SET TABLESPACE pg_default");
            setup(&own, &self.target, &moved).await;
        }
        let kept = format!(
            "ALTER DATABASE \"{}\" RESET default_tablespace",
            database.name
        );
        setup(&own, &self.target, &kept).await;
    }
}

/// Makes the tablespace on the tmpfs of `postgres`, a server started with one, whose databases
/// keep their tables there from then on.
pub(super) async fn tablespace(postgres: &mut Postgres) -> Result<(), Failure> {
    let parts = postgres.target.parts("postgres");
    let broken = |what: &'static str, source: tokio_postgres::Error| {
        let told = told(&source, &parts);
        Failure::Broken(SetupError::Server { what, told })
    };
    let client = connect(&postgres.target, "postgres")
        .await
        .map_err(|error| broken("connecting to the Postgres server", error))?;
    let made = format!("CREATE TABLESPACE {TABLESPACE} LOCATION '{TMPFS_DIRECTORY}'");
    client
        .batch_execute(&made)
        .await
        .map_err(|error| broken("making the tablespace on the tmpfs", error))?;
    postgres.on_tmpfs = true;
    Ok(())
}

/// Has the database `name` keep its tables on the tmpfs, where the role `user` may create them,
/// through `maintenance`, a superuser's client of the server `target` reaches.
pub(super) async fn kept(maintenance: &Client, target: &Target, name: &str, user: &str) {
    let granted = format!("GRANT CREATE ON TABLESPACE {TABLESPACE} TO \"{user}\"");
    setup(maintenance, target, &granted).await;
    let kept = format!("ALTER DATABASE \"{name}\" SET default_tablespace = {TABLESPACE}");
    setup(maintenance, target, &kept).await;
}
