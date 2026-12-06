//! A Postgres server for benches, and the databases a bench's runs measure.
//!
//! [`Postgres::bench`] starts a server with [`SETTINGS`] and its image's defaults otherwise, its
//! data on a named volume on the host's disk, which is removed with it. Each run of a bench takes
//! a database of its own, [`Postgres::copy`] of one that holds what the run starts from, and
//! [`Postgres::discard`]s it once its checks are done; [`Postgres::checkpoint`] leaves the server
//! nothing to write back before a run starts. [`Postgres::memory`] reads what the server's
//! container holds of memory while a run loads, and whether its limit killed a process.

mod memory;
#[cfg(test)]
mod tests;

pub use self::memory::{Memory, MemoryEvents};
use crate::postgres::{Purpose, missing, started, token};
use crate::{Database, Postgres};

/// What a bench server runs with beyond its image's defaults, each `name=value`: every write
/// synced to disk, each commit answered once its record is, and 1 GB of shared buffers.
pub const SETTINGS: [&str; 3] = ["fsync=on", "synchronous_commit=on", "shared_buffers=1GB"];

impl Postgres {
    /// A server of the caller's own for benches, which the testkit starts whatever
    /// `NURT_TEST_POSTGRES_URL` says, with [`SETTINGS`], its data on a named volume of the
    /// container runtime's, on the host's disk; `None` where none can run.
    ///
    /// Its major is what `NURT_POSTGRES_VERSION` names, 18 where it names none; where
    /// `NURT_BENCH_SERVER_CORES` lists CPUs, such as `4-15`, its container runs on those alone.
    /// Its container's memory limit, swap included, is 6 GiB, or what `NURT_TEST_POSTGRES_MEMORY`
    /// names.
    /// [`remove`](Self::remove) removes its container and then its volume; both are removed when
    /// the process that started it ends, whether or not that is called.
    ///
    /// # Panics
    ///
    /// Where `NURT_REQUIRE_POSTGRES=1` and no server can run, and where a server that should
    /// start does not.
    pub async fn bench() -> Option<Self> {
        match started(Purpose::Bench).await {
            Ok(postgres) => Some(postgres),
            Err(failure) => {
                missing(&failure);
                None
            }
        }
    }

    /// A new database holding what `template` holds, its files copied, which `template`'s role
    /// reaches as it reaches `template`; nothing may be connected to `template`.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached, or refuses the copy.
    pub async fn copy(&self, template: &Database) -> Database {
        let copy = template.named(format!("nurt_{}", token()));
        let maintenance = self.superuser_client("postgres").await;
        // Copying the files writes no WAL for them, which a measured run would otherwise sync.
        let create = format!(
            "CREATE DATABASE \"{}\" TEMPLATE \"{}\" STRATEGY FILE_COPY",
            copy.name, template.name
        );
        self.setup(&maintenance, &create).await;
        // A database's own grants are not copied with it.
        let revoke = format!("REVOKE ALL ON DATABASE \"{}\" FROM PUBLIC", copy.name);
        self.setup(&maintenance, &revoke).await;
        let grant = format!(
            "GRANT CONNECT ON DATABASE \"{}\" TO \"{}\"",
            copy.name, copy.user
        );
        self.setup(&maintenance, &grant).await;
        copy
    }

    /// Drops `database`, ending every connection to it first.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached, or refuses the drop.
    pub async fn discard(&self, database: &Database) {
        let maintenance = self.superuser_client("postgres").await;
        let drop = format!("DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)", database.name);
        self.setup(&maintenance, &drop).await;
    }

    /// The memory of the server's container, read from its cgroup on this host: the container the
    /// testkit started for this server, or the testkit's container that publishes the port
    /// `NURT_TEST_POSTGRES_URL` reaches it on; `None` where the server is in no such container,
    /// as a server of the user's own is not, or the host keeps no cgroup that limits its memory.
    pub async fn memory(&self) -> Option<Memory> {
        self.cgroup().await.map(Memory::new)
    }

    /// Writes every page that changed to disk, as a checkpoint does, so a run that starts next
    /// starts with none left to write back.
    ///
    /// # Panics
    ///
    /// Where the server cannot be reached, or refuses the checkpoint.
    pub async fn checkpoint(&self) {
        let maintenance = self.superuser_client("postgres").await;
        self.setup(&maintenance, "CHECKPOINT").await;
    }
}
