//! A primary and a standby that streams from it, each a server of the test's own on a network of
//! the pair's, which a test promotes as a failover would.

use std::ffi::OsString;
use std::time::Duration;

use tokio::time::{self, Instant};
use tokio_postgres::Client;
use tokio_postgres::types::ToSql;

use super::container::{Network, Place, STANDBY_SLOT};
use super::error::{SetupError, told};
use super::{Database, Failure, Postgres, Purpose, find_runtime, missing, started_in};

/// How long the standby may take to stream from its primary as the pair starts, to replay what
/// the primary wrote, and to hold the primary's failover slots as they stand.
const REPLICATION_LIMIT: Duration = Duration::from_secs(90);

/// How long `pg_promote` waits for the promotion to end, in seconds.
const PROMOTION_SECONDS: i32 = 60;

/// How often a wait of the pair's looks again.
const LOOK_EVERY: Duration = Duration::from_millis(50);

/// A primary and a standby that streams from it, each a server of the caller's own, which
/// [`promote`](Self::promote) promotes.
///
/// Both run as [`Postgres::dedicated`]'s servers do, and decode logically. The standby copies the
/// primary as it starts, the databases and roles the testkit made there among it, and streams
/// from it through a physical slot of the primary's; it sends its oldest snapshot to the primary,
/// so no vacuum there removes a row one of its reads holds. From 17 it keeps each failover slot
/// of the primary's synchronized, and the primary sends a logical slot nothing the standby has
/// not received, so a slot the primary held survives a promotion.
#[derive(Debug)]
pub struct StandbyPair {
    primary: Postgres,
    standby: Postgres,
    network: Network,
}

impl StandbyPair {
    /// A primary and a standby streaming from it; `None` where none can run.
    ///
    /// Their majors are what `NURT_POSTGRES_VERSION` names, 18 where it names none. Their
    /// containers and their network are removed by [`remove`](Self::remove), or when the process
    /// that started them ends.
    ///
    /// # Panics
    ///
    /// Where `NURT_REQUIRE_POSTGRES=1` and no server can run, and where a server that should
    /// start, or the standby's stream, does not.
    pub async fn started() -> Option<Self> {
        match paired().await {
            Ok(pair) => Some(pair),
            Err(failure) => {
                missing(&failure);
                None
            }
        }
    }

    /// The primary, which a test makes its databases on, through [`Postgres::database`]; once
    /// the pair is [promoted](Self::promote), a server stopped.
    pub fn primary(&self) -> &Postgres {
        &self.primary
    }

    /// The standby, read only until the pair is [promoted](Self::promote), and the primary
    /// after.
    pub fn standby(&self) -> &Postgres {
        &self.standby
    }

    /// `database`, made on the primary, as the standby serves it: its host, port and CA the
    /// standby's, its role and its password the same.
    ///
    /// It is the same database: it is dropped, through the primary, as the last clone of either
    /// is; once the pair is promoted, the primary is stopped, and its drop says it failed.
    pub fn on_standby(&self, database: &Database) -> Database {
        let target = &self.standby.target;
        Database {
            host: target.host.clone(),
            port: target.port,
            ca: target.ca.clone(),
            ..database.clone()
        }
    }

    /// Returns once the standby has replayed everything the primary has written until now, as a
    /// test that makes or fills a table on the primary waits before it reads the standby.
    ///
    /// # Panics
    ///
    /// Where either server cannot be reached, and where the standby has not replayed it within
    /// 90 seconds.
    pub async fn caught_up(&self) {
        let primary = self.primary.superuser_client("postgres").await;
        let written: String = primary
            .query_one("SELECT pg_catalog.pg_current_wal_lsn()::text", &[])
            .await
            .and_then(|row| row.try_get(0))
            .unwrap_or_else(|error| {
                panic!("reading the primary's position: {}", self.said(&error))
            });
        let standby = self.standby.superuser_client("postgres").await;
        let replayed = "SELECT pg_catalog.pg_last_wal_replay_lsn() >= $1::text::pg_lsn";
        let caught_up = self.awaiting(&standby, replayed, &[&written]).await;
        assert!(
            caught_up,
            "the standby had not replayed the primary's {written} within {REPLICATION_LIMIT:?}"
        );
    }

    /// Promotes the standby, as a failover does: once each failover slot the primary holds is
    /// synchronized on the standby, from 17, stops the primary, then promotes the standby, and
    /// returns once it takes writes.
    ///
    /// A failover slot is synchronized once the standby keeps its copy, which it does only once
    /// the slot's consumer has moved it past where the copy began: one no consumer moves is waited
    /// for to the limit. The primary stops with a fast shutdown, which ends its sessions and sends
    /// the standby what it wrote before it ends, so the standby holds every transaction the
    /// primary answered was committed. The primary stays stopped: a client still pointed at it is refused, as one at a
    /// primary that failed over is, until it is pointed at the standby, as an address that moves
    /// with the promotion moves it.
    ///
    /// # Panics
    ///
    /// Where either server cannot be reached, where a failover slot is not synchronized within 90
    /// seconds, and where the standby is not promoted within a minute.
    pub async fn promote(&self) {
        if self.primary.major >= 17 {
            self.failover_slots_synchronized().await;
        }
        self.primary
            .container
            .as_ref()
            .expect("a pair's servers are the testkit's")
            .stop()
            .await;
        let standby = self.standby.superuser_client("postgres").await;
        let promoted: bool = standby
            .query_one(
                "SELECT pg_catalog.pg_promote(true, $1)",
                &[&PROMOTION_SECONDS],
            )
            .await
            .and_then(|row| row.try_get(0))
            .unwrap_or_else(|error| panic!("promoting the standby: {}", self.said(&error)));
        assert!(
            promoted,
            "the standby was not promoted within {PROMOTION_SECONDS} seconds"
        );
    }

    /// Removes both servers' containers, their files, and the pair's network.
    ///
    /// They are removed when the process that started them ends, whether or not this is called.
    pub async fn remove(&self) {
        self.standby.remove().await;
        self.primary.remove().await;
        self.network.remove().await;
    }

    /// Returns once the standby holds each failover slot of the primary's, as
    /// `pg_replication_slots` shows them on each: synchronized, kept, valid, and confirmed at
    /// least as far as the primary's was as this began.
    async fn failover_slots_synchronized(&self) {
        let primary = self.primary.superuser_client("postgres").await;
        let slots = primary
            .query(
                "SELECT slot_name::text, confirmed_flush_lsn::text \
                 FROM pg_catalog.pg_replication_slots WHERE failover AND NOT temporary",
                &[],
            )
            .await
            .unwrap_or_else(|error| panic!("reading the primary's slots: {}", self.said(&error)));
        let standby = self.standby.superuser_client("postgres").await;
        let held = "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots \
                    WHERE slot_name = $2 AND synced AND NOT temporary \
                    AND invalidation_reason IS NULL AND confirmed_flush_lsn >= $1::text::pg_lsn)";
        for slot in slots {
            let read = |index| {
                slot.try_get::<_, String>(index)
                    .unwrap_or_else(|error| panic!("reading a slot: {}", self.said(&error)))
            };
            let (name, confirmed) = (read(0), read(1));
            let synchronized = self.awaiting(&standby, held, &[&confirmed, &name]).await;
            assert!(
                synchronized,
                "the standby did not hold the failover slot {name} at {confirmed} within \
                 {REPLICATION_LIMIT:?}"
            );
        }
    }

    /// Whether `client` answers `sql`, a test of one boolean bound to `parameters`, true within
    /// [`REPLICATION_LIMIT`], asked every [`LOOK_EVERY`].
    async fn awaiting(
        &self,
        client: &Client,
        sql: &str,
        parameters: &[&(dyn ToSql + Sync)],
    ) -> bool {
        let until = Instant::now() + REPLICATION_LIMIT;
        loop {
            let answered = client
                .query_one(sql, parameters)
                .await
                .and_then(|row| row.try_get::<_, Option<bool>>(0))
                .unwrap_or_else(|error| panic!("{sql}: {}", self.said(&error)));
            if answered == Some(true) {
                return true;
            }
            if Instant::now() >= until {
                return false;
            }
            time::sleep(LOOK_EVERY).await;
        }
    }

    /// What either server said of `error`, the names and secrets of both left out.
    fn said(&self, error: &tokio_postgres::Error) -> String {
        let mut parts = self.primary.target.parts("postgres");
        parts.extend(self.standby.target.parts("postgres"));
        told(error, &parts)
    }
}

/// A primary on a network of its own, with the standby's slot, and a standby on that network that
/// copied the primary and streams from it.
///
/// What it started is removed where a later step fails.
async fn paired() -> Result<StandbyPair, Failure> {
    let runtime = find_runtime().await?;
    let network = Network::create(&runtime).await.map_err(Failure::Broken)?;
    let on_network = network.name().to_owned();
    let place = Place::Primary {
        network: on_network.clone(),
    };
    let primary = match started_in(runtime.clone(), Purpose::Test, place, None).await {
        Ok(primary) => primary,
        Err(failure) => {
            network.remove().await;
            return Err(failure);
        }
    };
    let standby = match standby_of(&primary, runtime, on_network).await {
        Ok(standby) => standby,
        Err(failure) => {
            primary.remove().await;
            network.remove().await;
            return Err(failure);
        }
    };
    Ok(StandbyPair {
        primary,
        standby,
        network,
    })
}

/// A standby of `primary`, on the network `network`, streaming from it through its slot, which
/// this makes first.
async fn standby_of(
    primary: &Postgres,
    runtime: OsString,
    network: String,
) -> Result<Postgres, Failure> {
    let parts = primary.target.parts("postgres");
    let broken = |what: &'static str, error: &tokio_postgres::Error| {
        let told = told(error, &parts);
        Failure::Broken(SetupError::Server { what, told })
    };
    let client = primary.superuser_client("postgres").await;
    client
        .query_one(
            "SELECT pg_catalog.pg_create_physical_replication_slot($1)",
            &[&STANDBY_SLOT],
        )
        .await
        .map_err(|error| broken("making the standby's slot", &error))?;
    let place = Place::Standby {
        network,
        primary: primary
            .container
            .as_ref()
            .expect("a pair's primary is the testkit's")
            .name()
            .to_owned(),
    };
    let password = primary.target.superuser.password.as_str();
    let standby = started_in(runtime, Purpose::Test, place, Some(password)).await?;
    let until = Instant::now() + REPLICATION_LIMIT;
    loop {
        let streaming: bool = client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_replication \
                 WHERE application_name = $1 AND state = 'streaming')",
                &[&STANDBY_SLOT],
            )
            .await
            .and_then(|row| row.try_get(0))
            .map_err(|error| broken("waiting for the standby to stream", &error))?;
        if streaming {
            return Ok(standby);
        }
        if Instant::now() >= until {
            standby.remove().await;
            return Err(Failure::Broken(SetupError::Server {
                what: "waiting for the standby to stream",
                told: format!("no stream within {REPLICATION_LIMIT:?}"),
            }));
        }
        time::sleep(LOOK_EVERY).await;
    }
}
