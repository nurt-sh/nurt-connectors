//! What a commit clears from staging once it has published every table: each staging table that
//! holds nothing a later commit publishes is emptied, and every other has the rows the commit
//! published and those its abandoned segments staged deleted, each delete checked against the
//! records of its segments.
//!
//! A staging is emptied only where its records name [`EMPTIES_FROM`] rows or more, and its
//! table's count was checked, which covers the rows of an append the commit read. The commit reads
//! whether the catalog records a segment of the table it does not clear, its `others`. Where it
//! records none, the commit takes, in a savepoint, a lock of the staging against every other
//! session that fails rather than waits, then reads in a statement of its own, so on a snapshot
//! taken once the lock was granted, whether that still holds and, its `deciding`, for an append
//! whether the records of the commit's segments and its abandoned ones still name the rows the
//! commit read, and for a keyed table whether the staging holds those rows and nothing else.
//! Where it does, the staging is emptied. So a flush of one of the commit's own segments that
//! landed after the commit read their records is never emptied unchecked: the staging is deleted
//! from instead, and the delete's check against what the commit read refuses the commit. A lock
//! another session holds, as a flush in flight or an autovacuum does, a deciding read that does
//! not allow emptying, or a refused emptying, as of a role without the privilege, rolls back to
//! the savepoint, which lets go of the lock, and deletes instead; any other refusal of the lock
//! ends the commit.
//!
//! A refused statement aborts every one after it until the rollback, so each staging is locked
//! in turn, in a flight that ends with its deciding read, and its emptying heads the next flight.
//! Where a staging is deleted from instead, the commit rolls back to its savepoint at once, in a
//! round trip of its own, since a flight prepares what it sends before it sends anything, which
//! an aborted transaction refuses; its deletes head the next flight, and an emptying refused
//! sends that flight again with the deletes in its place.

use std::collections::{BTreeMap, BTreeSet};
use std::mem;

use nurt_connector::codes::LOCK_TIMEOUT;
use nurt_connector::sqlgen::{Clear, Owned, SqlPlanner, SqlValue, Staged, Statement};
use nurt_connector::{CommitMeta, ConnectorError, Epoch, PipelineId, Result, SegmentSet};

use super::super::super::database::{
    Answers, Attempt, Flight, Refused, Tx, integer, query, recovered,
};
use super::super::super::dialect::Postgres;
use super::super::owners::owned;
use super::checked::Checks;
use super::staged_segment;

/// The fewest rows a staging table's records name that a commit empties it of rather than
/// deleting them: below them, deleting the rows takes less than emptying the table, whose cost is
/// its own whatever its rows, a new file and the catalog's rows.
///
/// Measured on 2026-12-06 by a probe of the clear's statements as the engine planned them at
/// `48f716480`, on a Postgres 18 server started as the bench's, its staging indexed by epoch and
/// segment and holding one append's rows alone, the clear in a transaction of its own and each
/// statement timed by `psql` in the server's container, in two rounds by the owner's call: the
/// clear and its `COMMIT` took 2.3–2.4 ms by `DELETE` and 5.1–6.4 ms by emptying at 100 rows,
/// 2.8–3.1 ms and 4.2–6.1 ms at 1,000, and 6.5–7.5 ms and 4.0–4.2 ms at 10,000, the smallest of
/// the three sizes at which emptying took less in every round. The probe's deciding read of an
/// append read whether the catalog records another segment of the table; the engine's sums the
/// rows the commit's segments' records name besides, in the same read of the table's records,
/// which the probe did not time.
pub(in crate::destination::session) const EMPTIES_FROM: u64 = 10_000;

/// The savepoint a staging table is locked in.
const SAVEPOINT: &str = "_nurt_clear";

/// Whether a staging table whose records name `rows` rows is emptied where nothing else stops it.
pub(super) const fn empties(rows: u64) -> bool {
    rows >= EMPTIES_FROM
}

/// What turns index and bitmap scans back to what the session has them as, once the publish an
/// [`in_order`] readied has run.
pub(super) const SCANS_RESTORED: &str =
    "SET LOCAL enable_indexscan TO DEFAULT; SET LOCAL enable_bitmapscan TO DEFAULT";

/// The statement that turns index and bitmap scans off, until [`SCANS_RESTORED`], where the
/// catalog records no segment of the table `owned` names but those of `meta`, the commit at
/// `epoch`, and those it abandons, so that the append it publishes next reads a staging that
/// holds only its rows in their order, not through its index; none where `staged`, the table's
/// rows the commit staged, are fewer than a staging is emptied of.
///
/// It reads within itself whether the table is alone in the catalog
/// ([`SqlPlanner::alone`], a clear's `others`), so it costs no round trip, and takes no lock: a
/// flush that stages after the read costs the publish time, never a row, since the publish keeps
/// its predicate.
pub(super) fn in_order(
    planner: &SqlPlanner<Postgres>,
    owned: &Owned<'_>,
    staged: &[Staged],
    epoch: Epoch,
    meta: &CommitMeta,
) -> Result<Option<Statement>> {
    let rows = staged
        .iter()
        .fold(0, |rows, staged| staged.rows.saturating_add(rows));
    if !empties(rows) {
        return Ok(None);
    }
    let sets = [&meta.segments, &meta.abandoned];
    let others = planner.alone(owned.pipeline(), owned.name(), epoch, sets)?;
    let alone = format!("({}) = 0", others.sql);
    let set = |setting: &str| {
        format!(
            "pg_catalog.set_config('{setting}', CASE WHEN {alone} THEN 'off' \
             ELSE pg_catalog.current_setting('{setting}') END, true)"
        )
    };
    Ok(Some(Statement {
        sql: format!(
            "SELECT {}, {}",
            set("enable_indexscan"),
            set("enable_bitmapscan")
        ),
        params: others.params,
    }))
}

/// A staging table a commit clears: the witness of its table, and what the commit's segments and
/// its abandoned ones staged in it, a generation and merge key a row.
pub(super) struct Staging<'t> {
    pub(super) owned: Owned<'t>,
    pub(super) staged: Vec<Staged>,
}

/// Adds to `staging` what this session staged in `abandoned`, segments the load abandoned, which
/// nothing publishes, beside the witness of each table the commit published nothing of.
pub(super) async fn abandoned<'t>(
    tx: &'t Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    abandoned: &SegmentSet,
    staging: &mut BTreeMap<String, Staging<'t>>,
) -> Result<()> {
    for row in query(tx, &planner.staged(pipeline, epoch, abandoned)?).await? {
        let (staged, _) = staged_segment(&row)?;
        if let Some(cleared) = staging.get_mut(&staged.name) {
            cleared.staged.push(staged);
            continue;
        }
        let owned = owned(tx, planner, pipeline, &staged.name).await?;
        let name = staged.name.clone();
        staging.insert(
            name,
            Staging {
                owned,
                staged: vec![staged],
            },
        );
    }
    Ok(())
}

/// Adds to `flight` the forgetting of the segments `pipeline`'s session at `epoch` cleared for
/// `meta`, once every staging is cleared: the commit's, and any it abandoned.
pub(super) fn forgotten(
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    meta: &CommitMeta,
    flight: &mut Flight,
) -> Result<()> {
    flight.run_kept(planner.forget(pipeline, epoch, &meta.segments)?);
    if !meta.abandoned.is_empty() {
        flight.run_kept(planner.forget(pipeline, epoch, &meta.abandoned)?);
    }
    Ok(())
}

/// The deletes clearing one staging table, each at its place in the flight that runs it.
pub(super) struct Deleting {
    clear: Clear,
    places: Vec<usize>,
}

impl Deleting {
    /// Refuses a delete, as `answers` count what it removed, that removed other rows than the
    /// records of its segments name, as `Internal`: the commit lands nothing.
    pub(super) fn checked(&self, answers: &Answers) -> Result<()> {
        for (removal, place) in self.clear.delete.iter().zip(&self.places) {
            self.clear.removed(removal, answers.changed(*place))?;
        }
        Ok(())
    }
}

/// How a commit cleared a staging table: emptied it, or why it deleted its rows instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Cleared {
    /// Emptied: it held nothing a later commit publishes.
    Emptied,
    /// Deleted: its records name fewer rows than [`EMPTIES_FROM`].
    Few,
    /// Deleted: a trigger or a rule of its table may change what an insert counts, so the count
    /// that covers an append's emptying was not checked.
    Uncounted,
    /// Deleted: the catalog records a segment of its table that the commit does not clear.
    Others,
    /// Deleted: its lock was refused, as where another session holds one, as a flush in flight
    /// or an autovacuum does.
    Locked,
    /// Deleted: read under its lock, the catalog records a segment of its table the commit does
    /// not clear; or, of an append, the records of the commit's segments name other rows than the
    /// commit read, as where a flush of one of them landed after the read; or it holds a row the
    /// commit's records do not name.
    Decided,
    /// Deleted: its emptying was refused, as where the role may not empty it.
    Refused,
}

impl Cleared {
    /// The word the commit tells it by, at debug level, which a bench counts.
    pub(super) const fn told(self) -> &'static str {
        match self {
            Self::Emptied => "emptied",
            Self::Few => "few",
            Self::Uncounted => "uncounted",
            Self::Others => "others",
            Self::Locked => "locked",
            Self::Decided => "decided",
            Self::Refused => "refused",
        }
    }
}

/// A staging table's clear, as the commit plans and decides it.
struct Table {
    /// The name of its table.
    name: String,
    clear: Clear,
    /// The lock of the staging that fails rather than waits.
    lock: String,
    /// The emptying of the staging.
    empty: String,
    /// How it is cleared, once that is decided.
    cleared: Option<Cleared>,
}

/// What the next flight of a clear sends first: what earlier flights decided.
#[derive(Clone, Copy, Debug)]
enum Owed {
    /// The deletes from the staging of the table at this place.
    Deletes(usize),
    /// The emptying of the staging of the table at this place, then its savepoint released.
    Emptied(usize),
}

/// The staging tables a commit clears once it has published every table.
pub(super) struct Clearing {
    tables: Vec<Table>,
    /// The deletes the first flight sends: those of each staging decided as it was planned.
    owed: Vec<Owed>,
}

impl Clearing {
    /// Plans how `pipeline`'s session at `epoch` clears each of `staging` of `meta`'s segments
    /// and its abandoned ones; decides to delete from each whose records name fewer rows than
    /// [`EMPTIES_FROM`], or whose table is one of `unchecked`, those whose counts were not
    /// checked.
    pub(super) fn planned(
        planner: &SqlPlanner<Postgres>,
        epoch: Epoch,
        meta: &CommitMeta,
        staging: BTreeMap<String, Staging<'_>>,
        unchecked: &BTreeSet<String>,
    ) -> Result<Self> {
        let mut tables = Vec::with_capacity(staging.len());
        let mut owed = Vec::new();
        for (name, Staging { owned, staged }) in staging {
            let rows = staged
                .iter()
                .fold(0, |rows, staged| staged.rows.saturating_add(rows));
            let clear = planner.clear(&owned, &staged, epoch, [&meta.segments, &meta.abandoned])?;
            let (Some(lock), Some(empty)) = (&clear.lock, &clear.empty) else {
                return Err(ConnectorError::internal(
                    "the dialect plans no emptying of its staging under a lock",
                )
                .with_subject(format_args!("table {name}")));
            };
            let (lock, empty) = (lock.sql.clone(), empty.sql.clone());
            let cleared = if !empties(rows) {
                Some(Cleared::Few)
            } else if unchecked.contains(&name) {
                Some(Cleared::Uncounted)
            } else {
                None
            };
            if cleared.is_some() {
                owed.push(Owed::Deletes(tables.len()));
            }
            tables.push(Table {
                name,
                clear,
                lock,
                empty,
                cleared,
            });
        }
        Ok(Self { tables, owed })
    }

    /// Clears every staging in `tx`, `flight`, which may hold statements before, sent first with
    /// what the clear adds, and `tail` added to the last flight; refuses what [`Checks`] refuses
    /// of each flight.
    pub(super) async fn ended(
        mut self,
        tx: &Tx<'_>,
        mut flight: Flight,
        checks: &mut Checks,
        tail: &(dyn Fn(&mut Flight) -> Result<()> + Sync),
    ) -> Result<()> {
        let mut owed = mem::take(&mut self.owed);
        let undecided: Vec<usize> = (0..self.tables.len())
            .filter(|&at| self.tables[at].cleared.is_none())
            .collect();
        if !undecided.is_empty() {
            self.owe(&owed, &mut flight, checks);
            let others: Vec<(usize, usize)> = undecided
                .into_iter()
                .map(|at| (at, flight.query(self.tables[at].clear.others.clone())))
                .collect();
            let mut answers = flight.send(tx).await?;
            let unchecked = checks.checked(&mut answers)?;
            owed = Vec::new();
            let mut alone = Vec::new();
            for (at, place) in others {
                let table = &mut self.tables[at];
                let cleared = if unchecked.contains(&table.name) {
                    Cleared::Uncounted
                } else if table.clear.empties(answer(&answers.rows(place))?)? {
                    alone.push(at);
                    continue;
                } else {
                    Cleared::Others
                };
                table.cleared = Some(cleared);
                owed.push(Owed::Deletes(at));
            }
            for at in alone {
                owed = self.decided(tx, at, owed, checks).await?;
            }
            flight = Flight::default();
        }
        self.finished(tx, flight, owed, checks, tail).await?;
        for table in &self.tables {
            let cleared = table.cleared.map(Cleared::told);
            tracing::debug!(
                table = table.name,
                cleared,
                "a commit cleared a staging table"
            );
        }
        Ok(())
    }

    /// Decides whether the staging of the table at `at` is emptied: sends `owed`, then locks the
    /// staging in a savepoint and reads `deciding`; returns what the next flight owes.
    async fn decided(
        &mut self,
        tx: &Tx<'_>,
        at: usize,
        mut owed: Vec<Owed>,
        checks: &mut Checks,
    ) -> Result<Vec<Owed>> {
        loop {
            let mut flight = Flight::default();
            let emptying = self.owe(&owed, &mut flight, checks);
            let table = &self.tables[at];
            flight.simple(format!("SAVEPOINT {SAVEPOINT}"), "taking a savepoint");
            let locked = flight.simple(table.lock.clone(), "locking a staging table");
            let deciding = flight.query(table.clear.deciding.clone());
            let Attempt {
                mut answers,
                refused,
            } = flight.attempt(tx).await?;
            let Some(refused) = refused else {
                checks.checked(&mut answers)?;
                let table = &mut self.tables[at];
                if table.clear.empties(answer(&answers.rows(deciding))?)? {
                    table.cleared = Some(Cleared::Emptied);
                    return Ok(vec![Owed::Emptied(at)]);
                }
                table.cleared = Some(Cleared::Decided);
                rolled_back(tx).await?;
                return Ok(vec![Owed::Deletes(at)]);
            };
            if held_elsewhere(&refused, locked) {
                checks.checked(&mut answers)?;
                self.tables[at].cleared = Some(Cleared::Locked);
                rolled_back(tx).await?;
                return Ok(vec![Owed::Deletes(at)]);
            }
            owed = self.recovered(tx, emptying, refused).await?;
        }
    }

    /// Sends `owed`, then what `tail` adds, in `flight`, which may hold statements before; sends
    /// it again from the rollback where the role may not empty the staging it empties.
    async fn finished(
        &mut self,
        tx: &Tx<'_>,
        mut flight: Flight,
        mut owed: Vec<Owed>,
        checks: &mut Checks,
        tail: &(dyn Fn(&mut Flight) -> Result<()> + Sync),
    ) -> Result<()> {
        loop {
            let emptying = self.owe(&owed, &mut flight, checks);
            tail(&mut flight)?;
            let Attempt {
                mut answers,
                refused,
            } = flight.attempt(tx).await?;
            let Some(refused) = refused else {
                checks.checked(&mut answers)?;
                return Ok(());
            };
            owed = self.recovered(tx, emptying, refused).await?;
            flight = Flight::default();
        }
    }

    /// What the next flight owes where `refused` ended one, whose emptying `emptying` places,
    /// with the place of its table: where it refused that emptying, as for a role without the
    /// privilege, the staging's deletes, once `tx` is rolled back to its savepoint; otherwise the
    /// refusal, which ends the commit.
    ///
    /// An emptying is owed alone, so no delete of the flight it heads was sent before it.
    async fn recovered(
        &mut self,
        tx: &Tx<'_>,
        emptying: Option<(usize, usize)>,
        refused: Refused,
    ) -> Result<Vec<Owed>> {
        match emptying {
            Some((place, at)) if refused.place == place => {
                self.tables[at].cleared = Some(Cleared::Refused);
                rolled_back(tx).await?;
                Ok(vec![Owed::Deletes(at)])
            }
            _ => Err(refused.error),
        }
    }

    /// Adds `owed` to `flight`, and the check of each delete of it to `checks`; returns the place
    /// of the emptying among them, where there is one, with the place of its table.
    fn owe(
        &self,
        owed: &[Owed],
        flight: &mut Flight,
        checks: &mut Checks,
    ) -> Option<(usize, usize)> {
        let mut emptying = None;
        for owed in owed {
            match *owed {
                Owed::Deletes(at) => {
                    let clear = &self.tables[at].clear;
                    let deletes = clear.delete.iter();
                    let places = deletes.map(|removal| flight.run(removal.statement.clone()));
                    let places = places.collect();
                    let clear = clear.clone();
                    checks.deleting.push(Deleting { clear, places });
                }
                Owed::Emptied(at) => {
                    let empty = self.tables[at].empty.clone();
                    let place = flight.simple(empty, "emptying a staging table");
                    let release = format!("RELEASE SAVEPOINT {SAVEPOINT}");
                    flight.simple(release, "releasing a savepoint");
                    emptying = Some((place, at));
                }
            }
        }
        emptying
    }
}

/// Whether `refused`, which ended the flight that took a staging's lock at `locked`, is that lock
/// refused because another session holds one, which the commit meets by deleting instead.
///
/// Any other refusal there, as a cancel's or a permission's, ends the commit, as every refusal
/// in a commit does but a held lock's and an emptying's.
pub(super) fn held_elsewhere(refused: &Refused, locked: usize) -> bool {
    refused.place == locked && refused.error.code() == Some(LOCK_TIMEOUT)
}

/// Rolls `tx` back to the savepoint a staging was locked in, which lets go of its lock and
/// recovers the transaction from a refusal after it, alone: what a flight prepares, it prepares
/// before it sends anything, which an aborted transaction refuses.
async fn rolled_back(tx: &Tx<'_>) -> Result<()> {
    let back = format!("ROLLBACK TO SAVEPOINT {SAVEPOINT}; RELEASE SAVEPOINT {SAVEPOINT}");
    recovered(tx, &back).await
}

/// The integer `rows`, what [`Clear::others`] or [`Clear::deciding`] answered, holds, its only
/// value.
fn answer(rows: &[Vec<SqlValue>]) -> Result<i64> {
    match rows {
        [row] => match &row[..] {
            [answer] => integer(answer),
            _ => Err(answered_otherwise()),
        },
        _ => Err(answered_otherwise()),
    }
}

/// The error of a read deciding a staging's clear that answered no single value.
fn answered_otherwise() -> ConnectorError {
    ConnectorError::internal("the query deciding a staging's clear answered no single value")
}
