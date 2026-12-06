//! What a commit clears from staging once it has published every table: of each staging table,
//! the rows it published and those its abandoned segments staged, each delete checked against
//! the records of its segments.

use std::collections::BTreeMap;

use nurt_connector::sqlgen::{Clear, Owned, SqlPlanner, Staged};
use nurt_connector::{CommitMeta, Epoch, PipelineId, Result, SegmentSet};

use super::super::super::database::{Answers, Flight, Tx, query};
use super::super::super::dialect::Postgres;
use super::super::owners::owned;
use super::staged_segment;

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

/// Adds to `flight`, once every table is published, the deletes clearing each of `staging` of
/// the rows `pipeline`'s session at `epoch` published from it in `meta`'s segments and staged in
/// its abandoned ones, which [`Deleting::checked`] checks once the flight is answered; then the
/// segments forgotten, the commit's and any it abandoned.
pub(super) fn cleared(
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    meta: &CommitMeta,
    staging: BTreeMap<String, Staging<'_>>,
    flight: &mut Flight,
) -> Result<Vec<Deleting>> {
    let mut deleting = Vec::with_capacity(staging.len());
    for Staging { owned, staged } in staging.into_values() {
        let sets = [&meta.segments, &meta.abandoned];
        let clear = planner.clear(&owned, &staged, epoch, sets)?;
        let deletes = clear.delete.iter();
        let places = deletes.map(|removal| flight.run(removal.statement.clone()));
        let places = places.collect();
        deleting.push(Deleting { clear, places });
    }
    flight.run_kept(planner.forget(pipeline, epoch, &meta.segments)?);
    if !meta.abandoned.is_empty() {
        flight.run_kept(planner.forget(pipeline, epoch, &meta.abandoned)?);
    }
    Ok(deleting)
}
