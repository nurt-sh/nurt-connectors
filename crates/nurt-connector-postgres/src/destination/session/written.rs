//! The columns a session's table writers staged rows with, which its commits publish them with.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nurt_connector::{GenerationId, SegmentId, SegmentSet, TableRef};
use parking_lot::Mutex;

/// The columns the session's table writers staged rows with, by segment, then by table and the
/// generation of it the rows fill.
///
/// A commit publishes only what its own session staged, and the catalog records no columns of
/// it.
#[derive(Clone, Debug, Default)]
pub(super) struct Written(Arc<Mutex<BTreeMap<SegmentId, Columns>>>);

/// The columns rows of each table, and of each generation of it, were staged with.
pub(super) type Columns = BTreeMap<(String, Option<GenerationId>), BTreeSet<String>>;

impl Written {
    /// Notes that rows of `table` were staged in `segment` with `columns`.
    pub(super) fn note(
        &self,
        table: &TableRef,
        segment: SegmentId,
        columns: impl IntoIterator<Item = String>,
    ) {
        let staging = (table.name.to_string(), table.generation);
        let mut noted = self.0.lock();
        let noted = noted
            .entry(segment)
            .or_default()
            .entry(staging)
            .or_default();
        noted.extend(columns);
    }

    /// The columns noted of each table and generation in `segments`.
    pub(super) fn of(&self, segments: &SegmentSet) -> Columns {
        let mut columns = Columns::new();
        let noted = self.0.lock();
        for (_, of_segment) in noted.iter().filter(|(id, _)| segments.contains(**id)) {
            for (staging, names) in of_segment {
                let held = columns.entry(staging.clone()).or_default();
                held.extend(names.iter().cloned());
            }
        }
        columns
    }

    /// Forgets what was noted in `segments`, which a commit published or abandoned.
    pub(super) fn forget(&self, segments: &SegmentSet) {
        self.0
            .lock()
            .retain(|segment, _| !segments.contains(*segment));
    }
}
