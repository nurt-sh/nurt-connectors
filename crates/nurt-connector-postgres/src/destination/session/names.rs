//! The engine's catalog tables the session names itself, as the planner names them: those the
//! migration reads, and those the session's transactions delete from or update.

#[cfg(test)]
mod tests;

/// Each pipeline's fence row, which every open and every commit updates.
pub(super) const EPOCHS: &str = "_nurt_epochs";

/// Each pipeline's state, whose records a commit deletes and writes again.
pub(super) const STATE: &str = "_nurt_state";

/// The tables each pipeline registers by path, whose rows a create's registration, or a
/// generation's, updates where one stands.
pub(super) const TABLES: &str = "_nurt_tables";

/// The pipeline that owns each table.
pub(super) const OWNERS: &str = "_nurt_owners";

/// A replaced table's generations still being filled.
pub(super) const GENERATIONS: &str = "_nurt_generations";

/// What each session staged, by segment.
pub(super) const SEGMENTS: &str = "_nurt_segments";
