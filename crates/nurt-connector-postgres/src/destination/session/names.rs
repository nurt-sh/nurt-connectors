//! The engine's catalog tables the session names itself, as the planner names them: those the
//! migration reads, and those an open checks the updates of.

#[cfg(test)]
mod tests;

/// Each pipeline's fence row, which every open and every commit updates.
pub(super) const EPOCHS: &str = "_nurt_epochs";

/// The tables each pipeline registers by path, whose rows a create's registration, or a
/// generation's, updates where one stands.
pub(super) const TABLES: &str = "_nurt_tables";

/// The pipeline that owns each table.
pub(super) const OWNERS: &str = "_nurt_owners";

/// A replaced table's generations still being filled.
pub(super) const GENERATIONS: &str = "_nurt_generations";
