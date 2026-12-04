//! The engine's SQL planner driven on Postgres as the reference session drives it on SQLite:
//! one transaction a step, the planner's own statements, and every result read back from the
//! tables.
//!
//! These sit beside the destination, not under the dialect or the runner, since a plan crosses
//! both: the dialect writes it, the runner binds and reads it, and the planner's SQL is what the
//! database takes or refuses.

mod append;
mod cell;
mod changes;
mod fixtures;
mod history;
mod lifecycle;
mod session;
mod state;
mod steps;
