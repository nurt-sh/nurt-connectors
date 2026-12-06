//! The engine's SQL planner driven on Postgres as the reference session drives it on SQLite:
//! one transaction a step, the planner's own statements, and every result read back from the
//! tables.
//!
//! These sit beside the destination, not under the dialect or the runner, since a plan crosses
//! both: the dialect writes it, the runner binds and reads it, and the planner's SQL is what the
//! database takes or refuses.
//!
//! They test the planner's SQL on Postgres apart from the destination's session. The harness,
//! `session::Session`, is a copy of the reference's session, not `PostgresSession`, which the
//! session's own tests and the integration tests drive: it dials as the destination does, with
//! its role and settings, and runs the planner's statements in the order the session runs them,
//! but where the session does more, it does not follow:
//!
//! - it takes no lock: neither a pipeline's nor a schema's advisory lock, nor a staging table's
//!   before it stages, so it says nothing of the order the session takes its locks in;
//! - it stages each row by the planner's one-row `INSERT`, not by binary `COPY` through
//!   `stage_bulk`, and checks no value before it is sent;
//! - its open checks no grant and reads no state; its commit analyzes no staging, leaves
//!   `synchronous_commit` as the server has it, and checks a commit against the fence row
//!   alone, not against its own epoch;
//! - it creates a table's indexes each time it readies the table, and notes the columns it staged
//!   by table for its whole life, where the session notes them by segment;
//! - its transactions run at the server's default isolation, and a step that fails panics, where
//!   the session answers an error of the engine's kinds.

mod append;
mod cell;
mod changes;
mod fixtures;
mod history;
mod lifecycle;
mod session;
mod state;
mod steps;
