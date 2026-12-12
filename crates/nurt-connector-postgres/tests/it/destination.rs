//! The destination through its public surface: what a session opens, checks, creates and discards
//! (`session`), what a table writer stages (`writer`), what a commit publishes and refuses
//! (`commit`), the round trips each takes (`trips`), its loads through the engine's facade in each
//! write mode (`loads`), and one load through each placement (`placements`).
//!
//! Its certification, its secret scan, its faults and its soak are in the top-level modules of
//! those names, which the shared configuration selects by name.

mod commit;
pub(crate) mod loads;
mod placements;
mod session;
mod trips;
mod writer;
