//! What a test sets up before a harness that builds a runtime for each of its runs, and refuses to
//! run within one, as the engine's cancellation harness, `nurt_testkit::cancel`, does.

/// What `work` comes to, run to its end on a current-thread runtime of its own, which has ended
/// once this returns: so a harness that refuses to run within a runtime, as
/// `nurt_testkit::cancel::at_every_wait` does, can follow.
///
/// `work` may reach a server, as [`Postgres::shared`](crate::Postgres::shared) does, and make what
/// the runs read; whatever it spawns, as a client's connection, ends with its runtime, so each
/// run makes its own clients.
///
/// # Panics
///
/// Where it is called within a tokio runtime, and where `work` panics.
pub fn before_runs<T>(work: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a current-thread runtime builds")
        .block_on(work)
}
