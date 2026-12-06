//! How the destination's commits cleared their staging tables: each commit tells, at debug level,
//! how it cleared each staging, emptied or why it deleted instead, which a subscriber of the
//! bench's process counts, a run's apart from the next's.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Level, Metadata, Subscriber};

/// The words a commit tells a clear by: emptied, or deleted from because its rows were fewer than
/// the destination empties a staging of, its table's count was not checked, the catalog records
/// another segment of it, its lock was refused, the read under the lock did not allow it, or its
/// emptying was refused.
pub(crate) const OUTCOMES: [&str; 7] = [
    "emptied",
    "few",
    "uncounted",
    "others",
    "locked",
    "decided",
    "refused",
];

/// The clears told since the process began, by outcome, in the order of [`OUTCOMES`].
static TOLD: [AtomicU64; 7] = [const { AtomicU64::new(0) }; 7];

/// How many clears a run's commits came to, by outcome, in the order of [`OUTCOMES`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Clears([u64; 7]);

impl Clears {
    /// The clears told since the process began.
    pub(crate) fn told() -> Self {
        Self(TOLD.each_ref().map(|told| told.load(Ordering::Relaxed)))
    }

    /// The clears told since `before`, an earlier [`Clears::told`].
    pub(crate) fn since(self, before: Self) -> Self {
        let mut since = [0; 7];
        for ((since, now), then) in since.iter_mut().zip(self.0).zip(before.0) {
            *since = now.saturating_sub(then);
        }
        Self(since)
    }

    /// Whether a clear was deleted from because its lock was refused.
    pub(crate) const fn locked(self) -> bool {
        self.0[4] > 0
    }
}

impl fmt::Display for Clears {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut told = OUTCOMES.iter().zip(self.0).filter(|(_, count)| *count > 0);
        let Some((outcome, count)) = told.next() else {
            return f.write_str("none");
        };
        write!(f, "{count} {outcome}")?;
        for (outcome, count) in told {
            write!(f, ", {count} {outcome}")?;
        }
        Ok(())
    }
}

/// Counts each clear a commit of the process tells, from now on: once a process, as a process
/// has one subscriber.
///
/// # Panics
///
/// Where the process has a subscriber already.
pub(crate) fn count() {
    tracing::subscriber::set_global_default(Counting)
        .expect("no other tracing subscriber is the process's");
}

/// The subscriber that counts the clears a commit tells, and hears nothing else.
struct Counting;

impl Subscriber for Counting {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        if self.enabled(metadata) {
            Interest::always()
        } else {
            Interest::never()
        }
    }

    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event() && metadata.fields().field("cleared").is_some()
    }

    fn max_level_hint(&self) -> Option<tracing::level_filters::LevelFilter> {
        Some(tracing::level_filters::LevelFilter::from_level(
            Level::DEBUG,
        ))
    }

    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        event.record(&mut Outcome);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}

/// Counts the outcome an event's `cleared` field names.
struct Outcome;

impl Visit for Outcome {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() != "cleared" {
            return;
        }
        if let Some(place) = OUTCOMES.iter().position(|outcome| *outcome == value) {
            TOLD[place].fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {}
}
