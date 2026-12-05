//! The statements a connection keeps prepared: those whose text is the same from one use to the
//! next, whose plan reads no statistics and whose values are the destination's own, prepared once
//! a connection and then run by name.

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::{fmt, mem};

#[cfg(test)]
use nurt_connector::sqlgen::SqlValue;
use parking_lot::Mutex;
use tokio_postgres::Statement;

/// The most statements a connection keeps: past it, whichever was used longest ago is closed.
pub(crate) const KEPT: usize = 256;

/// How many times a change outside the destination made the statements its connections keep
/// stale, which every connection of the destination shares: a connection that kept its
/// statements at an earlier count lets them go before it uses one.
#[derive(Clone, Debug, Default)]
pub(crate) struct Generation(Arc<AtomicU64>);

impl Generation {
    fn now(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// The statements a connection keeps prepared, by their text, at most [`KEPT`].
///
/// A statement's text holds identifiers and never a value; none is logged, and `Debug` says only
/// how many are kept. Each is the connection's alone, and is closed when it is no longer kept, or
/// ends with its connection.
#[derive(Default)]
pub(crate) struct Statements {
    generation: Generation,
    kept: Mutex<Kept>,
    /// How many statements are being prepared on the connection: one whose call was dropped
    /// before its answer is left on the server, where nothing keeps it or closes it.
    preparing: AtomicUsize,
}

#[derive(Default)]
struct Kept {
    by_text: HashMap<String, Entry>,
    /// The time of the last use: each lookup that finds a statement, and each statement kept,
    /// takes the next.
    used: u64,
    /// The [`Generation`] the statements were kept at.
    generation: u64,
    /// The values each statement was last bound with, by its text.
    #[cfg(test)]
    bound: HashMap<String, Vec<SqlValue>>,
}

/// A statement kept, and when it was last used.
struct Entry {
    statement: Statement,
    used: u64,
}

impl Kept {
    /// Every statement kept before `generation` was last made stale, taken out to be closed.
    fn stale_since(&mut self, generation: u64) -> HashMap<String, Entry> {
        if self.generation == generation {
            return HashMap::new();
        }
        self.generation = generation;
        mem::take(&mut self.by_text)
    }
}

impl Statements {
    /// The statements of a connection whose statements are made stale with those of every
    /// connection that shares `generation`.
    pub(crate) fn of(generation: &Generation) -> Self {
        Self {
            generation: generation.clone(),
            kept: Mutex::new(Kept {
                generation: generation.now(),
                ..Kept::default()
            }),
            preparing: AtomicUsize::new(0),
        }
    }

    /// Notes that a statement is being prepared on the connection.
    pub(crate) fn preparation_sent(&self) {
        self.preparing.fetch_add(1, Ordering::SeqCst);
    }

    /// Notes that a statement being prepared on the connection was answered.
    pub(crate) fn preparation_answered(&self) {
        self.preparing.fetch_sub(1, Ordering::SeqCst);
    }

    /// Whether a call was dropped while a statement it prepared on the connection was unanswered,
    /// which may have left the statement on the server, unrecorded.
    pub(crate) fn unsettled(&self) -> bool {
        self.preparing.load(Ordering::SeqCst) > 0
    }

    /// Lets go of every statement kept, once the server let go of every statement it held for
    /// the connection, those a dropped call left there among them.
    pub(crate) fn deallocated(&self) {
        let closed = mem::take(&mut self.kept.lock().by_text);
        self.preparing.store(0, Ordering::SeqCst);
        // A close of a statement the server no longer holds is no error.
        drop(closed);
    }

    /// The statement kept for the text `sql`, where there is one, which counts as a use.
    pub(crate) fn get(&self, sql: &str) -> Option<Statement> {
        let mut kept = self.kept.lock();
        let stale = kept.stale_since(self.generation.now());
        kept.used += 1;
        let now = kept.used;
        let found = kept.by_text.get_mut(sql).map(|entry| {
            entry.used = now;
            entry.statement.clone()
        });
        drop(kept);
        // Closed once the lock is released: dropping a statement sends its close.
        drop(stale);
        found
    }

    /// Keeps `statement`, prepared from the text `sql`; where that makes more than [`KEPT`],
    /// whichever was used longest ago is no longer kept.
    pub(crate) fn keep(&self, sql: &str, statement: Statement) {
        let mut kept = self.kept.lock();
        let stale = kept.stale_since(self.generation.now());
        kept.used += 1;
        let used = kept.used;
        kept.by_text
            .insert(sql.to_owned(), Entry { statement, used });
        let oldest = (kept.by_text.len() > KEPT)
            .then(|| {
                let oldest = kept.by_text.iter().min_by_key(|(_, entry)| entry.used);
                oldest.map(|(text, _)| text.clone())
            })
            .flatten();
        let closed = oldest.and_then(|text| kept.by_text.remove(&text));
        drop(kept);
        drop((stale, closed));
    }

    /// No longer keeps the statement of the text `sql`, which closes it.
    pub(crate) fn forget(&self, sql: &str) {
        let closed = self.kept.lock().by_text.remove(sql);
        drop(closed);
    }

    /// Lets go of every statement this connection keeps, and has every connection that shares its
    /// [`Generation`] let go of its own before it uses one: something outside the destination made
    /// a statement stale, which may have made any of theirs stale too.
    pub(crate) fn stale(&self) {
        self.generation.0.fetch_add(1, Ordering::SeqCst);
        let mut kept = self.kept.lock();
        let closed = kept.stale_since(self.generation.now());
        drop(kept);
        drop(closed);
    }

    /// How many statements are kept.
    #[cfg(test)]
    pub(crate) fn count(&self) -> usize {
        self.kept.lock().by_text.len()
    }

    /// Notes that the statement of the text `sql` was bound with `values`.
    #[cfg(test)]
    pub(crate) fn note(&self, sql: &str, values: &[SqlValue]) {
        let mut kept = self.kept.lock();
        kept.bound.insert(sql.to_owned(), values.to_vec());
    }

    /// Each statement kept, with the values it was last bound with.
    #[cfg(test)]
    pub(crate) fn bound(&self) -> Vec<(String, Vec<SqlValue>)> {
        let kept = self.kept.lock();
        let texts = kept.by_text.keys();
        let bound = texts.filter_map(|text| Some((text.clone(), kept.bound.get(text)?.clone())));
        bound.collect()
    }
}

impl fmt::Debug for Statements {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Statements")
            .field("kept", &self.kept.lock().by_text.len())
            .finish_non_exhaustive()
    }
}
