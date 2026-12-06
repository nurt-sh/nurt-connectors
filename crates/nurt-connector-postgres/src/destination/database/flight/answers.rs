//! What a flight's statements answered: each read's rows, each statement's count of the rows it
//! changed, up to the first the server refused, and that refusal with its place.

use nurt_connector::sqlgen::SqlValue;
use nurt_connector::{ConnectorError, Result};

/// What the statements of a flight answered, each at the place [`Flight`](super::Flight) gave
/// it, up to the first the server refused.
#[derive(Debug)]
pub(in crate::destination) struct Answers(pub(super) Vec<Answered>);

/// What a flight came to: what its statements answered, up to the first the server refused, and
/// that refusal, where there was one.
#[derive(Debug)]
pub(in crate::destination) struct Attempt {
    /// What the statements before the refused one answered, or all of them.
    pub(in crate::destination) answers: Answers,
    /// The statement the server refused, which aborted the transaction for every one after it.
    pub(in crate::destination) refused: Option<Refused>,
}

/// A statement of a flight the server refused: its place, and the connector's error of it.
#[derive(Debug)]
pub(in crate::destination) struct Refused {
    /// The place [`Flight`](super::Flight) gave it.
    pub(in crate::destination) place: usize,
    /// The connector's error of the refusal, as it would be were the statement run alone.
    pub(in crate::destination) error: ConnectorError,
}

/// What one statement of a flight answered.
#[derive(Debug)]
pub(super) enum Answered {
    /// The rows of a read, until they are taken.
    Rows(Option<Vec<Vec<SqlValue>>>),
    /// The rows a statement run changed, as the server counts them.
    Changed(u64),
    /// A simple query's end, which counts nothing.
    Done,
}

impl Answers {
    /// The rows the read at `place` returned.
    ///
    /// # Panics
    ///
    /// Where `place` is not a read of the flight, or its rows were taken: a bug of the caller's.
    pub(in crate::destination) fn rows(&mut self, place: usize) -> Vec<Vec<SqlValue>> {
        match self.0.get_mut(place) {
            Some(Answered::Rows(rows)) => rows.take(),
            _ => None,
        }
        .expect("the place of a read of the flight, taken once")
    }

    /// The rows the statement run at `place` changed, as the server counts them.
    ///
    /// # Panics
    ///
    /// Where `place` is not a statement the flight ran: a bug of the caller's.
    pub(in crate::destination) fn changed(&self, place: usize) -> u64 {
        match self.0.get(place) {
            Some(Answered::Changed(changed)) => *changed,
            _ => panic!("place {place} is no statement the flight ran"),
        }
    }
}

impl Attempt {
    /// What the flight's statements answered, or the error of the first the server refused.
    pub(super) fn answered(self) -> Result<Answers> {
        match self.refused {
            Some(refused) => Err(refused.error),
            None => Ok(self.answers),
        }
    }
}
