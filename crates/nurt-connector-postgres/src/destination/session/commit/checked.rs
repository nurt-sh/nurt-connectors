//! What a commit checks of the rows its statements changed before it lands: each append's insert
//! against the rows its segments staged, unless a trigger or a rule of the table it inserts into
//! may change what an insert counts, then each delete from staging against its records.

use std::collections::BTreeSet;
use std::mem;

use nurt_connector::{ConnectorError, Result};

use super::super::super::database::{Answers, integer};
use super::clear::Deleting;

/// An append a commit publishes: the rows its segments staged, and the places in its flight of
/// its insert and of the read of whether the table it inserts into inserts otherwise.
pub(super) struct Counted {
    /// The table's name, as an error names it.
    pub(super) table: String,
    /// The rows its segments staged, which its insert inserts.
    pub(super) appends: u64,
    /// The place of its insert.
    pub(super) inserted: usize,
    /// The place of the read of whether a trigger or a rule may change what the insert counts.
    pub(super) otherwise: usize,
}

impl Counted {
    /// Refuses the append where `answers` say its insert inserted another count than its
    /// segments staged, and nothing may change what an insert of its table counts, as `Internal`:
    /// the commit lands nothing, since no retry of it in place finds a row its staging lost.
    ///
    /// Returns whether its count went unchecked, which leaves its staging to be deleted from.
    fn checked(&self, answers: &mut Answers) -> Result<bool> {
        let inserted = answers.changed(self.inserted);
        let otherwise = match &answers.rows(self.otherwise)[..] {
            [row] => match &row[..] {
                [answer] => integer(answer)? != 0,
                _ => return Err(answered_otherwise()),
            },
            _ => return Err(answered_otherwise()),
        };
        if otherwise || inserted == self.appends {
            return Ok(otherwise);
        }
        Err(ConnectorError::internal(format!(
            "the commit inserted {inserted} rows where its segments staged {}, as where a staged \
             row was changed outside the destination",
            self.appends
        ))
        .with_subject(format_args!("table {}", self.table)))
    }
}

/// The error of a read of whether a table inserts otherwise that answered no single value.
fn answered_otherwise() -> ConnectorError {
    ConnectorError::internal("the query of a table's insert triggers answered no single value")
}

/// What a flight a commit sends changes that the commit checks once the flight is answered.
#[derive(Default)]
pub(super) struct Checks {
    /// The appends it publishes.
    pub(super) counted: Vec<Counted>,
    /// The deletes from staging it runs.
    pub(super) deleting: Vec<Deleting>,
}

impl Checks {
    /// Refuses what `answers`, the answers of the flight these checks are of, say changed other
    /// rows than its records name: each append first, then each delete; leaves none to check.
    ///
    /// Returns the tables whose appends' counts it did not check.
    pub(super) fn checked(&mut self, answers: &mut Answers) -> Result<BTreeSet<String>> {
        let mut unchecked = BTreeSet::new();
        for counted in mem::take(&mut self.counted) {
            if counted.checked(answers)? {
                unchecked.insert(counted.table);
            }
        }
        for deletes in mem::take(&mut self.deleting) {
            deletes.checked(answers)?;
        }
        Ok(unchecked)
    }
}
