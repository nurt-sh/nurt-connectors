//! A proxy's cuts, each of the connection that sends the statement a test names, which the test
//! arms: before the statement, once it was sent, or once its answer was returned.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::Proxy;

/// When a proxy cuts a connection, by the simple query whose text starts with the SQL given, or,
/// before it alone, by the statement a Parse prepares whose text does, as the extended protocol
/// sends a statement that takes parameters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cut {
    /// Before the query, or the Parse of the statement, is forwarded to the server.
    Before(&'static str),
    /// Once the query is forwarded, before any of its answer is returned.
    ///
    /// The proxy holds the answer back until the server has sent all of it, so the query ran.
    AfterSent(&'static str),
    /// Once its whole answer is returned.
    AfterAnswered(&'static str),
}

impl Cut {
    /// The SQL the text of the statement the cut falls on starts with.
    pub(super) const fn sql(self) -> &'static str {
        match self {
            Self::Before(sql) | Self::AfterSent(sql) | Self::AfterAnswered(sql) => sql,
        }
    }
}

/// A cut [`Proxy::cut_when`] armed, which tells whether it has cut its connection.
///
/// A cut armed again in its place before any connection took it never fires.
#[derive(Clone, Debug)]
pub struct Armed(Arc<AtomicBool>);

impl Armed {
    /// Whether a connection sent the query the cut names and the proxy cut it there, as the cut
    /// says: before the query, or once its answer was held back or returned.
    pub fn fired(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// The text of the statement a Parse prepares, from `body`, the message past its type and length:
/// what follows the statement's name and its NUL.
pub(super) fn prepared(body: &[u8]) -> Option<&[u8]> {
    let name = body.iter().position(|byte| *byte == 0)?;
    body.get(name + 1..)
}

impl Proxy {
    /// Cuts the connection that next sends a simple query `when` matches, or a Parse it matches
    /// where it falls before it, as `when` says, once; what it returns tells whether it did.
    pub fn cut_when(&self, when: Cut) -> Armed {
        let fired = Arc::new(AtomicBool::new(false));
        *self.shared.armed.lock() = Some((when, Arc::clone(&fired)));
        Armed(fired)
    }
}
