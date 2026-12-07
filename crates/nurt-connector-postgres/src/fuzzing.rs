//! What the fuzz targets reach: binary `COPY` decoding, the configuration's resolution and the
//! login inspector.
//!
//! Built only with the `fuzzing` feature, and not a surface to rely on.

#[cfg(test)]
mod tests;

use arrow_array::RecordBatch;
use arrow_schema::Field;
use bytes::Bytes;
use nurt_connector::ConnectorError;

use crate::ConnectionConfig;
use crate::connect::login::{Allowed, Follower, Method, Progress, Stop};
use crate::types::{self, BatchLimits, Column, Special};

/// A column type Postgres stores, as `format_type` prints it.
#[derive(Clone, Copy, Debug)]
pub struct Native(types::Native);

impl Native {
    /// The type `text` names, such as `bigint` or `numeric(20,4)`; none for any other text.
    pub fn declared(text: &str) -> Option<Self> {
        types::declared(text).map(Self)
    }
}

/// The decoder of binary `COPY` data into batches of columns of the types it is made with.
#[derive(Debug)]
pub struct Decoder(types::Decoder);

impl Decoder {
    /// A decoder of tuples of `columns`, into batches of at most `rows` rows whose values take at
    /// most `bytes` bytes.
    ///
    /// It refuses special values as a source's read does: a date's or a timestamp's infinities,
    /// a numeric's `NaN` and infinities, and a `json` value that is a string, as an array whose
    /// lower bound is not 1 is read. It names a refused row by its `text` columns, as a read
    /// names one by its key.
    pub fn new(columns: &[Native], rows: usize, bytes: usize) -> Self {
        let mut read = Vec::with_capacity(columns.len());
        let mut key = Vec::new();
        for (index, Native(native)) in columns.iter().enumerate() {
            let special = match native {
                types::Native::Date | types::Native::Timestamp | types::Native::TimestampTz => {
                    Some(Special::OutOfRange)
                }
                types::Native::Numeric { .. } => Some(Special::NotANumber),
                types::Native::Json => Some(Special::LowerBound),
                _ => None,
            };
            if *native == types::Native::Text {
                key.push(index);
            }
            read.push(Column {
                field: Field::new(format!("c{index}"), native.data_type(), true),
                native: *native,
                special,
            });
        }
        Self(types::Decoder::new(read, BatchLimits { rows, bytes }, key))
    }

    /// Takes the next chunk of the stream; answers a batch each time one fills, and the next of
    /// those a chunk held when given an empty one.
    pub fn push(&mut self, chunk: Bytes) -> Result<Option<RecordBatch>, ConnectorError> {
        self.0.push(chunk)
    }

    /// The last batch, once the stream ended.
    pub fn finish(self) -> Result<Option<RecordBatch>, ConnectorError> {
        self.0.finish()
    }
}

/// Resolves `config` to the connection it names, which is not shown: only whether it does.
pub fn resolve(config: &ConnectionConfig) -> Result<(), ConnectorError> {
    config.resolved().map(|_target| ())
}

/// What the inspector of a login answers after some of the server's bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// The login has not ended.
    Following,
    /// `AuthenticationOk` went by.
    Done,
    /// The server asked for cleartext, which is not allowed: the connection ends.
    CleartextRefused,
    /// The server asked for MD5, which is not allowed: the connection ends.
    Md5Refused,
    /// The server's messages are not the protocol's: the connection ends.
    Malformed,
}

impl Verdict {
    /// Whether the connection ended.
    pub fn ends_the_connection(self) -> bool {
        !matches!(self, Self::Following | Self::Done)
    }
}

/// The inspector that follows the server's side of a login, as the stream wrapper runs it.
#[derive(Debug)]
pub struct Inspector {
    follower: Follower,
    allowed: Allowed,
}

impl Inspector {
    /// An inspector under what the configuration allows.
    pub fn new(cleartext: bool, md5: bool) -> Self {
        Self {
            follower: Follower::default(),
            allowed: Allowed { cleartext, md5 },
        }
    }

    /// Takes the next bytes the server sent.
    pub fn follow(&mut self, bytes: &[u8]) -> Verdict {
        match self.follower.follow(bytes, self.allowed) {
            Ok(Progress::Following) => Verdict::Following,
            Ok(Progress::Done) => Verdict::Done,
            Err(Stop::Refused(Method::Cleartext)) => Verdict::CleartextRefused,
            Err(Stop::Refused(Method::Md5)) => Verdict::Md5Refused,
            Err(Stop::Malformed) => Verdict::Malformed,
        }
    }

    /// Whether the server has asked for a password, in any way.
    pub fn asked_for_password(&self) -> bool {
        self.follower.asked_for_password()
    }
}
