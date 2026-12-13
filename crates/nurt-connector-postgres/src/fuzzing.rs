//! What the fuzz targets reach: binary `COPY` decoding, the resolution of the connection's and the
//! source's configuration, the login inspector, and a source's read started from the state its
//! stream stored.
//!
//! Built only with the `fuzzing` feature, and not a surface to rely on.

#[cfg(test)]
mod tests;

use bytes::Bytes;
use nurt_connector::ConnectorError;
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_schema::DataType;

use crate::connect::login::{Allowed, Follower, Method, Progress, Stop};
use crate::source;
use crate::types::{self, BatchLimits, CatalogColumn, Tree, Typed, reading};
use crate::{ConnectionConfig, PostgresSourceConfig};

/// The batch a decoder answers, the SDK's, which a target reads without naming Arrow itself.
pub use nurt_connector::arrow_array::RecordBatch;

/// The kind of a refusal, the SDK's, which a target reads without naming the SDK itself.
pub use nurt_connector::ConnectorErrorKind;

/// The code of a refused cursor, the SDK's: one no read of its table sends, or one that does not
/// decode.
pub use nurt_connector::codes::CURSOR_INVALID;

/// The code of a refused partition, one no plan of its table names.
pub const PARTITION_INVALID: &str = source::fuzzing::PARTITION_INVALID;

/// A table the source reads, made up as discovery would find it in `public`: one of each way the
/// source reads a table, which a target starts reads of from a stored state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Table {
    /// `log (n bigint NOT NULL)`, of no key: read whole, by no ordering, as `whole`.
    Keyless,
    /// `t (k bigint PRIMARY KEY, n bigint NOT NULL)`: read by its key, whole, as `whole:<tag>`, or
    /// in ranges of it, as `r:<tag>:<low>:<high>`.
    Keyed,
    /// `orders (id bigint, line integer, PRIMARY KEY (id, line))`: read by a key of two columns.
    Composite,
    /// `events (n bigint PRIMARY KEY, at timestamptz NOT NULL)`, given the cursor column `at`: read
    /// by it, as `cursor:<tag>:at`.
    Cursor,
}

impl Table {
    /// Every table, one of each way the source reads one.
    pub const ALL: [Self; 4] = [Self::Keyless, Self::Keyed, Self::Composite, Self::Cursor];
}

/// Starts a read of `table` from a stored state, as a read starts before it asks anything of the
/// server: `cursor`, where there is one, decoded as the SDK decodes a stream's cursor, the part of
/// the table the partition `id` reads, and where the read starts in it.
///
/// None where the SDK refuses the id or the cursor before a source is given either: an id that is
/// empty, longer than 256 bytes or holds a control character, or a cursor of more than 4 MiB.
pub fn start(table: Table, id: &str, cursor: Option<&[u8]>) -> Option<Result<(), ConnectorError>> {
    source::fuzzing::started(table, id, cursor)
}

/// A column as a source reads it: of a base type `format_type` names, or an array of one.
#[derive(Clone, Debug)]
pub struct Column(types::Reading);

impl Column {
    /// A column of the base type `declared`, such as `bigint` or `numeric(20,4)`, as a source
    /// reads one, or of an array of it where `array`: any other text names a type read as its
    /// text.
    pub fn read(declared: &str, array: bool) -> Self {
        let declared = if array {
            format!("{declared}[]")
        } else {
            declared.to_owned()
        };
        let column = CatalogColumn {
            name: String::new(),
            declared,
            typtype: b'b',
            array,
            tree: Tree::default(),
            not_null: false,
            domain: false,
            collation: None,
            typed: Typed::default(),
        };
        Self(reading(&column, false))
    }
}

/// The decoder of binary `COPY` data into batches of columns of the types it is made with.
#[derive(Debug)]
pub struct Decoder(types::Decoder);

impl Decoder {
    /// A decoder of tuples of `columns`, into batches of at most `rows` rows, each ended before a
    /// row that would take its values past `aim` bytes, of rows whose values take at most
    /// `row_bytes`.
    ///
    /// It refuses the special values a source's read refuses, and names a refused row by its
    /// columns read as text, as a read names one by its key.
    pub fn new(columns: &[Column], rows: usize, aim: usize, row_bytes: usize) -> Self {
        let mut read = Vec::with_capacity(columns.len());
        let mut key = Vec::new();
        for (index, Column(reading)) in columns.iter().enumerate() {
            let mut column: types::Column = reading.column();
            column.field = column.field.with_name(format!("c{index}"));
            if column.native == types::Native::Text {
                key.push(index);
            }
            read.push(column);
        }
        let limits = BatchLimits {
            rows,
            aim,
            row_bytes,
        };
        Self(types::Decoder::new(read, limits, key))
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

/// The bytes the values of `batch` take, as a decoder counts them toward its limit: a value of
/// text or bytes its bytes and the four of its offset, and any other value, or a null, the width
/// of its slot, a boolean one.
///
/// # Panics
///
/// Where `batch` holds a column of a type no decoder reads into.
pub fn bytes_held(batch: &RecordBatch) -> usize {
    let mut bytes = 0;
    for column in batch.columns() {
        let rows = column.len();
        let values = match column.data_type() {
            // A decoder's arrays are its builders' whole buffers, never slices of them.
            DataType::Utf8 => column.as_string::<i32>().value_data().len(),
            DataType::Binary => column.as_binary::<i32>().value_data().len(),
            _ => 0,
        };
        let width = match column.data_type() {
            DataType::Utf8 | DataType::Binary => 4,
            DataType::Boolean => 1,
            DataType::FixedSizeBinary(width) => usize::try_from(*width).expect("a width"),
            other => other
                .primitive_width()
                .expect("a column a decoder reads into"),
        };
        bytes += values + width * rows;
    }
    bytes
}

/// Resolves `config` to the connection it names, which is not shown: only whether it does.
pub fn resolve(config: &ConnectionConfig) -> Result<(), ConnectorError> {
    config.resolved().map(|_target| ())
}

/// Resolves a source's `config` as the source does before it connects: its connection, and the
/// fields of its own the engine's limits bound.
pub fn resolve_source(config: &PostgresSourceConfig) -> Result<(), ConnectorError> {
    config.checked()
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
