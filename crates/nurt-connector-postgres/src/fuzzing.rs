//! What the fuzz targets reach: binary `COPY` decoding and the configuration's resolution.
//!
//! Built only with the `fuzzing` feature, and not a surface to rely on.

#[cfg(test)]
mod tests;

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use nurt_connector::ConnectorError;

use crate::ConnectionConfig;
use crate::types;

/// A column type Postgres stores, as `format_type` prints it.
#[derive(Clone, Copy, Debug)]
pub struct Native(types::Native);

impl Native {
    /// The type `text` names, such as `bigint` or `numeric(20,4)`; none for any other text.
    pub fn declared(text: &str) -> Option<Self> {
        types::declared(text).map(Self)
    }

    /// The Arrow type a column of this type is read into.
    fn data_type(self) -> DataType {
        match self.0 {
            types::Native::Boolean => DataType::Boolean,
            types::Native::SmallInt => DataType::Int16,
            types::Native::Integer => DataType::Int32,
            types::Native::BigInt => DataType::Int64,
            types::Native::Real => DataType::Float32,
            types::Native::Double => DataType::Float64,
            types::Native::Numeric { precision, scale } => {
                let scale = i8::try_from(scale).expect("a numeric's scale is at most 76");
                if precision <= 38 {
                    DataType::Decimal128(precision, scale)
                } else {
                    DataType::Decimal256(precision, scale)
                }
            }
            types::Native::Text | types::Native::Json | types::Native::Jsonb => DataType::Utf8,
            types::Native::Bytea => DataType::Binary,
            types::Native::Uuid => DataType::FixedSizeBinary(16),
            types::Native::Date => DataType::Date32,
            types::Native::Time => DataType::Time64(TimeUnit::Microsecond),
            types::Native::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            types::Native::TimestampTz => {
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
            }
        }
    }
}

/// The decoder of binary `COPY` data into batches of columns of the types it is made with.
#[derive(Debug)]
pub struct Decoder(types::Decoder);

impl Decoder {
    /// A decoder of tuples of `columns`, into batches of at most `rows` rows.
    pub fn new(columns: &[Native], rows: usize) -> Self {
        let fields: Vec<Field> = columns
            .iter()
            .enumerate()
            .map(|(index, column)| Field::new(format!("c{index}"), column.data_type(), true))
            .collect();
        let natives = columns.iter().map(|column| column.0).collect();
        Self(types::Decoder::new(
            Arc::new(Schema::new(fields)),
            natives,
            rows,
        ))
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
