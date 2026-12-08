//! What the benches reach: rows as one binary `COPY` in the destination's own encoding, which a
//! bench's bare baseline sends.
//!
//! Built only with the `bench` feature, and not a surface to rely on.

#[cfg(test)]
mod tests;

use bytes::{Bytes, BytesMut};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{ConnectorError, Result, TYPE_UNSTORABLE};

use crate::types::{self, COPY_HEADER, COPY_TRAILER};

/// `batches`' rows as one binary `COPY` into columns declared `declared`, each as `format_type`
/// prints it: its header, each row's tuple as the destination encodes it, without the columns a
/// staging table adds, and its trailer.
///
/// # Errors
///
/// A `Data` error coded `type_unstorable` for a declared type the destination does not write, and
/// the destination's refusal of a value it does not store.
pub fn copy(batches: &[RecordBatch], declared: &[&str]) -> Result<Bytes> {
    let columns = declared
        .iter()
        .map(|text| {
            types::declared(text).ok_or_else(|| {
                let declared = nurt_connector::text::quoted(text, QUOTED_BYTES);
                ConnectorError::data(format!("{declared} names no type the destination writes"))
                    .with_code(TYPE_UNSTORABLE)
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let mut out = BytesMut::from(COPY_HEADER);
    for batch in batches {
        types::storable(batch, &columns)?;
        types::encode(batch, &columns, &[], 0, &mut out)?;
    }
    out.extend_from_slice(COPY_TRAILER);
    Ok(out.freeze())
}
