//! Arrow to binary `COPY`: whether Postgres stores every value of a batch, and the batch's rows as
//! the tuples `COPY … FROM STDIN (FORMAT binary)` reads.
//!
//! A column arrives at its table's type or a narrower one the column holds, in any Arrow encoding
//! of it the engine sends, dictionaries included. Each value is written as itself: a time or a
//! timestamp in any unit as Postgres's microseconds where it is exact to one, a decimal as its own
//! digits under its column's scale. A value Postgres would round, cut or read as another, and one
//! it would refuse for its text, its calendar, its digits or its JSON, is refused before a byte is
//! written, naming its column and its row, never itself.
mod arrays;
mod jsonb;
#[cfg(test)]
mod tests;
mod values;

use bytes::{BufMut as _, BytesMut};
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::{ArrayRef, RecordBatch};
use nurt_connector::arrow_buffer::NullBuffer;
use nurt_connector::arrow_schema::Field;
use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::text;
use nurt_connector::{
    ConnectorError, LimitExceeded, Result, TEXT_UNSTORABLE, TYPE_UNSTORABLE, VALUE_OUT_OF_RANGE,
    VALUE_UNREPRESENTABLE,
};

use super::{Native, ROW_BYTES};
use arrays::Keys;
use values::Values;

/// A field's length that says it is null.
const NULL_FIELD: i32 = -1;

/// The most bytes of text and bytes one row may hold.
///
/// Postgres forms a row whole, before it moves long values out of line, in one allocation of at
/// most 1 GiB less a byte, and moves no value out of line near 1 GiB; past either it fails with
/// an internal error, `XX000`. It stores a row of `1_000_000_000` bytes, compressible or not, and
/// the rest of a row, of fixed widths, numerics of at most 50 bytes and headers, takes far less
/// than what lies between.
const MAX_ROW: usize = 1_000_000_000;

/// Checks that the destination can store every value of `batch`'s columns as `columns` declares
/// them, before anything is sent.
///
/// A refusal is a `Data` error naming the column, and the row's index in the batch where one row
/// is refused, never the value, coded as the SDK codes refused values:
/// [`LIMIT_EXCEEDED`](nurt_connector::LIMIT_EXCEEDED) for a row longer than Postgres stores, with
/// the limit; [`TYPE_UNSTORABLE`] for a column of an Arrow type its table's column does not hold;
/// [`TEXT_UNSTORABLE`] for text holding or JSON escaping a NUL; [`VALUE_OUT_OF_RANGE`] for a value
/// outside what its column stores; and [`VALUE_UNREPRESENTABLE`] for a time or a timestamp finer
/// than a microsecond.
pub(crate) fn storable(batch: &RecordBatch, columns: &[Native]) -> Result<()> {
    within(batch, columns, MAX_ROW)
}

/// [`storable`], with rows of at most `limit` bytes of text and bytes.
///
/// A value that takes its row past `limit` is refused at it whatever else would refuse it, as a
/// size beyond a limit comes first among the codes of a refused value.
fn within(batch: &RecordBatch, columns: &[Native], limit: usize) -> Result<()> {
    let mut sizes = vec![0; batch.num_rows()];
    for column in resolved(batch, columns)? {
        for (row, size) in sizes.iter_mut().enumerate() {
            let Some(index) = column.rows.value(row) else {
                continue;
            };
            *size += column.values.bytes(index);
            if *size > limit {
                let exceeded = LimitExceeded {
                    name: ROW_BYTES,
                    limit: u64::try_from(limit).unwrap_or(u64::MAX),
                    actual: u64::try_from(*size).unwrap_or(u64::MAX),
                };
                return Err(ConnectorError::exceeds(exceeded).context(subject(column.name, row)));
            }
            column
                .values
                .check(index)
                .map_err(|refusal| refusal.at(column.name, row))?;
        }
    }
    Ok(())
}

/// Appends `batch`'s rows to `out` as binary COPY tuples, each starting with `leading`, already
/// encoded as `leading_fields` fields.
///
/// Writes no header and no trailer. `batch` is one [`storable`] accepted for the target's types,
/// which may differ from `columns`, the types it is staged as. A date, a time or a timestamp
/// [`storable`] would refuse is refused here alike, since writing one converts it; any other value
/// it would refuse reaches Postgres, which refuses it. After an error `out` holds part of a tuple,
/// and is to be dropped.
pub(crate) fn encode(
    batch: &RecordBatch,
    columns: &[Native],
    leading: &[u8],
    leading_fields: u16,
    out: &mut BytesMut,
) -> Result<()> {
    let resolved = resolved(batch, columns)?;
    let fields = usize::from(leading_fields) + resolved.len();
    let fields = i16::try_from(fields).map_err(|_| {
        ConnectorError::internal(format!(
            "a tuple of {fields} fields, more than binary COPY counts"
        ))
    })?;
    for row in 0..batch.num_rows() {
        out.put_i16(fields);
        out.put_slice(leading);
        for column in &resolved {
            match column.rows.value(row) {
                Some(index) => column
                    .values
                    .write(index, out)
                    .map_err(|refusal| refusal.at(column.name, row))?,
                None => out.put_i32(NULL_FIELD),
            }
        }
    }
    Ok(())
}

/// Every column of `batch`, as `columns` declares them; a `Data` error for one whose Arrow type its
/// column does not hold.
fn resolved<'a>(batch: &'a RecordBatch, columns: &[Native]) -> Result<Vec<Column<'a>>> {
    if columns.len() != batch.num_columns() {
        return Err(ConnectorError::internal(format!(
            "a batch of {} columns is written as {} columns",
            batch.num_columns(),
            columns.len()
        )));
    }
    batch
        .schema_ref()
        .fields()
        .iter()
        .zip(batch.columns())
        .zip(columns)
        .map(|((field, array), native)| Column::new(field, array, *native))
        .collect()
}

/// Why a value is not stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Refusal {
    /// Text holding a NUL.
    Nul,
    /// A value outside what its column stores.
    OutOfRange,
    /// A time or a timestamp finer than a microsecond.
    Unrepresentable,
}

impl Refusal {
    /// The `Data` error refusing the value of `column` at `row`, which it does not name.
    fn at(self, column: &str, row: usize) -> ConnectorError {
        let (code, reason) = match self {
            Self::Nul => (
                TEXT_UNSTORABLE,
                "holds a NUL, which Postgres's text does not store",
            ),
            Self::OutOfRange => (VALUE_OUT_OF_RANGE, "lies outside what its column stores"),
            Self::Unrepresentable => (
                VALUE_UNREPRESENTABLE,
                "is finer than the microsecond Postgres keeps",
            ),
        };
        ConnectorError::data(format!("the value {reason}"))
            .with_code(code)
            .context(subject(column, row))
    }
}

/// The value of `column` at `row` of a batch, as a refusal names it: its column quoted as the SDK
/// quotes a name.
fn subject(column: &str, row: usize) -> String {
    format!("{}, row {row}", named(column))
}

/// `column`, as a refusal names it.
fn named(column: &str) -> String {
    format!("column {}", text::quoted(column, QUOTED_BYTES))
}

/// A batch's column, as it is written.
struct Column<'a> {
    name: &'a str,
    values: Values<'a>,
    rows: Rows<'a>,
}

impl<'a> Column<'a> {
    /// `array`, the column `field` names, as the column of `native` takes it; a `Data` error
    /// where that column does not hold its type.
    fn new(field: &'a Field, array: &'a ArrayRef, native: Native) -> Result<Self> {
        let (rows, values) = if let Some(dictionary) = array.as_any_dictionary_opt() {
            let values = dictionary.values();
            let keys = Keys::new(dictionary.keys()).map(|keys| (keys, values.nulls()));
            let nulls = dictionary.keys().nulls();
            (
                keys.map(|keys| Rows {
                    nulls,
                    keys: Some(keys),
                }),
                values,
            )
        } else {
            let nulls = array.nulls();
            (Some(Rows { nulls, keys: None }), array)
        };
        let extension = nurt_connector::Field::extension_type(field);
        let values = Values::new(native, values.as_ref(), extension.as_ref());
        let rows_and_values = rows.zip(values).ok_or_else(|| {
            ConnectorError::data(format!(
                "its Arrow type {} is not one a column of {native} holds",
                field.data_type()
            ))
            .with_code(TYPE_UNSTORABLE)
            .context(named(field.name()))
        })?;
        let (rows, values) = rows_and_values;
        Ok(Self {
            name: field.name(),
            values,
            rows,
        })
    }
}

/// Which value of its column each row holds.
struct Rows<'a> {
    /// Which rows are null: the column's own, or a dictionary's keys'.
    nulls: Option<&'a NullBuffer>,
    /// For a dictionary, its keys, and which of the values they name are null.
    keys: Option<(Keys<'a>, Option<&'a NullBuffer>)>,
}

impl Rows<'_> {
    /// The index of the value `row` holds, none where it holds a null.
    fn value(&self, row: usize) -> Option<usize> {
        if self.nulls.is_some_and(|nulls| nulls.is_null(row)) {
            return None;
        }
        let Some((keys, nulls)) = self.keys else {
            return Some(row);
        };
        let index = keys.index(row);
        (!nulls.is_some_and(|nulls| nulls.is_null(index))).then_some(index)
    }
}
