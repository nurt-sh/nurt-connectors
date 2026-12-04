//! Arrow to binary `COPY`: whether Postgres stores every value of a batch, and the batch's rows as
//! the tuples `COPY … FROM STDIN (FORMAT binary)` reads.
//!
//! A column arrives at its table's type or a narrower one the column holds, in any Arrow encoding
//! of it the engine sends, dictionaries included. Each value is written as itself: a time or a
//! timestamp in any unit as Postgres's microseconds where it is exact to one, a decimal as its own
//! digits under its column's scale. A value Postgres would round, cut or read as another, and one
//! it would refuse for its text, its calendar, its digits or its JSON, is refused before a byte is
//! written, naming its column and its row, never itself.

#[cfg(test)]
mod tests;

use std::iter::{Copied, Peekable};
use std::slice;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray,
    LargeBinaryArray, LargeStringArray, RecordBatch, StringArray, StringViewArray,
};
use arrow_buffer::{NullBuffer, ScalarBuffer, i256};
use arrow_schema::{DataType, Field, TimeUnit};
use bytes::{BufMut as _, BytesMut};
use nurt_connector::{ConnectorError, DecimalType, LogicalType, Result};
use postgres_protocol::types as binary;

use super::{
    DAY_MICROS, FIRST_DAY, FIRST_MICROS, LAST_DAY, NUMERIC_NEGATIVE, Native, POSTGRES_EPOCH_DAYS,
    POSTGRES_EPOCH_MICROS,
};

/// The code of text holding a NUL, or JSON escaping one, which Postgres's text does not store.
pub(crate) const TEXT_UNSTORABLE: &str = "text_unstorable";

/// The code of a value outside what its column stores: a date or a timestamp outside Postgres's
/// calendar, a time outside a day, a decimal of more digits than its column, a JSON number
/// `jsonb` does not hold, or a value that takes its row past what Postgres stores.
pub(crate) const VALUE_OUT_OF_RANGE: &str = "value_out_of_range";

/// The code of a time or a timestamp finer than the microsecond, which Postgres keeps.
pub(crate) const VALUE_UNREPRESENTABLE: &str = "value_unrepresentable";

/// The code of a column of an Arrow type its table's column does not hold.
pub(crate) const TYPE_UNSTORABLE: &str = "type_unstorable";

/// What binary `COPY` data starts with: its signature, no flags and no header extension.
pub(crate) const COPY_HEADER: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";

/// What binary `COPY` data ends with: a field count of -1.
pub(crate) const COPY_TRAILER: &[u8] = &[0xff, 0xff];

/// A field's length that says it is null.
const NULL_FIELD: i32 = -1;

/// The version byte a `jsonb` value's binary form starts with.
pub(super) const JSONB_VERSION: u8 = 1;

/// The digits of a numeric's binary form, in base 10000, each holding four decimal digits.
const NUMERIC_BASE: u64 = 10_000;

/// The base-10000 digits a numeric of 256 bits needs, and one more where its fraction is padded.
const NUMERIC_DIGITS: usize = 21;

/// What a value is cut into on its way to base-10000 digits: 16 decimal digits, four base-10000
/// digits, which 64 bits hold.
const NUMERIC_CHUNK: i128 = 10_000_000_000_000_000;

/// The largest exponent a `jsonb` number may have: what Postgres 15 reads, one less than later
/// majors do.
const JSONB_EXPONENT: i64 = 1_073_741_822;

/// The most digits a `jsonb` number may have after its point.
const JSONB_SCALE: i64 = 16_383;

/// The highest power of ten a `jsonb` number's leading digit may have: base-10000 weight 32767.
const JSONB_POWER: i64 = 131_071;

/// The most bytes of text and bytes one row may hold.
///
/// Postgres forms a row whole, before it moves long values out of line, in one allocation of at
/// most 1 GiB less a byte, and moves no value out of line near 1 GiB; past either it fails with
/// an internal error (SQLSTATE `XX000`). It stores a row of 1,000,000,000 bytes, compressible or
/// not, and the rest of a row, of fixed widths, numerics of at most 50 bytes and headers, takes
/// far less than what lies between.
const MAX_ROW: usize = 1_000_000_000;

/// Checks that the destination can store every value of `batch`'s columns as `columns` declares
/// them, before anything is sent.
///
/// A refusal is a `Data` error naming the column, and the row's index in the batch where one row
/// is refused, never the value: `type_unstorable` for a column of an Arrow type its table's column
/// does not hold, `text_unstorable` for text holding or JSON escaping a NUL, `value_out_of_range`
/// for a value outside what its column stores or a row longer than Postgres stores, and
/// `value_unrepresentable` for a time or a timestamp finer than a microsecond.
pub(crate) fn storable(batch: &RecordBatch, columns: &[Native]) -> Result<()> {
    within(batch, columns, MAX_ROW)
}

/// [`storable`], with rows of at most `limit` bytes of text and bytes.
fn within(batch: &RecordBatch, columns: &[Native], limit: usize) -> Result<()> {
    let mut sizes = vec![0; batch.num_rows()];
    for column in resolved(batch, columns)? {
        for (row, size) in sizes.iter_mut().enumerate() {
            let Some(index) = column.rows.value(row) else {
                continue;
            };
            column
                .values
                .check(index)
                .map_err(|refusal| refusal.at(column.name, row))?;
            *size += column.values.bytes(index);
            if *size > limit {
                return Err(Refusal::Long.at(column.name, row));
            }
        }
    }
    Ok(())
}

/// Appends `batch`'s rows to `out` as binary COPY tuples, each starting with `leading`, already
/// encoded as `leading_fields` fields.
///
/// Writes no header and no trailer. `batch` is one [`storable`] accepted. A date, a time or a
/// timestamp it would refuse is refused here alike, since writing one converts it; any other value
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

/// Writes `value`, an integer of `scale` digits after the point, as Postgres's binary numeric of
/// display scale `dscale`: its count of digits, weight, sign and display scale, then its digits in
/// base 10000, the most significant first and none zero at either end.
pub(crate) fn numeric_to_sql(value: i256, scale: u8, dscale: u16, out: &mut BytesMut) {
    Numeric::new(value, scale).put(dscale, out);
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
    /// A value that takes its row past [`MAX_ROW`].
    Long,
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
            Self::Long => (
                VALUE_OUT_OF_RANGE,
                "takes its row past the bytes Postgres stores in a row",
            ),
        };
        ConnectorError::data(format!("column {column:?}, row {row}: the value {reason}"))
            .with_code(code)
    }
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
                "column {:?}: its Arrow type {} is not one a column of {native} holds",
                field.name(),
                field.data_type()
            ))
            .with_code(TYPE_UNSTORABLE)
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

/// A dictionary's keys, of any of the integer types Arrow keys a dictionary with.
#[derive(Clone, Copy)]
enum Keys<'a> {
    I8(&'a ScalarBuffer<i8>),
    I16(&'a ScalarBuffer<i16>),
    I32(&'a ScalarBuffer<i32>),
    I64(&'a ScalarBuffer<i64>),
    U8(&'a ScalarBuffer<u8>),
    U16(&'a ScalarBuffer<u16>),
    U32(&'a ScalarBuffer<u32>),
    U64(&'a ScalarBuffer<u64>),
}

impl<'a> Keys<'a> {
    fn new(keys: &'a dyn Array) -> Option<Self> {
        use DataType as D;
        Some(match keys.data_type() {
            D::Int8 => Self::I8(keys.as_primitive::<Int8Type>().values()),
            D::Int16 => Self::I16(keys.as_primitive::<Int16Type>().values()),
            D::Int32 => Self::I32(keys.as_primitive::<Int32Type>().values()),
            D::Int64 => Self::I64(keys.as_primitive::<Int64Type>().values()),
            D::UInt8 => Self::U8(keys.as_primitive::<UInt8Type>().values()),
            D::UInt16 => Self::U16(keys.as_primitive::<UInt16Type>().values()),
            D::UInt32 => Self::U32(keys.as_primitive::<UInt32Type>().values()),
            D::UInt64 => Self::U64(keys.as_primitive::<UInt64Type>().values()),
            _ => return None,
        })
    }

    /// The index of the value the key of `row`, which is not null, names.
    fn index(self, row: usize) -> usize {
        let index = match self {
            Self::I8(keys) => usize::try_from(keys[row]).ok(),
            Self::I16(keys) => usize::try_from(keys[row]).ok(),
            Self::I32(keys) => usize::try_from(keys[row]).ok(),
            Self::I64(keys) => usize::try_from(keys[row]).ok(),
            Self::U8(keys) => Some(usize::from(keys[row])),
            Self::U16(keys) => Some(usize::from(keys[row])),
            Self::U32(keys) => usize::try_from(keys[row]).ok(),
            Self::U64(keys) => usize::try_from(keys[row]).ok(),
        };
        index
            .expect("Arrow checks that a key that is not null names one of its dictionary's values")
    }
}

/// A column's values, whatever Arrow type carries them, as its table's column takes them.
enum Values<'a> {
    Boolean(&'a BooleanArray),
    SmallInt(Integers<'a>),
    Integer(Integers<'a>),
    BigInt(Integers<'a>),
    Real(&'a ScalarBuffer<f32>),
    Double(Floats<'a>),
    Numeric(Numerics<'a>),
    /// `text` and `json`, whose binary forms are their text.
    Text(Texts<'a>),
    Jsonb(Texts<'a>),
    Bytea(Blobs<'a>),
    Uuid(&'a FixedSizeBinaryArray),
    Date(&'a ScalarBuffer<i32>),
    Time(Ticks<'a>),
    Timestamp(Ticks<'a>),
}

impl<'a> Values<'a> {
    /// `array`'s values, of the extension type `extension` names, as a column of `native` takes
    /// them; none where that column does not hold their type.
    fn new(native: Native, array: &'a dyn Array, extension: Option<&LogicalType>) -> Option<Self> {
        use DataType as D;
        use Native as N;
        let json = extension == Some(&LogicalType::Json);
        let uuid = extension == Some(&LogicalType::Uuid);
        Some(match (native, array.data_type()) {
            (N::Boolean, D::Boolean) => Self::Boolean(array.as_boolean()),
            (N::SmallInt, D::Int8 | D::Int16) => Self::SmallInt(Integers::new(array)?),
            (N::Integer, D::Int8 | D::Int16 | D::Int32) => Self::Integer(Integers::new(array)?),
            (N::BigInt, D::Int8 | D::Int16 | D::Int32 | D::Int64) => {
                Self::BigInt(Integers::new(array)?)
            }
            (N::Real, D::Float32) => Self::Real(array.as_primitive::<Float32Type>().values()),
            (N::Double, D::Float32) => {
                Self::Double(Floats::Single(array.as_primitive::<Float32Type>().values()))
            }
            (N::Double, D::Float64) => {
                Self::Double(Floats::Double(array.as_primitive::<Float64Type>().values()))
            }
            (N::Numeric { precision, scale }, D::Decimal128(held, held_scale)) => {
                let values = Decimals::Narrow(array.as_primitive::<Decimal128Type>().values());
                Self::Numeric(Numerics::new(
                    (precision, scale),
                    (*held, *held_scale),
                    values,
                )?)
            }
            (N::Numeric { precision, scale }, D::Decimal256(held, held_scale)) => {
                let values = Decimals::Wide(array.as_primitive::<Decimal256Type>().values());
                Self::Numeric(Numerics::new(
                    (precision, scale),
                    (*held, *held_scale),
                    values,
                )?)
            }
            (N::Text, D::Utf8 | D::LargeUtf8 | D::Utf8View) if !json => {
                Self::Text(Texts::new(array)?)
            }
            (N::Json, D::Utf8 | D::LargeUtf8 | D::Utf8View) if json => {
                Self::Text(Texts::new(array)?)
            }
            (N::Jsonb, D::Utf8 | D::LargeUtf8 | D::Utf8View) if json => {
                Self::Jsonb(Texts::new(array)?)
            }
            (N::Bytea, D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_))
                if !uuid =>
            {
                Self::Bytea(Blobs::new(array)?)
            }
            (N::Uuid, D::FixedSizeBinary(16)) if uuid => Self::Uuid(array.as_fixed_size_binary()),
            (N::Date, D::Date32) => Self::Date(array.as_primitive::<Date32Type>().values()),
            (N::Time, D::Time32(_) | D::Time64(_)) => Self::Time(Ticks::new(array)?),
            (N::Timestamp, D::Timestamp(_, None)) => Self::Timestamp(Ticks::new(array)?),
            (N::TimestampTz, D::Timestamp(_, Some(zone))) if zone.as_ref() == "UTC" => {
                Self::Timestamp(Ticks::new(array)?)
            }
            _ => return None,
        })
    }

    /// Whether the column stores its value at `index`.
    fn check(&self, index: usize) -> Result<(), Refusal> {
        match self {
            Self::Boolean(_)
            | Self::SmallInt(_)
            | Self::Integer(_)
            | Self::BigInt(_)
            | Self::Real(_)
            | Self::Double(_)
            | Self::Bytea(_)
            | Self::Uuid(_) => Ok(()),
            Self::Numeric(numerics) => numerics.check(index),
            Self::Text(texts) => without_nul(texts.value(index)),
            Self::Jsonb(texts) => {
                let text = texts.value(index);
                without_nul(text)?;
                jsonb(text.as_bytes())
            }
            Self::Date(days) => date(days[index]).map(drop),
            Self::Time(ticks) => time(ticks.micros(index)?).map(drop),
            Self::Timestamp(ticks) => timestamp(ticks.micros(index)?).map(drop),
        }
    }

    /// The bytes of text or bytes the value at `index` holds; none for a value of fixed width.
    fn bytes(&self, index: usize) -> usize {
        match self {
            Self::Text(texts) | Self::Jsonb(texts) => texts.value(index).len(),
            Self::Bytea(blobs) => blobs.value(index).len(),
            Self::Boolean(_)
            | Self::SmallInt(_)
            | Self::Integer(_)
            | Self::BigInt(_)
            | Self::Real(_)
            | Self::Double(_)
            | Self::Numeric(_)
            | Self::Uuid(_)
            | Self::Date(_)
            | Self::Time(_)
            | Self::Timestamp(_) => 0,
        }
    }

    /// Writes the value at `index` as a field: its length, then its binary form.
    fn write(&self, index: usize, out: &mut BytesMut) -> Result<(), Refusal> {
        match self {
            Self::Boolean(values) => field(out, 1, values.value(index), binary::bool_to_sql),
            Self::SmallInt(integers) => {
                let value = i16::try_from(integers.value(index))
                    .expect("a smallint column takes integers of 16 bits at most");
                field(out, 2, value, binary::int2_to_sql);
            }
            Self::Integer(integers) => {
                let value = i32::try_from(integers.value(index))
                    .expect("an integer column takes integers of 32 bits at most");
                field(out, 4, value, binary::int4_to_sql);
            }
            Self::BigInt(integers) => field(out, 8, integers.value(index), binary::int8_to_sql),
            Self::Real(values) => field(out, 4, values[index], binary::float4_to_sql),
            Self::Double(floats) => field(out, 8, floats.value(index), binary::float8_to_sql),
            Self::Numeric(numerics) => {
                let numeric = Numeric::new(numerics.values.value(index), numerics.scale);
                field(out, numeric.length(), numerics.dscale, |dscale, out| {
                    numeric.put(dscale, out);
                });
            }
            Self::Text(texts) => {
                let text = texts.value(index);
                field(out, length(text.len())?, text, binary::text_to_sql);
            }
            Self::Jsonb(texts) => {
                let text = texts.value(index);
                field(out, length(text.len() + 1)?, text, |text, out| {
                    out.put_u8(JSONB_VERSION);
                    binary::text_to_sql(text, out);
                });
            }
            Self::Bytea(blobs) => {
                let bytes = blobs.value(index);
                field(out, length(bytes.len())?, bytes, binary::bytea_to_sql);
            }
            Self::Uuid(values) => {
                let bytes = values.value(index).try_into();
                let bytes = bytes.expect("a uuid column's values are 16 bytes");
                field(out, 16, bytes, binary::uuid_to_sql);
            }
            Self::Date(days) => field(out, 4, date(days[index])?, binary::date_to_sql),
            Self::Time(ticks) => field(out, 8, time(ticks.micros(index)?)?, binary::time_to_sql),
            Self::Timestamp(ticks) => {
                let micros = timestamp(ticks.micros(index)?)?;
                field(out, 8, micros, binary::timestamp_to_sql);
            }
        }
        Ok(())
    }
}

/// Writes a field of `length` bytes, which `put` writes of `value`.
fn field<T>(out: &mut BytesMut, length: i32, value: T, put: impl FnOnce(T, &mut BytesMut)) {
    out.put_i32(length);
    put(value, out);
}

/// Integers of any width Arrow holds.
#[derive(Clone, Copy)]
enum Integers<'a> {
    I8(&'a ScalarBuffer<i8>),
    I16(&'a ScalarBuffer<i16>),
    I32(&'a ScalarBuffer<i32>),
    I64(&'a ScalarBuffer<i64>),
}

impl<'a> Integers<'a> {
    /// The integers of `array`, or of the integer type of the times or instants it holds.
    fn new(array: &'a dyn Array) -> Option<Self> {
        use DataType as D;
        use TimeUnit as U;
        Some(match array.data_type() {
            D::Int8 => Self::I8(array.as_primitive::<Int8Type>().values()),
            D::Int16 => Self::I16(array.as_primitive::<Int16Type>().values()),
            D::Int32 => Self::I32(array.as_primitive::<Int32Type>().values()),
            D::Int64 => Self::I64(array.as_primitive::<Int64Type>().values()),
            D::Time32(U::Second) => Self::I32(array.as_primitive::<Time32SecondType>().values()),
            D::Time32(U::Millisecond) => {
                Self::I32(array.as_primitive::<Time32MillisecondType>().values())
            }
            D::Time64(U::Microsecond) => {
                Self::I64(array.as_primitive::<Time64MicrosecondType>().values())
            }
            D::Time64(U::Nanosecond) => {
                Self::I64(array.as_primitive::<Time64NanosecondType>().values())
            }
            D::Timestamp(U::Second, _) => {
                Self::I64(array.as_primitive::<TimestampSecondType>().values())
            }
            D::Timestamp(U::Millisecond, _) => {
                Self::I64(array.as_primitive::<TimestampMillisecondType>().values())
            }
            D::Timestamp(U::Microsecond, _) => {
                Self::I64(array.as_primitive::<TimestampMicrosecondType>().values())
            }
            D::Timestamp(U::Nanosecond, _) => {
                Self::I64(array.as_primitive::<TimestampNanosecondType>().values())
            }
            _ => return None,
        })
    }

    fn value(self, index: usize) -> i64 {
        match self {
            Self::I8(values) => i64::from(values[index]),
            Self::I16(values) => i64::from(values[index]),
            Self::I32(values) => i64::from(values[index]),
            Self::I64(values) => values[index],
        }
    }
}

/// Floats a `double precision` column takes.
enum Floats<'a> {
    Single(&'a ScalarBuffer<f32>),
    Double(&'a ScalarBuffer<f64>),
}

impl Floats<'_> {
    fn value(&self, index: usize) -> f64 {
        match self {
            Self::Single(values) => f64::from(values[index]),
            Self::Double(values) => values[index],
        }
    }
}

/// Times of day or instants, and the unit they count.
struct Ticks<'a> {
    values: Integers<'a>,
    unit: TimeUnit,
}

impl<'a> Ticks<'a> {
    fn new(array: &'a dyn Array) -> Option<Self> {
        let unit = match array.data_type() {
            DataType::Time32(unit) | DataType::Time64(unit) | DataType::Timestamp(unit, _) => *unit,
            _ => return None,
        };
        Some(Self {
            values: Integers::new(array)?,
            unit,
        })
    }

    /// The value at `index` in microseconds; refused where it is finer, or past 64 bits.
    fn micros(&self, index: usize) -> Result<i64, Refusal> {
        let value = self.values.value(index);
        match self.unit {
            TimeUnit::Second => value.checked_mul(1_000_000).ok_or(Refusal::OutOfRange),
            TimeUnit::Millisecond => value.checked_mul(1_000).ok_or(Refusal::OutOfRange),
            TimeUnit::Microsecond => Ok(value),
            TimeUnit::Nanosecond if value % 1_000 == 0 => Ok(value / 1_000),
            TimeUnit::Nanosecond => Err(Refusal::Unrepresentable),
        }
    }
}

/// The days since 2000-01-01 of `days` since 1970-01-01, where Postgres's calendar holds the day:
/// past it, Postgres reads a day as an infinity or refuses it.
fn date(days: i32) -> Result<i32, Refusal> {
    if (FIRST_DAY..=LAST_DAY).contains(&days) {
        Ok(days - POSTGRES_EPOCH_DAYS)
    } else {
        Err(Refusal::OutOfRange)
    }
}

/// `micros` since midnight, where they are within a day.
fn time(micros: i64) -> Result<i64, Refusal> {
    if (0..=DAY_MICROS).contains(&micros) {
        Ok(micros)
    } else {
        Err(Refusal::OutOfRange)
    }
}

/// The microseconds since 2000-01-01 of `micros` since 1970-01-01, where Postgres's calendar holds
/// the instant: before it, Postgres reads one as an infinity or refuses it.
fn timestamp(micros: i64) -> Result<i64, Refusal> {
    if micros < FIRST_MICROS {
        return Err(Refusal::OutOfRange);
    }
    Ok(micros - POSTGRES_EPOCH_MICROS)
}

/// `length` bytes as a field's length, where a field holds them.
fn length(length: usize) -> Result<i32, Refusal> {
    i32::try_from(length).map_err(|_| Refusal::OutOfRange)
}

/// Refuses `text` where it holds a NUL.
fn without_nul(text: &str) -> Result<(), Refusal> {
    if text.as_bytes().contains(&0) {
        Err(Refusal::Nul)
    } else {
        Ok(())
    }
}

/// Text of any Arrow string type.
enum Texts<'a> {
    Utf8(&'a StringArray),
    Large(&'a LargeStringArray),
    View(&'a StringViewArray),
}

impl<'a> Texts<'a> {
    fn new(array: &'a dyn Array) -> Option<Self> {
        Some(match array.data_type() {
            DataType::Utf8 => Self::Utf8(array.as_string()),
            DataType::LargeUtf8 => Self::Large(array.as_string()),
            DataType::Utf8View => Self::View(array.as_string_view()),
            _ => return None,
        })
    }

    fn value(&self, index: usize) -> &'a str {
        match self {
            Self::Utf8(texts) => texts.value(index),
            Self::Large(texts) => texts.value(index),
            Self::View(texts) => texts.value(index),
        }
    }
}

/// Bytes of any Arrow binary type.
enum Blobs<'a> {
    Binary(&'a BinaryArray),
    Large(&'a LargeBinaryArray),
    View(&'a BinaryViewArray),
    Fixed(&'a FixedSizeBinaryArray),
}

impl<'a> Blobs<'a> {
    fn new(array: &'a dyn Array) -> Option<Self> {
        Some(match array.data_type() {
            DataType::Binary => Self::Binary(array.as_binary()),
            DataType::LargeBinary => Self::Large(array.as_binary()),
            DataType::BinaryView => Self::View(array.as_binary_view()),
            DataType::FixedSizeBinary(_) => Self::Fixed(array.as_fixed_size_binary()),
            _ => return None,
        })
    }

    fn value(&self, index: usize) -> &'a [u8] {
        match self {
            Self::Binary(blobs) => blobs.value(index),
            Self::Large(blobs) => blobs.value(index),
            Self::View(blobs) => blobs.value(index),
            Self::Fixed(blobs) => blobs.value(index),
        }
    }
}

/// Decimals of either Arrow width.
enum Decimals<'a> {
    Narrow(&'a ScalarBuffer<i128>),
    Wide(&'a ScalarBuffer<i256>),
}

impl Decimals<'_> {
    fn value(&self, index: usize) -> i256 {
        match self {
            Self::Narrow(values) => i256::from_i128(values[index]),
            Self::Wide(values) => values[index],
        }
    }
}

/// Decimals a `numeric` column takes.
struct Numerics<'a> {
    values: Decimals<'a>,
    /// The digits after the point the values have.
    scale: u8,
    /// The digits after the point the column has, which Postgres shows each value with.
    dscale: u16,
    /// What every value's magnitude is below: ten to the digits the column has before its point
    /// and the values after theirs.
    bound: i256,
}

impl<'a> Numerics<'a> {
    /// `values`, of Arrow's `held` precision and scale, as the column of `column` precision and
    /// scale takes them; none where it does not hold them.
    fn new(column: (u8, u8), held: (u8, i8), values: Decimals<'a>) -> Option<Self> {
        let (precision, scale) = column;
        let held = DecimalType::new(held.0, u8::try_from(held.1).ok()?).ok()?;
        let fits = Native::Numeric { precision, scale }.holds(Native::Numeric {
            precision: held.precision(),
            scale: held.scale(),
        });
        if !fits {
            return None;
        }
        let digits = u32::from(precision.saturating_sub(scale)) + u32::from(held.scale());
        Some(Self {
            values,
            scale: held.scale(),
            dscale: u16::from(scale),
            bound: i256::from_i128(10).checked_pow(digits)?,
        })
    }

    fn check(&self, index: usize) -> Result<(), Refusal> {
        let value = self.values.value(index);
        if value < self.bound && value > -self.bound {
            Ok(())
        } else {
            Err(Refusal::OutOfRange)
        }
    }
}

/// A numeric's binary form, but its display scale.
struct Numeric {
    negative: bool,
    weight: i16,
    /// The base-10000 digits, the least significant first, of which those from `low` to `high`
    /// are written: zero digits at either end are not.
    digits: [u16; NUMERIC_DIGITS],
    low: usize,
    high: usize,
}

impl Numeric {
    /// `value`, an integer of `scale` digits after the point.
    fn new(value: i256, scale: u8) -> Self {
        // The digits after the point fill whole base-10000 digits once `pad` zeros follow them.
        let fraction = usize::from(scale).div_ceil(4);
        let pad = u32::try_from(fraction * 4 - usize::from(scale)).expect("fewer than four");
        let multiplier = 10_u64.pow(pad);
        let chunk = i256::from_i128(NUMERIC_CHUNK);
        let mut digits = [0; NUMERIC_DIGITS];
        let mut high = 0;
        let mut carry = 0;
        let mut rest = value;
        // Each chunk shrinks the rest sixteen digits towards zero, so this ends within five.
        while rest != i256::ZERO {
            let mut part = u64::try_from(rest.wrapping_rem(chunk).as_i128().unsigned_abs())
                .expect("a remainder of a chunk fits 64 bits");
            rest = rest.wrapping_div(chunk);
            for _ in 0..4 {
                let padded = part % NUMERIC_BASE * multiplier + carry;
                digits[high] = u16::try_from(padded % NUMERIC_BASE).expect("a base-10000 digit");
                carry = padded / NUMERIC_BASE;
                part /= NUMERIC_BASE;
                high += 1;
            }
        }
        // What carries out of the last digit is the next; a zero there goes with the others.
        digits[high] = u16::try_from(carry).expect("a carry is less than a digit");
        high += 1;
        while high > 0 && digits[high - 1] == 0 {
            high -= 1;
        }
        let low = digits[..high]
            .iter()
            .position(|&digit| digit != 0)
            .unwrap_or(high);
        let weight = if high == 0 {
            0
        } else {
            short(high) - 1 - short(fraction)
        };
        Self {
            negative: value.is_negative(),
            weight,
            digits,
            low,
            high,
        }
    }

    /// The bytes [`put`](Self::put) writes.
    fn length(&self) -> i32 {
        8 + 2 * i32::from(short(self.high - self.low))
    }

    fn put(&self, dscale: u16, out: &mut BytesMut) {
        let digits = &self.digits[self.low..self.high];
        out.put_i16(short(digits.len()));
        out.put_i16(self.weight);
        out.put_u16(if self.negative { NUMERIC_NEGATIVE } else { 0 });
        out.put_u16(dscale);
        for &digit in digits.iter().rev() {
            out.put_u16(digit);
        }
    }
}

/// `count`, a count of a numeric's digits, as the 16 bits its binary form holds it in.
fn short(count: usize) -> i16 {
    i16::try_from(count).expect("a numeric has at most 21 digits")
}

/// What JSON text is scanned as: its bytes, each taken once.
type Scan<'a> = Peekable<Copied<slice::Iter<'a, u8>>>;

/// Refuses the JSON `text` where `jsonb` does not hold it: as text where a string escapes a NUL,
/// which Postgres's text does not store, and as out of range where a number lies past `numeric`,
/// which `jsonb` keeps numbers as.
///
/// Text that is not JSON is passed over as far as it can be, for Postgres to refuse.
fn jsonb(text: &[u8]) -> Result<(), Refusal> {
    let mut scan = text.iter().copied().peekable();
    while let Some(byte) = scan.next() {
        match byte {
            b'"' => string(&mut scan)?,
            b'-' | b'0'..=b'9' => number(byte, &mut scan)?,
            _ => {}
        }
    }
    Ok(())
}

/// Takes the rest of a JSON string, its closing quote included; refused where it escapes a NUL.
fn string(scan: &mut Scan<'_>) -> Result<(), Refusal> {
    while let Some(byte) = scan.next() {
        match byte {
            b'"' => return Ok(()),
            b'\\' => {
                // Taken whatever it is, so an escaped quote does not end the string.
                let escaped = scan.next();
                let nul = [Some(b'0'); 4];
                if escaped == Some(b'u')
                    && [scan.next(), scan.next(), scan.next(), scan.next()] == nul
                {
                    return Err(Refusal::Nul);
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// The digits of one part of a JSON number: how many, and how many come before the first that is
/// not zero, where one is.
#[derive(Clone, Copy, Default)]
struct Digits {
    count: i64,
    leading: Option<i64>,
}

impl Digits {
    /// These, and `digit` after them.
    fn and(mut self, digit: u8) -> Self {
        if self.leading.is_none() && digit != b'0' {
            self.leading = Some(self.count);
        }
        self.count += 1;
        self
    }

    /// These, and the digits `scan` holds next.
    fn more(mut self, scan: &mut Scan<'_>) -> Self {
        while let Some(digit) = scan.next_if(u8::is_ascii_digit) {
            self = self.and(digit);
        }
        self
    }
}

/// Takes the rest of a JSON number that starts with `first`; refused where `numeric` does not
/// hold it: where its exponent is past what Postgres reads, where it has more digits after the
/// point than `numeric` keeps, or where its leading digit lies past the highest power `numeric`
/// has.
fn number(first: u8, scan: &mut Scan<'_>) -> Result<(), Refusal> {
    let whole = if first == b'-' {
        Digits::default()
    } else {
        Digits::default().and(first)
    };
    let whole = whole.more(scan);
    let fraction = match scan.next_if_eq(&b'.') {
        Some(_) => Digits::default().more(scan),
        None => Digits::default(),
    };
    let mut exponent: i64 = 0;
    if scan.next_if(|byte| matches!(byte, b'e' | b'E')).is_some() {
        let negative = scan.next_if_eq(&b'-').is_some();
        scan.next_if_eq(&b'+');
        while let Some(digit) = scan.next_if(u8::is_ascii_digit) {
            exponent = exponent
                .saturating_mul(10)
                .saturating_add(i64::from(digit - b'0'));
        }
        if exponent > JSONB_EXPONENT {
            return Err(Refusal::OutOfRange);
        }
        if negative {
            exponent = -exponent;
        }
    }
    if fraction.count - exponent > JSONB_SCALE {
        return Err(Refusal::OutOfRange);
    }
    // The power of ten the leading digit that is not zero has, as written.
    let leading = match (whole.leading, fraction.leading) {
        (Some(zeros), _) => Some(whole.count - 1 - zeros),
        (None, Some(zeros)) => Some(-1 - zeros),
        (None, None) => None,
    };
    if leading.is_some_and(|power| power + exponent > JSONB_POWER) {
        return Err(Refusal::OutOfRange);
    }
    Ok(())
}
