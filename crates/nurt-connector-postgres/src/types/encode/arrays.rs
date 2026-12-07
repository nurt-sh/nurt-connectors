//! The Arrow arrays a column's values arrive in, each read as one Rust type whatever its
//! width: integers, floats, times and instants, text, bytes, decimals and dictionary keys.

use nurt_connector::DecimalType;
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::{
    Int8Type, Int16Type, Int32Type, Int64Type, Time32MillisecondType, Time32SecondType,
    Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use nurt_connector::arrow_array::{
    Array, BinaryArray, BinaryViewArray, FixedSizeBinaryArray, LargeBinaryArray, LargeStringArray,
    StringArray, StringViewArray,
};
use nurt_connector::arrow_buffer::{ScalarBuffer, i256};
use nurt_connector::arrow_schema::{DataType, TimeUnit};

use super::Refusal;
use crate::types::Native;

/// A dictionary's keys, of any of the integer types Arrow keys a dictionary with.
#[derive(Clone, Copy)]
pub(super) enum Keys<'a> {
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
    pub(super) fn new(keys: &'a dyn Array) -> Option<Self> {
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
    pub(super) fn index(self, row: usize) -> usize {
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

/// Integers of any width Arrow holds.
#[derive(Clone, Copy)]
pub(super) enum Integers<'a> {
    I8(&'a ScalarBuffer<i8>),
    I16(&'a ScalarBuffer<i16>),
    I32(&'a ScalarBuffer<i32>),
    I64(&'a ScalarBuffer<i64>),
}

impl<'a> Integers<'a> {
    /// The integers of `array`, or of the integer type of the times or instants it holds.
    pub(super) fn new(array: &'a dyn Array) -> Option<Self> {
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

    pub(super) fn value(self, index: usize) -> i64 {
        match self {
            Self::I8(values) => i64::from(values[index]),
            Self::I16(values) => i64::from(values[index]),
            Self::I32(values) => i64::from(values[index]),
            Self::I64(values) => values[index],
        }
    }
}

/// Floats a `double precision` column takes.
pub(super) enum Floats<'a> {
    Single(&'a ScalarBuffer<f32>),
    Double(&'a ScalarBuffer<f64>),
}

impl Floats<'_> {
    pub(super) fn value(&self, index: usize) -> f64 {
        match self {
            Self::Single(values) => f64::from(values[index]),
            Self::Double(values) => values[index],
        }
    }
}

/// Times of day or instants, and the unit they count.
pub(super) struct Ticks<'a> {
    values: Integers<'a>,
    unit: TimeUnit,
}

impl<'a> Ticks<'a> {
    pub(super) fn new(array: &'a dyn Array) -> Option<Self> {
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
    pub(super) fn micros(&self, index: usize) -> Result<i64, Refusal> {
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

/// Text of any Arrow string type.
pub(super) enum Texts<'a> {
    Utf8(&'a StringArray),
    Large(&'a LargeStringArray),
    View(&'a StringViewArray),
}

impl<'a> Texts<'a> {
    pub(super) fn new(array: &'a dyn Array) -> Option<Self> {
        Some(match array.data_type() {
            DataType::Utf8 => Self::Utf8(array.as_string()),
            DataType::LargeUtf8 => Self::Large(array.as_string()),
            DataType::Utf8View => Self::View(array.as_string_view()),
            _ => return None,
        })
    }

    pub(super) fn value(&self, index: usize) -> &'a str {
        match self {
            Self::Utf8(texts) => texts.value(index),
            Self::Large(texts) => texts.value(index),
            Self::View(texts) => texts.value(index),
        }
    }
}

/// Bytes of any Arrow binary type.
pub(super) enum Blobs<'a> {
    Binary(&'a BinaryArray),
    Large(&'a LargeBinaryArray),
    View(&'a BinaryViewArray),
    Fixed(&'a FixedSizeBinaryArray),
}

impl<'a> Blobs<'a> {
    pub(super) fn new(array: &'a dyn Array) -> Option<Self> {
        Some(match array.data_type() {
            DataType::Binary => Self::Binary(array.as_binary()),
            DataType::LargeBinary => Self::Large(array.as_binary()),
            DataType::BinaryView => Self::View(array.as_binary_view()),
            DataType::FixedSizeBinary(_) => Self::Fixed(array.as_fixed_size_binary()),
            _ => return None,
        })
    }

    pub(super) fn value(&self, index: usize) -> &'a [u8] {
        match self {
            Self::Binary(blobs) => blobs.value(index),
            Self::Large(blobs) => blobs.value(index),
            Self::View(blobs) => blobs.value(index),
            Self::Fixed(blobs) => blobs.value(index),
        }
    }
}

/// Decimals of either Arrow width.
pub(super) enum Decimals<'a> {
    Narrow(&'a ScalarBuffer<i128>),
    Wide(&'a ScalarBuffer<i256>),
}

impl Decimals<'_> {
    pub(super) fn value(&self, index: usize) -> i256 {
        match self {
            Self::Narrow(values) => i256::from_i128(values[index]),
            Self::Wide(values) => values[index],
        }
    }
}

/// Decimals a `numeric` column takes.
pub(super) struct Numerics<'a> {
    pub(super) values: Decimals<'a>,
    /// The digits after the point the values have.
    pub(super) scale: u8,
    /// The digits after the point the column has, which Postgres shows each value with.
    pub(super) dscale: u16,
    /// What every value's magnitude is below: ten to the digits the column has before its point
    /// and the values after theirs.
    pub(super) bound: i256,
}

impl<'a> Numerics<'a> {
    /// `values`, of Arrow's `held` precision and scale, as the column of `column` precision and
    /// scale takes them; none where it does not hold them.
    pub(super) fn new(column: (u8, u8), held: (u8, i8), values: Decimals<'a>) -> Option<Self> {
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

    pub(super) fn check(&self, index: usize) -> Result<(), Refusal> {
        let value = self.values.value(index);
        if value < self.bound && value > -self.bound {
            Ok(())
        } else {
            Err(Refusal::OutOfRange)
        }
    }
}
