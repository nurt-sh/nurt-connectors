use std::sync::Arc;

use arrow_array::builder::{FixedSizeBinaryBuilder, StringDictionaryBuilder};
use arrow_array::types::{ArrowDictionaryKeyType, Int8Type};
use arrow_array::{
    ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal128Array, Decimal256Array, DictionaryArray, DurationMicrosecondArray,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, LargeBinaryArray, LargeStringArray, PrimitiveArray, RecordBatch, StringArray,
    StringViewArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, new_empty_array,
};
use arrow_buffer::{ArrowNativeType as _, i256};
use arrow_schema::{DataType, Field, Schema};
use bytes::BytesMut;
use nurt_connector::{ConnectorError, ConnectorErrorKind, DecimalType, LogicalType, TimeUnit};
use proptest::prelude::*;

use super::{
    TEXT_UNSTORABLE, TYPE_UNSTORABLE, VALUE_OUT_OF_RANGE, VALUE_UNREPRESENTABLE, encode, length,
    numeric_to_sql, storable, within,
};
use crate::types::{self, JsonColumn, Native};

/// A column of `array` named `name`, of the extension type `extension` names where it is one.
fn column(name: &str, array: ArrayRef, extension: Option<&LogicalType>) -> (Field, ArrayRef) {
    let field = Field::new(name, array.data_type().clone(), true);
    let field = match extension {
        Some(logical) => nurt_connector::Field::carrying_extension(field, logical),
        None => field,
    };
    (field, array)
}

fn plain(name: &str, array: ArrayRef) -> (Field, ArrayRef) {
    column(name, array, None)
}

fn json(name: &str, array: ArrayRef) -> (Field, ArrayRef) {
    column(name, array, Some(&LogicalType::Json))
}

fn uuid(name: &str, array: ArrayRef) -> (Field, ArrayRef) {
    column(name, array, Some(&LogicalType::Uuid))
}

fn batch(columns: Vec<(Field, ArrayRef)>) -> RecordBatch {
    let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = columns.into_iter().unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("a valid batch")
}

fn numeric(precision: u8, scale: u8) -> Native {
    Native::Numeric { precision, scale }
}

fn decimal128(values: Vec<Option<i128>>, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal128Array::from(values)
            .with_precision_and_scale(precision, scale)
            .expect("a valid decimal type"),
    )
}

fn decimal256(values: Vec<Option<i256>>, precision: u8, scale: i8) -> ArrayRef {
    Arc::new(
        Decimal256Array::from(values)
            .with_precision_and_scale(precision, scale)
            .expect("a valid decimal type"),
    )
}

/// The tuples of `batch`, as `columns`, with no leading fields.
fn encoded(batch: &RecordBatch, columns: &[Native]) -> Vec<u8> {
    let mut out = BytesMut::new();
    encode(batch, columns, &[], 0, &mut out).expect("an encodable batch");
    out.to_vec()
}

/// The error `storable` refuses `batch` with, which `encode` refuses it with too.
fn refused(batch: &RecordBatch, columns: &[Native]) -> ConnectorError {
    let error = storable(batch, columns).expect_err("a refused batch");
    let mut out = BytesMut::new();
    if let Err(encoded) = encode(batch, columns, &[], 0, &mut out) {
        assert_eq!(encoded.code(), error.code(), "{encoded}");
        assert_eq!(encoded.to_string(), error.to_string());
    }
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    error
}

/// A tuple of one field of `bytes`.
fn single(bytes: &[u8]) -> Vec<u8> {
    let mut tuple = vec![0, 1];
    tuple.extend(field(bytes));
    tuple
}

/// A field of `bytes`: its length, then them.
fn field(bytes: &[u8]) -> Vec<u8> {
    let mut field = i32::try_from(bytes.len())
        .expect("a short field")
        .to_be_bytes()
        .to_vec();
    field.extend_from_slice(bytes);
    field
}

const NULL: [u8; 4] = [0xff; 4];

/// The bytes of the UUID [`every_type`] holds.
const UUID: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];

/// A column of two rows, `value` and a null, of the extension `extension` names.
fn pair(name: &str, array: ArrayRef, extension: Option<&LogicalType>) -> (Field, ArrayRef) {
    assert_eq!(array.len(), 2, "a value and a null");
    column(name, array, extension)
}

/// Columns of numbers, each a value and a null, and the columns they are written as.
fn numbers() -> Vec<((Field, ArrayRef), Native)> {
    vec![
        (
            pair(
                "b",
                Arc::new(BooleanArray::from(vec![Some(true), None])),
                None,
            ),
            Native::Boolean,
        ),
        (
            pair("s8", Arc::new(Int8Array::from(vec![Some(-2), None])), None),
            Native::SmallInt,
        ),
        (
            pair(
                "s16",
                Arc::new(Int16Array::from(vec![Some(258), None])),
                None,
            ),
            Native::SmallInt,
        ),
        (
            pair("i", Arc::new(Int32Array::from(vec![Some(-1), None])), None),
            Native::Integer,
        ),
        (
            pair("l", Arc::new(Int64Array::from(vec![Some(258), None])), None),
            Native::BigInt,
        ),
        (
            pair(
                "r",
                Arc::new(Float32Array::from(vec![Some(1.5), None])),
                None,
            ),
            Native::Real,
        ),
        (
            pair(
                "d",
                Arc::new(Float32Array::from(vec![Some(1.5), None])),
                None,
            ),
            Native::Double,
        ),
        (
            pair("n", decimal128(vec![Some(12_345), None], 6, 2), None),
            numeric(10, 4),
        ),
    ]
}

/// Columns of every other type, each a value and a null, and the columns they are written as.
fn others() -> Vec<((Field, ArrayRef), Native)> {
    let mut uuids = FixedSizeBinaryBuilder::new(16);
    uuids.append_value(UUID).expect("16 bytes");
    uuids.append_null();
    let texts = |text| -> ArrayRef { Arc::new(StringArray::from(vec![Some(text), None])) };
    let json = Some(&LogicalType::Json);
    let bytes: ArrayRef = Arc::new(BinaryArray::from(vec![Some(&[0_u8, 255][..]), None]));
    let time: ArrayRef = Arc::new(Time64NanosecondArray::from(vec![Some(1_000_000_000), None]));
    let at: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![
        Some(946_684_800_001),
        None,
    ]));
    let tz = TimestampSecondArray::from(vec![Some(946_684_799), None]).with_timezone("UTC");
    vec![
        (pair("t", texts("hé"), None), Native::Text),
        (pair("j", texts("{\"a\":1}"), json), Native::Json),
        (pair("jb", texts("[1]"), json), Native::Jsonb),
        (pair("y", bytes, None), Native::Bytea),
        (
            pair("u", Arc::new(uuids.finish()), Some(&LogicalType::Uuid)),
            Native::Uuid,
        ),
        (
            pair(
                "dt",
                Arc::new(Date32Array::from(vec![Some(10_958), None])),
                None,
            ),
            Native::Date,
        ),
        (pair("tm", time, None), Native::Time),
        (pair("ts", at, None), Native::Timestamp),
        (pair("tz", Arc::new(tz), None), Native::TimestampTz),
    ]
}

/// A batch of one column of each type, a value in its first row and a null in its second, and
/// the columns it is written as.
fn every_type() -> (RecordBatch, Vec<Native>) {
    let (columns, natives): (Vec<_>, Vec<_>) = [numbers(), others()].concat().into_iter().unzip();
    (batch(columns), natives)
}

/// The fields of [`every_type`]'s first row, as Postgres reads them.
fn every_field() -> Vec<u8> {
    let mut fields: Vec<u8> = Vec::new();
    fields.extend(field(&[1]));
    fields.extend(field(&[0xff, 0xfe]));
    fields.extend(field(&[1, 2]));
    fields.extend(field(&[0xff; 4]));
    fields.extend(field(&[0, 0, 0, 0, 0, 0, 1, 2]));
    fields.extend(field(&[0x3f, 0xc0, 0, 0]));
    fields.extend(field(&[0x3f, 0xf8, 0, 0, 0, 0, 0, 0]));
    // 123.45 under scale 4: two digits, weight 0, positive, scale 4, then 123 and 4500.
    fields.extend(field(&[0, 2, 0, 0, 0, 0, 0, 4, 0, 123, 0x11, 0x94]));
    fields.extend(field("hé".as_bytes()));
    fields.extend(field(b"{\"a\":1}"));
    fields.extend(field(b"\x01[1]"));
    fields.extend(field(&[0, 255]));
    fields.extend(field(&UUID));
    // 2000-01-02, a day after Postgres's epoch.
    fields.extend(field(&[0, 0, 0, 1]));
    // One second past midnight, in microseconds.
    fields.extend(field(&[0, 0, 0, 0, 0, 0x0f, 0x42, 0x40]));
    // A millisecond after Postgres's epoch, and a second before it.
    fields.extend(field(&[0, 0, 0, 0, 0, 0, 0x03, 0xe8]));
    fields.extend(field(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xf0, 0xbd, 0xc0]));
    fields
}

#[test]
fn a_tuple_is_laid_out_as_postgres_reads_it() {
    let (batch, natives) = every_type();
    storable(&batch, &natives).expect("a storable batch");
    let mut out = BytesMut::new();
    encode(&batch, &natives, &[0, 0, 0, 1, b'x'], 1, &mut out).expect("an encodable batch");
    // The field count, the leading field, then each column's; then a row of nulls.
    let mut expected: Vec<u8> = vec![0, 18, 0, 0, 0, 1, b'x'];
    expected.extend(every_field());
    expected.extend([0, 18, 0, 0, 0, 1, b'x']);
    for _ in 0..17 {
        expected.extend(NULL);
    }
    assert_eq!(out.to_vec(), expected);
}

#[test]
fn a_batch_of_no_rows_writes_nothing() {
    let batch = batch(vec![plain(
        "a",
        Arc::new(Int64Array::from(Vec::<i64>::new())),
    )]);
    let mut out = BytesMut::new();
    encode(&batch, &[Native::BigInt], &[1, 2], 1, &mut out).expect("an encodable batch");
    assert!(out.is_empty());
}

/// The tuples each of `arrays` makes as `native`, each the same, of the extension `extension`
/// names.
fn alike(arrays: &[ArrayRef], native: Native, extension: Option<&LogicalType>) -> Vec<u8> {
    let tuples: Vec<Vec<u8>> = arrays
        .iter()
        .map(|array| {
            encoded(
                &batch(vec![column("v", Arc::clone(array), extension)]),
                &[native],
            )
        })
        .collect();
    for (array, tuple) in arrays.iter().zip(&tuples) {
        assert_eq!(*tuple, tuples[0], "{} as {native}", array.data_type());
    }
    tuples[0].clone()
}

#[test]
fn every_encoding_of_text_writes_alike() {
    let texts: [Option<&str>; 3] = [Some("a"), None, Some("a text longer than twelve bytes")];
    let mut dictionary = StringDictionaryBuilder::<Int8Type>::new();
    for text in texts {
        dictionary.append_option(text);
    }
    let encodings: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(texts.to_vec())),
        Arc::new(LargeStringArray::from(texts.to_vec())),
        Arc::new(StringViewArray::from(texts.to_vec())),
        Arc::new(dictionary.finish()),
    ];
    let text = alike(&encodings, Native::Text, None);
    assert_eq!(
        alike(&encodings, Native::Json, Some(&LogicalType::Json)),
        text
    );
    let mut expected = single(b"a");
    expected.extend([0, 1]);
    expected.extend(NULL);
    expected.extend(single(b"a text longer than twelve bytes"));
    assert_eq!(text, expected);
}

#[test]
fn every_encoding_of_bytes_writes_alike() {
    let blobs: [Option<&[u8]>; 3] = [Some(b"ab"), None, Some(b"\0\xff")];
    let fixed: ArrayRef = Arc::new(
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(blobs.iter().copied(), 2)
            .expect("two bytes each"),
    );
    let encodings: Vec<ArrayRef> = vec![
        Arc::new(BinaryArray::from(blobs.to_vec())),
        Arc::new(LargeBinaryArray::from(blobs.to_vec())),
        Arc::new(BinaryViewArray::from(blobs.to_vec())),
        fixed,
        dictionary_of(Arc::new(BinaryArray::from(blobs.to_vec()))),
    ];
    let mut expected = single(b"ab");
    expected.extend([0, 1]);
    expected.extend(NULL);
    expected.extend(single(b"\0\xff"));
    assert_eq!(alike(&encodings, Native::Bytea, None), expected);
}

#[test]
fn every_encoding_of_a_number_writes_alike() {
    let narrow = decimal128(vec![Some(-12_345), None, Some(7)], 8, 3);
    let values = vec![
        Some(i256::from_i128(-12_345)),
        None,
        Some(i256::from_i128(7)),
    ];
    let wide = decimal256(values, 8, 3);
    let dictionary = dictionary_of(Arc::clone(&narrow));
    alike(&[narrow, wide, dictionary], numeric(9, 4), None);

    let integers: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from(vec![Some(-7), None, Some(100)])),
        Arc::new(Int16Array::from(vec![Some(-7), None, Some(100)])),
        Arc::new(Int32Array::from(vec![Some(-7), None, Some(100)])),
        Arc::new(Int64Array::from(vec![Some(-7), None, Some(100)])),
    ];
    for (native, held) in [
        (Native::SmallInt, 2),
        (Native::Integer, 3),
        (Native::BigInt, 4),
    ] {
        alike(&integers[..held], native, None);
    }

    let singles: ArrayRef = Arc::new(Float32Array::from(vec![Some(-0.25), None, Some(3.0)]));
    let doubles: ArrayRef = Arc::new(Float64Array::from(vec![Some(-0.25), None, Some(3.0)]));
    alike(&[singles, doubles], Native::Double, None);
}

/// `values` as a dictionary whose every row has a key of its own, naming its value.
fn dictionary_of(values: ArrayRef) -> ArrayRef {
    let rows = values.len();
    let keys: Vec<i8> = (0..rows)
        .map(|row| i8::try_from(row).expect("a short array"))
        .collect();
    let keys = Int8Array::from(keys);
    Arc::new(DictionaryArray::<Int8Type>::try_new(keys, values).expect("keys in range"))
}

#[test]
fn a_dictionary_row_holds_the_value_its_key_names() {
    let values: ArrayRef = Arc::new(StringArray::from(vec![Some("x"), None, Some("y")]));
    // Rows: "y", a null key, the null value, "x", "y".
    let keys = Int8Array::from(vec![Some(2), None, Some(1), Some(0), Some(2)]);
    let dictionary: ArrayRef =
        Arc::new(DictionaryArray::<Int8Type>::try_new(keys, values).expect("keys in range"));
    let plain_texts: ArrayRef = Arc::new(StringArray::from(vec![
        Some("y"),
        None,
        None,
        Some("x"),
        Some("y"),
    ]));
    assert_eq!(
        encoded(&batch(vec![plain("t", dictionary)]), &[Native::Text]),
        encoded(&batch(vec![plain("t", plain_texts)]), &[Native::Text]),
    );

    // A dictionary of no values has only null keys.
    let empty: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![None, None]),
            Arc::new(StringArray::from(Vec::<&str>::new())),
        )
        .expect("null keys"),
    );
    let nulls: ArrayRef = Arc::new(StringArray::from(vec![None::<&str>, None]));
    let batch_of_empty = batch(vec![plain("t", empty)]);
    storable(&batch_of_empty, &[Native::Text]).expect("nulls are storable");
    assert_eq!(
        encoded(&batch_of_empty, &[Native::Text]),
        encoded(&batch(vec![plain("t", nulls)]), &[Native::Text]),
    );

    // A refusal names the row, not the value its key names.
    let values: ArrayRef = Arc::new(StringArray::from(vec!["fine", "secret\0value"]));
    let keys = Int8Array::from(vec![0, 0, 1]);
    let dictionary: ArrayRef =
        Arc::new(DictionaryArray::<Int8Type>::try_new(keys, values).expect("keys in range"));
    let error = refused(&batch(vec![plain("t", dictionary)]), &[Native::Text]);
    assert_eq!(error.code(), Some(TEXT_UNSTORABLE));
    assert!(error.to_string().contains("row 2"), "{error}");
}

#[test]
fn text_holding_a_nul_is_refused() {
    let texts: ArrayRef = Arc::new(StringArray::from(vec!["fine", "a secret\0value"]));
    for (native, wrap) in [
        (
            Native::Text,
            plain as fn(&str, ArrayRef) -> (Field, ArrayRef),
        ),
        (Native::Json, json),
        (Native::Jsonb, json),
    ] {
        let error = refused(&batch(vec![wrap("words", Arc::clone(&texts))]), &[native]);
        assert_eq!(error.code(), Some(TEXT_UNSTORABLE), "{native}");
        let message = error.to_string();
        assert!(message.contains("\"words\""), "{message}");
        assert!(message.contains("row 1"), "{message}");
        assert!(!message.contains("secret"), "{message}");
    }
}

/// The code `storable` refuses a one-column batch of `array` as `native` with, none where it
/// stores it.
fn verdict(array: ArrayRef, native: Native) -> Option<&'static str> {
    let batch = batch(vec![plain("v", array)]);
    if storable(&batch, &[native]).is_ok() {
        let mut out = BytesMut::new();
        encode(&batch, &[native], &[], 0, &mut out).expect("an encodable batch");
        return None;
    }
    let error = refused(&batch, &[native]);
    let codes = [
        TEXT_UNSTORABLE,
        VALUE_OUT_OF_RANGE,
        VALUE_UNREPRESENTABLE,
        TYPE_UNSTORABLE,
    ];
    let code = codes.into_iter().find(|code| error.code() == Some(*code));
    Some(code.expect("a code of the encoder's"))
}

const OUT_OF_RANGE: Option<&str> = Some(VALUE_OUT_OF_RANGE);

const UNREPRESENTABLE: Option<&str> = Some(VALUE_UNREPRESENTABLE);

#[test]
fn a_date_outside_postgres_calendar_is_refused() {
    // 4714-11-24 BC and 5874897-12-31 are Postgres's first and last days.
    let first = -2_440_588;
    let last = 2_145_042_905;
    let date = |days: i32| verdict(Arc::new(Date32Array::from(vec![days])), Native::Date);
    for days in [first, last, 0, -1, 10_957] {
        assert_eq!(date(days), None, "{days}");
    }
    // Past them, and the days Postgres would read as -infinity and refuse.
    for days in [first - 1, last + 1, i32::MIN + 10_957, i32::MIN, i32::MAX] {
        assert_eq!(date(days), OUT_OF_RANGE, "{days}");
    }
}

#[test]
fn a_date_is_counted_from_postgres_epoch() {
    let days = |days: i32| {
        encoded(
            &batch(vec![plain("d", Arc::new(Date32Array::from(vec![days])))]),
            &[Native::Date],
        )
    };
    assert_eq!(days(10_957), single(&[0, 0, 0, 0]));
    assert_eq!(days(-2_440_588), single(&(-2_451_545_i32).to_be_bytes()));
    assert_eq!(
        days(2_145_042_905),
        single(&2_145_031_948_i32.to_be_bytes())
    );
}

#[test]
fn a_timestamp_outside_postgres_calendar_is_refused() {
    // 4714-11-24 BC at midnight, in microseconds since 1970.
    let first: i64 = -210_866_803_200_000_000;
    let micros = |value: i64| {
        verdict(
            Arc::new(TimestampMicrosecondArray::from(vec![value])),
            Native::Timestamp,
        )
    };
    assert_eq!(micros(first), None);
    assert_eq!(micros(i64::MAX), None);
    assert_eq!(micros(first - 1), OUT_OF_RANGE);
    // What Postgres would read as -infinity.
    assert_eq!(micros(i64::MIN + 946_684_800_000_000), OUT_OF_RANGE);
    assert_eq!(micros(i64::MIN), OUT_OF_RANGE);

    let seconds = |value: i64| {
        verdict(
            Arc::new(TimestampSecondArray::from(vec![value]).with_timezone("UTC")),
            Native::TimestampTz,
        )
    };
    assert_eq!(seconds(first / 1_000_000), None);
    assert_eq!(seconds(first / 1_000_000 - 1), OUT_OF_RANGE);
    // Seconds whose microseconds overflow.
    assert_eq!(seconds(i64::MAX / 1_000_000), None);
    assert_eq!(seconds(i64::MAX / 1_000_000 + 1), OUT_OF_RANGE);
    let millis = |value: i64| {
        verdict(
            Arc::new(TimestampMillisecondArray::from(vec![value])),
            Native::Timestamp,
        )
    };
    assert_eq!(millis(i64::MAX / 1_000), None);
    assert_eq!(millis(i64::MAX / 1_000 + 1), OUT_OF_RANGE);
    assert_eq!(millis(first / 1_000 - 1), OUT_OF_RANGE);
}

#[test]
fn a_timestamp_finer_than_a_microsecond_is_refused() {
    let nanos = |value: i64| {
        verdict(
            Arc::new(TimestampNanosecondArray::from(vec![value])),
            Native::Timestamp,
        )
    };
    for value in [
        0,
        2_000,
        -2_000,
        i64::MAX / 1_000 * 1_000,
        i64::MIN / 1_000 * 1_000,
    ] {
        assert_eq!(nanos(value), None, "{value}");
    }
    for value in [1, 1_500, -1_500, 999, i64::MAX, i64::MIN] {
        assert_eq!(nanos(value), UNREPRESENTABLE, "{value}");
    }
}

#[test]
fn a_timestamp_is_counted_from_postgres_epoch_in_microseconds() {
    let one = |array: ArrayRef, native| encoded(&batch(vec![plain("t", array)]), &[native]);
    let expected = single(&(-946_684_800_000_000_i64 + 1_500_000).to_be_bytes());
    let utc = |array: TimestampSecondArray| array.with_timezone("UTC");
    assert_eq!(
        one(
            Arc::new(utc(TimestampSecondArray::from(vec![1]))),
            Native::TimestampTz
        ),
        single(&(-946_684_799_000_000_i64).to_be_bytes())
    );
    assert_eq!(
        one(
            Arc::new(TimestampMillisecondArray::from(vec![1_500])),
            Native::Timestamp
        ),
        expected
    );
    assert_eq!(
        one(
            Arc::new(TimestampMicrosecondArray::from(vec![1_500_000])),
            Native::Timestamp
        ),
        expected
    );
    assert_eq!(
        one(
            Arc::new(TimestampNanosecondArray::from(vec![1_500_000_000])),
            Native::Timestamp
        ),
        expected
    );
    assert_eq!(
        one(
            Arc::new(TimestampNanosecondArray::from(vec![-1_000])),
            Native::Timestamp
        ),
        single(&(-946_684_800_000_001_i64).to_be_bytes())
    );
}

#[test]
fn a_time_outside_a_day_is_refused() {
    let micros = |value: i64| {
        verdict(
            Arc::new(Time64MicrosecondArray::from(vec![value])),
            Native::Time,
        )
    };
    assert_eq!(micros(0), None);
    assert_eq!(micros(86_400_000_000), None);
    assert_eq!(micros(-1), OUT_OF_RANGE);
    assert_eq!(micros(86_400_000_001), OUT_OF_RANGE);
    assert_eq!(micros(i64::MIN), OUT_OF_RANGE);
    let seconds =
        |value: i32| verdict(Arc::new(Time32SecondArray::from(vec![value])), Native::Time);
    assert_eq!(seconds(86_400), None);
    assert_eq!(seconds(86_401), OUT_OF_RANGE);
    assert_eq!(seconds(-1), OUT_OF_RANGE);
    let nanos = |value: i64| {
        verdict(
            Arc::new(Time64NanosecondArray::from(vec![value])),
            Native::Time,
        )
    };
    assert_eq!(nanos(1_500), UNREPRESENTABLE);
    assert_eq!(nanos(-1_500), UNREPRESENTABLE);
    assert_eq!(nanos(-1_000), OUT_OF_RANGE);
    assert_eq!(nanos(86_400_000_000_000), None);
}

#[test]
fn a_time_is_written_in_microseconds() {
    let one = |array: ArrayRef| encoded(&batch(vec![plain("t", array)]), &[Native::Time]);
    let expected = single(&1_500_000_i64.to_be_bytes());
    assert_eq!(
        one(Arc::new(Time32MillisecondArray::from(vec![1_500]))),
        expected
    );
    assert_eq!(
        one(Arc::new(Time64MicrosecondArray::from(vec![1_500_000]))),
        expected
    );
    assert_eq!(
        one(Arc::new(Time64NanosecondArray::from(vec![1_500_000_000]))),
        expected
    );
    assert_eq!(
        one(Arc::new(Time32SecondArray::from(vec![86_400]))),
        single(&86_400_000_000_i64.to_be_bytes())
    );
}

#[test]
fn a_decimal_of_more_digits_than_its_column_is_refused() {
    // numeric(6,3) holds decimal(5,2): three digits before the point, and the values' two after.
    let one = |value: i128| verdict(decimal128(vec![Some(value)], 5, 2), numeric(6, 3));
    assert_eq!(one(99_999), None);
    assert_eq!(one(-99_999), None);
    assert_eq!(one(100_000), OUT_OF_RANGE);
    assert_eq!(one(-100_000), OUT_OF_RANGE);
    assert_eq!(one(i128::MAX), OUT_OF_RANGE);
    // A wide decimal, to its last digit and past it.
    let ten = i256::from_i128(10);
    let most = ten.checked_pow(76).expect("10^76") - i256::ONE;
    let wide = |value: i256| verdict(decimal256(vec![Some(value)], 76, 0), numeric(76, 0));
    assert_eq!(wide(most), None);
    assert_eq!(wide(-most), None);
    assert_eq!(wide(most + i256::ONE), OUT_OF_RANGE);
    assert_eq!(wide(i256::MAX), OUT_OF_RANGE);
    assert_eq!(wide(i256::MIN), OUT_OF_RANGE);
}

fn sixteen() -> ArrayRef {
    Arc::new(FixedSizeBinaryArray::try_from_iter([[0_u8; 16]].into_iter()).expect("16 bytes"))
}

#[test]
fn a_column_of_a_type_its_column_does_not_hold_is_refused() {
    let int32: ArrayRef = Arc::new(Int32Array::from(vec![0]));
    let int64: ArrayRef = Arc::new(Int64Array::from(vec![0]));
    let text: ArrayRef = Arc::new(StringArray::from(vec!["1"]));
    let micros = |zone: Option<&str>| -> ArrayRef {
        Arc::new(TimestampMicrosecondArray::from(vec![0]).with_timezone_opt(zone))
    };
    let refusals: Vec<((Field, ArrayRef), Native)> = vec![
        (plain("v", Arc::clone(&int32)), Native::SmallInt),
        (plain("v", Arc::clone(&int64)), Native::Integer),
        (
            plain("v", Arc::new(Float64Array::from(vec![1.0]))),
            Native::Real,
        ),
        (plain("v", Arc::clone(&int64)), Native::Double),
        (plain("v", decimal128(vec![Some(1)], 12, 4)), numeric(10, 2)),
        (plain("v", decimal128(vec![Some(1)], 10, 3)), numeric(10, 2)),
        (
            plain("v", decimal128(vec![Some(1)], 10, -1)),
            numeric(12, 0),
        ),
        (plain("v", Arc::clone(&int64)), numeric(30, 0)),
        (json("v", Arc::clone(&text)), Native::Text),
        (plain("v", Arc::clone(&text)), Native::Json),
        (plain("v", Arc::clone(&text)), Native::Jsonb),
        (uuid("v", sixteen()), Native::Bytea),
        (plain("v", sixteen()), Native::Uuid),
        (plain("v", Arc::clone(&text)), Native::Bytea),
        (
            plain("v", Arc::new(Date64Array::from(vec![0]))),
            Native::Date,
        ),
        (plain("v", int32), Native::Date),
        (
            plain("v", Arc::new(Time64MicrosecondArray::from(vec![0]))),
            Native::Timestamp,
        ),
        (plain("v", micros(Some("UTC"))), Native::Timestamp),
        (plain("v", micros(None)), Native::TimestampTz),
        (plain("v", micros(Some("+00:00"))), Native::TimestampTz),
        (
            plain("v", Arc::new(DurationMicrosecondArray::from(vec![0]))),
            Native::Time,
        ),
        (
            plain("v", Arc::new(Int8Array::from(vec![1]))),
            Native::Boolean,
        ),
    ];
    for ((field, array), native) in refusals {
        let described = format!("{} as {native}", field.data_type());
        let error = refused(&batch(vec![(field, array)]), &[native]);
        assert_eq!(error.code(), Some(TYPE_UNSTORABLE), "{described}");
        assert!(error.to_string().contains("\"v\""), "{error}");
    }
}

/// Every Arrow type the engine sends a logical type in, at least the plain one, and, beside it, the
/// others its values arrive in.
fn encodings(logical: &LogicalType) -> Vec<DataType> {
    let plain = logical.to_arrow();
    let dictionary = DataType::Dictionary(Box::new(DataType::Int16), Box::new(plain.clone()));
    let mut types = vec![plain, dictionary];
    match logical {
        LogicalType::Utf8 | LogicalType::Json => {
            types.extend([DataType::LargeUtf8, DataType::Utf8View]);
        }
        LogicalType::Binary => types.extend([
            DataType::LargeBinary,
            DataType::BinaryView,
            DataType::FixedSizeBinary(3),
        ]),
        LogicalType::Decimal(decimal) if decimal.precision() <= 38 => {
            let scale = i8::try_from(decimal.scale()).expect("a small scale");
            types.push(DataType::Decimal256(decimal.precision(), scale));
        }
        _ => {}
    }
    types
}

/// A logical type of each kind, each time unit, and the zones a timestamp is sent with.
fn logical_types() -> Vec<LogicalType> {
    use LogicalType as T;
    let decimal =
        |precision, scale| T::Decimal(DecimalType::new(precision, scale).expect("a valid decimal"));
    let mut logicals = vec![
        T::Null,
        T::Bool,
        T::Int8,
        T::Int16,
        T::Int32,
        T::Int64,
        T::Float32,
        T::Float64,
        decimal(10, 2),
        decimal(12, 4),
        decimal(8, 1),
        decimal(40, 6),
        T::Utf8,
        T::Binary,
        T::Date,
        T::Uuid,
        T::Json,
        T::Duration(TimeUnit::Microsecond),
        T::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
    ];
    for unit in [
        TimeUnit::Second,
        TimeUnit::Millisecond,
        TimeUnit::Microsecond,
        TimeUnit::Nanosecond,
    ] {
        logicals.extend([
            T::Time(unit),
            T::Timestamp(unit, None),
            T::Timestamp(unit, Some("UTC".into())),
        ]);
    }
    logicals
}

/// Each column type, a numeric of several precisions and scales.
const NATIVES: [Native; 19] = [
    Native::Boolean,
    Native::SmallInt,
    Native::Integer,
    Native::BigInt,
    Native::Real,
    Native::Double,
    Native::Numeric {
        precision: 10,
        scale: 2,
    },
    Native::Numeric {
        precision: 12,
        scale: 4,
    },
    Native::Numeric {
        precision: 40,
        scale: 6,
    },
    Native::Numeric {
        precision: 9,
        scale: 1,
    },
    Native::Text,
    Native::Bytea,
    Native::Date,
    Native::Time,
    Native::Timestamp,
    Native::TimestampTz,
    Native::Uuid,
    Native::Json,
    Native::Jsonb,
];

#[test]
fn a_column_takes_what_its_type_holds() {
    for logical in &logical_types() {
        let held = types::native(logical, JsonColumn::Jsonb);
        let field = nurt_connector::Field::new("v", logical.clone(), true).to_arrow();
        for data_type in encodings(logical) {
            let field = field.clone().with_data_type(data_type.clone());
            let array = new_empty_array(&data_type);
            let batch = batch(vec![(field, array)]);
            for native in NATIVES {
                let holds = held.is_some_and(|held| native.holds(held));
                assert_eq!(
                    storable(&batch, &[native]).is_ok(),
                    holds,
                    "{logical} as {data_type} into {native}"
                );
            }
        }
    }
}

#[test]
fn a_batch_is_written_as_as_many_columns_as_it_has() {
    let batch = batch(vec![plain("a", Arc::new(Int64Array::from(vec![1])))]);
    for columns in [&[][..], &[Native::BigInt, Native::BigInt][..]] {
        let error = storable(&batch, columns).expect_err("a count that differs");
        assert_eq!(error.kind(), ConnectorErrorKind::Internal);
        let error = encode(&batch, columns, &[], 0, &mut BytesMut::new())
            .expect_err("a count that differs");
        assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    }
}

#[test]
fn a_tuple_of_more_fields_than_copy_counts_is_refused() {
    let batch = batch(vec![plain("a", Arc::new(Int64Array::from(vec![1])))]);
    let mut out = BytesMut::new();
    encode(&batch, &[Native::BigInt], &[], 32_766, &mut out).expect("32767 fields");
    assert_eq!(out[..2], [0x7f, 0xff]);
    let error = encode(&batch, &[Native::BigInt], &[], 32_767, &mut BytesMut::new())
        .expect_err("32768 fields");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
}

#[test]
fn a_field_holds_at_most_what_its_length_counts() {
    assert_eq!(length(0), Ok(0));
    let most = usize::try_from(i32::MAX).expect("a 64-bit usize");
    assert_eq!(length(most), Ok(i32::MAX));
    assert!(length(most + 1).is_err());
}

#[test]
fn jsonb_takes_what_postgres_holds() {
    let stored = [
        r#"{"a":[1,2.5,-3e2,true,null,"x"]}"#,
        r#""\\u0000""#,
        r#""\u0001""#,
        r#""\n0000""#,
        r#""\"\\u0000 is written""#,
        "1e131071",
        "9.9e131071",
        "-9.9e131071",
        "10e131070",
        "0.1e131072",
        "0.0001e131075",
        "1E131071",
        "1e+131071",
        "1e-16383",
        "1.5e-16382",
        "0.0",
        "0e1073741822",
        "0e-16383",
        "1e0000000000000000000000000131071",
        "100",
        "[0, -0, 0.000]",
        "",
        "-",
        "1.",
        "1e",
        r#""\u00"#,
        "\"open",
    ];
    for text in stored {
        let array: ArrayRef = Arc::new(StringArray::from(vec![text]));
        let batch = batch(vec![json("j", array)]);
        assert!(storable(&batch, &[Native::Jsonb]).is_ok(), "{text}");
        assert!(storable(&batch, &[Native::Json]).is_ok(), "{text}");
    }
}

#[test]
fn jsonb_refuses_an_escaped_nul_as_text() {
    let escapes = [
        r#""\u0000""#,
        r#"{"\u0000":1}"#,
        r#"["a", "b\u0000c"]"#,
        r#"["\\", "\u0000"]"#,
        r#""\"\u0000 is written""#,
    ];
    for text in escapes {
        let array: ArrayRef = Arc::new(StringArray::from(vec![text]));
        let batch = batch(vec![json("j", array)]);
        let error = refused(&batch, &[Native::Jsonb]);
        assert_eq!(error.code(), Some(TEXT_UNSTORABLE), "{text}");
        assert!(storable(&batch, &[Native::Json]).is_ok(), "{text}");
    }
}

#[test]
fn jsonb_refuses_what_postgres_does_not_hold() {
    let refused_texts = [
        "1e131072",
        "-1e131072",
        "10e131071",
        "0.0001e131076",
        "1E131072",
        "1e+131072",
        "1e-16384",
        "1.0e-16383",
        "1.50e-16382",
        "0e1073741823",
        "0e-1073741823",
        "0e-16384",
        "1e99999999999999999999",
        "[1, 2, 1e131072]",
        r#"{"a":"x","b":1e131072}"#,
    ];
    for text in refused_texts {
        let array: ArrayRef = Arc::new(StringArray::from(vec![text]));
        let batch = batch(vec![json("j", array)]);
        let error = refused(&batch, &[Native::Jsonb]);
        assert_eq!(error.code(), Some(VALUE_OUT_OF_RANGE), "{text}");
        assert!(storable(&batch, &[Native::Json]).is_ok(), "{text}");
    }
}

/// A numeric's binary form, as written here, from the decimal text of `value`: its digits grouped
/// by four from the point.
fn reference(value: i256, scale: u8, dscale: u16) -> Vec<u8> {
    let text = value.to_string();
    let (negative, digits) = match text.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, text.as_str()),
    };
    let scale = usize::from(scale);
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    let whole = format!("{whole:0>width$}", width = whole.len().div_ceil(4) * 4);
    let fraction = format!(
        "{fraction:0<width$}",
        width = fraction.len().div_ceil(4) * 4
    );
    let mut groups: Vec<u16> = format!("{whole}{fraction}")
        .as_bytes()
        .chunks(4)
        .map(|group| {
            std::str::from_utf8(group)
                .expect("digits")
                .parse()
                .expect("a group of digits")
        })
        .collect();
    let mut weight = i16::try_from(whole.len() / 4).expect("a short whole") - 1;
    while groups.first() == Some(&0) {
        groups.remove(0);
        weight -= 1;
    }
    while groups.last() == Some(&0) {
        groups.pop();
    }
    if groups.is_empty() {
        weight = 0;
    }
    let mut out = Vec::new();
    out.extend(
        i16::try_from(groups.len())
            .expect("few groups")
            .to_be_bytes(),
    );
    out.extend(weight.to_be_bytes());
    out.extend(
        if negative && !groups.is_empty() {
            0x4000_u16
        } else {
            0
        }
        .to_be_bytes(),
    );
    out.extend(dscale.to_be_bytes());
    for group in groups {
        out.extend(group.to_be_bytes());
    }
    out
}

fn written(value: i256, scale: u8, dscale: u16) -> Vec<u8> {
    let mut out = BytesMut::new();
    numeric_to_sql(value, scale, dscale, &mut out);
    out.to_vec()
}

#[test]
fn a_numeric_is_grouped_from_its_point() {
    let value = |value: i128| i256::from_i128(value);
    // Zero, under any scale, is no digits.
    assert_eq!(written(value(0), 3, 7), [0, 0, 0, 0, 0, 0, 0, 7]);
    // 123.45: 123, then 4500.
    assert_eq!(
        written(value(12_345), 2, 2),
        [0, 2, 0, 0, 0, 0, 0, 2, 0, 123, 0x11, 0x94]
    );
    // Five thousandths: 50 ten-thousandths, weight -1.
    assert_eq!(
        written(value(5), 3, 3),
        [0, 1, 0xff, 0xff, 0, 0, 0, 3, 0, 50]
    );
    // -10000: one digit of weight 1, its zero digit left out.
    assert_eq!(
        written(value(-10_000), 0, 0),
        [0, 1, 0, 1, 0x40, 0, 0, 0, 0, 1]
    );
    // 9999.9999 carries nothing: 9999, then 9999.
    assert_eq!(
        written(value(99_999_999), 4, 4),
        [0, 2, 0, 0, 0, 0, 0, 4, 0x27, 0x0f, 0x27, 0x0f]
    );
    // 1.000000001 under scale 9: 1, then 0, 0, 1000, the zero digits between kept.
    assert_eq!(
        written(value(1_000_000_001), 9, 9),
        [0, 4, 0, 0, 0, 0, 0, 9, 0, 1, 0, 0, 0, 0, 0x03, 0xe8]
    );
    for (value, scale) in [
        (i256::MAX, 0),
        (i256::MIN, 0),
        (i256::MAX, 76),
        (i256::MIN, 76),
        (i256::MIN, 3),
        (i256::MAX, 1),
        (i256::from_i128(i128::MIN), 38),
        (i256::from_i128(1), 76),
        (i256::from_i128(-1), 75),
    ] {
        assert_eq!(
            written(value, scale, u16::from(scale)),
            reference(value, scale, u16::from(scale)),
            "{value} under scale {scale}"
        );
    }
}

proptest! {
    #[test]
    fn a_numeric_is_written_as_its_decimal_text_reads(
        low in any::<u128>(),
        high in any::<i128>(),
        narrow in any::<i64>(),
        wide in any::<bool>(),
        scale in 0_u8..=76,
        dscale in any::<u16>(),
    ) {
        let value = if wide {
            i256::from_parts(low, high)
        } else {
            i256::from(narrow)
        };
        prop_assert_eq!(written(value, scale, dscale), reference(value, scale, dscale));
    }
}

#[test]
fn a_sliced_batch_writes_its_own_rows() {
    // The engine slices the dictionaries of a load's constant columns for each batch.
    let keys = Int8Array::from(vec![Some(0), Some(1), None, Some(1), Some(0)]);
    let values: ArrayRef = Arc::new(StringArray::from(vec!["ann", "bo"]));
    let dictionary: ArrayRef =
        Arc::new(DictionaryArray::<Int8Type>::try_new(keys, values).expect("keys in range"));
    let words: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c\0", "d", "e"]));
    let flags: ArrayRef = Arc::new(BooleanArray::from(vec![true, false, true, false, true]));
    let whole = batch(vec![
        plain("k", dictionary),
        plain("w", words),
        plain("f", flags),
    ]);
    let natives = [Native::Text, Native::Text, Native::Boolean];
    let sliced = whole.slice(3, 2);
    let rows = batch(vec![
        plain("k", Arc::new(StringArray::from(vec!["bo", "ann"]))),
        plain("w", Arc::new(StringArray::from(vec!["d", "e"]))),
        plain("f", Arc::new(BooleanArray::from(vec![false, true]))),
    ]);
    storable(&sliced, &natives).expect("the slice holds no NUL");
    assert_eq!(encoded(&sliced, &natives), encoded(&rows, &natives));
    // A refusal names the row within the slice.
    let error = refused(&whole.slice(1, 3), &natives);
    assert_eq!(error.code(), Some(TEXT_UNSTORABLE));
    assert!(error.to_string().contains("\"w\", row 1:"), "{error}");
}

#[test]
fn a_row_past_what_postgres_forms_is_refused() {
    // Rows of ten bytes at most, counted in their text and bytes; other columns count nothing.
    let texts = StringArray::from(vec![Some("aaaaa"), Some("aaaaaa"), None, Some("")]);
    let blobs: Vec<Option<&[u8]>> = vec![Some(b"bbbbb"), Some(b"bbbb"), Some(b"0123456789a"), None];
    let json = StringArray::from(vec![Some("[1]"), None, None, Some("12345678901")]);
    let columns = vec![
        plain("t", Arc::new(texts)),
        plain("y", Arc::new(BinaryArray::from(blobs))),
        plain("n", Arc::new(Int64Array::from(vec![1, 2, 3, 4]))),
        column("j", Arc::new(json), Some(&LogicalType::Json)),
    ];
    let natives = [Native::Text, Native::Bytea, Native::BigInt, Native::Jsonb];
    let whole = batch(columns);
    // Each of the first two rows is ten bytes but for its JSON; the third is eleven.
    let error = within(&whole.slice(0, 3), &natives, 10).expect_err("a row too long");
    assert_eq!(error.code(), Some(VALUE_OUT_OF_RANGE));
    assert!(
        error.to_string().contains("column \"y\", row 2:"),
        "{error}"
    );
    within(&whole.slice(1, 1), &natives, 10).expect("ten bytes");
    let error = within(&whole.slice(0, 1), &natives, 12).expect_err("13 bytes with its JSON");
    assert!(
        error.to_string().contains("column \"j\", row 0:"),
        "{error}"
    );
    within(&whole.slice(0, 1), &natives, 13).expect("13 bytes");
    let error = within(&whole.slice(3, 1), &natives, 10).expect_err("JSON alone too long");
    assert!(
        error.to_string().contains("column \"j\", row 0:"),
        "{error}"
    );
}

/// `values` keyed by `keys` of the key type `K`.
fn keyed<K: ArrowDictionaryKeyType>(keys: Vec<Option<usize>>, values: &ArrayRef) -> ArrayRef {
    let key = |key: usize| K::Native::from_usize(key).expect("a small key");
    let keys = PrimitiveArray::<K>::from_iter(keys.into_iter().map(|index| index.map(key)));
    let dictionary =
        DictionaryArray::<K>::try_new(keys, Arc::clone(values)).expect("keys in range");
    Arc::new(dictionary)
}

#[test]
fn a_dictionary_of_any_key_type_is_read() {
    use arrow_array::types::{
        Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    };
    let values: ArrayRef = Arc::new(StringArray::from(vec!["x", "y"]));
    let texts = StringArray::from(vec![Some("y"), None, Some("x")]);
    let expected = encoded(&batch(vec![plain("t", Arc::new(texts))]), &[Native::Text]);
    let keys = || vec![Some(1), None, Some(0)];
    let dictionaries = [
        keyed::<Int8Type>(keys(), &values),
        keyed::<Int16Type>(keys(), &values),
        keyed::<Int32Type>(keys(), &values),
        keyed::<Int64Type>(keys(), &values),
        keyed::<UInt8Type>(keys(), &values),
        keyed::<UInt16Type>(keys(), &values),
        keyed::<UInt32Type>(keys(), &values),
        keyed::<UInt64Type>(keys(), &values),
    ];
    for dictionary in dictionaries {
        let described = dictionary.data_type().to_string();
        let batch = batch(vec![plain("t", dictionary)]);
        assert_eq!(encoded(&batch, &[Native::Text]), expected, "{described}");
    }
}
