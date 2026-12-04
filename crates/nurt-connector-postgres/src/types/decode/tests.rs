use std::sync::Arc;

use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray,
    Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_buffer::i256;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::{Bytes, BytesMut};
use nurt_connector::{ConnectorErrorKind, LogicalType};
use proptest::prelude::*;

use super::{Decoder, numeric_from_sql};
use crate::types::encode::{COPY_HEADER, COPY_TRAILER, numeric_to_sql};
use crate::types::{Native, encode};

fn numeric(precision: u8, scale: u8) -> Native {
    Native::Numeric { precision, scale }
}

/// A field of the extension type `logical` names, where it is one.
fn extended(field: Field, logical: Option<&LogicalType>) -> Field {
    match logical {
        Some(logical) => nurt_connector::Field::carrying_extension(field, logical),
        None => field,
    }
}

/// Binary COPY data of `tuples`, each a list of fields, each its bytes or a null.
fn stream(tuples: &[Vec<Option<Vec<u8>>>]) -> Vec<u8> {
    let mut out = COPY_HEADER.to_vec();
    for tuple in tuples {
        out.extend(
            i16::try_from(tuple.len())
                .expect("few fields")
                .to_be_bytes(),
        );
        for value in tuple {
            match value {
                Some(bytes) => {
                    out.extend(i32::try_from(bytes.len()).expect("short").to_be_bytes());
                    out.extend(bytes);
                }
                None => out.extend((-1_i32).to_be_bytes()),
            }
        }
    }
    out.extend(COPY_TRAILER);
    out
}

fn schema(fields: Vec<Field>) -> SchemaRef {
    Arc::new(Schema::new(fields))
}

/// What a decoder of `columns` into `schema` makes of `data`, pushed whole.
fn decoded(
    schema: &SchemaRef,
    columns: &[Native],
    data: &[u8],
) -> nurt_connector::Result<Option<RecordBatch>> {
    let mut decoder = Decoder::new(Arc::clone(schema), columns.to_vec(), 1_000);
    if let Some(batch) = decoder.push(Bytes::copy_from_slice(data))? {
        panic!("a batch of {} rows filled early", batch.num_rows());
    }
    decoder.finish()
}

/// The first column `data` decodes to, of one column of `native`, in its own type `data_type`.
fn one(native: Native, data_type: DataType, value: &[u8]) -> nurt_connector::Result<ArrayRef> {
    let schema = schema(vec![Field::new("v", data_type, true)]);
    let data = stream(&[vec![Some(value.to_vec())]]);
    decoded(&schema, &[native], &data).map(|batch| Arc::clone(batch.expect("a row").column(0)))
}

/// The fields of [`everything`]'s batches.
fn every_field() -> Vec<Field> {
    let utc = Some(Arc::from("UTC"));
    let json = Some(&LogicalType::Json);
    vec![
        Field::new("b", DataType::Boolean, true),
        Field::new("s", DataType::Int16, true),
        Field::new("i", DataType::Int32, true),
        Field::new("l", DataType::Int64, true),
        Field::new("r", DataType::Float32, true),
        Field::new("d", DataType::Float64, true),
        Field::new("n", DataType::Decimal128(20, 4), true),
        Field::new("w", DataType::Decimal256(60, 30), true),
        Field::new("t", DataType::Utf8, true),
        extended(Field::new("j", DataType::Utf8, true), json),
        extended(Field::new("jb", DataType::Utf8, true), json),
        Field::new("y", DataType::Binary, true),
        extended(
            Field::new("u", DataType::FixedSizeBinary(16), true),
            Some(&LogicalType::Uuid),
        ),
        Field::new("dt", DataType::Date32, true),
        Field::new("tm", DataType::Time64(TimeUnit::Microsecond), true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("tz", DataType::Timestamp(TimeUnit::Microsecond, utc), true),
    ]
}

/// The columns [`everything`]'s batches are of.
const EVERY_COLUMN: [Native; 17] = [
    Native::Boolean,
    Native::SmallInt,
    Native::Integer,
    Native::BigInt,
    Native::Real,
    Native::Double,
    Native::Numeric {
        precision: 20,
        scale: 4,
    },
    Native::Numeric {
        precision: 60,
        scale: 30,
    },
    Native::Text,
    Native::Json,
    Native::Jsonb,
    Native::Bytea,
    Native::Uuid,
    Native::Date,
    Native::Time,
    Native::Timestamp,
    Native::TimestampTz,
];

/// The numbers of `rows`, a column of each.
fn numbers(rows: &[Row]) -> Vec<ArrayRef> {
    let decimals = rows.iter().map(|row| row.decimal);
    let wide = rows.iter().map(|row| row.wide.map(i256::from_i128));
    vec![
        Arc::new(BooleanArray::from_iter(rows.iter().map(|row| row.boolean))),
        Arc::new(Int16Array::from_iter(rows.iter().map(|row| row.small))),
        Arc::new(Int32Array::from_iter(rows.iter().map(|row| row.integer))),
        Arc::new(Int64Array::from_iter(rows.iter().map(|row| row.big))),
        Arc::new(Float32Array::from_iter(rows.iter().map(|row| row.real))),
        Arc::new(Float64Array::from_iter(rows.iter().map(|row| row.double))),
        Arc::new(
            Decimal128Array::from_iter(decimals)
                .with_precision_and_scale(20, 4)
                .expect("a valid decimal"),
        ),
        Arc::new(
            Decimal256Array::from_iter(wide)
                .with_precision_and_scale(60, 30)
                .expect("a valid decimal"),
        ),
    ]
}

/// Every other value of `rows`, a column of each.
fn others(rows: &[Row]) -> Vec<ArrayRef> {
    let mut uuids = FixedSizeBinaryBuilder::new(16);
    for row in rows {
        match row.uuid {
            Some(uuid) => uuids.append_value(uuid).expect("16 bytes"),
            None => uuids.append_null(),
        }
    }
    let texts = rows.iter().map(|row| row.text.as_deref());
    let json = || StringArray::from_iter(rows.iter().map(|row| row.json.as_deref()));
    let instants = || TimestampMicrosecondArray::from_iter(rows.iter().map(|row| row.instant));
    vec![
        Arc::new(StringArray::from_iter(texts)),
        Arc::new(json()),
        Arc::new(json()),
        Arc::new(BinaryArray::from_iter(
            rows.iter().map(|row| row.bytes.as_deref()),
        )),
        Arc::new(uuids.finish()),
        Arc::new(Date32Array::from_iter(rows.iter().map(|row| row.date))),
        Arc::new(Time64MicrosecondArray::from_iter(
            rows.iter().map(|row| row.time),
        )),
        Arc::new(instants()),
        Arc::new(instants().with_timezone("UTC")),
    ]
}

/// A batch of `rows`, a column of every type in its own Arrow type, and the columns it is of.
fn everything(rows: &[Row]) -> (RecordBatch, Vec<Native>) {
    let columns = [numbers(rows), others(rows)].concat();
    let batch = RecordBatch::try_new(schema(every_field()), columns).expect("a valid batch");
    (batch, EVERY_COLUMN.to_vec())
}

#[derive(Clone, Debug)]
struct Row {
    boolean: Option<bool>,
    small: Option<i16>,
    integer: Option<i32>,
    big: Option<i64>,
    real: Option<f32>,
    double: Option<f64>,
    decimal: Option<i128>,
    wide: Option<i128>,
    text: Option<String>,
    json: Option<String>,
    bytes: Option<Vec<u8>>,
    uuid: Option<[u8; 16]>,
    date: Option<i32>,
    time: Option<i64>,
    instant: Option<i64>,
}

fn rows() -> impl Strategy<Value = Vec<Row>> {
    let row = (
        (
            any::<Option<bool>>(),
            any::<Option<i16>>(),
            any::<Option<i32>>(),
            any::<Option<i64>>(),
            any::<Option<f32>>(),
            any::<Option<f64>>(),
            proptest::option::of(-99_999_999_999_999_999_999_i128..=99_999_999_999_999_999_999),
            any::<Option<i128>>(),
        ),
        (
            proptest::option::of("[^\0]{0,8}"),
            proptest::option::of(proptest::sample::select(vec![
                "{}".to_owned(),
                "[1,\"a\"]".to_owned(),
                "{\"k\": [true, null]}".to_owned(),
            ])),
            proptest::option::of(proptest::collection::vec(any::<u8>(), 0..6)),
            any::<Option<[u8; 16]>>(),
            proptest::option::of(-2_440_588..=2_145_042_905_i32),
            proptest::option::of(0..=86_400_000_000_i64),
            proptest::option::of(-210_866_803_200_000_000..=i64::MAX),
        ),
    );
    let row = row.prop_map(
        |(
            (boolean, small, integer, big, real, double, decimal, wide),
            (text, json, bytes, uuid, date, time, instant),
        )| Row {
            boolean,
            small,
            integer,
            big,
            real,
            double,
            decimal,
            wide,
            text,
            json,
            bytes,
            uuid,
            date,
            time,
            instant,
        },
    );
    proptest::collection::vec(row, 0..4)
}

/// `batch`, of `columns`, as the binary COPY data Postgres writes of it.
fn copied(batch: &RecordBatch, columns: &[Native]) -> Vec<u8> {
    let mut out = BytesMut::from(COPY_HEADER);
    encode(batch, columns, &[], 0, &mut out).expect("an encodable batch");
    out.extend_from_slice(COPY_TRAILER);
    out.to_vec()
}

proptest! {
    #[test]
    fn a_decoder_takes_any_chunking(rows in rows()) {
        let (batch, columns) = everything(&rows);
        let data = copied(&batch, &columns);
        let whole = decoded(batch.schema_ref(), &columns, &data).expect("whole data");
        prop_assert_eq!(whole.as_ref(), (!rows.is_empty()).then_some(&batch));
        for cut in 0..=data.len() {
            let mut decoder = Decoder::new(batch.schema(), columns.clone(), 1_000);
            for chunk in [&data[..cut], &data[cut..]] {
                let answered = decoder.push(Bytes::copy_from_slice(chunk)).expect("a chunk");
                prop_assert!(answered.is_none());
            }
            prop_assert_eq!(decoder.finish().expect("whole data"), whole.clone(), "cut at {}", cut);
        }
        let mut decoder = Decoder::new(batch.schema(), columns.clone(), 1_000);
        for byte in &data {
            prop_assert!(decoder.push(Bytes::copy_from_slice(&[*byte])).expect("a byte").is_none());
        }
        prop_assert_eq!(decoder.finish().expect("whole data"), whole);
    }
}

/// A stream of `count` rows of one `bigint` column, 0 up.
fn counted(count: i64) -> Vec<u8> {
    let tuples: Vec<Vec<Option<Vec<u8>>>> = (0..count)
        .map(|value| vec![Some(value.to_be_bytes().to_vec())])
        .collect();
    stream(&tuples)
}

fn bigints() -> SchemaRef {
    schema(vec![Field::new("n", DataType::Int64, false)])
}

fn values(batch: &RecordBatch) -> Vec<i64> {
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("bigints")
        .values()
        .to_vec()
}

#[test]
fn a_batch_holds_at_most_its_rows() {
    // A chunk of five rows answers a batch of two; empty chunks answer the next.
    let mut decoder = Decoder::new(bigints(), vec![Native::BigInt], 2);
    let first = decoder
        .push(Bytes::from(counted(5)))
        .expect("data")
        .expect("a batch");
    assert_eq!(values(&first), [0, 1]);
    let second = decoder.push(Bytes::new()).expect("data").expect("a batch");
    assert_eq!(values(&second), [2, 3]);
    assert!(decoder.push(Bytes::new()).expect("data").is_none());
    let last = decoder.finish().expect("data").expect("a batch");
    assert_eq!(values(&last), [4]);

    // A batch that fills on the last row leaves nothing for the end.
    let mut decoder = Decoder::new(bigints(), vec![Native::BigInt], 2);
    let only = decoder
        .push(Bytes::from(counted(2)))
        .expect("data")
        .expect("a batch");
    assert_eq!(values(&only), [0, 1]);
    assert_eq!(decoder.finish().expect("data"), None);

    // No rows, no batch.
    let decoder = Decoder::new(bigints(), vec![Native::BigInt], 2);
    let mut decoder = decoder;
    assert!(
        decoder
            .push(Bytes::from(counted(0)))
            .expect("data")
            .is_none()
    );
    assert_eq!(decoder.finish().expect("data"), None);

    // Rows past a batch no push answered are an error, not a batch too long.
    let mut decoder = Decoder::new(bigints(), vec![Native::BigInt], 2);
    assert!(
        decoder
            .push(Bytes::from(counted(4)))
            .expect("data")
            .is_some()
    );
    let error = decoder.finish().expect_err("rows left unanswered");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);

    // A batch fills at one row as well, as soon as its last tuple is whole.
    let data = counted(1);
    let (tuple, trailer) = data.split_at(data.len() - COPY_TRAILER.len());
    let mut decoder = Decoder::new(bigints(), vec![Native::BigInt], 1);
    let first = decoder.push(Bytes::copy_from_slice(tuple)).expect("data");
    assert_eq!(values(&first.expect("a batch")), [0]);
    assert!(
        decoder
            .push(Bytes::copy_from_slice(trailer))
            .expect("data")
            .is_none()
    );
    assert_eq!(decoder.finish().expect("data"), None);
}

#[test]
fn batches_of_no_rows_are_refused() {
    let mut decoder = Decoder::new(bigints(), vec![Native::BigInt], 0);
    let error = decoder
        .push(Bytes::from(counted(1)))
        .expect_err("no rows a batch");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
}

/// The error a decoder of one `bigint` column fails `data` with, pushed whole and finished.
fn failure(data: &[u8]) -> String {
    let error = decoded(&bigints(), &[Native::BigInt], data).expect_err("data refused");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    error.to_string()
}

#[test]
fn a_decoder_refuses_what_is_not_copy_data() {
    let one = counted(1);

    // A header of another signature, of flags, or of an extension.
    for at in [0, 6, 10, 14, 18] {
        let mut data = one.clone();
        data[at] ^= 1;
        failure(&data);
    }
    let mut decoder = Decoder::new(bigints(), vec![Native::BigInt], 1_000);
    assert!(
        decoder
            .push(Bytes::from_static(b"not copy data at all"))
            .is_err()
    );
    // A header is judged as soon as all of it came.
    let mut wrong = COPY_HEADER.to_vec();
    wrong[0] = b'Q';
    let mut decoder = Decoder::new(bigints(), vec![Native::BigInt], 1_000);
    assert!(decoder.push(Bytes::from(wrong)).is_err());

    // A field of a length no field has: past 1 GiB, or below -1, refused before its bytes come.
    for length in [i32::MAX, (1 << 30) + 1, -2, i32::MIN] {
        let mut data = COPY_HEADER.to_vec();
        data.extend(1_i16.to_be_bytes());
        data.extend(length.to_be_bytes());
        let mut decoder = Decoder::new(bigints(), vec![Native::BigInt], 1_000);
        let error = decoder
            .push(Bytes::from(data))
            .expect_err("a length refused");
        assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    }
    // A field of 1 GiB is waited for.
    let mut data = COPY_HEADER.to_vec();
    data.extend(1_i16.to_be_bytes());
    data.extend((1_i32 << 30).to_be_bytes());
    let mut decoder = Decoder::new(bigints(), vec![Native::BigInt], 1_000);
    assert!(
        decoder
            .push(Bytes::from(data))
            .expect("a length to wait for")
            .is_none()
    );

    // A tuple of another number of fields.
    for count in [0_i16, 2, -2] {
        let mut data = COPY_HEADER.to_vec();
        data.extend(count.to_be_bytes());
        data.extend(COPY_TRAILER);
        let message = failure(&data);
        assert!(message.contains(&count.to_string()), "{message}");
    }

    // A stream that ends before its trailer, wherever it ends.
    for end in 0..one.len() {
        failure(&one[..end]);
    }

    // Anything past the trailer.
    let mut data = one.clone();
    data.push(0);
    failure(&data);
}

/// Asserts that a decoder refuses each of `refusals`: a column of a type, of an Arrow type, and
/// the bytes of a value of it.
fn refuses(refusals: Vec<(Native, DataType, Vec<u8>)>) {
    for (native, data_type, value) in refusals {
        let described = format!("{native} {value:?}");
        let error = one(native, data_type, &value).expect_err(&described);
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{described}");
    }
}

#[test]
fn a_value_postgres_does_not_write_is_refused() {
    let decimal = || DataType::Decimal128(5, 0);
    refuses(vec![
        (Native::Integer, DataType::Int32, vec![0, 0, 1]),
        (Native::Boolean, DataType::Boolean, vec![]),
        (Native::Text, DataType::Utf8, vec![0xff, 0xfe]),
        (Native::Jsonb, DataType::Utf8, vec![]),
        (Native::Jsonb, DataType::Utf8, b"\x02{}".to_vec()),
        (Native::Uuid, DataType::FixedSizeBinary(16), vec![0; 15]),
        // NaN, then infinity.
        (numeric(5, 0), decimal(), vec![0, 0, 0, 0, 0xc0, 0, 0, 0]),
        (numeric(5, 0), decimal(), vec![0, 0, 0, 0, 0xd0, 0, 0, 0]),
        // ±100000 in a numeric(5,0), and 0.5 in a numeric of no scale.
        (
            numeric(5, 0),
            decimal(),
            vec![0, 1, 0, 1, 0, 0, 0, 0, 0, 10],
        ),
        (
            numeric(5, 0),
            decimal(),
            vec![0, 1, 0, 1, 0x40, 0, 0, 0, 0, 10],
        ),
        (
            numeric(5, 0),
            decimal(),
            vec![0, 1, 0xff, 0xff, 0, 0, 0, 1, 0x13, 0x88],
        ),
    ]);
}

#[test]
fn a_day_or_an_instant_outside_postgres_calendar_is_refused() {
    let instant = || DataType::Timestamp(TimeUnit::Microsecond, None);
    // The infinities, and the days and instants past Postgres's own.
    refuses(vec![
        (
            Native::Date,
            DataType::Date32,
            i32::MAX.to_be_bytes().to_vec(),
        ),
        (
            Native::Date,
            DataType::Date32,
            i32::MIN.to_be_bytes().to_vec(),
        ),
        (
            Native::Date,
            DataType::Date32,
            (-2_451_546_i32).to_be_bytes().to_vec(),
        ),
        (
            Native::Date,
            DataType::Date32,
            2_145_031_949_i32.to_be_bytes().to_vec(),
        ),
        (
            Native::Timestamp,
            instant(),
            i64::MAX.to_be_bytes().to_vec(),
        ),
        (
            Native::Timestamp,
            instant(),
            i64::MIN.to_be_bytes().to_vec(),
        ),
        (
            Native::Timestamp,
            instant(),
            (-211_813_488_000_000_001_i64).to_be_bytes().to_vec(),
        ),
    ]);
}

#[test]
fn postgres_calendar_reads_to_its_ends() {
    let date = |days: i32| one(Native::Date, DataType::Date32, &days.to_be_bytes());
    let first = date(-2_451_545).expect("the first day");
    let first = first.as_any().downcast_ref::<Date32Array>().expect("dates");
    assert_eq!(first.value(0), -2_440_588);
    let last = date(2_145_031_948).expect("the last day");
    let last = last.as_any().downcast_ref::<Date32Array>().expect("dates");
    assert_eq!(last.value(0), 2_145_042_905);

    let instant = |micros: i64| {
        one(
            Native::TimestampTz,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            &micros.to_be_bytes(),
        )
    };
    let first = instant(-211_813_488_000_000_000).expect("the first instant");
    let first = first
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("instants");
    assert_eq!(first.value(0), -210_866_803_200_000_000);
    let late = i64::MAX - 946_684_800_000_000;
    let last = instant(late).expect("an instant late in the calendar");
    let last = last
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .expect("instants");
    assert_eq!(last.value(0), i64::MAX);
    assert!(instant(late + 1).is_err());
}

#[test]
fn a_schema_of_other_types_is_refused() {
    let schema = schema(vec![Field::new("n", DataType::Int32, true)]);
    let error = decoded(&schema, &[Native::BigInt], &counted(1)).expect_err("another type");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
}

#[test]
fn a_decoder_reads_batch_after_batch() {
    // Builders start again empty, keeping their types: a decimal's precision and a zone.
    let schema = schema(vec![
        Field::new("n", DataType::Decimal128(10, 2), true),
        Field::new(
            "t",
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            true,
        ),
    ]);
    let mut numeric_bytes = BytesMut::new();
    numeric_to_sql(i256::from_i128(150), 2, 2, &mut numeric_bytes);
    let tuple = vec![
        Some(numeric_bytes.to_vec()),
        Some(0_i64.to_be_bytes().to_vec()),
    ];
    let data = stream(&[tuple.clone(), tuple.clone(), tuple]);
    let mut decoder = Decoder::new(
        Arc::clone(&schema),
        vec![numeric(10, 2), Native::TimestampTz],
        1,
    );
    let mut batches = vec![
        decoder
            .push(Bytes::from(data))
            .expect("data")
            .expect("a batch"),
    ];
    while let Some(batch) = decoder.push(Bytes::new()).expect("data") {
        batches.push(batch);
    }
    assert_eq!(decoder.finish().expect("data"), None);
    assert_eq!(batches.len(), 3);
    for batch in batches {
        assert_eq!(batch.schema(), schema);
        let decimals = batch
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("decimals");
        assert_eq!(decimals.value(0), 150);
    }
}

#[test]
fn a_numeric_reads_at_its_scale_exactly() {
    let raw = |value: i128, scale: u8| {
        let mut out = BytesMut::new();
        numeric_to_sql(i256::from_i128(value), scale, u16::from(scale), &mut out);
        out.to_vec()
    };
    let read =
        |raw: &[u8], scale: u8| numeric_from_sql(raw, scale).map_err(|error| error.to_string());
    let value = i256::from_i128;
    assert_eq!(read(&raw(12_345, 2), 2), Ok(value(12_345)));
    assert_eq!(read(&raw(12_345, 2), 5), Ok(value(12_345_000)));
    assert!(read(&raw(12_345, 2), 1).is_err());
    assert_eq!(read(&raw(12_340, 2), 1), Ok(value(1_234)));
    assert_eq!(read(&raw(-5, 3), 3), Ok(value(-5)));
    assert_eq!(read(&raw(-5, 3), 4), Ok(value(-50)));
    assert!(read(&raw(-5, 3), 2).is_err());
    assert_eq!(read(&raw(10_000, 4), 0), Ok(value(1)));
    assert_eq!(read(&raw(0, 4), 0), Ok(value(0)));
    // A digit of the fourth place past the scale.
    assert!(read(&raw(1, 4), 0).is_err());
    assert!(read(&raw(1, 8), 3).is_err());
    // A leading zero digit of any weight counts nothing.
    assert_eq!(
        read(&[0, 2, 0x7f, 0xff, 0, 0, 0, 0, 0, 0, 0, 7], 0),
        Err("a numeric exceeds 256 bits".to_owned())
    );
    assert_eq!(read(&[0, 2, 0, 1, 0, 0, 0, 0, 0, 0, 0, 7], 0), Ok(value(7)));
    // Ten to the 76th reads, to the 77th does not.
    assert_eq!(
        read(&[0, 1, 0, 19, 0, 0, 0, 0, 0, 1], 0),
        Ok(i256::from_i128(10).checked_pow(76).expect("10^76"))
    );
    assert!(read(&[0, 1, 0, 19, 0, 0, 0, 0, 0, 10], 0).is_err());
    assert!(read(&[0, 1, 0, 20, 0, 0, 0, 0, 0, 1], 0).is_err());
    // A sign that is no number's, a length that is not its digits', a digit past the base.
    for sign in [0xc000_u16, 0xd000, 0xf000, 0x1234] {
        let mut raw = vec![0, 1, 0, 0];
        raw.extend(sign.to_be_bytes());
        raw.extend([0, 0, 0, 1]);
        assert!(read(&raw, 0).is_err(), "{sign:x}");
    }
    assert!(read(&[0, 2, 0, 0, 0, 0, 0, 0, 0, 1], 0).is_err());
    assert!(read(&[0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0], 0).is_err());
    assert!(read(&[0, 1, 0, 0, 0, 0, 0, 0, 0x27, 0x10], 0).is_err());
    assert_eq!(
        read(&[0, 1, 0, 0, 0, 0, 0, 0, 0x27, 0x0f], 0),
        Ok(value(9_999))
    );
    assert!(read(&[0, 1, 0, 0], 0).is_err());
}

proptest! {
    #[test]
    fn a_numeric_reads_as_it_was_written(
        low in any::<u128>(),
        high in any::<i128>(),
        scale in 0_u8..=60,
        more in 0_u8..=16,
    ) {
        let value = i256::from_parts(low, high);
        let mut out = BytesMut::new();
        numeric_to_sql(value, scale, 0, &mut out);
        prop_assert_eq!(numeric_from_sql(&out, scale).ok(), Some(value));
        let scaled = i256::from_i128(10)
            .checked_pow(u32::from(more))
            .and_then(|place| value.checked_mul(place));
        prop_assert_eq!(numeric_from_sql(&out, scale + more).ok(), scaled);
    }
}

#[test]
fn every_type_reads_into_its_own() {
    let rows = vec![
        Row {
            boolean: Some(false),
            small: Some(i16::MIN),
            integer: Some(i32::MAX),
            big: Some(i64::MIN),
            real: Some(f32::NAN),
            double: Some(-0.0),
            decimal: Some(-99_999_999_999_999_999_999),
            wide: Some(i128::MIN),
            text: Some("ünï".to_owned()),
            json: Some("{\"a\": 1}".to_owned()),
            bytes: Some(vec![0, 255]),
            uuid: Some([7; 16]),
            date: Some(-2_440_588),
            time: Some(86_400_000_000),
            instant: Some(-210_866_803_200_000_000),
        },
        Row {
            boolean: None,
            small: None,
            integer: None,
            big: None,
            real: None,
            double: None,
            decimal: None,
            wide: None,
            text: None,
            json: None,
            bytes: None,
            uuid: None,
            date: None,
            time: None,
            instant: None,
        },
    ];
    let (batch, columns) = everything(&rows);
    let data = copied(&batch, &columns);
    let read = decoded(batch.schema_ref(), &columns, &data)
        .expect("data")
        .expect("a batch");
    for (index, column) in batch.columns().iter().enumerate() {
        assert_eq!(read.column(index).to_data(), column.to_data(), "{index}");
        assert!(read.column(index).is_null(1), "{index}");
    }
}

#[test]
fn a_numeric_reads_into_the_decimal_of_its_precision() {
    let value = |value: i128| {
        let mut out = BytesMut::new();
        numeric_to_sql(i256::from_i128(value), 0, 0, &mut out);
        out.to_vec()
    };
    // To its last digit, either side of zero.
    for most in [99_999, -99_999] {
        let read = one(numeric(5, 0), DataType::Decimal128(5, 0), &value(most));
        let read = read.expect("five digits");
        let read = read
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .expect("decimals");
        assert_eq!(read.value(0), most);
    }
    // 38 digits are 128 bits wide, and 39 are 256.
    let narrow = one(numeric(38, 0), DataType::Decimal128(38, 0), &value(7));
    assert_eq!(
        narrow.expect("a decimal").data_type(),
        &DataType::Decimal128(38, 0)
    );
    let wide = one(numeric(39, 0), DataType::Decimal256(39, 0), &value(7));
    assert_eq!(
        wide.expect("a decimal").data_type(),
        &DataType::Decimal256(39, 0)
    );
}

/// One row of one field of `raw`, as binary COPY data.
fn single_field(rows: &[&[u8]]) -> Vec<u8> {
    let tuples: Vec<Vec<Option<Vec<u8>>>> =
        rows.iter().map(|raw| vec![Some(raw.to_vec())]).collect();
    stream(&tuples)
}

#[test]
fn a_batch_ends_before_a_column_of_bytes_overflows() {
    let json = Some(&LogicalType::Json);
    let kinds = [
        (Native::Text, DataType::Utf8, None, &b""[..]),
        (Native::Json, DataType::Utf8, json, &b""[..]),
        (Native::Jsonb, DataType::Utf8, json, &b"\x01"[..]),
        (Native::Bytea, DataType::Binary, None, &b""[..]),
    ];
    for (native, data_type, extension, version) in kinds {
        let schema = schema(vec![extended(Field::new("v", data_type, true), extension)]);
        let value = |text: &str| [version, text.as_bytes()].concat();
        let (five, more, one) = (value("aaaaa"), value("bbbbb"), value("c"));
        // A column of ten bytes a batch: two values fill it to the byte, a third waits.
        let mut decoder = Decoder::new(Arc::clone(&schema), vec![native], 1_000);
        decoder.bytes = 10;
        let data = single_field(&[&five, &more, &one]);
        let first = decoder.push(Bytes::from(data)).expect("data");
        assert_eq!(
            first.expect("a batch before the overflow").num_rows(),
            2,
            "{native}"
        );
        assert!(
            decoder.push(Bytes::new()).expect("data").is_none(),
            "{native}"
        );
        let last = decoder.finish().expect("data").expect("the rest");
        assert_eq!(last.num_rows(), 1, "{native}");
        // A value of more bytes than a batch's column holds is an error, not an endless wait.
        let mut decoder = Decoder::new(Arc::clone(&schema), vec![native], 1_000);
        decoder.bytes = 4;
        let error = decoder
            .push(Bytes::from(single_field(&[&five])))
            .expect_err("too long");
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{native}");
    }
    // Columns of fixed width count no bytes.
    let mut decoder = Decoder::new(bigints(), vec![Native::BigInt], 1_000);
    decoder.bytes = 0;
    assert!(
        decoder
            .push(Bytes::from(counted(3)))
            .expect("data")
            .is_none()
    );
    assert_eq!(
        decoder.finish().expect("data").expect("a batch").num_rows(),
        3
    );
}

#[test]
fn a_time_outside_a_day_is_refused() {
    let time = |micros: i64| {
        let data_type = DataType::Time64(TimeUnit::Microsecond);
        one(Native::Time, data_type, &micros.to_be_bytes())
    };
    for micros in [0, 86_400_000_000] {
        assert!(time(micros).is_ok(), "{micros}");
    }
    for micros in [-1, 86_400_000_001, i64::MIN, i64::MAX] {
        assert!(time(micros).is_err(), "{micros}");
    }
}

#[test]
fn an_instant_arrow_cannot_hold_is_refused_as_such() {
    let instant = |micros: i64| {
        let data_type = DataType::Timestamp(TimeUnit::Microsecond, None);
        let error = one(Native::Timestamp, data_type, &micros.to_be_bytes());
        error.expect_err("refused").to_string()
    };
    // Postgres's instants after 294247-01-10 04:00:54.775807 are past Arrow's microseconds.
    let past_arrow = instant(i64::MAX - 946_684_800_000_000 + 1);
    assert!(past_arrow.contains("Arrow"), "{past_arrow}");
    for infinity in [i64::MAX, i64::MIN] {
        let message = instant(infinity);
        assert!(message.contains("calendar"), "{message}");
    }
}
