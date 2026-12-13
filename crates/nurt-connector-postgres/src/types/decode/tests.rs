use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use nurt_connector::arrow_array::builder::FixedSizeBinaryBuilder;
use nurt_connector::arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray,
    Time64MicrosecondArray, TimestampMicrosecondArray,
};
use nurt_connector::arrow_buffer::i256;
use nurt_connector::arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use nurt_connector::codes::{LIMIT_EXCEEDED, VALUE_UNREPRESENTABLE};
use nurt_connector::{ConnectorError, ConnectorErrorKind, LimitExceeded, LogicalType};
use proptest::prelude::*;

use super::builder::Builder;
use super::{BatchLimits, Column, Decoder, addressable};
use crate::types::{COPY_HEADER, COPY_TRAILER, ROW_BYTES, numeric_to_sql};
use crate::types::{CatalogColumn, Native, Special, Tree, Typed, encode, reading};

/// What a batch holds at most: `rows` rows, ended before its values pass `bytes`, of which a row
/// may take as many.
fn limits(rows: usize, bytes: usize) -> BatchLimits {
    BatchLimits {
        rows,
        aim: bytes,
        row_bytes: bytes,
    }
}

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

/// The columns of `schema`'s fields, of `natives`, refusing no special value.
fn plain(schema: &SchemaRef, natives: &[Native]) -> Vec<Column> {
    let fields = schema.fields().iter();
    fields
        .zip(natives)
        .map(|(field, native)| Column {
            field: field.as_ref().clone(),
            native: *native,
            special: None,
        })
        .collect()
}

/// A decoder of `natives` into batches of `schema` of at most `rows` rows, as the read-back makes
/// one: refusing no special value, naming no key, and bound by no limit but Arrow's.
fn plain_decoder(schema: &SchemaRef, natives: &[Native], rows: usize) -> Decoder {
    Decoder::new(plain(schema, natives), limits(rows, usize::MAX), Vec::new())
}

/// What a decoder of `columns` into `schema` makes of `data`, pushed whole.
fn decoded(
    schema: &SchemaRef,
    columns: &[Native],
    data: &[u8],
) -> nurt_connector::Result<Option<RecordBatch>> {
    let mut decoder = plain_decoder(schema, columns, 1_000);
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
            let mut decoder = plain_decoder(batch.schema_ref(), &columns, 1_000);
            for chunk in [&data[..cut], &data[cut..]] {
                let answered = decoder.push(Bytes::copy_from_slice(chunk)).expect("a chunk");
                prop_assert!(answered.is_none());
            }
            prop_assert_eq!(decoder.finish().expect("whole data"), whole.clone(), "cut at {}", cut);
        }
        let mut decoder = plain_decoder(batch.schema_ref(), &columns, 1_000);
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
    let mut decoder = plain_decoder(&bigints(), &[Native::BigInt], 2);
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
    let mut decoder = plain_decoder(&bigints(), &[Native::BigInt], 2);
    let only = decoder
        .push(Bytes::from(counted(2)))
        .expect("data")
        .expect("a batch");
    assert_eq!(values(&only), [0, 1]);
    assert_eq!(decoder.finish().expect("data"), None);

    // No rows, no batch.
    let decoder = plain_decoder(&bigints(), &[Native::BigInt], 2);
    let mut decoder = decoder;
    assert!(
        decoder
            .push(Bytes::from(counted(0)))
            .expect("data")
            .is_none()
    );
    assert_eq!(decoder.finish().expect("data"), None);

    // Rows past a batch no push answered are an error, not a batch too long.
    let mut decoder = plain_decoder(&bigints(), &[Native::BigInt], 2);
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
    let mut decoder = plain_decoder(&bigints(), &[Native::BigInt], 1);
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

/// A keyless table read with every column left out still has rows: each a tuple of no field,
/// which a batch of no column counts.
#[test]
fn rows_of_no_column_decode_to_batches_of_their_count() {
    let data = stream(&[vec![], vec![], vec![]]);
    let mut decoder = plain_decoder(&schema(Vec::new()), &[], 2);
    let first = decoder
        .push(Bytes::from(data))
        .expect("data")
        .expect("a batch");
    assert_eq!((first.num_rows(), first.num_columns()), (2, 0));
    assert!(decoder.push(Bytes::new()).expect("data").is_none());
    let last = decoder.finish().expect("data").expect("a batch");
    assert_eq!((last.num_rows(), last.num_columns()), (1, 0));
}

/// What a batch's values take is bound by what an Arrow array of text or bytes addresses with its
/// 32-bit offsets, whatever bytes a decoder is given: a test of the bound itself would need a
/// value of about 1 GiB.
#[test]
fn a_batch_holds_no_more_bytes_than_its_offsets_address() {
    let offsets = usize::try_from(i32::MAX).expect("a 32-bit offset fits a usize");
    assert_eq!(addressable(usize::MAX), offsets);
    assert_eq!(addressable(offsets + 1), offsets);
    assert_eq!(addressable(offsets), offsets);
    assert_eq!(addressable(64 << 20), 64 << 20);
    let decoder = plain_decoder(&bigints(), &[Native::BigInt], 2);
    assert_eq!(
        decoder.limits,
        BatchLimits {
            rows: 2,
            aim: offsets,
            row_bytes: offsets
        }
    );
    let decoder = Decoder::new(
        Vec::new(),
        BatchLimits {
            rows: 2,
            aim: 5,
            row_bytes: usize::MAX,
        },
        Vec::new(),
    );
    assert_eq!((decoder.limits.aim, decoder.limits.row_bytes), (5, offsets));
}

#[test]
fn batches_of_no_rows_are_refused() {
    let mut decoder = plain_decoder(&bigints(), &[Native::BigInt], 0);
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
    let mut decoder = plain_decoder(&bigints(), &[Native::BigInt], 1_000);
    assert!(
        decoder
            .push(Bytes::from_static(b"not copy data at all"))
            .is_err()
    );
    // A header is judged as soon as all of it came.
    let mut wrong = COPY_HEADER.to_vec();
    wrong[0] = b'Q';
    let mut decoder = plain_decoder(&bigints(), &[Native::BigInt], 1_000);
    assert!(decoder.push(Bytes::from(wrong)).is_err());

    // A field of a length no field has: past 1 GiB, or below -1, refused before its bytes come.
    for length in [i32::MAX, (1 << 30) + 1, -2, i32::MIN] {
        let mut data = COPY_HEADER.to_vec();
        data.extend(1_i16.to_be_bytes());
        data.extend(length.to_be_bytes());
        let mut decoder = plain_decoder(&bigints(), &[Native::BigInt], 1_000);
        let error = decoder
            .push(Bytes::from(data))
            .expect_err("a length refused");
        assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    }
    // A field of text of 1 GiB, which a batch's bytes hold, is waited for.
    let mut data = COPY_HEADER.to_vec();
    data.extend(1_i16.to_be_bytes());
    data.extend((1_i32 << 30).to_be_bytes());
    let texts = schema(vec![Field::new("t", DataType::Utf8, true)]);
    let mut decoder = plain_decoder(&texts, &[Native::Text], 1_000);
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
#[cfg(debug_assertions)]
#[should_panic(expected = "column \"n\" is read into another Arrow type than its own")]
fn a_field_of_another_arrow_type_than_its_type_s_is_a_bug() {
    let schema = schema(vec![Field::new("n", DataType::Int32, true)]);
    plain_decoder(&schema, &[Native::BigInt], 1_000);
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "a key's fields are read as text")]
fn a_key_of_another_type_than_text_is_a_bug() {
    let columns = plain(&bigints(), &[Native::BigInt]);
    let limits = limits(1_000, usize::MAX);
    Decoder::new(columns, limits, vec![0]);
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "a key's fields are read as text")]
fn a_key_out_of_the_row_is_a_bug() {
    let columns = plain(&bigints(), &[Native::BigInt]);
    let limits = limits(1_000, usize::MAX);
    Decoder::new(columns, limits, vec![1]);
}

/// The error a decoder of `v`, of `native` in `data_type`, after a key `k` of text, meets at the
/// length word of `v`'s value, of `length` bytes, none of whose bytes have come.
fn at_length(native: Native, data_type: DataType, length: i32) -> Option<ConnectorError> {
    let mut decoder = Decoder::new(
        keyed(native, data_type, None),
        limits(1_000, usize::MAX),
        vec![0],
    );
    let mut data = COPY_HEADER.to_vec();
    data.extend(2_i16.to_be_bytes());
    data.extend(1_i32.to_be_bytes());
    data.push(b'7');
    data.extend(length.to_be_bytes());
    decoder.push(Bytes::from(data)).err()
}

#[test]
fn a_value_of_a_fixed_width_of_another_length_is_refused_at_its_length() {
    let micro = TimeUnit::Microsecond;
    let widths = [
        (Native::Boolean, DataType::Boolean, 1),
        (Native::SmallInt, DataType::Int16, 2),
        (Native::Integer, DataType::Int32, 4),
        (Native::Real, DataType::Float32, 4),
        (Native::Date, DataType::Date32, 4),
        (Native::BigInt, DataType::Int64, 8),
        (Native::Double, DataType::Float64, 8),
        (Native::Time, DataType::Time64(micro), 8),
        (Native::Timestamp, DataType::Timestamp(micro, None), 8),
        (Native::TimestampTz, utc(), 8),
        (Native::Uuid, DataType::FixedSizeBinary(16), 16),
    ];
    for (native, data_type, width) in widths {
        // Its own width is waited for; a byte less or more is refused before any byte comes.
        assert!(
            at_length(native, data_type.clone(), width).is_none(),
            "{native}"
        );
        for length in [width - 1, width + 1, 1 << 30] {
            let error = at_length(native, data_type.clone(), length).expect("a length refused");
            assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{native}");
            let message = error.to_string();
            assert!(message.starts_with("column \"v\": "), "{message}");
        }
    }
}

#[test]
fn a_numeric_longer_than_its_precision_allows_is_refused_at_its_length() {
    // Eight bytes of header and two a digit of base 10,000: a precision of 5 takes at most
    // two of them, and one more where the point splits one, so 14 bytes at most.
    let decimal = || DataType::Decimal128(5, 0);
    for length in [8, 14] {
        assert!(
            at_length(numeric(5, 0), decimal(), length).is_none(),
            "{length}"
        );
    }
    let error = at_length(numeric(5, 0), decimal(), 16).expect("a length refused");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    assert!(error.to_string().starts_with("column \"v\": "), "{error}");
    let wide = || DataType::Decimal256(76, 0);
    assert!(at_length(numeric(76, 0), wide(), 50).is_none());
    assert!(at_length(numeric(76, 0), wide(), 52).is_some());
}

#[test]
fn a_value_of_text_or_bytes_past_1_gib_is_refused_at_its_length() {
    // Text and bytes take any length a batch holds, here up to 2 GiB, so only the field's own
    // limit refuses one past the 1 GiB Postgres stores: at its length, none of its bytes waited
    // for. A fixed width refuses such a length anyway, so it cannot show the limit.
    for native in [Native::Text, Native::Json, Native::Jsonb, Native::Bytea] {
        assert!(
            at_length(native, native.data_type(), 1 << 30).is_none(),
            "{native}"
        );
        for length in [(1 << 30) + 1, i32::MAX] {
            let error = at_length(native, native.data_type(), length).expect("a length refused");
            assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{native}");
            assert_eq!(
                error.to_string(),
                format!(
                    "column \"v\": binary COPY data holds a field of {length} bytes, which no \
                     field of Postgres has"
                ),
                "{native}"
            );
        }
    }
}

#[test]
fn a_value_postgres_does_not_write_is_refused_naming_its_column() {
    // Text that is not UTF-8, as a database of `SQL_ASCII` holds, after a key.
    let columns = keyed(Native::Text, DataType::Utf8, None);
    let limits = limits(1_000, usize::MAX);
    let mut decoder = Decoder::new(columns, limits, vec![0]);
    let data = stream(&[vec![Some(b"7".to_vec()), Some(vec![0xff, 0xfe])]]);
    let error = decoder.push(Bytes::from(data)).expect_err("not UTF-8");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    let message = error.to_string();
    assert!(message.starts_with("column \"v\": "), "{message}");
    assert!(!message.contains("field"), "{message}");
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
    let mut decoder = plain_decoder(&schema, &[numeric(10, 2), Native::TimestampTz], 1);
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

#[test]
fn each_type_names_the_arrow_type_its_column_is_read_into() {
    for (field, native) in every_field().iter().zip(EVERY_COLUMN) {
        assert_eq!(&native.data_type(), field.data_type(), "{native}");
    }
    let mut natives = EVERY_COLUMN.to_vec();
    natives.extend([numeric(38, 38), numeric(39, 0), numeric(76, 76)]);
    for native in natives {
        let built = Builder::new(native).finish();
        assert_eq!(&native.data_type(), built.data_type(), "{native}");
    }
}

/// One row of one field of `raw`, as binary COPY data.
fn single_field(rows: &[&[u8]]) -> Vec<u8> {
    let tuples: Vec<Vec<Option<Vec<u8>>>> =
        rows.iter().map(|raw| vec![Some(raw.to_vec())]).collect();
    stream(&tuples)
}

/// A decoder of one column `v` of `native`, in `data_type` of the extension `extension` names,
/// into batches whose values take at most `bytes`.
fn bounded(
    native: Native,
    data_type: DataType,
    extension: Option<&LogicalType>,
    bytes: usize,
) -> Decoder {
    let field = extended(Field::new("v", data_type, true), extension);
    let column = Column {
        field,
        native,
        special: None,
    };
    Decoder::new(vec![column], limits(1_000, bytes), Vec::new())
}

#[test]
fn a_batch_ends_before_its_values_pass_its_bytes() {
    let json = Some(&LogicalType::Json);
    let kinds = [
        (Native::Text, DataType::Utf8, None, &b""[..]),
        (Native::Json, DataType::Utf8, json, &b""[..]),
        (Native::Jsonb, DataType::Utf8, json, &b"\x01"[..]),
        (Native::Bytea, DataType::Binary, None, &b""[..]),
    ];
    for (native, data_type, extension, version) in kinds {
        let value = |text: &str| [version, text.as_bytes()].concat();
        let (five, more, one) = (value("aaaaa"), value("bbbbb"), value("c"));
        // A value of text or bytes takes its bytes and the four of its offset: two of five fill
        // eighteen bytes to the byte, and a third waits for the next batch.
        let mut decoder = bounded(native, data_type.clone(), extension, 18);
        let data = single_field(&[&five, &more, &one]);
        let first = decoder.push(Bytes::from(data)).expect("data");
        assert_eq!(
            first.expect("a batch before the limit").num_rows(),
            2,
            "{native}"
        );
        assert!(
            decoder.push(Bytes::new()).expect("data").is_none(),
            "{native}"
        );
        let last = decoder.finish().expect("data").expect("the rest");
        assert_eq!(last.num_rows(), 1, "{native}");
        // A null takes its offset alone.
        let mut decoder = bounded(native, data_type.clone(), extension, 8);
        let first = decoder
            .push(Bytes::from(stream(&[vec![None], vec![None], vec![None]])))
            .expect("data");
        assert_eq!(first.expect("two nulls").num_rows(), 2, "{native}");
        // A value of more bytes than a batch holds is refused, not waited for without end.
        let mut decoder = bounded(native, data_type, extension, 8);
        let error = decoder
            .push(Bytes::from(single_field(&[&five])))
            .expect_err("too long");
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{native}");
        assert_eq!(error.code(), Some(LIMIT_EXCEEDED), "{native}");
    }
}

/// A batch ends before the row that would take its values past its aim, and a row alone may
/// take more than the aim, as many bytes as a row may: such a row is a batch of its own.
#[test]
fn a_batch_ends_at_its_aim_and_a_row_alone_may_pass_it() {
    // A value of five bytes takes nine with its offset, and one of thirty, thirty-four.
    let rows: [&[u8]; 5] = [b"aaaaa", b"bbbbb", b"ccccc", &[b'x'; 30], b"ddddd"];
    let limits = BatchLimits {
        rows: 1_000,
        aim: 20,
        row_bytes: 40,
    };
    let column = Column {
        field: Field::new("v", DataType::Utf8, true),
        native: Native::Text,
        special: None,
    };
    let mut decoder = Decoder::new(vec![column.clone()], limits, Vec::new());
    let mut batches = Vec::new();
    let mut answered = decoder
        .push(Bytes::from(single_field(&rows)))
        .expect("data");
    while let Some(batch) = answered {
        batches.push(batch.num_rows());
        answered = decoder.push(Bytes::new()).expect("data");
    }
    batches.push(
        decoder
            .finish()
            .expect("data")
            .expect("the last")
            .num_rows(),
    );
    assert_eq!(batches, [2, 1, 1, 1]);
    // A row past the bytes a row may take is refused, however large the aim.
    let mut decoder = Decoder::new(vec![column], limits, Vec::new());
    let error = decoder
        .push(Bytes::from(single_field(&[&[b'x'; 37]])))
        .expect_err("a row past its bytes");
    past(&error, "column \"v\" of a row: ", 40, 41);
}

#[test]
fn values_of_a_fixed_width_take_their_width() {
    let micro = TimeUnit::Microsecond;
    let widths = [
        (Native::Boolean, DataType::Boolean, vec![1], 1),
        (Native::SmallInt, DataType::Int16, vec![0; 2], 2),
        (Native::Integer, DataType::Int32, vec![0; 4], 4),
        (Native::Real, DataType::Float32, vec![0; 4], 4),
        (Native::Date, DataType::Date32, vec![0; 4], 4),
        (Native::BigInt, DataType::Int64, vec![0; 8], 8),
        (Native::Double, DataType::Float64, vec![0; 8], 8),
        (Native::Time, DataType::Time64(micro), vec![0; 8], 8),
        (
            Native::Timestamp,
            DataType::Timestamp(micro, None),
            vec![0; 8],
            8,
        ),
        (Native::Uuid, DataType::FixedSizeBinary(16), vec![0; 16], 16),
        // A zero is eight bytes of numeric, and sixteen or thirty-two of a decimal.
        (numeric(5, 0), DataType::Decimal128(5, 0), vec![0; 8], 16),
        (numeric(39, 0), DataType::Decimal256(39, 0), vec![0; 8], 32),
    ];
    for (native, data_type, value, width) in widths {
        // Three of a width fill a batch of three widths, and a fourth waits; a null takes its
        // slot as a value does.
        let mut decoder = bounded(native, data_type, None, 3 * width);
        let tuples = [
            vec![Some(value.clone())],
            vec![None],
            vec![Some(value.clone())],
            vec![Some(value)],
        ];
        let first = decoder.push(Bytes::from(stream(&tuples))).expect("data");
        assert_eq!(first.expect("a full batch").num_rows(), 3, "{native}");
        assert!(decoder.push(Bytes::new()).expect("data").is_none());
        let last = decoder.finish().expect("data").expect("the fourth");
        assert_eq!(last.num_rows(), 1, "{native}");
    }
}

#[test]
fn every_column_of_a_row_counts_toward_a_batch() {
    // A row of a bigint and three bytes of text takes 8 + 4 + 3 bytes: two take thirty.
    let fields = vec![
        Field::new("n", DataType::Int64, true),
        Field::new("t", DataType::Utf8, true),
    ];
    let schema = schema(fields);
    let columns = plain(&schema, &[Native::BigInt, Native::Text]);
    let row = vec![Some(0_i64.to_be_bytes().to_vec()), Some(b"abc".to_vec())];
    let data = stream(&[row.clone(), row.clone(), row]);
    for (bytes, first) in [(30, 2), (29, 1), (45, 3)] {
        let mut decoder = Decoder::new(columns.clone(), limits(1_000, bytes), Vec::new());
        let answered = decoder.push(Bytes::from(data.clone())).expect("data");
        let rows = match answered {
            Some(batch) => batch.num_rows(),
            None => decoder.finish().expect("data").expect("a batch").num_rows(),
        };
        assert_eq!(rows, first, "a batch of {bytes} bytes");
    }
    // A row of fifteen bytes is not one of fourteen: its bigint, of eight, takes the most.
    let mut decoder = Decoder::new(columns, limits(1_000, 14), Vec::new());
    let error = decoder.push(Bytes::from(data)).expect_err("a row too long");
    past(&error, "column \"n\" of a row: ", 14, 15);
}

/// A hidden field, as the key's text a read names a row by and drops before it pushes the row,
/// counts toward the batch the decoder holds, and not toward the bytes a row may take, which
/// bound what is pushed: a row whose pushed values take as many goes, however long its key.
#[test]
fn a_hidden_field_counts_toward_its_batch_and_not_toward_its_row() {
    // A key of thirty bytes of text takes thirty-four, and a value of five, nine.
    let key = "k".repeat(30);
    let row = |value: &[u8]| vec![Some(key.as_bytes().to_vec()), Some(value.to_vec())];
    let limits = BatchLimits {
        rows: 1_000,
        aim: 50,
        row_bytes: 9,
    };
    let columns = keyed(Native::Text, DataType::Utf8, None);
    let mut decoder = Decoder::new(columns.clone(), limits, vec![0]).hiding(1);
    let data = stream(&[row(b"aaaaa"), row(b"bbbbb")]);
    let first = decoder
        .push(Bytes::from(data))
        .expect("rows within their bytes");
    // Each row takes forty-three bytes of the batch's fifty, so each is a batch of its own.
    assert_eq!(first.expect("a batch of the first").num_rows(), 1);
    assert!(decoder.push(Bytes::new()).expect("data").is_none());
    let last = decoder.finish().expect("data").expect("the second");
    assert_eq!(last.num_rows(), 1);
    // A byte more of the value is refused, as its key names it.
    let mut decoder = Decoder::new(columns, limits, vec![0]).hiding(1);
    let error = decoder
        .push(Bytes::from(stream(&[row(b"aaaaaa")])))
        .expect_err("a value past a row's bytes");
    past(&error, "column \"v\" of the row keyed (", 9, 10);
}

#[test]
fn a_row_too_long_is_refused_naming_its_largest_value() {
    // Forty bytes, then thirty: the row passes 64 at the second, and the first takes the most. Of
    // two that take as many, the first is named.
    let text = |name: &str| Column {
        field: Field::new(name, DataType::Utf8, true),
        native: Native::Text,
        special: None,
    };
    // Each value takes its bytes and the four of its offset.
    let cases = [(40, 30, "a", 78), (20, 50, "b", 78), (30, 30, "a", 68)];
    for (first, second, blamed, actual) in cases {
        let limits = limits(1_000, 64);
        let mut decoder = Decoder::new(vec![text("a"), text("b")], limits, Vec::new());
        let tuple = vec![Some(vec![b'x'; first]), Some(vec![b'y'; second])];
        let error = decoder
            .push(Bytes::from(stream(&[tuple])))
            .expect_err("a row past the limit");
        past(
            &error,
            &format!("column \"{blamed}\" of a row: "),
            64,
            actual,
        );
    }
}

/// Asserts that `error` refuses a row whose values take `actual` bytes, past the `limit` a batch
/// holds, naming it as `subject` does.
fn past(error: &ConnectorError, subject: &str, limit: u64, actual: u64) {
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some(LIMIT_EXCEEDED), "{error}");
    let exceeded = LimitExceeded::new(ROW_BYTES, limit, actual);
    assert_eq!(error.limit(), Some(exceeded), "{error}");
    assert!(error.to_string().starts_with(subject), "{error}");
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

/// A key field `k` of text, then `v` of `native`, in `data_type`, refusing `special`.
fn keyed(native: Native, data_type: DataType, special: Option<Special>) -> Vec<Column> {
    let key = Column {
        field: Field::new("k", DataType::Utf8, false),
        native: Native::Text,
        special: None,
    };
    let value = Column {
        field: Field::new("v", data_type, true),
        native,
        special,
    };
    vec![key, value]
}

/// What a decoder of `columns`, keyed by the first, makes of one row of `key` and `value`.
fn read_row(
    columns: Vec<Column>,
    key: &str,
    value: &[u8],
) -> nurt_connector::Result<Option<RecordBatch>> {
    let mut decoder = Decoder::new(columns, limits(1_000, usize::MAX), vec![0]);
    let data = stream(&[vec![Some(key.as_bytes().to_vec()), Some(value.to_vec())]]);
    if let Some(batch) = decoder.push(Bytes::from(data))? {
        panic!("a batch of {} rows filled early", batch.num_rows());
    }
    decoder.finish()
}

/// Asserts that `error` refuses a value as one its column's type in Arrow does not hold, naming
/// the column, `v`, the row's key, `7`, and what the value is, `what`, its hint the way out.
fn unrepresentable(error: &ConnectorError, what: &str) {
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some(VALUE_UNREPRESENTABLE), "{error}");
    let message = error.to_string();
    for named in ["column \"v\"", "keyed (\"7\")", what] {
        assert!(message.contains(named), "{message}");
    }
    assert_eq!(
        error.hint(),
        Some("list the column in its table's `as_text` to read it as its text"),
        "{message}"
    );
}

/// What an error says an infinite date or timestamp holds.
const INFINITY: &str = "holds `infinity` or `-infinity`";

/// What an error says a timestamp past what Arrow counts holds.
const PAST: &str = "holds an instant after 294247-01-10 04:00:54.775807";

/// What a refusal says of `what`, a value of a type that lands as `logical`.
fn held(what: &str, logical: &str) -> String {
    format!("{what}, which `{logical}` does not hold")
}

fn utc() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
}

#[test]
fn an_infinite_date_is_refused_naming_its_column_and_key() {
    let infinite = Some(Special::OutOfRange);
    for days in [i32::MAX, i32::MIN] {
        let columns = keyed(Native::Date, DataType::Date32, infinite);
        let read = read_row(columns, "7", &days.to_be_bytes());
        unrepresentable(
            &read.expect_err("an infinite date"),
            &held(INFINITY, "date"),
        );
    }
    let instants = [
        (
            Native::Timestamp,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            "timestamp(Microsecond)",
        ),
        (Native::TimestampTz, utc(), "timestamp(Microsecond, UTC)"),
    ];
    for (native, data_type, logical) in instants {
        for micros in [i64::MAX, i64::MIN] {
            let columns = keyed(native, data_type.clone(), infinite);
            let read = read_row(columns, "7", &micros.to_be_bytes());
            unrepresentable(
                &read.expect_err("an infinite instant"),
                &held(INFINITY, logical),
            );
        }
    }
    // The first and last days of Postgres's calendar read as themselves.
    for days in [-2_451_545_i32, 2_145_031_948] {
        let columns = keyed(Native::Date, DataType::Date32, infinite);
        let batch = read_row(columns, "7", &days.to_be_bytes());
        let batch = batch.expect("a day").expect("a row");
        let dates = batch.column(1).as_any().downcast_ref::<Date32Array>();
        assert_eq!(dates.expect("dates").value(0), days + 10_957);
    }
}

#[test]
fn a_timestamp_past_arrow_is_refused_as_unrepresentable() {
    // Postgres's instants after 294247-01-10 04:00:54.775807 are past the microseconds since
    // 1970 that Arrow counts in 64 bits.
    let last = i64::MAX - 946_684_800_000_000;
    let first = -211_813_488_000_000_000_i64;
    let instants = [
        (
            Native::Timestamp,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            "timestamp(Microsecond)",
        ),
        (Native::TimestampTz, utc(), "timestamp(Microsecond, UTC)"),
    ];
    for (native, data_type, logical) in instants {
        let columns = || keyed(native, data_type.clone(), Some(Special::OutOfRange));
        for micros in [first, last] {
            let batch = read_row(columns(), "7", &micros.to_be_bytes());
            let batch = batch.expect("an instant Arrow holds").expect("a row");
            let instants = batch.column(1).as_any();
            let instants = instants.downcast_ref::<TimestampMicrosecondArray>();
            let value = instants.expect("instants").value(0);
            assert_eq!(value, micros + 946_684_800_000_000);
        }
        let past = read_row(columns(), "7", &(last + 1).to_be_bytes());
        unrepresentable(
            &past.expect_err("an instant past Arrow's"),
            &held(PAST, logical),
        );
    }
}

#[test]
fn a_numeric_nan_and_infinities_are_refused() {
    let columns = || {
        let data_type = DataType::Decimal128(10, 2);
        keyed(numeric(10, 2), data_type, Some(Special::NotANumber))
    };
    // NaN, Infinity and -Infinity, each a sign word and no digits.
    for sign in [0xc000_u16, 0xd000, 0xf000] {
        let mut value = vec![0, 0, 0, 0];
        value.extend(sign.to_be_bytes());
        value.extend([0, 0]);
        let read = read_row(columns(), "7", &value);
        unrepresentable(
            &read.expect_err("a number that is not finite"),
            &held("holds `NaN`, `Infinity` or `-Infinity`", "decimal(10, 2)"),
        );
    }
    // 5 and -5: one digit of weight 0, of either sign.
    for (sign, expected) in [(0x0000_u16, 500), (0x4000, -500)] {
        let mut value = vec![0, 1, 0, 0];
        value.extend(sign.to_be_bytes());
        value.extend([0, 0, 0, 5]);
        let batch = read_row(columns(), "7", &value)
            .expect("a number")
            .expect("a row");
        let decimals = batch.column(1).as_any();
        let decimals = decimals.downcast_ref::<Decimal128Array>();
        assert_eq!(decimals.expect("decimals").value(0), expected);
    }
}

#[test]
fn an_array_whose_lower_bound_is_not_one_is_refused() {
    let columns = || {
        let field = extended(
            Field::new("v", DataType::Utf8, true),
            Some(&LogicalType::Json),
        );
        let mut columns = keyed(Native::Json, DataType::Utf8, Some(Special::LowerBound));
        columns[1].field = field;
        columns
    };
    // What an array's expression selects in place of one whose lower bound is not 1: the JSON
    // text of its dimensions.
    let read = read_row(columns(), "7", b"\"[0:1]\"");
    unrepresentable(
        &read.expect_err("an array counted from 0"),
        &held("holds an array whose lower bound is not 1", "json"),
    );
    for array in ["[]", "[1,2]", "[[1,null],[3,4]]"] {
        let batch = read_row(columns(), "7", array.as_bytes()).expect("an array");
        let batch = batch.expect("a row");
        let texts = batch.column(1).as_any().downcast_ref::<StringArray>();
        assert_eq!(texts.expect("texts").value(0), array);
    }
}

#[test]
fn a_special_is_refused_as_such_only_where_its_column_names_it() {
    // A column of no special refuses the values its type does not hold as data Postgres does not
    // write, as the read-back of tables only the destination writes does.
    let date = keyed(Native::Date, DataType::Date32, None);
    let error = read_row(date, "7", &i32::MAX.to_be_bytes()).expect_err("an infinity");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    let decimal = DataType::Decimal128(10, 2);
    let nan = [0, 0, 0, 0, 0xc0, 0, 0, 0];
    let error = read_row(keyed(numeric(10, 2), decimal, None), "7", &nan).expect_err("a NaN");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    // And a JSON string where no array is read is the JSON it is.
    let json = keyed(Native::Json, DataType::Utf8, None);
    let batch = read_row(json, "7", b"\"[0:1]\"")
        .expect("a string")
        .expect("a row");
    let texts = batch.column(1).as_any().downcast_ref::<StringArray>();
    assert_eq!(texts.expect("texts").value(0), "\"[0:1]\"");
}

#[test]
fn uuid_and_json_columns_carry_their_extension_names() {
    let columns = [
        ("u", "uuid", false, LogicalType::Uuid),
        ("j", "json", false, LogicalType::Json),
        ("b", "jsonb", false, LogicalType::Json),
        ("a", "integer[]", true, LogicalType::Json),
        ("t", "text", false, LogicalType::Utf8),
    ];
    let mut read = Vec::new();
    for (name, declared, array, _) in &columns {
        let column = CatalogColumn {
            name: (*name).to_owned(),
            declared: (*declared).to_owned(),
            typtype: b'b',
            array: *array,
            tree: Tree::default(),
            not_null: false,
            domain: false,
            collation: None,
            typed: Typed::default(),
        };
        read.push(reading(&column, false).column());
    }
    let mut decoder = Decoder::new(read, limits(1_000, usize::MAX), Vec::new());
    let nulls = vec![None; columns.len()];
    assert!(
        decoder
            .push(Bytes::from(stream(&[nulls])))
            .expect("data")
            .is_none()
    );
    let batch = decoder.finish().expect("data").expect("a row");
    for (field, (name, _, _, logical)) in batch.schema().fields().iter().zip(&columns) {
        let landed = nurt_connector::Field::from_arrow(field).expect("a logical field");
        assert_eq!(landed.logical_type(), logical, "{name}");
    }
}

#[test]
fn a_value_larger_than_the_frame_is_refused_naming_its_column() {
    const MIB: usize = 1 << 20;
    let columns = || keyed(Native::Text, DataType::Utf8, None);
    // The row's key, then the length of a value of 5 MiB, none of whose bytes come: it is
    // refused at its length, before they are waited for.
    let mut data = COPY_HEADER.to_vec();
    data.extend(2_i16.to_be_bytes());
    data.extend(1_i32.to_be_bytes());
    data.push(b'7');
    data.extend(i32::try_from(5 * MIB).expect("a length").to_be_bytes());
    let mut decoder = Decoder::new(columns(), limits(1_000, 4 * MIB), vec![0]);
    let error = decoder
        .push(Bytes::from(data))
        .expect_err("a value past the frame");
    // The key's byte and offset, and the value's bytes and offset.
    let (frame, row) = (4 * MIB, 5 + 5 * MIB + 4);
    let (frame, row) = (u64::try_from(frame).unwrap(), u64::try_from(row).unwrap());
    past(
        &error,
        "column \"v\" of the row keyed (\"7\"): ",
        frame,
        row,
    );
    // A row of the frame to the byte is read whole: the key's byte and offset, and the value's
    // offset, take nine bytes of it.
    let value = vec![b'a'; 4 * MIB - 9];
    let mut decoder = Decoder::new(columns(), limits(1_000, 4 * MIB), vec![0]);
    let data = stream(&[vec![Some(b"7".to_vec()), Some(value.clone())]]);
    assert!(decoder.push(Bytes::from(data)).expect("a row").is_none());
    let batch = decoder.finish().expect("data").expect("a row");
    let texts = batch.column(1).as_any().downcast_ref::<StringArray>();
    assert_eq!(texts.expect("texts").value(0).len(), value.len());
}

#[test]
fn a_refused_row_is_named_by_its_key() {
    let infinite = |key: Vec<usize>| {
        let field = |name: &str| Field::new(name, DataType::Utf8, true);
        let text = |name: &str| Column {
            field: field(name),
            native: Native::Text,
            special: None,
        };
        let date = Column {
            field: Field::new("v", DataType::Date32, true),
            native: Native::Date,
            special: Some(Special::OutOfRange),
        };
        Decoder::new(
            vec![text("a"), text("b"), date],
            limits(1_000, usize::MAX),
            key,
        )
    };
    let refused = |mut decoder: Decoder, a: Option<&str>, b: Option<&str>| {
        let tuple = vec![
            a.map(|a| a.as_bytes().to_vec()),
            b.map(|b| b.as_bytes().to_vec()),
            Some(i32::MAX.to_be_bytes().to_vec()),
        ];
        let error = decoder
            .push(Bytes::from(stream(&[tuple])))
            .expect_err("an infinity");
        assert_eq!(error.code(), Some(VALUE_UNREPRESENTABLE));
        error.to_string()
    };
    // A key of two fields, each quoted and escaped as the SDK quotes a value, and cut within its
    // quotes past 128 bytes: the opening quote, 61 two-byte characters and the cut's `…"` take 127.
    let long = "é".repeat(100);
    let message = refused(infinite(vec![0, 1]), Some(&long), Some("say \"hi\"\n"));
    let cut = format!("\"{}…\"", "é".repeat(61));
    let shown = format!(r#"keyed ({cut}, "say \"hi\"\n")"#);
    assert!(message.contains(&shown), "{message}");
    // A null in the key, which no primary key holds, shows as one.
    let message = refused(infinite(vec![0]), None, Some("y"));
    assert!(message.contains("keyed (null)"), "{message}");
    // A row of a table with no key is named as one.
    let message = refused(infinite(Vec::new()), Some("x"), Some("y"));
    assert!(message.contains("column \"v\" of a row "), "{message}");
    assert!(!message.contains("keyed"), "{message}");
}

#[test]
fn a_row_refused_at_a_length_is_named_by_the_key_before_it() {
    // The key's fields come before the value, so a value refused at its length is named by them,
    // and a field of the key after it is not.
    let columns = vec![
        Column {
            field: Field::new("a", DataType::Utf8, true),
            native: Native::Text,
            special: None,
        },
        Column {
            field: Field::new("v", DataType::Utf8, true),
            native: Native::Text,
            special: None,
        },
        Column {
            field: Field::new("b", DataType::Utf8, true),
            native: Native::Text,
            special: None,
        },
    ];
    let mut decoder = Decoder::new(columns, limits(1_000, 64), vec![0, 2]);
    let tuple = vec![
        Some(b"x".to_vec()),
        Some(vec![b'v'; 100]),
        Some(b"y".to_vec()),
    ];
    let error = decoder
        .push(Bytes::from(stream(&[tuple])))
        .expect_err("a value past the limit");
    past(
        &error,
        "column \"v\" of the row keyed (\"x\", ?): ",
        64,
        109,
    );
}
