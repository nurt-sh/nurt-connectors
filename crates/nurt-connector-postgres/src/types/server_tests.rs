//! Binary `COPY` against a server, the testkit's, which these skip where none can run: what is
//! encoded is what Postgres stores, and what Postgres writes back decodes to what was sent.

use std::cell::Cell;
use std::mem;
use std::pin::pin;
use std::sync::Arc;

use arrow_array::types::Int8Type;
use arrow_array::{
    Array, ArrayRef, DictionaryArray, Float32Array, Float64Array, Int8Array, Int32Array,
    Int64Array, RecordBatch, StringArray, StringViewArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::{Bytes, BytesMut};
use connectors_testkit::Postgres as Server;
use futures_util::{SinkExt as _, StreamExt as _};
use nurt_connector::{DecimalType, LogicalType, TimeUnit};
use nurt_testkit::canon::{self, Canon};
use nurt_testkit::drawn::{self, Encoding, Scalar, Shape, values};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use serde_json::Value;
use tokio::runtime::Runtime;
use tokio_postgres::Client;

use super::encode::{TEXT_UNSTORABLE, VALUE_OUT_OF_RANGE, VALUE_UNREPRESENTABLE};
use super::{COPY_HEADER, COPY_TRAILER, Decoder, Native, encode, storable};
use crate::connect::server_tests::connected;

/// Cases a property draws for each type of column.
const CASES: u32 = 256;

/// Microseconds in a day.
const DAY: i128 = 86_400_000_000;

/// The settings the expected texts are written for.
const SETTINGS: &str = "SET TimeZone = 'UTC'; SET DateStyle = 'ISO, MDY'; \
                        SET bytea_output = 'hex'; SET extra_float_digits = 1";

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime")
}

/// A connection of a fresh database's destination role, with [`SETTINGS`], and the server's major.
async fn client() -> Option<(Client, u32)> {
    let server = Server::shared().await?;
    let database = server.database().await;
    let client = connected(&database).await;
    client.batch_execute(SETTINGS).await.expect("the settings");
    Some((client, server.major()))
}

/// Starts a transaction holding an empty table `t` of a `bigint` column `n`, then `v` of `native`,
/// first ending any a failed case left open.
async fn table(client: &Client, native: Native) -> Result<(), tokio_postgres::Error> {
    client
        .batch_execute(&format!(
            "ROLLBACK; BEGIN; CREATE TABLE t (n bigint, v {native})"
        ))
        .await
}

/// `data` as binary COPY data, with its header and trailer.
fn framed(data: &[u8]) -> Bytes {
    let mut framed = BytesMut::from(COPY_HEADER);
    framed.extend_from_slice(data);
    framed.extend_from_slice(COPY_TRAILER);
    framed.freeze()
}

/// Sends `batch`, as `columns`, into `t` by binary COPY.
async fn copy_in(
    client: &Client,
    batch: &RecordBatch,
    columns: &[Native],
) -> Result<u64, tokio_postgres::Error> {
    let mut tuples = BytesMut::new();
    encode(batch, columns, &[], 0, &mut tuples).expect("an encodable batch");
    copy_raw(client, &framed(&tuples)).await
}

/// Sends binary COPY `data` into `t`'s `n` and `v`.
async fn copy_raw(client: &Client, data: &Bytes) -> Result<u64, tokio_postgres::Error> {
    let sink = client
        .copy_in("COPY t (n, v) FROM STDIN (FORMAT binary)")
        .await?;
    let mut sink = pin!(sink);
    sink.send(data.clone()).await?;
    sink.as_mut().finish().await
}

/// `t`'s rows, in order of `n`, read back by binary COPY into `schema`, as `columns`, in batches
/// of at most `rows`.
async fn copy_out(
    client: &Client,
    schema: &SchemaRef,
    columns: &[Native],
    rows: usize,
) -> Vec<RecordBatch> {
    let stream = client
        .copy_out("COPY (SELECT n, v FROM t ORDER BY n) TO STDOUT (FORMAT binary)")
        .await
        .expect("a COPY out");
    let mut stream = pin!(stream);
    let mut decoder = Decoder::new(Arc::clone(schema), columns.to_vec(), rows);
    let mut batches = Vec::new();
    while let Some(chunk) = stream.next().await {
        let mut chunk = chunk.expect("a chunk");
        while let Some(batch) = decoder.push(mem::take(&mut chunk)).expect("COPY data") {
            batches.push(batch);
        }
    }
    batches.extend(decoder.finish().expect("COPY data"));
    batches
}

/// `t`'s values of `v` as text, in order of `n`.
async fn texts(client: &Client) -> Vec<Option<String>> {
    client
        .query("SELECT v::text FROM t ORDER BY n", &[])
        .await
        .expect("a query")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A batch of a column `n`, each row's index, then `v` of `shape`, holding `values`.
fn drawn_batch(shape: &Shape, values: &[Scalar]) -> RecordBatch {
    let references: Vec<&Scalar> = values.iter().collect();
    let array = drawn::array(shape, &references);
    let rows = i64::try_from(values.len()).expect("a short batch");
    let fields = vec![
        Field::new("n", DataType::Int64, false),
        drawn::field("v", shape, &array, true),
    ];
    let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(0..rows)), array];
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("a valid batch")
}

fn leaf(logical: LogicalType, encoding: Encoding) -> Shape {
    Shape {
        logical,
        encoding,
        children: Vec::new(),
    }
}

fn numeric(precision: u8, scale: u8) -> Native {
    Native::Numeric { precision, scale }
}

fn decimal(precision: u8, scale: u8) -> LogicalType {
    LogicalType::Decimal(DecimalType::new(precision, scale).expect("a valid decimal"))
}

const UNITS: [TimeUnit; 4] = [
    TimeUnit::Second,
    TimeUnit::Millisecond,
    TimeUnit::Microsecond,
    TimeUnit::Nanosecond,
];

/// Every column type, a numeric standing for all of them.
const NATIVES: [Native; 16] = [
    Native::Boolean,
    Native::SmallInt,
    Native::Integer,
    Native::BigInt,
    Native::Real,
    Native::Double,
    Native::Numeric {
        precision: 1,
        scale: 0,
    },
    Native::Text,
    Native::Bytea,
    Native::Uuid,
    Native::Date,
    Native::Time,
    Native::Timestamp,
    Native::TimestampTz,
    Native::Json,
    Native::Jsonb,
];

/// A column of the type `native` stands for, a shape of values it holds in an encoding it takes,
/// and up to six of them, nulls among them.
fn case(native: Native) -> BoxedStrategy<(Native, Shape, Vec<Scalar>)> {
    use Encoding as E;
    use LogicalType as T;
    let leaves = move |logicals: Vec<LogicalType>, encodings: Vec<Encoding>| {
        (
            proptest::sample::select(logicals),
            proptest::sample::select(encodings),
        )
            .prop_map(move |(logical, encoding)| (native, leaf(logical, encoding)))
            .boxed()
    };
    let plain = || vec![E::Plain, E::Dictionary];
    let texts = || vec![E::Plain, E::Large, E::View, E::Dictionary];
    let shapes = match native {
        Native::Boolean => leaves(vec![T::Bool], plain()),
        Native::SmallInt => leaves(vec![T::Int8, T::Int16], plain()),
        Native::Integer => leaves(vec![T::Int8, T::Int16, T::Int32], plain()),
        Native::BigInt => leaves(vec![T::Int8, T::Int16, T::Int32, T::Int64], plain()),
        Native::Real => leaves(vec![T::Float32], plain()),
        Native::Double => leaves(vec![T::Float32, T::Float64], plain()),
        Native::Numeric { .. } => numerics(),
        Native::Text => leaves(vec![T::Utf8], texts()),
        Native::Bytea => (1_i32..4)
            .prop_flat_map(move |size| {
                let mut encodings = texts();
                encodings.push(E::FixedSize(size));
                leaves(vec![T::Binary], encodings)
            })
            .boxed(),
        Native::Uuid => leaves(vec![T::Uuid], plain()),
        Native::Date => leaves(vec![T::Date], plain()),
        Native::Time => leaves(UNITS.map(T::Time).to_vec(), plain()),
        Native::Timestamp => leaves(UNITS.map(|unit| T::Timestamp(unit, None)).to_vec(), plain()),
        Native::TimestampTz => leaves(
            UNITS
                .map(|unit| T::Timestamp(unit, Some(Arc::from("UTC"))))
                .to_vec(),
            plain(),
        ),
        Native::Json | Native::Jsonb => leaves(vec![T::Json], texts()),
    };
    shapes
        .prop_flat_map(|(native, shape)| {
            let rows = proptest::collection::vec(values::value(&shape, true), 0..=6);
            (Just(native), Just(shape), rows)
        })
        .boxed()
}

/// A decimal of any precision and scale, in each encoding the engine sends it in, and a numeric
/// column that holds it: of its own digits, or more on either side of the point.
fn numerics() -> BoxedStrategy<(Native, Shape)> {
    (1_u8..=76)
        .prop_flat_map(|precision| (Just(precision), 0..=precision))
        .prop_flat_map(|(precision, scale)| {
            let room = 76 - precision;
            let more = (0..=room).prop_flat_map(move |scaled| (Just(scaled), 0..=room - scaled));
            let mut encodings = vec![Encoding::Plain, Encoding::Dictionary];
            if precision <= 38 {
                encodings.push(Encoding::Decimal256);
            }
            (
                Just((precision, scale)),
                more,
                proptest::sample::select(encodings),
            )
        })
        .prop_map(|((precision, scale), (scaled, wider), encoding)| {
            let column = numeric(precision + scaled + wider, scale + scaled);
            (column, leaf(decimal(precision, scale), encoding))
        })
        .boxed()
}

/// The code `storable` refuses a value with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Code(&'static str);

/// What the server shows a value as.
#[derive(Debug)]
enum Expected {
    Null,
    Text(String),
    /// A `real`, shown in the shortest text that reads back as it: compared by what it reads
    /// back as, which is as strict.
    Single(f32),
    /// A `double precision`, likewise.
    Double(f64),
    /// JSON `jsonb` shows normalized: compared by what it means.
    Json(Canon),
}

impl Expected {
    /// Whether `shown`, the text the server showed, is this.
    fn shows(&self, shown: Option<&str>) -> bool {
        match (self, shown) {
            (Self::Null, None) => true,
            (Self::Text(text), Some(shown)) => text == shown,
            (Self::Single(value), Some(shown)) => shown.parse::<f32>().is_ok_and(|read| {
                read.to_bits() == value.to_bits() || read.is_nan() && value.is_nan()
            }),
            (Self::Double(value), Some(shown)) => shown.parse::<f64>().is_ok_and(|read| {
                read.to_bits() == value.to_bits() || read.is_nan() && value.is_nan()
            }),
            (Self::Json(meaning), Some(shown)) => serde_json::from_str::<Value>(shown)
                .is_ok_and(|read| canon::json(&read) == *meaning),
            _ => false,
        }
    }
}

/// What a column of `native` shows `value`, of `shape`, as; the code it is refused with where it
/// is not stored.
///
/// Worked out from the calendar and the value, not from the encoder.
fn expected(native: Native, shape: &Shape, value: &Scalar) -> Result<Expected, Code> {
    Ok(match (value, native, &shape.logical) {
        (Scalar::Null, ..) => Expected::Null,
        (Scalar::Bool(value), ..) => Expected::Text(value.to_string()),
        (Scalar::Int(value), ..) => Expected::Text(value.to_string()),
        (Scalar::Float32(value), Native::Real, _) => Expected::Single(*value),
        (Scalar::Float32(value), ..) => Expected::Double(f64::from(*value)),
        (Scalar::Float64(value), ..) => Expected::Double(*value),
        (Scalar::Decimal(digits), Native::Numeric { scale, .. }, LogicalType::Decimal(held)) => {
            Expected::Text(numeric_text(digits, held.scale(), scale))
        }
        (Scalar::Utf8(text), ..) if text.contains('\0') => return Err(Code(TEXT_UNSTORABLE)),
        (Scalar::Utf8(text), ..) => Expected::Text(text.clone()),
        (Scalar::Json(json), Native::Jsonb, _) if escapes_nul(json) => {
            return Err(Code(TEXT_UNSTORABLE));
        }
        (Scalar::Json(json), Native::Jsonb, _) => Expected::Json(canon::json(json)),
        (Scalar::Json(json), ..) => Expected::Text(json.to_string()),
        (Scalar::Binary(bytes), ..) => Expected::Text(format!("\\x{}", canon::hex(bytes))),
        (Scalar::Uuid(bytes), ..) => Expected::Text(canon::uuid(bytes)),
        (Scalar::Date(days), ..) => {
            let (first, last) = (first_day(), civil_days(5_874_897, 12, 31));
            if !(i64::from(first)..=i64::from(last)).contains(days) {
                return Err(Code(VALUE_OUT_OF_RANGE));
            }
            Expected::Text(day(i32::try_from(*days).expect("a day of the calendar")))
        }
        (Scalar::Temporal(value), _, LogicalType::Time(unit)) => {
            let micros = micros(*value, *unit)?;
            if !(0..=DAY).contains(&micros) {
                return Err(Code(VALUE_OUT_OF_RANGE));
            }
            Expected::Text(time_of_day(micros))
        }
        (Scalar::Temporal(value), _, LogicalType::Timestamp(unit, zone)) => {
            let micros = micros(*value, *unit)?;
            let first = i128::from(first_day()) * DAY;
            let end = i128::from(civil_days(294_277, 1, 1)) * DAY;
            if micros < first || micros >= end || i64::try_from(micros).is_err() {
                return Err(Code(VALUE_OUT_OF_RANGE));
            }
            let days = i64::try_from(micros.div_euclid(DAY)).expect("a day of the calendar");
            let (year, month, day) = civil(days);
            let zone = if zone.is_some() { "+00" } else { "" };
            let time = time_of_day(micros.rem_euclid(DAY));
            let (shown, era) = (shown_year(year), era(year));
            Expected::Text(format!("{shown:04}-{month:02}-{day:02} {time}{zone}{era}"))
        }
        (value, native, logical) => panic!("no {value:?} of {logical} is drawn for {native}"),
    })
}

/// Whether a string of `json`, or a key of it, holds a NUL, which JSON text escapes.
fn escapes_nul(json: &Value) -> bool {
    match json {
        Value::String(text) => text.contains('\0'),
        Value::Array(items) => items.iter().any(escapes_nul),
        Value::Object(members) => members
            .iter()
            .any(|(key, member)| key.contains('\0') || escapes_nul(member)),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}

/// `value`, in `unit`, in microseconds; refused where it is finer.
fn micros(value: i64, unit: TimeUnit) -> Result<i128, Code> {
    let nanos = i128::from(value) * canon::nanos(unit);
    if nanos % 1_000 == 0 {
        Ok(nanos / 1_000)
    } else {
        Err(Code(VALUE_UNREPRESENTABLE))
    }
}

/// The unscaled `digits` of `scale` digits after the point, as a numeric of `column_scale` shows
/// them.
fn numeric_text(digits: &str, scale: u8, column_scale: u8) -> String {
    let (negative, digits) = match digits.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, digits),
    };
    let digits = digits.trim_start_matches('0');
    let (scale, column_scale) = (usize::from(scale), usize::from(column_scale));
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    let sign = if negative && !digits.is_empty() {
        "-"
    } else {
        ""
    };
    if column_scale == 0 {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fraction:0<column_scale$}")
    }
}

/// The days since 1970-01-01 of a day of the proleptic Gregorian calendar, the year 0 being 1 BC.
fn civil_days(year: i64, month: i64, day: i64) -> i32 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year.rem_euclid(400);
    let shifted = if month > 2 { month - 3 } else { month + 9 };
    let of_year = (153 * shifted + 2) / 5 + day - 1;
    let of_cycle = of_era * 365 + of_era / 4 - of_era / 100 + of_year;
    i32::try_from(era * 146_097 + of_cycle - 719_468).expect("a day of Postgres's calendar")
}

/// The year, month and day of `days` since 1970-01-01.
fn civil(days: i64) -> (i64, i64, i64) {
    let shifted = days + 719_468;
    let era = shifted.div_euclid(146_097);
    let of_cycle = shifted.rem_euclid(146_097);
    let of_era = (of_cycle - of_cycle / 1_460 + of_cycle / 36_524 - of_cycle / 146_096) / 365;
    let of_year = of_cycle - (365 * of_era + of_era / 4 - of_era / 100);
    let month = (5 * of_year + 2) / 153;
    let day = of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// Postgres's first day, 4714-11-24 BC.
fn first_day() -> i32 {
    civil_days(-4_713, 11, 24)
}

/// The year Postgres shows: counted back from 1 BC before the year 1.
fn shown_year(year: i64) -> i64 {
    if year <= 0 { 1 - year } else { year }
}

fn era(year: i64) -> &'static str {
    if year <= 0 { " BC" } else { "" }
}

/// `days` since 1970-01-01 as Postgres shows the date.
fn day(days: i32) -> String {
    let (year, month, day) = civil(i64::from(days));
    format!("{:04}-{month:02}-{day:02}{}", shown_year(year), era(year))
}

/// `micros` since midnight as Postgres shows the time of day: its fraction without trailing
/// zeros.
fn time_of_day(micros: i128) -> String {
    let seconds = micros / 1_000_000;
    let fraction = micros % 1_000_000;
    let shown = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60
    );
    if fraction == 0 {
        shown
    } else {
        let fraction = format!("{fraction:06}");
        format!("{shown}.{}", fraction.trim_end_matches('0'))
    }
}

/// The column type values of `native` read back as, and each of `values`, of `shape`, as it.
fn own(native: Native, shape: &Shape, values: &[Scalar]) -> (Shape, Vec<Scalar>) {
    use LogicalType as T;
    let micro = TimeUnit::Microsecond;
    let logical = match native {
        Native::Boolean => T::Bool,
        Native::SmallInt => T::Int16,
        Native::Integer => T::Int32,
        Native::BigInt => T::Int64,
        Native::Real => T::Float32,
        Native::Double => T::Float64,
        Native::Numeric { precision, scale } => decimal(precision, scale),
        Native::Text => T::Utf8,
        Native::Bytea => T::Binary,
        Native::Uuid => T::Uuid,
        Native::Date => T::Date,
        Native::Time => T::Time(micro),
        Native::Timestamp => T::Timestamp(micro, None),
        Native::TimestampTz => T::Timestamp(micro, Some(Arc::from("UTC"))),
        Native::Json | Native::Jsonb => T::Json,
    };
    let owned = values
        .iter()
        .map(|value| match (value, &shape.logical, &logical) {
            (Scalar::Float32(value), _, T::Float64) => Scalar::Float64(f64::from(*value)),
            (Scalar::Decimal(digits), T::Decimal(held), T::Decimal(column)) => {
                let zeros = usize::from(column.scale() - held.scale());
                Scalar::Decimal(format!("{digits}{}", "0".repeat(zeros)))
            }
            (Scalar::Temporal(value), T::Time(unit) | T::Timestamp(unit, _), _) => {
                let micros = micros(*value, *unit).expect("a stored value is exact");
                Scalar::Temporal(i64::try_from(micros).expect("a stored value"))
            }
            (value, ..) => value.clone(),
        })
        .collect();
    (leaf(logical, Encoding::Plain), owned)
}

thread_local! {
    /// How many cases of the property running on this thread were sent to the server.
    static SENT: Cell<u32> = const { Cell::new(0) };
}

/// Runs `check` on [`CASES`] cases of each column type, with one client on `runtime`, each of
/// which sends the server a batch.
fn each_type<F>(check: F)
where
    F: Fn(&Runtime, &Client, Native, &Shape, &[Scalar]) -> Result<(), TestCaseError> + Copy,
{
    let runtime = runtime();
    let Some((client, _)) = runtime.block_on(client()) else {
        return;
    };
    for native in NATIVES {
        SENT.set(0);
        let config = Config {
            cases: CASES,
            failure_persistence: None,
            ..Config::default()
        };
        TestRunner::new(config)
            .run(&case(native), |(native, shape, values)| {
                check(&runtime, &client, native, &shape, &values)
            })
            .unwrap_or_else(|failure| panic!("{native}: {failure}"));
        assert_eq!(SENT.get(), CASES, "{native}: cases sent to the server");
    }
}

/// Checks that `storable` refuses `batch`, of `native` values `expectations` say of, as they say:
/// with the code and row of the first value they refuse, or not at all.
fn refusal(
    batch: &RecordBatch,
    native: Native,
    expectations: &[Result<Expected, Code>],
) -> Result<(), TestCaseError> {
    let first = expectations
        .iter()
        .enumerate()
        .find_map(|(row, expected)| expected.as_ref().err().map(|code| (row, *code)));
    match (storable(batch, &[Native::BigInt, native]), first) {
        (Ok(()), None) => Ok(()),
        (Err(error), Some((row, code))) => {
            prop_assert_eq!(error.code(), Some(code.0), "{}", error);
            let named = format!("column \"v\", row {row}:");
            prop_assert!(error.to_string().contains(&named), "{}", error);
            Ok(())
        }
        (verdict, first) => Err(TestCaseError::fail(format!(
            "storable answered {verdict:?} where the first refusal is {first:?}"
        ))),
    }
}

/// Stores the rows of `batch`, of `native`, in a new `t`.
fn stored(
    runtime: &Runtime,
    client: &Client,
    native: Native,
    batch: &RecordBatch,
) -> Result<(), TestCaseError> {
    SENT.set(SENT.get() + 1);
    runtime
        .block_on(async {
            table(client, native).await?;
            copy_in(client, batch, &[Native::BigInt, native]).await
        })
        .map(drop)
        .map_err(|error| TestCaseError::fail(format!("COPY of {native}: {error}")))
}

/// What was sent of `values`, of `shape`, in a column of `native`, and what each is expected to
/// show as.
///
/// `storable` is checked to refuse them exactly where they are expected to be refused; the server
/// is sent those it stores, all of them or the rest where some are refused.
fn sent(
    runtime: &Runtime,
    client: &Client,
    native: Native,
    shape: &Shape,
    values: &[Scalar],
) -> Result<(Vec<Scalar>, Vec<Expected>), TestCaseError> {
    let expectations: Vec<_> = values
        .iter()
        .map(|value| expected(native, shape, value))
        .collect();
    refusal(&drawn_batch(shape, values), native, &expectations)?;
    let (kept, shown): (Vec<Scalar>, Vec<Expected>) = values
        .iter()
        .zip(expectations)
        .filter_map(|(value, expected)| Some((value.clone(), expected.ok()?)))
        .unzip();
    let batch = drawn_batch(shape, &kept);
    prop_assert!(storable(&batch, &[Native::BigInt, native]).is_ok());
    stored(runtime, client, native, &batch)?;
    Ok((kept, shown))
}

#[test]
fn postgres_reads_what_is_encoded() {
    each_type(|runtime, client, native, shape, drawn| {
        let (values, expectations) = sent(runtime, client, native, shape, drawn)?;
        let values = values.as_slice();
        let shown = runtime.block_on(texts(client));
        prop_assert_eq!(shown.len(), values.len());
        for ((shown, expected), value) in shown.iter().zip(&expectations).zip(values) {
            prop_assert!(
                expected.shows(shown.as_deref()),
                "{:?} of {} in {} shows as {:?}, not {:?}",
                value,
                shape.logical,
                native,
                shown,
                expected
            );
        }
        Ok(())
    });
}

#[test]
fn what_is_decoded_is_what_was_encoded() {
    each_type(|runtime, client, native, shape, drawn| {
        let (values, expectations) = sent(runtime, client, native, shape, drawn)?;
        let values = values.as_slice();
        let (own_shape, owned) = own(native, shape, values);
        let read_back = drawn_batch(&own_shape, &owned);
        let read = runtime.block_on(copy_out(
            client,
            read_back.schema_ref(),
            &[Native::BigInt, native],
            3,
        ));
        let mut row = 0;
        for batch in &read {
            prop_assert!(batch.num_rows() <= 3);
            let column = batch.column(1);
            let sent = read_back.column(1).slice(row, batch.num_rows());
            if native == Native::Jsonb {
                // jsonb shows its values normalized: what they mean is what was sent.
                let column = column.as_any().downcast_ref::<StringArray>().expect("text");
                for (index, expected) in
                    expectations[row..row + batch.num_rows()].iter().enumerate()
                {
                    match expected {
                        Expected::Json(meaning) => {
                            let shown: Value =
                                serde_json::from_str(column.value(index)).expect("JSON");
                            prop_assert_eq!(&canon::json(&shown), meaning);
                        }
                        _ => prop_assert!(column.is_null(index)),
                    }
                }
            } else {
                prop_assert_eq!(column.to_data(), sent.to_data());
            }
            row += batch.num_rows();
        }
        prop_assert_eq!(row, values.len());
        Ok(())
    });
}

/// A batch of `n`, each row's index, then `v` of `array`, of the extension `extension` names.
fn batch_of(array: ArrayRef, extension: Option<&LogicalType>) -> RecordBatch {
    let rows = i64::try_from(array.len()).expect("a short batch");
    let field = Field::new("v", array.data_type().clone(), true);
    let field = match extension {
        Some(logical) => nurt_connector::Field::carrying_extension(field, logical),
        None => field,
    };
    let fields = vec![Field::new("n", DataType::Int64, false), field];
    let columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(0..rows)), array];
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("a valid batch")
}

/// Stores `batch`, of `native` values, in a new `t`, through `storable` and `encode`.
async fn store(client: &Client, native: Native, batch: &RecordBatch) {
    storable(batch, &[Native::BigInt, native]).expect("a storable batch");
    table(client, native).await.expect("a table");
    let rows = copy_in(client, batch, &[Native::BigInt, native])
        .await
        .expect("a COPY");
    assert_eq!(
        rows,
        u64::try_from(batch.num_rows()).expect("a short batch")
    );
}

/// `t`'s `v`, of `native`, read back into `data_type` in one batch.
async fn read_back(client: &Client, native: Native, data_type: DataType) -> ArrayRef {
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("v", data_type, true),
    ]));
    let batches = copy_out(client, &schema, &[Native::BigInt, native], 1_000).await;
    let [batch] = batches.as_slice() else {
        panic!("{} batches, where one was expected", batches.len());
    };
    Arc::clone(batch.column(1))
}

#[test]
fn floats_keep_their_bits() {
    let runtime = runtime();
    let Some((client, _)) = runtime.block_on(client()) else {
        return;
    };
    runtime.block_on(async {
        let doubles = [
            f64::NAN,
            f64::from_bits(0x7ff8_0000_dead_beef),
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0,
            0.0,
            f64::MIN_POSITIVE / 2.0,
            f64::MAX,
        ];
        let array: ArrayRef = Arc::new(Float64Array::from(doubles.to_vec()));
        store(&client, Native::Double, &batch_of(array, None)).await;
        let read = read_back(&client, Native::Double, DataType::Float64).await;
        let read = read
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("doubles");
        let bits: Vec<u64> = read.values().iter().map(|value| value.to_bits()).collect();
        assert_eq!(bits, doubles.map(f64::to_bits));
        assert_eq!(
            texts(&client).await[..5],
            ["NaN", "NaN", "Infinity", "-Infinity", "-0"].map(|text| Some(text.to_owned()))
        );

        let singles = [
            f32::NAN,
            f32::from_bits(0x7fc0_beef),
            f32::INFINITY,
            f32::NEG_INFINITY,
            -0.0,
            f32::MIN_POSITIVE / 2.0,
        ];
        let array: ArrayRef = Arc::new(Float32Array::from(singles.to_vec()));
        store(&client, Native::Real, &batch_of(Arc::clone(&array), None)).await;
        let read = read_back(&client, Native::Real, DataType::Float32).await;
        let read = read
            .as_any()
            .downcast_ref::<Float32Array>()
            .expect("singles");
        let bits: Vec<u32> = read.values().iter().map(|value| value.to_bits()).collect();
        assert_eq!(bits, singles.map(f32::to_bits));
        assert_eq!(
            texts(&client).await[..5],
            ["NaN", "NaN", "Infinity", "-Infinity", "-0"].map(|text| Some(text.to_owned()))
        );

        // A single in a double column is the double that equals it.
        store(&client, Native::Double, &batch_of(array, None)).await;
        let read = read_back(&client, Native::Double, DataType::Float64).await;
        let read = read
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("doubles");
        let bits: Vec<u64> = read.values().iter().map(|value| value.to_bits()).collect();
        assert_eq!(bits, singles.map(|single| f64::from(single).to_bits()));
    });
}

/// No rows: none stored, and none read back.
async fn no_rows(client: &Client) {
    let empty: ArrayRef = Arc::new(Int64Array::from(Vec::<i64>::new()));
    store(client, Native::BigInt, &batch_of(empty, None)).await;
    assert_eq!(texts(client).await, Vec::<Option<String>>::new());
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]));
    let batches = copy_out(client, &schema, &[Native::BigInt, Native::BigInt], 1_000).await;
    assert!(batches.is_empty());
}

/// A column of only nulls.
async fn only_nulls(client: &Client) {
    let nulls: ArrayRef = Arc::new(Int64Array::from(vec![None, None, None]));
    store(client, Native::BigInt, &batch_of(nulls, None)).await;
    assert_eq!(texts(client).await, [None, None, None]);
}

/// A dictionary: a null key, a key naming a null value, and keys naming one value twice.
async fn a_dictionary(client: &Client) {
    let values: ArrayRef = Arc::new(StringArray::from(vec![Some("ann"), None, Some("bo")]));
    let keys = Int8Array::from(vec![Some(0), None, Some(1), Some(2), Some(0)]);
    let dictionary: ArrayRef =
        Arc::new(DictionaryArray::<Int8Type>::try_new(keys, values).expect("keys in range"));
    store(client, Native::Text, &batch_of(dictionary, None)).await;
    let shown =
        ["ann", "", "", "bo", "ann"].map(|text| (!text.is_empty()).then(|| text.to_owned()));
    assert_eq!(texts(client).await, shown);
}

/// Integers of 32 bits in a bigint column.
async fn narrower_integers(client: &Client) {
    let (least, most) = (i32::MIN, i32::MAX);
    let integers: ArrayRef = Arc::new(Int32Array::from(vec![Some(least), None, Some(most)]));
    store(client, Native::BigInt, &batch_of(integers, None)).await;
    let read = read_back(client, Native::BigInt, DataType::Int64).await;
    let widened = Int64Array::from(vec![Some(i64::from(least)), None, Some(i64::from(most))]);
    assert_eq!(read.to_data(), widened.to_data());
}

/// Text in views: inline, in a buffer, and JSON.
async fn views(client: &Client) {
    let long = "a text longer than the twelve bytes a view holds inline";
    let views: ArrayRef = Arc::new(StringViewArray::from(vec![Some("short"), None, Some(long)]));
    store(client, Native::Text, &batch_of(views, None)).await;
    let shown = [Some("short".to_owned()), None, Some(long.to_owned())];
    assert_eq!(texts(client).await, shown);
    let string = r#""a string longer than twelve bytes""#;
    let json: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some(r#"{"b": 1, "a": [true]}"#),
        None,
        Some(string),
    ]));
    store(
        client,
        Native::Jsonb,
        &batch_of(json, Some(&LogicalType::Json)),
    )
    .await;
    let shown = [
        Some(r#"{"a": [true], "b": 1}"#.to_owned()),
        None,
        Some(string.to_owned()),
    ];
    assert_eq!(texts(client).await, shown);
}

#[test]
fn odd_batches_encode() {
    let runtime = runtime();
    let Some((client, _)) = runtime.block_on(client()) else {
        return;
    };
    runtime.block_on(async {
        no_rows(&client).await;
        only_nulls(&client).await;
        a_dictionary(&client).await;
        narrower_integers(&client).await;
        views(&client).await;
    });
}

/// Whether the server takes binary COPY `data` into a new `t` of `native`.
async fn takes(client: &Client, native: Native, data: &Bytes) -> bool {
    table(client, native).await.expect("a table");
    copy_raw(client, data).await.is_ok()
}

/// One row of `n` 0 and `v` `value`, as binary COPY data.
fn one_row(value: &[u8]) -> Bytes {
    let mut tuple = BytesMut::new();
    tuple.extend_from_slice(&2_i16.to_be_bytes());
    tuple.extend_from_slice(&8_i32.to_be_bytes());
    tuple.extend_from_slice(&0_i64.to_be_bytes());
    tuple.extend_from_slice(&i32::try_from(value.len()).expect("short").to_be_bytes());
    tuple.extend_from_slice(value);
    framed(&tuple)
}

#[test]
fn storable_refuses_what_postgres_does_not_store_of_json() {
    let runtime = runtime();
    let Some((client, major)) = runtime.block_on(client()) else {
        return;
    };
    // Postgres 15 refuses a zero of this exponent, which later majors store: refused on all.
    let refused_by_15_alone = "0e1073741823";
    let texts = [
        r#"{"a":[1,2.5,-3e2,true,null,"x"]}"#,
        r#""\\u0000""#,
        r#""\u0001""#,
        r#""\u0000""#,
        r#"{"\u0000":1}"#,
        "1e131071",
        "1e131072",
        "-1e131072",
        "9.9e131071",
        "10e131070",
        "10e131071",
        "0.1e131072",
        "0.0001e131075",
        "0.0001e131076",
        "1e-16383",
        "1e-16384",
        "1.0e-16383",
        "1.5e-16382",
        "1.50e-16382",
        "0e1073741822",
        refused_by_15_alone,
        "0e1073741824",
        "0e-16383",
        "0e-16384",
        "1e99999999999999999999",
        "[1, \"a\0b\"]",
    ];
    runtime.block_on(async {
        for native in [Native::Jsonb, Native::Json] {
            for text in texts {
                let array: ArrayRef = Arc::new(StringArray::from(vec![text]));
                let batch = batch_of(array, Some(&LogicalType::Json));
                let mut tuples = BytesMut::new();
                encode(&batch, &[Native::BigInt, native], &[], 0, &mut tuples)
                    .expect("JSON that is text encodes");
                let taken = takes(&client, native, &framed(&tuples)).await;
                match storable(&batch, &[Native::BigInt, native]) {
                    Ok(()) => assert!(taken, "{native} {text}: storable, and refused"),
                    Err(_) if text == refused_by_15_alone && major > 15 => {
                        assert!(taken, "{native} {text} on {major}");
                    }
                    Err(error) => assert!(!taken, "{native} {text}: {error}, and stored"),
                }
            }
        }
    });
}

#[test]
fn postgres_calendar_is_stored_to_its_ends() {
    use arrow_array::{Date32Array, TimestampMicrosecondArray};
    let runtime = runtime();
    let Some((client, _)) = runtime.block_on(client()) else {
        return;
    };
    runtime.block_on(async {
        let (first, last) = (first_day(), civil_days(5_874_897, 12, 31));
        let dates: ArrayRef = Arc::new(Date32Array::from(vec![first, last]));
        store(&client, Native::Date, &batch_of(dates, None)).await;
        let shown = ["4714-11-24 BC", "5874897-12-31"].map(|text| Some(text.to_owned()));
        assert_eq!(texts(&client).await, shown);
        let first = i64::from(first) * 86_400_000_000;
        let instants: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![first, i64::MAX]));
        store(&client, Native::Timestamp, &batch_of(instants, None)).await;
        let shown = ["4714-11-24 00:00:00 BC", "294247-01-10 04:00:54.775807"];
        assert_eq!(
            texts(&client).await,
            shown.map(|text| Some(text.to_owned()))
        );
    });
}

#[test]
fn past_postgres_calendar_nothing_is_stored() {
    use arrow_array::{Date32Array, TimestampMicrosecondArray};
    let runtime = runtime();
    let Some((client, _)) = runtime.block_on(client()) else {
        return;
    };
    let refused = |array: ArrayRef, native| {
        let error = storable(&batch_of(array, None), &[Native::BigInt, native])
            .expect_err("a value past the calendar");
        assert_eq!(error.code(), Some(VALUE_OUT_OF_RANGE));
    };
    let (first, last) = (first_day(), civil_days(5_874_897, 12, 31));
    for days in [first - 1, last + 1, i32::MIN + 10_957] {
        refused(Arc::new(Date32Array::from(vec![days])), Native::Date);
    }
    let infinite = i64::MIN + 946_684_800_000_000;
    refused(
        Arc::new(TimestampMicrosecondArray::from(vec![infinite])),
        Native::Timestamp,
    );
    // What storable refuses there, Postgres would read as -infinity, or refuse.
    runtime.block_on(async {
        let minus_infinity = [Some("-infinity".to_owned())];
        assert!(takes(&client, Native::Date, &one_row(&i32::MIN.to_be_bytes())).await);
        assert_eq!(texts(&client).await, minus_infinity);
        let past = one_row(&(i32::MIN + 1).to_be_bytes());
        assert!(!takes(&client, Native::Date, &past).await);
        let infinite = one_row(&i64::MIN.to_be_bytes());
        assert!(takes(&client, Native::Timestamp, &infinite).await);
        assert_eq!(texts(&client).await, minus_infinity);
    });
}

/// `digit`, `count` times.
fn digits(digit: &str, count: usize) -> String {
    digit.repeat(count)
}

#[test]
fn a_numeric_is_stored_to_its_last_digit() {
    use arrow_array::Decimal256Array;
    use arrow_buffer::i256;
    let runtime = runtime();
    let Some((client, _)) = runtime.block_on(client()) else {
        return;
    };
    let most = i256::from_i128(10).checked_pow(76).expect("10^76") - i256::ONE;
    let values = vec![
        Some(most),
        Some(-most),
        Some(i256::ONE),
        None,
        Some(i256::ZERO),
    ];
    let shown = [
        (0_u8, digits("9", 76), "1".to_owned(), "0".to_owned()),
        (
            76,
            format!("0.{}", digits("9", 76)),
            format!("0.{}1", digits("0", 75)),
            format!("0.{}", digits("0", 76)),
        ),
        (
            3,
            format!("{}.999", digits("9", 73)),
            "0.001".to_owned(),
            "0.000".to_owned(),
        ),
    ];
    runtime.block_on(async {
        for (scale, most, one, zero) in shown {
            let array: ArrayRef = Arc::new(
                Decimal256Array::from(values.clone())
                    .with_precision_and_scale(76, i8::try_from(scale).expect("a scale"))
                    .expect("a valid decimal"),
            );
            let column = numeric(76, scale);
            store(&client, column, &batch_of(Arc::clone(&array), None)).await;
            let least = format!("-{most}");
            let expected = [Some(most), Some(least), Some(one), None, Some(zero)];
            assert_eq!(texts(&client).await, expected);
            let read = read_back(&client, column, array.data_type().clone()).await;
            assert_eq!(read.to_data(), array.to_data());
        }
    });
}
