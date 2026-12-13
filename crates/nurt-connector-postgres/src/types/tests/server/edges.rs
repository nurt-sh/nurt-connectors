//! The edges of what a column stores, each sent to the server and read back.

use std::sync::Arc;

use bytes::BytesMut;
use nurt_connector::LogicalType;
use nurt_connector::arrow_array::Array as _;
use nurt_connector::arrow_array::types::Int8Type;
use nurt_connector::arrow_array::{
    ArrayRef, DictionaryArray, Float32Array, Float64Array, Int8Array, Int32Array, Int64Array,
    StringArray, StringViewArray,
};
use nurt_connector::arrow_schema::{DataType, Field, Schema};
use nurt_connector::codes::VALUE_OUT_OF_RANGE;
use tokio_postgres::Client;

use super::model::{civil_days, first_day};
use super::{
    batch_of, client, copy_out, framed, numeric, one_row, read_back, runtime, store, takes, texts,
};
use crate::types::{Native, encode, storable};

#[test]
fn floats_keep_their_bits() {
    let runtime = runtime();
    let Some((client, _, _database)) = runtime.block_on(client()) else {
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
    let Some((client, _, _database)) = runtime.block_on(client()) else {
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

#[test]
fn storable_refuses_what_postgres_does_not_store_of_json() {
    let runtime = runtime();
    let Some((client, major, _database)) = runtime.block_on(client()) else {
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
    use nurt_connector::arrow_array::{Date32Array, TimestampMicrosecondArray};
    let runtime = runtime();
    let Some((client, _, _database)) = runtime.block_on(client()) else {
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
    use nurt_connector::arrow_array::{Date32Array, TimestampMicrosecondArray};
    let runtime = runtime();
    let Some((client, _, _database)) = runtime.block_on(client()) else {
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
    use nurt_connector::arrow_array::Decimal256Array;
    use nurt_connector::arrow_buffer::i256;
    let runtime = runtime();
    let Some((client, _, _database)) = runtime.block_on(client()) else {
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
