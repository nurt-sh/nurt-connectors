//! Batches drawn of every type a column takes, sent to the server and read back.

use std::cell::Cell;
use std::sync::Arc;

use nurt_connector::arrow_array::{Array as _, ArrayRef, Int64Array, RecordBatch, StringArray};
use nurt_connector::arrow_schema::{DataType, Field, Schema};
use nurt_connector::{LogicalType, TimeUnit};
use nurt_testkit::canon;
use nurt_testkit::drawn::{self, Encoding, Scalar, Shape, values};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestCaseError, TestRunner};
use serde_json::Value;
use tokio::runtime::Runtime;
use tokio_postgres::Client;

use super::model::{Code, Expected, expected, own};
use super::{client, copy_in, copy_out, decimal, leaf, numeric, runtime, table, texts};
use crate::types::{Native, storable};

/// Cases a property draws for each type of column, where `PROPTEST_CASES` names no other number.
const CASES: u32 = 256;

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

thread_local! {
    /// How many cases of the property running on this thread were sent to the server.
    static SENT: Cell<u32> = const { Cell::new(0) };
}

/// Runs `check` on [`CASES`] cases of each column type, or as many as `PROPTEST_CASES` names,
/// with one client on `runtime`, each of which sends the server a batch.
fn each_type<F>(check: F)
where
    F: Fn(&Runtime, &Client, Native, &Shape, &[Scalar]) -> Result<(), TestCaseError> + Copy,
{
    let runtime = runtime();
    let Some((client, _, _database)) = runtime.block_on(client()) else {
        return;
    };
    for native in NATIVES {
        SENT.set(0);
        let cases = nurt_testkit::cases(CASES);
        let config = Config {
            cases,
            failure_persistence: None,
            ..Config::default()
        };
        TestRunner::new(config)
            .run(&case(native), |(native, shape, values)| {
                check(&runtime, &client, native, &shape, &values)
            })
            .unwrap_or_else(|failure| panic!("{native}: {failure}"));
        assert_eq!(SENT.get(), cases, "{native}: cases sent to the server");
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
