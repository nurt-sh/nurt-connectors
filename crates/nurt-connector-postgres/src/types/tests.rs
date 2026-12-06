mod guide;
mod server;

use std::sync::Arc;

use nurt_connector::{DecimalType, Field, Fields, LogicalType, TimeUnit};

use crate::types::{self, JsonColumn, Native};

fn decimal(precision: u8, scale: u8) -> LogicalType {
    LogicalType::Decimal(DecimalType::new(precision, scale).expect("a valid decimal"))
}

fn zoned(unit: TimeUnit, zone: &str) -> LogicalType {
    LogicalType::Timestamp(unit, Some(Arc::from(zone)))
}

/// A row of the table: the logical type, the native type it lands as, and the name the column is
/// declared with.
type Row = (LogicalType, Native, &'static str);

/// Every row of the table.
fn rows() -> Vec<Row> {
    [numbers(), others(), times()].concat()
}

fn numbers() -> Vec<Row> {
    use LogicalType as T;
    vec![
        (T::Bool, Native::Boolean, "boolean"),
        (T::Int8, Native::SmallInt, "smallint"),
        (T::Int16, Native::SmallInt, "smallint"),
        (T::Int32, Native::Integer, "integer"),
        (T::Int64, Native::BigInt, "bigint"),
        (T::Float32, Native::Real, "real"),
        (T::Float64, Native::Double, "double precision"),
        (
            decimal(10, 2),
            Native::Numeric {
                precision: 10,
                scale: 2,
            },
            "numeric(10,2)",
        ),
        (
            decimal(76, 76),
            Native::Numeric {
                precision: 76,
                scale: 76,
            },
            "numeric(76,76)",
        ),
        (
            decimal(1, 0),
            Native::Numeric {
                precision: 1,
                scale: 0,
            },
            "numeric(1,0)",
        ),
    ]
}

fn others() -> Vec<Row> {
    use LogicalType as T;
    vec![
        (T::Utf8, Native::Text, "text"),
        (T::Binary, Native::Bytea, "bytea"),
        (T::Uuid, Native::Uuid, "uuid"),
    ]
}

fn times() -> Vec<Row> {
    use LogicalType as T;
    use TimeUnit as U;
    let micro = U::Microsecond;
    vec![
        (T::Date, Native::Date, "date"),
        (T::Time(U::Second), Native::Time, "time without time zone"),
        (
            T::Time(U::Millisecond),
            Native::Time,
            "time without time zone",
        ),
        (T::Time(micro), Native::Time, "time without time zone"),
        (
            T::Time(U::Nanosecond),
            Native::Time,
            "time without time zone",
        ),
        (
            T::Timestamp(U::Second, None),
            Native::Timestamp,
            "timestamp without time zone",
        ),
        (
            T::Timestamp(U::Millisecond, None),
            Native::Timestamp,
            "timestamp without time zone",
        ),
        (
            T::Timestamp(micro, None),
            Native::Timestamp,
            "timestamp without time zone",
        ),
        (
            zoned(U::Second, "UTC"),
            Native::TimestampTz,
            "timestamp with time zone",
        ),
        (
            T::Timestamp(U::Nanosecond, None),
            Native::Timestamp,
            "timestamp without time zone",
        ),
        (
            zoned(U::Millisecond, "UTC"),
            Native::TimestampTz,
            "timestamp with time zone",
        ),
        (
            zoned(U::Nanosecond, "UTC"),
            Native::TimestampTz,
            "timestamp with time zone",
        ),
        (
            zoned(micro, "UTC"),
            Native::TimestampTz,
            "timestamp with time zone",
        ),
    ]
}

#[test]
fn the_type_table() {
    use LogicalType as T;
    let rows = rows();
    for json in [JsonColumn::Jsonb, JsonColumn::Json] {
        for (logical, expected, text) in &rows {
            let found = types::native(logical, json);
            assert_eq!(found, Some(*expected), "{logical:?}");
            assert_eq!(expected.to_string(), *text, "{logical:?}");
            assert_eq!(types::declared(text), Some(*expected), "{text}");
        }
    }
    assert_eq!(
        types::native(&T::Json, JsonColumn::Jsonb),
        Some(Native::Jsonb)
    );
    assert_eq!(
        types::native(&T::Json, JsonColumn::Json),
        Some(Native::Json)
    );
    assert_eq!(Native::Jsonb.to_string(), "jsonb");
    assert_eq!(Native::Json.to_string(), "json");
    assert_eq!(types::declared("jsonb"), Some(Native::Jsonb));
    assert_eq!(types::declared("json"), Some(Native::Json));
}

#[test]
fn what_is_not_native_is_refused() {
    use LogicalType as T;
    use TimeUnit as U;
    let item = Field::new("item", T::Int64, true);
    let not_native = [
        T::Null,
        T::Duration(U::Second),
        T::Duration(U::Microsecond),
        T::Struct(Fields::new(Vec::new()).expect("no fields")),
        T::List(Box::new(item)),
        zoned(U::Microsecond, "America/New_York"),
        zoned(U::Nanosecond, "Asia/Tokyo"),
        zoned(U::Microsecond, "+00:00"),
        zoned(U::Microsecond, "utc"),
        zoned(U::Microsecond, ""),
    ];
    for json in [JsonColumn::Jsonb, JsonColumn::Json] {
        for logical in &not_native {
            assert_eq!(types::native(logical, json), None, "{logical:?}");
        }
    }
}

#[test]
fn only_what_format_type_prints_is_declared() {
    let refused = [
        "",
        "numeric",
        "numeric(10)",
        "numeric(10, 2)",
        "numeric( 10,2)",
        "numeric(010,2)",
        "numeric(+10,2)",
        "numeric(10,2) ",
        "numeric(0,0)",
        "numeric(77,0)",
        "numeric(5,6)",
        "numeric(256,0)",
        "numeric(10,-1)",
        "numeric(10,2))",
        "character varying",
        "character varying(10)",
        "timestamp(3) without time zone",
        "time with time zone",
        "timestamp",
        "text[]",
        "bigint[]",
        "BIGINT",
        "Text",
        "int8",
        "serial",
        "interval",
    ];
    for text in refused {
        assert_eq!(types::declared(text), None, "{text:?}");
    }
}

#[test]
fn a_native_type_is_named_as_it_is_read() {
    // Every type, rendered, is read back as itself.
    let types = [
        Native::Boolean,
        Native::SmallInt,
        Native::Integer,
        Native::BigInt,
        Native::Real,
        Native::Double,
        Native::Numeric {
            precision: 38,
            scale: 9,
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
    for native in types {
        assert_eq!(
            types::declared(&native.to_string()),
            Some(native),
            "{native}"
        );
    }
}

#[test]
fn the_default_json_column_is_jsonb() {
    assert_eq!(JsonColumn::default(), JsonColumn::Jsonb);
    let read = |text: &str| serde_json::from_str::<JsonColumn>(text).expect("a column");
    assert_eq!(read("\"jsonb\""), JsonColumn::Jsonb);
    assert_eq!(read("\"json\""), JsonColumn::Json);
    assert!(serde_json::from_str::<JsonColumn>("\"JSONB\"").is_err());
    assert!(serde_json::from_str::<JsonColumn>("\"text\"").is_err());
}

fn numeric(precision: u8, scale: u8) -> Native {
    Native::Numeric { precision, scale }
}

#[test]
fn a_type_holds_what_fits_it() {
    let holds = [
        (Native::SmallInt, Native::SmallInt),
        (Native::Integer, Native::SmallInt),
        (Native::Integer, Native::Integer),
        (Native::BigInt, Native::SmallInt),
        (Native::BigInt, Native::Integer),
        (Native::Double, Native::Real),
        (Native::Real, Native::Real),
        (Native::Json, Native::Jsonb),
        (Native::Jsonb, Native::Json),
        (Native::Jsonb, Native::Jsonb),
        (numeric(10, 2), numeric(10, 2)),
        (numeric(12, 4), numeric(10, 2)),
        (numeric(76, 76), numeric(1, 1)),
        (numeric(76, 40), numeric(38, 10)),
        (numeric(5, 0), numeric(1, 0)),
    ];
    for (column, wanted) in holds {
        assert!(column.holds(wanted), "{column} holds {wanted}");
    }
    let not = [
        (Native::SmallInt, Native::Integer),
        (Native::Integer, Native::BigInt),
        (Native::SmallInt, Native::BigInt),
        (Native::Real, Native::Double),
        (Native::BigInt, Native::Double),
        (Native::Integer, numeric(10, 0)),
        (Native::Double, Native::BigInt),
        (Native::Text, Native::Jsonb),
        (Native::Jsonb, Native::Text),
        (Native::Timestamp, Native::TimestampTz),
        (Native::Time, Native::Timestamp),
        // Fewer digits after the point, or fewer before it, rounds or overflows.
        (numeric(10, 2), numeric(12, 4)),
        (numeric(10, 2), numeric(10, 3)),
        (numeric(10, 2), numeric(11, 3)),
        (numeric(10, 2), numeric(11, 2)),
        (numeric(10, 2), numeric(10, 0)),
        (numeric(5, 5), numeric(5, 0)),
    ];
    for (column, wanted) in not {
        assert!(!column.holds(wanted), "{column} does not hold {wanted}");
    }
}
