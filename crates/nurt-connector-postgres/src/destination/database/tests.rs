mod server;

use bytes::{Bytes, BytesMut};
use nurt_connector::sqlgen::SqlValue;
use nurt_connector::{ConnectorError, ConnectorErrorKind};
use proptest::prelude::*;
use tokio_postgres::types::{FromSql as _, IsNull, Type};

use super::values::{Read, encode};
use super::{integer, text};

fn encoded(value: &SqlValue, ty: &Type) -> (IsNull, Vec<u8>) {
    let mut out = BytesMut::new();
    let null = encode(value, ty, &mut out).expect("an encodable value");
    (null, out.to_vec())
}

fn refused(value: &SqlValue, ty: &Type) -> ConnectorError {
    match encode(value, ty, &mut BytesMut::new()) {
        Err(error) => error,
        Ok(_) => panic!("{value:?} bound as {ty}"),
    }
}

fn read(ty: &Type, raw: &[u8]) -> Result<SqlValue, String> {
    Read::from_sql(ty, raw)
        .map(|read| read.0)
        .map_err(|error| error.to_string())
}

#[test]
fn an_integer_is_encoded_in_the_width_of_its_column() {
    let integer = SqlValue::Integer(258);
    assert_eq!(encoded(&integer, &Type::INT2).1, [1, 2]);
    assert_eq!(encoded(&integer, &Type::INT4).1, [0, 0, 1, 2]);
    assert_eq!(encoded(&integer, &Type::INT8).1, [0, 0, 0, 0, 0, 0, 1, 2]);
    assert_eq!(encoded(&SqlValue::Integer(-1), &Type::INT2).1, [0xff, 0xff]);
}

#[test]
fn a_numeric_is_written_as_base_10000_digits() {
    // Digit count, weight, sign, scale, then the digits.
    let numeric = |value| encoded(&SqlValue::Integer(value), &Type::NUMERIC).1;
    assert_eq!(numeric(0), [0, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(numeric(1), [0, 1, 0, 0, 0, 0, 0, 0, 0, 1]);
    assert_eq!(numeric(10_000), [0, 1, 0, 1, 0, 0, 0, 0, 0, 1]);
    assert_eq!(
        numeric(-12_345),
        [0, 2, 0, 1, 0x40, 0, 0, 0, 0, 1, 0x09, 0x29]
    );
}

#[test]
fn null_binds_as_every_type() {
    for ty in [
        Type::INT2,
        Type::NUMERIC,
        Type::TEXT,
        Type::BYTEA,
        Type::BOOL,
    ] {
        let (null, bytes) = encoded(&SqlValue::Null, &ty);
        assert!(matches!(null, IsNull::Yes), "{ty}");
        assert!(bytes.is_empty(), "{ty}");
    }
}

#[test]
fn an_integer_out_of_range_is_refused_not_cut() {
    for (value, ty) in [
        (70_000, Type::INT2),
        (32_768, Type::INT2),
        (-32_769, Type::INT2),
        (3_000_000_000, Type::INT4),
        (-2_147_483_649, Type::INT4),
    ] {
        let error = refused(&SqlValue::Integer(value), &ty);
        assert_eq!(error.kind(), ConnectorErrorKind::Internal);
        assert!(error.to_string().contains(ty.name()), "{error}");
        assert!(!error.to_string().contains(&value.to_string()), "{error}");
    }
    for (value, ty) in [
        (32_767, Type::INT2),
        (-32_768, Type::INT2),
        (2_147_483_647, Type::INT4),
        (i64::MIN, Type::INT8),
        (i64::MAX, Type::NUMERIC),
    ] {
        encoded(&SqlValue::Integer(value), &ty);
    }
}

#[test]
fn a_pair_outside_the_list_is_refused_naming_both_types() {
    let secret = "secret-value";
    let cases = [
        (
            SqlValue::Text(secret.to_owned()),
            Type::INT4,
            "text",
            "int4",
        ),
        (SqlValue::Integer(1), Type::TEXT, "integer", "text"),
        (SqlValue::Integer(1), Type::FLOAT8, "integer", "float8"),
        (SqlValue::Integer(1), Type::BOOL, "integer", "bool"),
        (
            SqlValue::Blob(Bytes::from_static(b"x")),
            Type::TEXT,
            "blob",
            "text",
        ),
        (
            SqlValue::Text(secret.to_owned()),
            Type::BYTEA,
            "text",
            "bytea",
        ),
        (
            SqlValue::Text(secret.to_owned()),
            Type::TIMESTAMPTZ,
            "text",
            "timestamptz",
        ),
    ];
    for (value, ty, bound, wanted) in cases {
        let error = refused(&value, &ty);
        let message = error.to_string();
        assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{message}");
        assert!(message.contains(bound), "{message}");
        assert!(message.contains(wanted), "{message}");
        assert!(!message.contains(secret), "{message}");
    }
}

#[test]
fn text_and_blobs_are_their_bytes() {
    for ty in [Type::TEXT, Type::VARCHAR, Type::NAME] {
        assert_eq!(
            encoded(&SqlValue::Text("é".to_owned()), &ty).1,
            "é".as_bytes()
        );
    }
    let blob = SqlValue::Blob(Bytes::from_static(&[0, 255, 7]));
    assert_eq!(encoded(&blob, &Type::BYTEA).1, [0, 255, 7]);
}

#[test]
fn a_column_reads_as_the_value_it_holds() {
    assert_eq!(read(&Type::INT2, &[0xff, 0xfe]), Ok(SqlValue::Integer(-2)));
    assert_eq!(read(&Type::INT4, &[0, 0, 1, 0]), Ok(SqlValue::Integer(256)));
    assert_eq!(
        read(&Type::INT8, &[0, 0, 0, 0, 0, 0, 1, 0]),
        Ok(SqlValue::Integer(256))
    );
    assert_eq!(
        read(&Type::TEXT, b"hi"),
        Ok(SqlValue::Text("hi".to_owned()))
    );
    assert_eq!(
        read(&Type::NAME, b"hi"),
        Ok(SqlValue::Text("hi".to_owned()))
    );
    assert_eq!(
        read(&Type::BYTEA, &[1, 2]),
        Ok(SqlValue::Blob(Bytes::from_static(&[1, 2])))
    );
    assert_eq!(
        Read::from_sql_nullable(&Type::INT4, None)
            .map(|read| read.0)
            .ok(),
        Some(SqlValue::Null)
    );
}

#[test]
fn an_integer_of_another_width_than_its_type_is_not_read() {
    for (ty, raw) in [
        (Type::INT2, &[1][..]),
        (Type::INT4, &[0, 1]),
        (Type::INT8, &[0, 0, 0, 1]),
    ] {
        assert_eq!(
            read(&ty, raw),
            Err(format!(
                "a value of {} bytes where {} were expected",
                raw.len(),
                raw.len() * 2
            )),
            "{ty}"
        );
    }
}

#[test]
fn a_numeric_reads_only_as_the_integer_it_is() {
    let numeric = |ndigits: i16, weight: i16, sign: u16, scale: u16, digits: &[i16]| {
        let mut raw = Vec::new();
        for field in [ndigits, weight] {
            raw.extend(field.to_be_bytes());
        }
        for field in [sign, scale] {
            raw.extend(field.to_be_bytes());
        }
        for digit in digits {
            raw.extend(digit.to_be_bytes());
        }
        raw
    };
    // 5.00 is the integer 5; 1.5, NaN and a value past 64 bits are not integers of ours.
    assert_eq!(
        read(&Type::NUMERIC, &numeric(1, 0, 0, 2, &[5])),
        Ok(SqlValue::Integer(5))
    );
    assert!(read(&Type::NUMERIC, &numeric(2, 0, 0, 1, &[1, 5000])).is_err());
    assert!(read(&Type::NUMERIC, &numeric(0, 0, 0xc000, 0, &[])).is_err());
    assert!(read(&Type::NUMERIC, &numeric(1, 5, 0, 0, &[1])).is_err());
    assert!(read(&Type::NUMERIC, &numeric(1, 0, 0x1234, 0, &[1])).is_err());
    assert!(read(&Type::NUMERIC, &numeric(2, 0, 0, 0, &[1])).is_err());
    assert_eq!(
        read(
            &Type::NUMERIC,
            &numeric(5, 4, 0x4000, 0, &[922, 3372, 368, 5477, 5808])
        ),
        Ok(SqlValue::Integer(i64::MIN))
    );
}

#[test]
fn a_type_outside_the_list_is_not_read() {
    for ty in [
        Type::FLOAT8,
        Type::BOOL,
        Type::TIMESTAMPTZ,
        Type::JSONB,
        Type::UUID,
    ] {
        assert!(!Read::accepts(&ty), "{ty}");
        // The driver asks `accepts` first; asked to read one all the same, it refuses.
        assert_eq!(
            read(&ty, &[0; 8]),
            Err(format!("a column of type {ty} is not read"))
        );
    }
    for ty in [
        Type::INT2,
        Type::INT4,
        Type::INT8,
        Type::NUMERIC,
        Type::TEXT,
        Type::VARCHAR,
        Type::NAME,
        Type::BYTEA,
    ] {
        assert!(Read::accepts(&ty), "{ty}");
    }
}

proptest! {
    #[test]
    fn an_integer_survives_numeric(value in any::<i64>()) {
        let (_, raw) = encoded(&SqlValue::Integer(value), &Type::NUMERIC);
        prop_assert_eq!(read(&Type::NUMERIC, &raw), Ok(SqlValue::Integer(value)));
    }
}

#[test]
fn the_catalog_is_read_as_text_and_integers() {
    assert_eq!(text(&SqlValue::Text("a".to_owned())).unwrap(), "a");
    assert_eq!(integer(&SqlValue::Integer(-3)).unwrap(), -3);
    let secret = "secret-value";
    // A refusal names the kind of value the catalog holds, and nothing of the value.
    for (error, held) in [
        (
            text(&SqlValue::Integer(1)).unwrap_err(),
            "an integer where it keeps text",
        ),
        (
            text(&SqlValue::Null).unwrap_err(),
            "null where it keeps text",
        ),
        (
            integer(&SqlValue::Text(secret.to_owned())).unwrap_err(),
            "text where it keeps an integer",
        ),
        (
            integer(&SqlValue::Blob(Bytes::from_static(b"x"))).unwrap_err(),
            "a blob where it keeps an integer",
        ),
    ] {
        assert_eq!(error.kind(), ConnectorErrorKind::Internal);
        assert_eq!(error.to_string(), format!("the catalog holds {held}"));
    }
}
