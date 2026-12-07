use bytes::Bytes;

use super::{Decoder, Inspector, Native, Verdict, resolve};
use crate::ConnectionConfig;
use crate::types::{COPY_HEADER, COPY_TRAILER};

/// Every type the table declares, as `format_type` prints it, and a numeric of each width.
const TYPES: [&str; 17] = [
    "boolean",
    "smallint",
    "integer",
    "bigint",
    "real",
    "double precision",
    "numeric(20,4)",
    "numeric(60,30)",
    "text",
    "bytea",
    "date",
    "time without time zone",
    "timestamp without time zone",
    "timestamp with time zone",
    "uuid",
    "json",
    "jsonb",
];

#[test]
fn a_column_of_any_type_reads_into_the_batch_made_for_it() {
    let columns: Vec<Native> = TYPES
        .iter()
        .map(|text| Native::declared(text).expect("a declared type"))
        .collect();
    let mut data = COPY_HEADER.to_vec();
    data.extend(i16::try_from(columns.len()).expect("few").to_be_bytes());
    for _ in &columns {
        data.extend((-1_i32).to_be_bytes());
    }
    data.extend(COPY_TRAILER);
    let mut decoder = Decoder::new(&columns, 10, usize::MAX);
    assert!(
        decoder
            .push(Bytes::from(data))
            .expect("a valid stream")
            .is_none()
    );
    let batch = decoder.finish().expect("a valid stream").expect("one row");
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.num_columns(), TYPES.len());
}

/// What a decoder of a `text` column, then one of `declared`, makes of a row of `key` and
/// `value`, its batches' values taking at most `bytes`.
fn keyed(
    declared: &str,
    key: &[u8],
    value: &[u8],
    bytes: usize,
) -> Result<Option<arrow_array::RecordBatch>, nurt_connector::ConnectorError> {
    let columns = [
        Native::declared("text").expect("a type"),
        Native::declared(declared).expect("a type"),
    ];
    let mut data = COPY_HEADER.to_vec();
    data.extend(2_i16.to_be_bytes());
    for field in [key, value] {
        data.extend(i32::try_from(field.len()).expect("short").to_be_bytes());
        data.extend(field);
    }
    data.extend(COPY_TRAILER);
    let mut decoder = Decoder::new(&columns, 10, bytes);
    assert!(decoder.push(Bytes::from(data))?.is_none());
    decoder.finish()
}

#[test]
fn a_decoder_refuses_special_values_naming_the_row_by_its_text() {
    let infinite_day = i32::MAX.to_be_bytes();
    let infinite_instant = i64::MIN.to_be_bytes();
    let nan = [0, 0, 0, 0, 0xc0, 0, 0, 0];
    let specials: [(&str, &[u8]); 6] = [
        ("date", &infinite_day),
        ("timestamp without time zone", &infinite_instant),
        ("timestamp with time zone", &infinite_instant),
        ("numeric(10,2)", &nan),
        ("numeric(60,2)", &nan),
        ("json", b"\"[0:1]\""),
    ];
    for (declared, value) in specials {
        let error = keyed(declared, b"k7", value, usize::MAX).expect_err(declared);
        assert_eq!(error.code(), Some("value_unrepresentable"), "{declared}");
        assert!(
            error.to_string().contains("(\"k7\")"),
            "{declared}: {error}"
        );
    }
    // `jsonb`, read as a document and never as an array, holds strings.
    let batch = keyed("jsonb", b"k7", b"\x01\"a\"", usize::MAX).expect("a string");
    assert_eq!(batch.expect("a row").num_rows(), 1);
}

#[test]
fn a_decoder_refuses_a_row_past_its_bytes() {
    // The key's two bytes and the four of its offset, and the value's eight: fourteen.
    let value = 7_i64.to_be_bytes();
    let batch = keyed("bigint", b"k7", &value, 13);
    let error = batch.expect_err("a row past the limit");
    assert_eq!(error.code(), Some("limit_exceeded"));
    assert!(error.to_string().contains("(\"k7\")"), "{error}");
    let batch = keyed("bigint", b"k7", &value, 14).expect("a row within the limit");
    assert_eq!(batch.expect("a row").num_rows(), 1);
}

#[test]
fn a_text_that_names_no_type_is_none() {
    assert!(Native::declared("point").is_none());
}

#[test]
fn a_configuration_that_names_no_target_is_refused() {
    let config: ConnectionConfig = serde_json::from_str("{}").expect("an empty configuration");
    assert!(resolve(&config).is_err());
    let config: ConnectionConfig =
        serde_json::from_str(r#"{"host":"db"}"#).expect("a configuration");
    assert!(resolve(&config).is_ok());
}

/// A backend message of `kind` whose payload is `payload`.
fn message(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![kind];
    bytes.extend(
        i32::try_from(payload.len() + 4)
            .expect("short")
            .to_be_bytes(),
    );
    bytes.extend(payload);
    bytes
}

#[test]
fn the_inspector_answers_each_ending_of_a_login() {
    let ask = |code: i32| message(b'R', &code.to_be_bytes());
    let mut inspector = Inspector::new(false, false);
    assert_eq!(inspector.follow(&[]), Verdict::Following);
    assert!(!inspector.asked_for_password());
    assert_eq!(inspector.follow(&ask(10)), Verdict::Following);
    assert!(inspector.asked_for_password());
    assert_eq!(inspector.follow(&ask(0)), Verdict::Done);
    assert!(!Verdict::Done.ends_the_connection());
    assert!(!Verdict::Following.ends_the_connection());

    let mut inspector = Inspector::new(false, true);
    assert_eq!(inspector.follow(&ask(3)), Verdict::CleartextRefused);
    assert!(Verdict::CleartextRefused.ends_the_connection());
    let mut inspector = Inspector::new(true, false);
    assert_eq!(inspector.follow(&ask(3)), Verdict::Following);
    assert_eq!(inspector.follow(&ask(5)), Verdict::Md5Refused);
    assert!(Verdict::Md5Refused.ends_the_connection());
    let mut inspector = Inspector::new(true, true);
    assert_eq!(inspector.follow(&ask(5)), Verdict::Following);
    let mut inspector = Inspector::new(true, true);
    assert_eq!(inspector.follow(&[b'R', 0, 0, 0, 0]), Verdict::Malformed);
    assert!(Verdict::Malformed.ends_the_connection());
}

#[test]
fn the_inspector_is_of_a_fixed_size() {
    // Nine bytes of a message at most, the place of the follower and what is allowed: a few dozen
    // bytes, not a buffer that grows with what the server sends.
    assert!(size_of::<Inspector>() <= 64);
}
