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
    let mut decoder = Decoder::new(&columns, 10);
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
