use bytes::Bytes;
use nurt_connector::arrow_array::RecordBatch;

use super::{
    CURSOR_INVALID, Column, ConnectorErrorKind, Decoder, Inspector, PARTITION_INVALID, Table,
    Verdict, bytes_held, resolve, resolve_source, start,
};
use crate::types::{COPY_HEADER, COPY_TRAILER};
use crate::{ConnectionConfig, PostgresSourceConfig};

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
    // Each type, then an array of it.
    let mut columns: Vec<Column> = TYPES.iter().map(|text| Column::read(text, false)).collect();
    columns.extend(TYPES.iter().map(|text| Column::read(text, true)));
    let mut data = COPY_HEADER.to_vec();
    data.extend(i16::try_from(columns.len()).expect("few").to_be_bytes());
    for _ in &columns {
        data.extend((-1_i32).to_be_bytes());
    }
    data.extend(COPY_TRAILER);
    let mut decoder = Decoder::new(&columns, 10, usize::MAX, usize::MAX);
    assert!(
        decoder
            .push(Bytes::from(data))
            .expect("a valid stream")
            .is_none()
    );
    let batch = decoder.finish().expect("a valid stream").expect("one row");
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.num_columns(), 2 * TYPES.len());
    // A column read as an array lands as JSON.
    let fields = batch.schema().fields().clone();
    let json = nurt_connector::Field::from_arrow(&fields[TYPES.len()]).expect("a field");
    assert_eq!(json.logical_type(), &nurt_connector::LogicalType::Json);
}

/// What a decoder of a `text` column, then `column`, makes of a row of `key` and `value`, its
/// batches' values taking at most `bytes`.
fn keyed(
    column: Column,
    key: &[u8],
    value: &[u8],
    bytes: usize,
) -> Result<Option<RecordBatch>, nurt_connector::ConnectorError> {
    let columns = [Column::read("text", false), column];
    let mut data = COPY_HEADER.to_vec();
    data.extend(2_i16.to_be_bytes());
    for field in [key, value] {
        data.extend(i32::try_from(field.len()).expect("short").to_be_bytes());
        data.extend(field);
    }
    data.extend(COPY_TRAILER);
    let mut decoder = Decoder::new(&columns, 10, bytes, bytes);
    assert!(decoder.push(Bytes::from(data))?.is_none());
    decoder.finish()
}

#[test]
fn a_decoder_refuses_special_values_naming_the_row_by_its_text() {
    let infinite_day = i32::MAX.to_be_bytes();
    let infinite_instant = i64::MIN.to_be_bytes();
    let nan = [0, 0, 0, 0, 0xc0, 0, 0, 0];
    let specials: [(Column, &[u8]); 6] = [
        (Column::read("date", false), &infinite_day),
        (
            Column::read("timestamp without time zone", false),
            &infinite_instant,
        ),
        (
            Column::read("timestamp with time zone", false),
            &infinite_instant,
        ),
        (Column::read("numeric(10,2)", false), &nan),
        (Column::read("numeric(60,2)", false), &nan),
        (Column::read("integer", true), b"\"\""),
    ];
    for (column, value) in specials {
        let described = format!("{column:?}");
        let error = keyed(column, b"k7", value, usize::MAX).expect_err(&described);
        assert_eq!(error.code(), Some("value_unrepresentable"), "{described}");
        let message = error.to_string();
        assert!(message.contains("(\"k7\")"), "{described}: {message}");
    }
    // A `json` value, read as a document and never as an array, holds strings.
    let batch = keyed(Column::read("json", false), b"k7", b"\"a\"", usize::MAX);
    assert_eq!(batch.expect("a string").expect("a row").num_rows(), 1);
}

#[test]
fn a_decoder_refuses_a_row_past_its_bytes() {
    // The key's two bytes and the four of its offset, and the value's eight: fourteen.
    let value = 7_i64.to_be_bytes();
    let bigint = || Column::read("bigint", false);
    let batch = keyed(bigint(), b"k7", &value, 13);
    let error = batch.expect_err("a row past the limit");
    assert_eq!(error.code(), Some("limit_exceeded"));
    assert!(error.to_string().contains("(\"k7\")"), "{error}");
    let batch = keyed(bigint(), b"k7", &value, 14).expect("a row within the limit");
    let batch = batch.expect("a row");
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(bytes_held(&batch), 14);
}

#[test]
fn the_bytes_a_batch_holds_are_counted_as_a_decoder_counts_them() {
    // Of each width, then text and bytes by their own and four, and a null by its slot.
    let columns: Vec<Column> = [
        "boolean",
        "smallint",
        "integer",
        "bigint",
        "numeric(20,4)",
        "numeric(60,30)",
        "uuid",
        "text",
        "bytea",
    ]
    .iter()
    .map(|text| Column::read(text, false))
    .collect();
    let values: [Option<&[u8]>; 9] = [
        Some(&[1]),
        Some(&[0, 1]),
        Some(&[0, 0, 0, 1]),
        None,
        Some(&[0, 0, 0, 0, 0, 0, 0, 0]),
        None,
        Some(&[7; 16]),
        Some(b"abc"),
        Some(&[0, 0xff]),
    ];
    // Two rows alike, so a width counts once a row.
    let mut data = COPY_HEADER.to_vec();
    for _ in 0..2 {
        data.extend(9_i16.to_be_bytes());
        for value in values {
            match value {
                Some(value) => {
                    data.extend(i32::try_from(value.len()).expect("short").to_be_bytes());
                    data.extend(value);
                }
                None => data.extend((-1_i32).to_be_bytes()),
            }
        }
    }
    data.extend(COPY_TRAILER);
    let mut decoder = Decoder::new(&columns, 10, usize::MAX, usize::MAX);
    assert!(decoder.push(Bytes::from(data)).expect("data").is_none());
    let batch = decoder.finish().expect("data").expect("two rows");
    assert_eq!(batch.num_rows(), 2);
    let row = 1 + 2 + 4 + 8 + 16 + 32 + 16 + (3 + 4) + (2 + 4);
    assert_eq!(bytes_held(&batch), 2 * row);
}

#[test]
fn a_configuration_that_names_no_target_is_refused() {
    let config: ConnectionConfig = serde_json::from_str("{}").expect("an empty configuration");
    assert!(resolve(&config).is_err());
    let config: ConnectionConfig =
        serde_json::from_str(r#"{"host":"db"}"#).expect("a configuration");
    assert!(resolve(&config).is_ok());
}

#[test]
fn a_source_configuration_is_resolved_as_the_source_connects() {
    let source = |json: &str| -> PostgresSourceConfig {
        serde_json::from_str(json).expect("a source's configuration")
    };
    assert!(resolve_source(&source("{}")).is_err());
    assert!(resolve_source(&source(r#"{"host":"db","batch_rows":1048577}"#)).is_err());
    assert!(resolve_source(&source(r#"{"host":"db","batch_rows":1048576}"#)).is_ok());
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

/// The tag of the key of [`Table::Keyed`], `k bigint`, which its ids carry, as the seeds of
/// `postgres_state` hold them.
const KEYED: &str = "e8c5c74d677d5ad0";

/// The tag of the key of [`Table::Composite`], `id bigint` and `line integer`.
const COMPOSITE: &str = "f25242859cbe450e";

/// The tag of the cursor column of [`Table::Cursor`], `at timestamptz`.
const AT: &str = "e90306d645db1a05";

/// Each table starts a read from the state a read of it stores, as the seeds of `postgres_state`
/// hold it, each id carrying the tag of the table's ordering: so the target reaches past the part
/// a partition reads to where the read starts in it.
#[test]
fn each_table_starts_a_read_from_the_state_a_read_of_it_stores() {
    let whole = format!("whole:{KEYED}");
    let range = format!("r:{KEYED}:20:60");
    let open = format!("r:{KEYED}::11");
    let pair = format!("r:{COMPOSITE}:10:20");
    let by_cursor = format!("cursor:{AT}:at");
    let states = [
        (Table::Keyless, "whole", None),
        (Table::Keyed, whole.as_str(), Some(r#"{"key":["200000"]}"#)),
        (Table::Keyed, range.as_str(), Some(r#"{"key":["30"]}"#)),
        (Table::Keyed, open.as_str(), Some(r#""start""#)),
        (
            Table::Composite,
            pair.as_str(),
            Some(r#"{"key":["10","2"]}"#),
        ),
        (
            Table::Cursor,
            by_cursor.as_str(),
            Some(r#"{"value":"2026-12-08 00:00:09+00"}"#),
        ),
        (Table::Cursor, by_cursor.as_str(), None),
    ];
    for (table, id, cursor) in states {
        let started = start(table, id, cursor.map(str::as_bytes));
        assert!(
            matches!(started, Some(Ok(()))),
            "{table:?} from {id}: {started:?}"
        );
    }
}

/// A state no read of a table stores is refused as `Data`, coded as what of it is refused: a
/// partition no plan of the table names, `partition_invalid`; and a cursor no read of the part
/// sends, or one that does not decode, `cursor_invalid`, which a read decodes first.
#[test]
fn a_state_no_read_of_a_table_stores_is_refused_with_its_code() {
    let whole = format!("whole:{KEYED}");
    let pair = format!("whole:{COMPOSITE}");
    let by_cursor = format!("cursor:{AT}:at");
    let undecodable = Some(r#"{"key":"#);
    let refused = [
        (Table::Keyless, whole.as_str(), None, PARTITION_INVALID),
        (Table::Keyed, "whole", None, PARTITION_INVALID),
        (Table::Cursor, "whole", None, PARTITION_INVALID),
        (
            Table::Keyed,
            whole.as_str(),
            Some(r#"{"value":"1"}"#),
            CURSOR_INVALID,
        ),
        (
            Table::Composite,
            pair.as_str(),
            Some(r#"{"key":["10"]}"#),
            CURSOR_INVALID,
        ),
        (
            Table::Cursor,
            by_cursor.as_str(),
            Some(r#"{"key":["1"]}"#),
            CURSOR_INVALID,
        ),
        (Table::Keyless, "whole", undecodable, CURSOR_INVALID),
        (Table::Keyless, "secret-7f", undecodable, CURSOR_INVALID),
    ];
    for (table, id, cursor, code) in refused {
        let error = match start(table, id, cursor.map(str::as_bytes)) {
            Some(Err(error)) => error,
            other => panic!("{table:?} from {id}: {other:?}"),
        };
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
        assert_eq!(error.code(), Some(code), "{table:?} from {id}: {error}");
    }
}

/// What the SDK refuses before a source is given it reaches no table: an id that is empty, longer
/// than 256 bytes or holds a control character, and a cursor of more than 4 MiB.
#[test]
fn a_state_the_sdk_refuses_reaches_no_table() {
    for id in [String::new(), "x".repeat(257), "a\tb".to_owned()] {
        assert!(start(Table::Keyed, &id, None).is_none(), "{id:?}");
    }
    assert!(start(Table::Keyed, &"x".repeat(256), None).is_some());
    let past = vec![b' '; (4 << 20) + 1];
    assert!(start(Table::Keyless, "whole", Some(past.as_slice())).is_none());
    assert!(start(Table::Keyless, "whole", Some(&past[1..])).is_some());
}
