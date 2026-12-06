mod server;

use nurt_connector::sqlgen::SqlValue;
use nurt_connector::{ConnectorError, ConnectorErrorKind, GenerationId};

use super::clear::{Cleared, EMPTIES_FROM, empties, held_elsewhere};
use super::staged_segment;
use crate::connect::{LOCK_TIMEOUT, PERMISSION_DENIED};
use crate::destination::database::Refused;

#[test]
fn only_a_lock_another_session_holds_lets_a_commit_delete_instead() {
    let refused = |place, kind, code: Option<&'static str>| {
        let error = ConnectorError::new(kind, "refused");
        let error = match code {
            Some(code) => error.with_code(code),
            None => error,
        };
        Refused { place, error }
    };
    let held = refused(4, ConnectorErrorKind::Transient, Some(LOCK_TIMEOUT));
    assert!(held_elsewhere(&held, 4));
    // The same refusal of another statement of the flight is that statement's.
    assert!(!held_elsewhere(&held, 3));
    // A refusal of the lock but a held lock's ends the commit: a permission's, a cancel's.
    let denied = refused(4, ConnectorErrorKind::Config, Some(PERMISSION_DENIED));
    assert!(!held_elsewhere(&denied, 4));
    let cancelled = refused(4, ConnectorErrorKind::Transient, Some("statement_timeout"));
    assert!(!held_elsewhere(&cancelled, 4));
    let uncoded = refused(4, ConnectorErrorKind::Internal, None);
    assert!(!held_elsewhere(&uncoded, 4));
}

#[test]
fn a_staging_is_emptied_from_its_threshold_on() {
    assert!(!empties(0));
    assert!(!empties(EMPTIES_FROM - 1));
    assert!(empties(EMPTIES_FROM));
    assert!(empties(u64::MAX));
}

#[test]
fn each_clear_is_told_by_a_word_of_its_own() {
    let cleared = [
        Cleared::Emptied,
        Cleared::Few,
        Cleared::Uncounted,
        Cleared::Others,
        Cleared::Locked,
        Cleared::Decided,
        Cleared::Refused,
    ];
    let told = cleared.map(Cleared::told);
    let words = [
        "emptied",
        "few",
        "uncounted",
        "others",
        "locked",
        "decided",
        "refused",
    ];
    assert_eq!(told, words);
}

fn text(value: &str) -> SqlValue {
    SqlValue::Text(value.to_owned())
}

#[test]
fn a_staged_segment_of_an_appending_table_reads_its_rows_and_bytes() {
    let row = [
        text("t"),
        SqlValue::Null,
        SqlValue::Null,
        SqlValue::Null,
        SqlValue::Integer(3),
        SqlValue::Integer(40),
    ];
    let (staged, bytes) = staged_segment(&row).expect("a staged segment");
    assert_eq!(staged.name, "t");
    assert_eq!(
        (staged.generation, staged.merge, staged.rows),
        (None, None, 3)
    );
    assert_eq!(bytes, 40);
}

#[test]
fn a_staged_segment_of_a_generation_names_it() {
    let row = [
        text("t"),
        SqlValue::Integer(7),
        SqlValue::Null,
        SqlValue::Null,
        SqlValue::Integer(1),
        SqlValue::Integer(9),
    ];
    let (staged, _) = staged_segment(&row).expect("a staged segment");
    assert_eq!(staged.generation, Some(GenerationId(7)));
}

#[test]
fn a_key_without_its_sequence_is_no_merge() {
    let row = [
        text("t"),
        SqlValue::Null,
        text("{}"),
        SqlValue::Null,
        SqlValue::Integer(1),
        SqlValue::Integer(9),
    ];
    let (staged, _) = staged_segment(&row).expect("a staged segment");
    assert_eq!(staged.merge, None);
}

#[test]
fn a_staged_segment_of_another_shape_is_internal() {
    let short = [text("t"), SqlValue::Null];
    let error = staged_segment(&short).expect_err("a short row is refused");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    let mut counted_as_text = [
        text("t"),
        SqlValue::Null,
        SqlValue::Null,
        SqlValue::Null,
        text("3"),
        SqlValue::Integer(9),
    ];
    let error = staged_segment(&counted_as_text).expect_err("a count must be an integer");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
    counted_as_text[3] = text("seq");
    counted_as_text[2] = text("not json");
    counted_as_text[4] = SqlValue::Integer(3);
    let error = staged_segment(&counted_as_text).expect_err("a key must be recorded JSON");
    assert_eq!(error.kind(), ConnectorErrorKind::Internal);
}
