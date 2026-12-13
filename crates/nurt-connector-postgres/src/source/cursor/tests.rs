//! Where a read stands: its cursor's form, and the cursors a read of a part takes.

use nurt_connector::codes::CURSOR_INVALID;
use nurt_connector::{ConnectorErrorKind, Cursor, StreamName};

use super::{Position, outside, unread};
use crate::source::catalog::ordering::Ordering;
use crate::source::catalog::{CursorColumn, Table, TableKind};
use crate::source::part::{Part, Range};
use crate::types::{CatalogColumn, Order, Tree, Typed, reading};

/// A table `t` of `public` with no column, which the cursor's checks read only the name of.
fn table() -> Table {
    Table {
        schema: "public".to_owned(),
        name: "t".to_owned(),
        oid: 1,
        stream: StreamName::with_namespace("public", "t").unwrap(),
        kind: TableKind::Table,
        columns: Vec::new(),
        key: Vec::new(),
        compared: Vec::new(),
        cursor: None,
    }
}

/// A cursor is stored with the state of a pipeline, so its form is held here: a change to it
/// moves the stream's cursor version.
#[test]
fn a_position_is_written_as_its_kind_and_its_texts() {
    let written = |position: &Position| {
        let cursor = Cursor::encode(1, position).unwrap();
        String::from_utf8(cursor.bytes().to_vec()).unwrap()
    };
    assert_eq!(Position::default(), Position::Start);
    assert_eq!(written(&Position::Start), r#""start""#);
    assert_eq!(
        written(&Position::Key(vec!["7".to_owned(), "a\"b".to_owned()])),
        r#"{"key":["7","a\"b"]}"#
    );
    assert_eq!(
        written(&Position::Value("1.50".to_owned())),
        r#"{"value":"1.50"}"#
    );
    for position in [
        Position::Start,
        Position::Key(vec!["7".to_owned()]),
        Position::Value("x".to_owned()),
    ] {
        let cursor = Cursor::encode(1, &position).unwrap();
        assert_eq!(cursor.decode::<Position>(1).unwrap(), position);
    }
}

/// A whole read starts at the start, and nowhere else: a cursor past a key or a value is no
/// cursor a read of it sends, refused before anything is pushed, and naming no value.
#[test]
fn a_whole_read_starts_only_at_the_start() {
    let table = table();
    Position::Start
        .starts(&table, &Part::Whole)
        .expect("the start");
    for position in [
        Position::Key(vec!["7".to_owned()]),
        Position::Key(Vec::new()),
        Position::Value("secret-7f".to_owned()),
    ] {
        let error = position
            .starts(&table, &Part::Whole)
            .expect_err("a cursor no whole read sends");
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
        assert_eq!(error.code(), Some(CURSOR_INVALID), "{error}");
        let message = error.to_string();
        assert!(message.contains("\"public\".\"t\""), "{message}");
        assert!(!message.contains("secret-7f"), "{message}");
        assert!(!message.contains('7'), "{message}");
    }
}

/// A table `t` of `public` read by its key of two columns, `b` and then `a`.
fn ranged() -> Table {
    let column = |name: &str| {
        let column = CatalogColumn {
            name: name.to_owned(),
            declared: "integer".to_owned(),
            typtype: b'b',
            array: false,
            tree: Tree {
                order: Order::Held,
                ..Tree::default()
            },
            not_null: true,
            domain: false,
            collation: None,
            typed: Typed::default(),
        };
        let read = reading(&column, false);
        (column, read)
    };
    Table {
        columns: vec![column("a"), column("b")],
        key: vec![1, 0],
        compared: vec![Ordering::of("pg_catalog"); 2],
        ..table()
    }
}

/// A table read by its key is read from its start, or past a key of its key's columns, whatever
/// its part; a key of another count of columns, or a cursor value, is no cursor a read of it
/// sends, refused naming no value.
#[test]
fn a_read_by_the_key_starts_at_the_start_or_past_a_key_of_its_columns() {
    let table = ranged();
    let range = Part::Range(Range {
        low: Some("1".to_owned()),
        high: None,
    });
    for part in [Part::Whole, range] {
        Position::Start.starts(&table, &part).expect("the start");
        Position::Key(vec!["7".to_owned(), "8".to_owned()])
            .starts(&table, &part)
            .expect("a key of the key's columns");
        for (position, said) in [
            (
                Position::Key(vec!["7".to_owned()]),
                "is read by its key of 2 columns, and a read of it sends no cursor past a key \
                 of 1",
            ),
            (
                Position::Value("secret-7f".to_owned()),
                "is read by its key, and a read of it sends no cursor past a cursor value",
            ),
        ] {
            let error = position.starts(&table, &part).expect_err("no cursor of it");
            assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
            assert_eq!(error.code(), Some(CURSOR_INVALID), "{error}");
            assert_eq!(
                error.to_string(),
                format!("the table \"public\".\"t\" {said}")
            );
        }
    }
}

/// A keyed table whose key's operators no statement can name is read whole, from its start
/// alone: a key is no cursor a read of it sends.
#[test]
fn a_key_of_no_ordering_a_read_can_name_is_read_from_its_start() {
    let mut unnamed = ranged();
    unnamed.compared = Vec::new();
    Position::Start
        .starts(&unnamed, &Part::Whole)
        .expect("the start");
    let error = Position::Key(vec!["7".to_owned(), "8".to_owned()])
        .starts(&unnamed, &Part::Whole)
        .expect_err("no cursor of it");
    assert_eq!(error.code(), Some(CURSOR_INVALID), "{error}");
    assert_eq!(
        error.to_string(),
        "the table \"public\".\"t\" is read whole, from its start, and a read of it sends no \
         cursor past a key"
    );
}

/// A table read by its cursor column, keyed or not, is read from its start, or past a value of
/// its cursor column; a key is no cursor a read of it sends, refused naming no value.
#[test]
fn a_read_by_the_cursor_starts_at_the_start_or_past_a_value() {
    let cursor = Some(CursorColumn {
        column: 0,
        ordering: Ordering::of("pg_catalog"),
    });
    let keyed = Table {
        cursor: cursor.clone(),
        ..ranged()
    };
    let keyless = Table {
        cursor,
        key: Vec::new(),
        ..ranged()
    };
    for table in [keyed, keyless] {
        Position::Start
            .starts(&table, &Part::Cursor)
            .expect("the start");
        Position::Value("secret-7f".to_owned())
            .starts(&table, &Part::Cursor)
            .expect("past a value");
        for position in [
            Position::Key(vec!["7".to_owned(), "8".to_owned()]),
            Position::Key(vec!["7".to_owned()]),
        ] {
            let error = position.starts(&table, &Part::Cursor).expect_err("a key");
            assert_eq!(error.code(), Some(CURSOR_INVALID), "{error}");
            assert_eq!(
                error.to_string(),
                "the table \"public\".\"t\" is read by its cursor column, and a read of it sends \
                 no cursor past a key"
            );
        }
        assert_eq!(
            unread(&table).to_string(),
            "the table \"public\".\"t\" is read by its cursor column, and a read of it sends no \
             cursor past a value the column's type does not read"
        );
    }
}

/// A key outside its range, or one its columns' types do not read, is refused naming the table
/// and no value.
#[test]
fn a_key_outside_its_range_or_unread_is_refused_naming_no_value() {
    let table = ranged();
    for error in [outside(&table), unread(&table)] {
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
        assert_eq!(error.code(), Some(CURSOR_INVALID), "{error}");
        assert!(
            error
                .to_string()
                .starts_with("the table \"public\".\"t\" is read by"),
            "{error}"
        );
    }
}
