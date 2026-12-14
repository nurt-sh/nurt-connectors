//! Where a read stands: its cursor's form, and the cursors a read of a part takes; and, by
//! properties of drawn positions, that a position is written as its kind and its texts and reads
//! back as itself, that a stored cursor of no position's shape is refused, and that a read of a
//! table of each way of reading it starts where the guide says.

use nurt_connector::codes::CURSOR_INVALID;
use nurt_connector::{ConnectorErrorKind, Cursor, ReadStream, StreamName};
use proptest::prelude::*;
use serde_json::{Value, json};

use super::{Position, outside, unread};
use crate::source::PostgresSource;
use crate::source::catalog::ordering::Ordering;
use crate::source::catalog::{CursorColumn, Table, TableKind};
use crate::source::part::{Part, Range};
use crate::source::stream::QueriedTable;
use crate::tests::properties;
use crate::types::{CatalogColumn, Order, Reading, Tree, Typed, reading};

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

/// A column `name` of `integer`, which holds no null and which the source orders, as discovery
/// finds it and as a read reads it.
fn column(name: &str) -> (CatalogColumn, Reading) {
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
}

/// A table `t` of `public` read by its key of two columns, `b` and then `a`.
fn ranged() -> Table {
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

/// The format a table's stream stores its cursors in, which a stored cursor is decoded in.
const VERSION: u16 = <QueriedTable as ReadStream<PostgresSource>>::CURSOR_VERSION;

/// What every text drawn for a position ends in, which no refusal may quote.
const HELD: &str = "secret-7f";

/// A text of a key's column or of a cursor value, ending in [`HELD`]: drawn most often from what
/// JSON escapes or a key's text holds apart, a quote, a backslash, a NUL and another control, a
/// brace, a bracket, a comma, a space and characters past ASCII; else any character.
fn text() -> impl Strategy<Value = String> {
    let turning = vec![
        '"',
        '\\',
        '\0',
        '\n',
        '\u{1f}',
        '{',
        '}',
        '[',
        ',',
        ' ',
        '\u{e9}',
        '\u{1f642}',
    ];
    let character = prop_oneof![
        3 => prop::sample::select(turning),
        1 => any::<char>(),
    ];
    prop::collection::vec(character, 0..8)
        .prop_map(|characters| characters.into_iter().chain(HELD.chars()).collect())
}

/// `position` as a stream's state holds it: the JSON of its kind and its texts.
fn written(position: &Position) -> Value {
    match position {
        Position::Start => json!("start"),
        Position::Key(texts) => json!({ "key": texts }),
        Position::Value(text) => json!({ "value": text }),
    }
}

/// What a stored cursor holds that no position is written as: JSON of another kind, a string
/// other than `start`, as every drawn text is, an empty object, an object of a member no position
/// has, or of a position's member holding another kind; and bytes that are no JSON, or whose JSON
/// ends early.
///
/// Each holds a drawn text, but a number, `true`, `null` and the empty object.
fn another_shape() -> impl Strategy<Value = Vec<u8>> {
    let member = prop::sample::select(vec!["keys", "Key", "values", "Value", "whole", "cursor"]);
    let other = prop_oneof![
        text().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        Just(Value::Bool(true)),
        Just(Value::Null),
        Just(json!({})),
        prop::collection::vec(text(), 0..=3).prop_map(Value::from),
        text().prop_map(|text| json!({ "key": text })),
        any::<i64>().prop_map(|number| json!({ "key": [number] })),
        prop::collection::vec(text(), 0..=3).prop_map(|texts| json!({ "value": texts })),
        any::<i64>().prop_map(|number| json!({ "value": number })),
        (member, text()).prop_map(|(member, text)| {
            let mut object = serde_json::Map::new();
            object.insert(member.to_owned(), json!([text]));
            Value::Object(object)
        }),
    ];
    prop_oneof![
        4 => other.prop_map(|value| serde_json::to_vec(&value).expect("JSON")),
        1 => text().prop_map(|text| format!("{{\"key\":[{}", Value::from(text)).into_bytes()),
        1 => text().prop_map(|text| format!("key: {text}").into_bytes()),
    ]
}

/// How a table is read, which decides where a read of it may start.
#[derive(Clone, Copy, Debug)]
enum Way {
    /// Whole, from its start, by no ordering, for the reason it gives.
    Whole(Whole),
    /// By its key of so many columns, whole or in ranges of it.
    Key(usize),
    /// By its cursor column, keyed or not.
    Cursor { keyed: bool },
}

/// Why a table is read whole, from its start: it has no key, or its key holds an array, or a
/// column whose operators no statement can name, or one of a type the source does not order.
#[derive(Clone, Copy, Debug)]
enum Whole {
    Keyless,
    Arrayed,
    Unnamed,
    Unordered,
}

/// Each way a table is read: whole for each reason, by a key of one to three columns, and by a
/// cursor column, keyed and not.
const WAYS: [Way; 9] = [
    Way::Whole(Whole::Keyless),
    Way::Whole(Whole::Arrayed),
    Way::Whole(Whole::Unnamed),
    Way::Whole(Whole::Unordered),
    Way::Key(1),
    Way::Key(2),
    Way::Key(3),
    Way::Cursor { keyed: true },
    Way::Cursor { keyed: false },
];

/// A table `t` of `public` of the `integer` columns `c0` to `c3`, read the way `way` says, and the
/// parts a plan of it names: its whole, and a range of its key from `low` to `high`, where it is
/// read by its key; its cursor column's partition where it is read by that; else its whole.
fn read_as(way: Way, low: Option<String>, high: Option<String>) -> (Table, Vec<Part>) {
    let mut table = Table {
        columns: ["c0", "c1", "c2", "c3"].into_iter().map(column).collect(),
        ..table()
    };
    let keyed = |table: &mut Table, columns: usize| {
        table.key = (0..columns).collect();
        table.compared = vec![Ordering::of("pg_catalog"); columns];
    };
    let parts = match way {
        Way::Whole(why) => {
            match why {
                Whole::Keyless => {}
                Whole::Arrayed => {
                    keyed(&mut table, 1);
                    table.columns[0].0.array = true;
                }
                Whole::Unnamed => {
                    keyed(&mut table, 2);
                    table.compared.clear();
                }
                Whole::Unordered => {
                    keyed(&mut table, 1);
                    table.columns[0].0.tree.order = Order::Defined;
                }
            }
            vec![Part::Whole]
        }
        Way::Key(columns) => {
            keyed(&mut table, columns);
            vec![Part::Whole, Part::Range(Range { low, high })]
        }
        Way::Cursor { keyed: with_key } => {
            if with_key {
                keyed(&mut table, 1);
            }
            table.cursor = Some(CursorColumn {
                column: 3,
                ordering: Ordering::of("pg_catalog"),
            });
            vec![Part::Cursor]
        }
    };
    (table, parts)
}

/// Whether a read of a table read the way `way` says starts at `position`, as the guide says, or
/// what its refusal says of the table: any read starts at the start; one by its key past a key of
/// as many texts as its key has columns; one by its cursor column past a value; and none anywhere
/// else, which it says naming how the table is read and what it was asked to start past.
fn guided(way: Way, position: &Position) -> Result<(), String> {
    let past = match (way, position) {
        (_, Position::Start) | (Way::Cursor { .. }, Position::Value(_)) => return Ok(()),
        (Way::Key(columns), Position::Key(key)) if key.len() == columns => return Ok(()),
        (Way::Key(columns), Position::Key(key)) => {
            return Err(format!(
                "is read by its key of {columns} columns, and a read of it sends no cursor past \
                 a key of {}",
                key.len()
            ));
        }
        (_, Position::Key(_)) => "a key",
        (_, Position::Value(_)) => "a cursor value",
    };
    let how = match way {
        Way::Whole(_) => "whole, from its start,",
        Way::Key(_) => "by its key,",
        Way::Cursor { .. } => "by its cursor column,",
    };
    Err(format!(
        "is read {how} and a read of it sends no cursor past {past}"
    ))
}

proptest! {
    #![proptest_config(properties(256))]

    /// A position of each kind, of any texts, is written as its kind and its texts, as a stream's
    /// state holds it, and decodes from what is written back to itself.
    #[test]
    fn a_position_is_written_as_its_kind_and_texts_and_reads_back(
        key in prop::collection::vec(text(), 0..=4),
        value in text(),
    ) {
        for position in [Position::Start, Position::Key(key), Position::Value(value)] {
            let cursor = Cursor::encode(VERSION, &position).expect("a position within the limit");
            let stored: Value = serde_json::from_slice(cursor.bytes()).expect("JSON");
            prop_assert_eq!(stored, written(&position));
            let read_back = cursor.decode::<Position>(VERSION).expect("a position");
            prop_assert_eq!(read_back, position);
        }
    }

    /// A stored cursor of no position's shape is refused as no cursor a read sends, `Data` coded
    /// `cursor_invalid`, quoting none of what it holds.
    #[test]
    fn a_stored_cursor_of_no_position_s_shape_is_refused_quoting_none_of_it(
        bytes in another_shape(),
    ) {
        let cursor = Cursor::new(VERSION, &bytes).expect("a cursor within the limit");
        let Err(error) = cursor.decode::<Position>(VERSION) else {
            let shown = String::from_utf8_lossy(&bytes);
            return Err(TestCaseError::fail(format!("{shown:?} decodes as a position")));
        };
        prop_assert_eq!(error.kind(), ConnectorErrorKind::Data, "{}", error);
        prop_assert_eq!(error.code(), Some(CURSOR_INVALID), "{}", error);
        prop_assert!(!error.to_string().contains(HELD), "{}", error);
    }

    /// A read of a table of each way of reading it, of each part a plan of it names, starts at
    /// the start, at a key of each count of texts from none to five, and at a value, exactly
    /// where [`guided`] says, and is refused anywhere else as it says, `Data` coded
    /// `cursor_invalid`, quoting none of the position's texts.
    #[test]
    fn a_read_starts_where_the_guide_says_for_each_way_a_table_is_read(
        texts in prop::collection::vec(text(), 5),
        value in text(),
        low in prop::option::of(text()),
        high in prop::option::of(text()),
    ) {
        let mut positions = vec![Position::Start, Position::Value(value)];
        for count in 0..=texts.len() {
            positions.push(Position::Key(texts[..count].to_vec()));
        }
        for way in WAYS {
            let (table, parts) = read_as(way, low.clone(), high.clone());
            for part in &parts {
                for position in &positions {
                    match (position.starts(&table, part), guided(way, position)) {
                        (Ok(()), Ok(())) => {}
                        (Err(error), Err(said)) => {
                            prop_assert_eq!(error.kind(), ConnectorErrorKind::Data, "{}", error);
                            prop_assert_eq!(error.code(), Some(CURSOR_INVALID), "{}", error);
                            prop_assert_eq!(
                                error.to_string(),
                                format!("the table \"public\".\"t\" {said}")
                            );
                        }
                        (started, guided) => {
                            return Err(TestCaseError::fail(format!(
                                "{way:?}, {part:?}, {position:?}: started {started:?}, where the \
                                 guide says {guided:?}"
                            )));
                        }
                    }
                }
            }
        }
    }
}
