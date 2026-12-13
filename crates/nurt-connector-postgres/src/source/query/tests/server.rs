//! The text of an array a read binds, against a server, the testkit's, which this skips where none
//! can run: Postgres reads it back as the texts it was written of, and refuses a NUL as a value.

use connectors_testkit::Postgres;
use nurt_connector::ConnectorErrorKind;
use nurt_connector::codes::VALUE_REFUSED;
use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::TestRunner;
use tokio::runtime::Runtime;
use tokio_postgres::{Error, Row};

use super::super::{Text, array};
use crate::connect::source_failed;
use crate::source::ranges::tests::server::session;
use crate::tests::properties;

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime")
}

/// A text of an array: most often of what the text of an array escapes or reads apart, `"`, `\`,
/// braces, a comma and white space, or a word an array reads as a null where it is bare; else any
/// characters, with `a` in place of a NUL.
fn element() -> impl Strategy<Value = String> {
    let character = prop_oneof![
        3 => prop::sample::select(vec!['"', '\\', '{', '}', ',', ' ', '\t', '\n', 'a']),
        1 => any::<char>().prop_map(|character| if character == '\0' { 'a' } else { character }),
    ];
    let words = vec!["", "NULL", "null", " NULL ", "{}", "\"\"", "\\"];
    prop_oneof![
        1 => prop::sample::select(words).prop_map(ToOwned::to_owned),
        6 => prop::collection::vec(character, 0..12)
            .prop_map(|characters| characters.into_iter().collect()),
    ]
}

/// Postgres reads the text of an array a read binds as the texts it was written of, quotes,
/// backslashes, braces and the word `NULL` among them; and refuses the texts with a NUL put in
/// one of them, which no text of Postgres's holds, as a value, `Data` coded `value_refused`.
///
/// Each case binds its texts, none holding a NUL, and then the same texts, or one empty text
/// where they are none, with a NUL put in the text and at the place it draws.
#[test]
fn postgres_reads_the_text_of_an_array_as_the_texts_it_was_written_of() {
    let runtime = runtime();
    let Some(postgres) = runtime.block_on(Postgres::shared()) else {
        return;
    };
    let database = runtime.block_on(postgres.database());
    let client = runtime.block_on(session(&database));
    let read = |texts: &[String]| -> (String, Result<Row, Error>) {
        let written: Vec<&str> = texts.iter().map(String::as_str).collect();
        let bound = array(&written);
        let row =
            runtime.block_on(client.query_one("SELECT $1::pg_catalog.text[]", &[&Text(&bound)]));
        (bound, row)
    };
    let drawn = (
        prop::collection::vec(element(), 0..8),
        any::<(Index, Index)>(),
    );
    TestRunner::new(properties(256))
        .run(&drawn, |(texts, (which, place))| {
            let (bound, row) = read(&texts);
            let row = row.map_err(|error| TestCaseError::fail(format!("{bound}: {error}")))?;
            let back: Vec<String> = row
                .try_get(0)
                .map_err(|error| TestCaseError::fail(format!("{bound}: {error}")))?;
            prop_assert_eq!(&back, &texts, "{}", bound);
            let mut held = if texts.is_empty() {
                vec![String::new()]
            } else {
                texts
            };
            let which = which.index(held.len());
            let text = &mut held[which];
            let places: Vec<usize> = text
                .char_indices()
                .map(|(at, _)| at)
                .chain([text.len()])
                .collect();
            text.insert(places[place.index(places.len())], '\0');
            let (bound, row) = read(&held);
            let Err(error) = row.map_err(source_failed("reading the texts")) else {
                return Err(TestCaseError::fail(format!("{bound:?}: a NUL was read")));
            };
            prop_assert_eq!(error.kind(), ConnectorErrorKind::Data, "{}", error);
            prop_assert_eq!(error.code(), Some(VALUE_REFUSED), "{}", error);
            Ok(())
        })
        .unwrap_or_else(|failure| panic!("{failure}"));
}
