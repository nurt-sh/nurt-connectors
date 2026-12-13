//! The text of an array a read binds, against a server, the testkit's, which this skips where none
//! can run: Postgres reads it back as the texts it was written of, and refuses a NUL as a value.

use std::cell::Cell;

use connectors_testkit::Postgres;
use nurt_connector::ConnectorErrorKind;
use nurt_connector::codes::VALUE_REFUSED;
use proptest::prelude::*;
use proptest::sample::Index;
use proptest::test_runner::{TestCaseError, TestRunner};
use tokio::runtime::Runtime;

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
/// characters but a NUL.
fn element() -> impl Strategy<Value = String> {
    let character = prop_oneof![
        3 => prop::sample::select(vec!['"', '\\', '{', '}', ',', ' ', '\t', '\n', 'a']),
        1 => any::<char>().prop_filter("a NUL", |character| *character != '\0'),
    ];
    let words = vec!["", "NULL", "null", " NULL ", "{}", "\"\"", "\\"];
    prop_oneof![
        1 => prop::sample::select(words).prop_map(ToOwned::to_owned),
        6 => prop::collection::vec(character, 0..12)
            .prop_map(|characters| characters.into_iter().collect()),
    ]
}

/// Texts a case binds, and, in a case of four, the text and the place in it a NUL goes at.
fn texts() -> impl Strategy<Value = (Vec<String>, Option<(Index, Index)>)> {
    (
        prop::collection::vec(element(), 0..8),
        prop::option::weighted(0.25, any::<(Index, Index)>()),
    )
}

/// Postgres reads the text of an array a read binds as the texts it was written of, quotes,
/// backslashes, braces and the word `NULL` among them; a text that holds a NUL, which no text of
/// Postgres's holds, is refused as a value, `Data` coded `value_refused`.
#[test]
fn postgres_reads_the_text_of_an_array_as_the_texts_it_was_written_of() {
    let runtime = runtime();
    let Some(postgres) = runtime.block_on(Postgres::shared()) else {
        return;
    };
    let database = runtime.block_on(postgres.database());
    let client = runtime.block_on(session(&database));
    let config = properties(256);
    let cases = config.cases;
    let refused = Cell::new(0_u32);
    TestRunner::new(config)
        .run(&texts(), |(mut texts, nul)| {
            if let Some((which, place)) = nul.filter(|_| !texts.is_empty()) {
                let which = which.index(texts.len());
                let text = &mut texts[which];
                let places: Vec<usize> = text
                    .char_indices()
                    .map(|(at, _)| at)
                    .chain([text.len()])
                    .collect();
                text.insert(places[place.index(places.len())], '\0');
            }
            let written: Vec<&str> = texts.iter().map(String::as_str).collect();
            let bound = array(&written);
            let read = runtime
                .block_on(client.query_one("SELECT $1::pg_catalog.text[]", &[&Text(&bound)]));
            if texts.iter().any(|text| text.contains('\0')) {
                refused.set(refused.get() + 1);
                let Err(error) = read.map_err(source_failed("reading the texts")) else {
                    return Err(TestCaseError::fail("a NUL was read"));
                };
                prop_assert_eq!(error.kind(), ConnectorErrorKind::Data, "{}", error);
                prop_assert_eq!(error.code(), Some(VALUE_REFUSED), "{}", error);
                return Ok(());
            }
            let row = read.map_err(|error| TestCaseError::fail(format!("{bound}: {error}")))?;
            let back: Vec<String> = row
                .try_get(0)
                .map_err(|error| TestCaseError::fail(format!("{bound}: {error}")))?;
            prop_assert_eq!(back, texts, "{}", bound);
            Ok(())
        })
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(
        refused.get() > 0 && refused.get() < cases,
        "{} of {cases} cases held a NUL",
        refused.get()
    );
}
