//! What the source reads, drawn: values of every type it reads, held to what Postgres says each
//! is, and the special values a read refuses, refused as the type table says (`values`); the
//! order a read by a cursor column reads in, resumed at every checkpoint, held to Postgres's own
//! (`ordered`); and names of schemas, tables and columns, read through every statement the source
//! builds and landed by the destination (`names`).
//!
//! Each property runs on a runtime of its own against one database, and fails with the smallest
//! case that fails it. Where its tables keep their names, it connects its sources once and empties
//! and fills its tables for each case, so a case costs reads and not connections; where it draws
//! the names, it connects once to each case's. It draws as many cases as `PROPTEST_CASES` names,
//! as nightly's properties name the server cases the package declares, or its own default where
//! it is unset; but a property whose case costs more than the night's hour holds at those cases
//! draws no more than its own limit, which it states with its reason and prints where it holds
//! the count down ([`capped`]).

mod names;
mod ordered;
mod values;

use std::fmt::Debug;

use connectors_testkit::Database;
use proptest::strategy::Strategy;
use proptest::test_runner::{Config, TestCaseError, TestError, TestRunner};
use tokio::runtime::Runtime;
use tokio_postgres::{Client, SimpleQueryMessage};

/// What sets a session as the source's are, which writes a value's text as the source writes it:
/// the same zone, styles, digits and bytes, and bare names reaching the system's catalog alone.
const SESSION: &str = "SET TimeZone TO 'UTC'; SET DateStyle TO 'ISO'; \
     SET IntervalStyle TO 'iso_8601'; SET extra_float_digits TO 3; SET bytea_output TO 'hex'; \
     SET search_path TO pg_catalog";

/// A runtime of two workers, which a property runs each case's reads on.
fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime")
}

/// The cases a property draws, as many as `PROPTEST_CASES` names or `default`, but no more than
/// `most`, the limit of the property `name`, held for `why`; where it holds the count down, it
/// says so on the test's error stream, which nightly's properties show.
#[expect(
    clippy::print_stderr,
    reason = "the night's log names a property's count where the property holds it down, as \
              CONTRIBUTING's properties budget asks"
)]
fn capped(default: u32, most: u32, name: &str, why: &str) -> u32 {
    let cases = nurt_testkit::cases(default);
    if cases <= most {
        return cases;
    }
    eprintln!("{name}: {most} cases, not the {cases} PROPTEST_CASES names: {why}");
    most
}

/// Runs `check` on `cases` cases of `strategy`, keeping no file of failures, and fails the test
/// with the smallest case that fails it.
fn property<S, F>(cases: u32, strategy: &S, check: F)
where
    S: Strategy,
    S::Value: Debug,
    F: Fn(S::Value) -> Result<(), TestCaseError>,
{
    let config = Config {
        cases,
        failure_persistence: None,
        ..Config::default()
    };
    if let Err(failed) = TestRunner::new(config).run(strategy, check) {
        let shown = match failed {
            TestError::Abort(why) => format!("aborted: {why}"),
            TestError::Fail(why, case) => format!("{why}\nminimal case: {case:#?}"),
        };
        panic!("{shown}");
    }
}

/// `text` as an SQL string literal: quoted, each quote doubled, as a session that keeps
/// `standard_conforming_strings` on reads it.
fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Runs `sql`, in `client`, a client of `database`; or fails the case with what the server said
/// where it refused it, as the testkit words it.
async fn executed(client: &Client, database: &Database, sql: &str) -> Result<(), TestCaseError> {
    client
        .batch_execute(sql)
        .await
        .map_err(|error| TestCaseError::fail(format!("{sql}: {}", database.said(&error))))
}

/// The text of each column of each row `sql` answers, in `client`, a client of `database`, a null
/// as none; or what the server said where it refused it, as the testkit words it.
async fn answered(
    client: &Client,
    database: &Database,
    sql: &str,
) -> Result<Vec<Vec<Option<String>>>, TestCaseError> {
    let messages = client
        .simple_query(sql)
        .await
        .map_err(|error| TestCaseError::fail(format!("{sql}: {}", database.said(&error))))?;
    let mut rows = Vec::new();
    for message in messages {
        if let SimpleQueryMessage::Row(row) = message {
            rows.push(
                (0..row.len())
                    .map(|at| row.get(at).map(str::to_owned))
                    .collect(),
            );
        }
    }
    Ok(rows)
}
