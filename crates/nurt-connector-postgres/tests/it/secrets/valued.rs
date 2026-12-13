//! The values of rows the scan plants where a refusal could say them.
//!
//! - A value of a row's column, other than its key's and its cursor's, [`ROW_VALUE`], beside a
//!   value the destination's server refuses, as a constraint of its table refuses a row, and
//!   beside a value the source refuses, an infinite date: no error, report, event, trace or log of
//!   any boundary may hold it, in any form the engine's scan looks for, so the scan watches for it
//!   as it watches for a secret, in process and spawned.
//! - A key and a range's bound a stream's state holds, [`STORED`], which the source refuses as no
//!   read's or plan's: a key its column's type does not read and one outside its range,
//!   `cursor_invalid`, and a range of the key no plan names, `partition_invalid`. Each is a call
//!   of the source's own, in process. Each refusal, its error as `Display` and `Debug` down its
//!   causes, and its hint, is held to holding none of it, as the guide says a refusal of a stored
//!   one quotes none; what is traced and logged beside it is held to the secrets and the row's
//!   value alone, not to the stored key.
//!
//! That is the guide's line, not a gap in the scan: the guide says the stream's state holds keys
//! and bounds, and so do the engine's events and reports and the logs that name a partition or a
//! cursor. A read binds the key it resumes past, and a plan the bounds it ranks, as parameters of
//! their statements, and the driver logs a statement's parameters at its debug level: such a log
//! names a key as the guide says the logs may, so the scan does not hold the logs to its absence.

use std::fmt::Write as _;

use connectors_testkit::Database;
use nurt::{Connector, Host, Pipeline, PipelineBuilder, Retry, RunStatus, Side, Stream, WriteMode};
use nurt_connector::testing::Drain;
use nurt_connector::{
    ConnectContext, ConnectorError, Cursor, Partition, PartitionId, PartitionState, ReadRequest,
    Source, StreamName, StreamState, source_factory,
};
use nurt_connector_postgres::PostgresSource;
use nurt_testkit::secrets::leaks;
use serde_json::{Value, json};

use super::planted::{Plant, Planted, own};
use super::{ID, PIPELINE, SOURCED, Said, ran, reading, run_texts, sink, sourced};

/// A value of a row's column, other than its key's or its cursor's, of text found nowhere else.
pub(super) const ROW_VALUE: &str = "canary-row-value-7f3e";

/// A key and a range's bound a stream's state holds, of text found nowhere else.
const STORED: &str = "canary-stored-key-9c1d";

/// The most bytes a note the destination's table takes may have, by a constraint of its own the
/// scan adds once the destination made it.
const NOTE_BYTES: usize = 64;

/// Makes, in [`SOURCED`], which the role may use and read, the tables the scan plants row values
/// in: for each of `placements`, `refused_<n>`, of one row of a short note, and `special_<n>`,
/// whose one row holds [`ROW_VALUE`] beside an infinite date; and `keyed`, keyed by a `bigint`,
/// and `texted`, keyed by a `text`, of one row each.
async fn made(planted: &Planted, database: &Database, placements: usize) {
    let mut sql = String::new();
    for placed in 0..placements {
        write!(
            sql,
            "CREATE TABLE \"{SOURCED}\".refused_{placed} \
                 (n bigint PRIMARY KEY, note text NOT NULL); \
             INSERT INTO \"{SOURCED}\".refused_{placed} VALUES (1, 'short'); \
             CREATE TABLE \"{SOURCED}\".special_{placed} \
                 (n bigint PRIMARY KEY, note text NOT NULL, at date NOT NULL); \
             INSERT INTO \"{SOURCED}\".special_{placed} VALUES (1, '{ROW_VALUE}', 'infinity'); "
        )
        .expect("a string takes what is written");
    }
    write!(
        sql,
        "CREATE TABLE \"{SOURCED}\".keyed (k bigint PRIMARY KEY, note text NOT NULL); \
         INSERT INTO \"{SOURCED}\".keyed VALUES (1, 'one'); \
         CREATE TABLE \"{SOURCED}\".texted (k text PRIMARY KEY, note text NOT NULL); \
         INSERT INTO \"{SOURCED}\".texted VALUES ('b', 'one'); \
         GRANT SELECT ON ALL TABLES IN SCHEMA \"{SOURCED}\" TO \"{}\"",
        planted.user
    )
    .expect("a string takes what is written");
    own(database, &sql).await;
}

/// A run, configured as `plant` says, of [`SOURCED`]'s `table` appended by the destination to the
/// table it makes of it, once.
fn landing(planted: &Planted, plant: Plant, table: &str) -> PipelineBuilder {
    let mut config = planted.by_dsn("dsn", plant);
    config["schemas"] = json!([SOURCED]);
    let source = Side::new(Connector::new(ID)).config(config);
    let destination = Side::new(Connector::new(ID)).config(planted.by_dsn("dsn", plant));
    Pipeline::builder(PIPELINE, source, destination)
        .stream(Stream::new(format!("{SOURCED}.{table}")).write(WriteMode::Append))
        .retry(Retry::new().max_attempts(1))
}

/// A row whose note holds [`ROW_VALUE`], which the destination's server refuses, `value_refused`:
/// a first run lands `refused_<placed>`'s short row, and makes the destination's table, which then
/// takes a constraint of the scan's on its notes' length, and the row beside it; the second run
/// reads both, and its commit is refused.
async fn refused_value(
    (planted, database): (&Planted, &Database),
    (placed, (named, host)): (usize, &(&str, Host)),
    plant: Plant,
) -> Said {
    let table = format!("refused_{placed}");
    let (first, _) = ran(host, landing(planted, plant, &table), |_| {}).await;
    assert_eq!(first.status(), RunStatus::Succeeded, "{:?}", first.error);
    own(
        database,
        &format!(
            "ALTER TABLE public.\"{SOURCED}__{table}\" \
                 ADD CONSTRAINT short CHECK (octet_length(note) <= {NOTE_BYTES}); \
             INSERT INTO \"{SOURCED}\".{table} \
                 VALUES (2, '{ROW_VALUE}' || repeat('-', {NOTE_BYTES}))"
        ),
    )
    .await;
    let running = ran(host, landing(planted, plant, &table), |_| {});
    let ((outcome, told), heard) = sink::hearing(running).await;
    let boundary = format!("a row's value the destination's server refuses, {named}, {plant:?}");
    assert_eq!(outcome.status(), RunStatus::Failed, "{boundary}");
    let error = outcome.error.as_ref().expect("a failed run has an error");
    let code = error.connector_code();
    assert_eq!(code, Some("value_refused"), "{boundary}: {error}");
    let said = Said {
        boundary,
        texts: run_texts(&outcome, &told),
        heard,
    };
    // The scan reads the refusal, which names the constraint the row broke.
    let read = said.at("error").contains("short");
    assert!(read, "{}: the scan reads no error", said.boundary);
    said
}

/// A row whose note holds [`ROW_VALUE`] beside an infinite date, which the source refuses,
/// `value_unrepresentable`, naming the date's column and the row's key.
async fn special_value(
    planted: &Planted,
    (placed, (named, host)): (usize, &(&str, Host)),
    plant: Plant,
) -> Said {
    let read = reading(sourced(planted, plant), &format!("special_{placed}"));
    let ((outcome, told), heard) = sink::hearing(ran(host, read, |_| {})).await;
    let boundary = format!("a row the source refuses a value of, {named}, {plant:?}");
    assert_eq!(outcome.status(), RunStatus::Failed, "{boundary}");
    let error = outcome.error.as_ref().expect("a failed run has an error");
    let code = error.connector_code();
    assert_eq!(code, Some("value_unrepresentable"), "{boundary}: {error}");
    let said = Said {
        boundary,
        texts: run_texts(&outcome, &told),
        heard,
    };
    // The scan reads the refusal, which names the date's column.
    let read = said.at("error").contains("\"at\"");
    assert!(read, "{}: the scan reads no error", said.boundary);
    said
}

/// Each refusal of a row's value, in each placement of `hosts`, each placed as a plant of its own:
/// the destination's server's, and the source's.
pub(super) async fn row_values(
    planted: &Planted,
    database: &Database,
    hosts: &[(&str, Host)],
) -> Vec<Said> {
    made(planted, database, hosts.len()).await;
    let mut said = Vec::new();
    let plants = [Plant::Referenced, Plant::WrittenOut];
    for (placed, (host, plant)) in hosts.iter().zip(plants).enumerate() {
        said.push(refused_value((planted, database), (placed, host), plant).await);
        said.push(special_value(planted, (placed, host), plant).await);
    }
    said
}

/// Every text `error`, a connector's own, holds: its own and each cause's, as `Display` and
/// `Debug`, its own `Debug` in the alternate form, and its hint.
fn connector_texts(error: &ConnectorError) -> Vec<(&'static str, String)> {
    let mut chain = format!("{error} {error:?} {error:#?}");
    if let Some(hint) = error.hint() {
        write!(chain, " {hint}").expect("a string takes what is written");
    }
    let mut cause = std::error::Error::source(error);
    while let Some(error) = cause {
        write!(chain, " {error} {error:?}").expect("a string takes what is written");
        cause = error.source();
    }
    vec![("error", chain)]
}

/// The stream of [`SOURCED`]'s `table`.
fn stream(table: &str) -> StreamName {
    StreamName::with_namespace(SOURCED, table).expect("a stream name")
}

/// The tag of the ordering the ids of [`SOURCED`]'s `table` carry, from a plan of it from empty
/// state, which names it whole: a table this small is not split.
async fn tag(source: &dyn Source, table: &str) -> String {
    let plan = source.plan(&stream(table), &StreamState::default()).await;
    let partitions = plan.expect("a plan").partitions;
    let whole = partitions[0].id().as_str();
    let tag = whole.strip_prefix("whole:");
    tag.unwrap_or_else(|| panic!("a table read by its key is planned whole:<tag>: {whole}"))
        .to_owned()
}

/// A read of [`SOURCED`]'s `table`'s partition `id` from `cursor`, which the source refuses as
/// `code` before it sends anything, as no read of the partition sends that cursor: what was said.
async fn refused_read(
    source: &dyn Source,
    boundary: &str,
    (table, id, cursor): (&str, &str, Value),
    code: &str,
) -> Said {
    let request = ReadRequest::new(
        stream(table),
        Partition::new(PartitionId::parse(id).expect("a partition id")),
        Some(Cursor::encode(1, &cursor).expect("a cursor")),
    );
    let (drained, heard) = sink::hearing(Drain::new(request).run(source)).await;
    let error = drained.refused();
    let boundary = format!("{boundary}, in process");
    assert_eq!(error.code(), Some(code), "{boundary}: {error}");
    Said {
        boundary,
        texts: connector_texts(&error),
        heard,
    }
}

/// Each refusal the source makes of a key or a range's bound a stream's state holds, holding
/// [`STORED`]: a key its column's type does not read, one outside its range, and a range of the
/// key no plan names, the source configured as the scan's other boundaries are, its values written
/// out.
pub(super) async fn stored(planted: &Planted) -> Vec<Said> {
    let mut config = planted.by_dsn("dsn", Plant::WrittenOut);
    config["schemas"] = json!([SOURCED]);
    let factory = source_factory::<PostgresSource>();
    let (source, heard) = sink::hearing(factory.connect(config, ConnectContext::new())).await;
    let source = source.unwrap_or_else(|error| panic!("the source connects: {error}"));
    let mut said = vec![Said {
        boundary: "the source connected, in process".to_owned(),
        texts: Vec::new(),
        heard,
    }];
    let keyed = format!("whole:{}", tag(&*source, "keyed").await);
    let unread = json!({ "key": [STORED] });
    let boundary = "a stored key its column's type does not read";
    let read = ("keyed", keyed.as_str(), unread);
    said.push(refused_read(&*source, boundary, read, "cursor_invalid").await);
    let texted = tag(&*source, "texted").await;
    let range = format!("r:{texted}:a:m");
    let outside = json!({ "key": [format!("z{STORED}")] });
    let boundary = "a stored key outside its range";
    let read = ("texted", range.as_str(), outside);
    said.push(refused_read(&*source, boundary, read, "cursor_invalid").await);
    // A range of another ordering's tag, whose bound holds the canary.
    let id = PartitionId::parse(format!("r:0000000000000000:{STORED}:")).expect("an id");
    let state = StreamState {
        partitions: [(id, PartitionState::Done)].into_iter().collect(),
        ..StreamState::default()
    };
    let (plan, heard) = sink::hearing(source.plan(&stream("texted"), &state)).await;
    let boundary = "a stored range of the key no plan names, in process".to_owned();
    let Err(error) = plan else {
        panic!("{boundary}: the state is planned");
    };
    assert_eq!(
        error.code(),
        Some("partition_invalid"),
        "{boundary}: {error}"
    );
    said.push(Said {
        boundary,
        texts: connector_texts(&error),
        heard,
    });
    said
}

/// Each text of `said` that holds [`STORED`], in any form the engine's scan looks for.
pub(super) fn quoted(said: &[Said]) -> Vec<String> {
    let mut quoted = Vec::new();
    for said in said {
        for (place, text) in &said.texts {
            let found = leaks(text, [STORED]);
            if !found.is_empty() {
                let boundary = &said.boundary;
                quoted.push(format!(
                    "{boundary}, {place}: the stored key as {found:?}: {text}"
                ));
            }
        }
    }
    quoted
}
