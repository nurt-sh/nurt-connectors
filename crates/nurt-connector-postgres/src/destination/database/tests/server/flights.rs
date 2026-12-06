//! Statements sent at once, in a flight: one round trip, run in the order asked, the first error in
//! that order ending the flight, and nothing of it sent where a value of it is refused.

use nurt_connector::ConnectorErrorKind;
use nurt_connector::sqlgen::SqlValue;
use tokio_postgres::error::SqlState;

use super::super::super::{Flight, Tx, run};
use super::kept::{Counted, counts, refused};
use super::statement;

/// The setting `nurt.order` set, and read back, in one flight of `tx`: what it read.
async fn set_and_read(tx: &Tx<'_>, value: &str) -> nurt_connector::Result<Vec<Vec<SqlValue>>> {
    let mut flight = Flight::default();
    flight.simple(
        format!("SELECT pg_catalog.set_config('nurt.order', '{value}', true)"),
        "setting",
    );
    let read = flight.query(statement(
        "SELECT pg_catalog.current_setting($1::pg_catalog.text)",
        vec![SqlValue::Text("nurt.order".to_owned())],
    ));
    let mut answers = flight.send(tx).await?;
    Ok(answers.rows(read))
}

#[tokio::test]
async fn a_flight_runs_its_statements_in_the_order_asked_in_one_trip() {
    let Some(mut counted) = Counted::new().await else {
        return;
    };
    let (read, asked) = counted
        .asked(async |tx| set_and_read(tx, "first").await)
        .await;
    assert_eq!(read.unwrap(), [[SqlValue::Text("first".to_owned())]]);
    assert_eq!(asked, counts(2, 2, 1), "the read prepared, then both sent");
    let (read, asked) = counted
        .asked(async |tx| set_and_read(tx, "second").await)
        .await;
    assert_eq!(read.unwrap(), [[SqlValue::Text("second".to_owned())]]);
    assert_eq!(asked, counts(1, 2, 0), "both sent at once");
}

/// More statements than `join_all` polls in order, of one text, which is prepared once.
#[tokio::test]
async fn a_long_flight_keeps_its_order() {
    let Some(mut counted) = Counted::new().await else {
        return;
    };
    let create = statement("CREATE TABLE ordered (n serial, v int8)", vec![]);
    counted
        .asked(async |tx| run(tx, &create).await)
        .await
        .0
        .unwrap();
    let values: Vec<i64> = (0..40).rev().collect();
    let inserting = async |tx: &Tx<'_>| {
        let mut flight = Flight::default();
        for value in &values {
            flight.run_kept(statement(
                "INSERT INTO ordered (v) VALUES ($1)",
                vec![SqlValue::Integer(*value)],
            ));
        }
        flight.send(tx).await.map(drop)
    };
    let (inserted, asked) = counted.asked(inserting).await;
    inserted.unwrap();
    assert_eq!(
        asked,
        counts(2, 40, 1),
        "one preparation, then every insert at once"
    );
    let read = statement("SELECT v FROM ordered ORDER BY n", vec![]);
    let (rows, _) = counted
        .asked(async |tx| super::super::super::query(tx, &read).await)
        .await;
    let inserted: Vec<Vec<SqlValue>> = values
        .iter()
        .map(|value| vec![SqlValue::Integer(*value)])
        .collect();
    assert_eq!(rows.unwrap(), inserted);
}

/// The statements after one the server refused meet the transaction it aborted: the flight ends
/// with the first refusal, as its statement's own answer tells it.
#[tokio::test]
async fn a_flight_ends_with_its_first_refusal() {
    let Some(mut counted) = Counted::new().await else {
        return;
    };
    let failing = async |tx: &Tx<'_>| {
        let mut flight = Flight::default();
        flight.run_kept(statement("SELECT $1::int8", vec![SqlValue::Integer(1)]));
        flight.answered_kept(
            statement("LOCK TABLE missing IN ROW EXCLUSIVE MODE", vec![]),
            SqlState::UNDEFINED_TABLE,
            |refused| refused.with_code("table_unowned"),
        );
        flight.query(statement("SELECT $1::int8", vec![SqlValue::Integer(2)]));
        flight.simple("SELECT 1".to_owned(), "selecting");
        flight.send(tx).await.map(drop)
    };
    let (failed, asked) = counted.asked(failing).await;
    let error = refused(failed);
    assert_eq!(error.code(), Some("table_unowned"), "{error}");
    assert_eq!(asked.statements, 4, "every statement was sent");
    // The kept statements after the refusal are kept still: their aborted runs told nothing.
    assert_eq!(counted.kept.count(), 1);
}

/// Every value of a flight is bound before any of its statements is sent.
#[tokio::test]
async fn a_value_a_flight_refuses_sends_none_of_it() {
    let Some(mut counted) = Counted::new().await else {
        return;
    };
    let refusing = async |tx: &Tx<'_>| {
        let mut flight = Flight::default();
        flight.run_kept(statement("SELECT $1::int8", vec![SqlValue::Integer(1)]));
        flight.run(statement("SELECT $1::int8 + 1", vec![SqlValue::Integer(2)]));
        flight.run_kept(statement(
            "SELECT $1::int2",
            vec![SqlValue::Integer(70_000)],
        ));
        flight.send(tx).await.map(drop)
    };
    let (failed, asked) = counted.asked(refusing).await;
    let error = refused(failed);
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert_eq!(asked, counts(1, 0, 3), "prepared, and run not at all");
    // The statement whose value was refused is let go, and the statement bound before it is kept.
    assert_eq!(counted.kept.count(), 1);
}
