//! Statements kept prepared on their connection, through a proxy that counts what is sent: run by
//! name once prepared, kept through an aborted transaction, and let go where what they were
//! prepared against has changed.

use connectors_testkit::{Counts, Database, Postgres as Server, Proxy};
use nurt_connector::sqlgen::SqlValue;
use nurt_connector::{ConnectorError, ConnectorErrorKind};
use tokio_postgres::Client;
use tokio_postgres::error::SqlState;

use super::super::super::{Flight, Tx, query, run, run_kept};
use super::statement;
use crate::connect::Statements;
use crate::connect::tests::server as connect_server;

/// A database of its own, reached through a proxy that counts what its connection sends, and that
/// connection.
pub(super) struct Counted {
    pub(super) database: Database,
    pub(super) proxy: Proxy,
    pub(super) client: Client,
    pub(super) kept: Statements,
}

impl Counted {
    pub(super) async fn new() -> Option<Self> {
        let database = Server::shared().await?.database().await;
        let proxy = Proxy::before(&database).await;
        let client = connect_server::connected_plainly(&proxy.database()).await;
        Some(Self {
            database,
            proxy,
            client,
            kept: Statements::default(),
        })
    }

    /// Runs `sql`, as its superuser, on a connection of its own.
    pub(super) async fn admin(&self, sql: &str) {
        self.database
            .admin()
            .await
            .batch_execute(sql)
            .await
            .expect("the statement runs");
    }

    /// What `asking` returns, in a transaction of its own that is committed where it succeeds,
    /// and what was asked of the server for it, beyond starting and ending the transaction.
    pub(super) async fn asked<T>(
        &mut self,
        asking: impl AsyncFnOnce(&Tx<'_>) -> nurt_connector::Result<T>,
    ) -> (nurt_connector::Result<T>, Counts) {
        let tx = Tx::new(
            self.client.transaction().await.expect("a transaction"),
            &self.kept,
        );
        let before = self.proxy.counts();
        let answer = asking(&tx).await;
        let counted = self.proxy.counts().since(before);
        if answer.is_ok() {
            tx.commit().await.expect("the transaction commits");
        }
        (answer, counted)
    }
}

/// The counts of `trips` round trips, `statements` statements run and `parses` prepared.
pub(super) const fn counts(trips: u64, statements: u64, parses: u64) -> Counts {
    Counts {
        trips,
        statements,
        parses,
    }
}

/// The error `answer` is, which it must be.
pub(super) fn refused<T: std::fmt::Debug>(answer: nurt_connector::Result<T>) -> ConnectorError {
    answer.expect_err("the statement is refused")
}

#[tokio::test]
async fn a_kept_statement_is_prepared_once_and_run_by_name_after() {
    let Some(mut counted) = Counted::new().await else {
        return;
    };
    let read = statement("SELECT $1::int8", vec![SqlValue::Integer(7)]);
    let (rows, asked) = counted.asked(async |tx| query(tx, &read).await).await;
    assert_eq!(rows.unwrap(), [[SqlValue::Integer(7)]]);
    assert_eq!(asked, counts(2, 1, 1), "a first use prepares it");
    for _ in 0..2 {
        let (rows, asked) = counted.asked(async |tx| query(tx, &read).await).await;
        assert_eq!(rows.unwrap(), [[SqlValue::Integer(7)]]);
        assert_eq!(asked, counts(1, 1, 0), "a later use runs it by name");
    }
    // A statement prepared for its one use is prepared at each.
    let once = statement("SELECT $1::int8 + 1", vec![SqlValue::Integer(7)]);
    for _ in 0..2 {
        let (changed, asked) = counted.asked(async |tx| run(tx, &once).await).await;
        assert_eq!(changed.unwrap(), 1);
        assert_eq!(asked, counts(2, 1, 1));
    }
    assert_eq!(counted.kept.count(), 1);
}

/// Postgres keeps a statement prepared through the protocol whatever becomes of the transaction it
/// was prepared or run in.
#[tokio::test]
async fn a_kept_statement_outlives_a_transaction_an_error_aborted() {
    let Some(mut counted) = Counted::new().await else {
        return;
    };
    let read = statement("SELECT $1::int8", vec![SqlValue::Integer(7)]);
    let failing = statement("SELECT 1 / $1::int8", vec![SqlValue::Integer(0)]);
    let (aborted, _) = counted
        .asked(async |tx| {
            query(tx, &read).await?;
            run(tx, &failing).await
        })
        .await;
    assert_eq!(refused(aborted).code(), Some("value_refused"));
    let (rows, asked) = counted.asked(async |tx| query(tx, &read).await).await;
    assert_eq!(rows.unwrap(), [[SqlValue::Integer(7)]]);
    assert_eq!(asked, counts(1, 1, 0), "the statement is run by name");
}

/// A value its kept statement's types refuse is refused as it would be by a statement prepared
/// now, before anything is run: the statement is prepared again first, since the types it holds
/// may be those of a column changed since.
#[tokio::test]
async fn a_value_a_kept_statement_refuses_is_refused_before_it_is_sent() {
    let Some(mut counted) = Counted::new().await else {
        return;
    };
    let small = |value| statement("SELECT $1::int2", vec![SqlValue::Integer(value)]);
    let (rows, _) = counted.asked(async |tx| query(tx, &small(1)).await).await;
    assert_eq!(rows.unwrap(), [[SqlValue::Integer(1)]]);
    let (rows, asked) = counted
        .asked(async |tx| query(tx, &small(70_000)).await)
        .await;
    let error = refused(rows);
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert!(!error.to_string().contains("70000"), "{error}");
    assert_eq!(asked, counts(1, 0, 1), "prepared again, and run not at all");
    assert_eq!(counted.kept.count(), 0);
}

/// A kept statement whose column was narrowed since it was prepared is stale, never a refused value.
///
/// A statement kept prepared binds only the connector's own values, which fit the types it was
/// prepared for: where the server refuses one as data, the column it goes into was narrowed since,
/// as an operator might alter a column of the destination's catalog. A new attempt prepares the
/// statement again, and the value is then refused before anything is sent, never taken for a
/// value of the data's.
#[tokio::test]
async fn a_kept_statement_whose_column_was_narrowed_is_stale_then_refused_before_it_is_sent() {
    let Some(mut counted) = Counted::new().await else {
        return;
    };
    counted
        .asked(async |tx| run(tx, &statement("CREATE TABLE fenced (n int8)", vec![])).await)
        .await
        .0
        .unwrap();
    counted
        .asked(async |tx| run(tx, &statement("INSERT INTO fenced VALUES (1)", vec![])).await)
        .await
        .0
        .unwrap();
    let set = |value| statement("UPDATE fenced SET n = $1", vec![SqlValue::Integer(value)]);
    let (changed, _) = counted.asked(async |tx| run_kept(tx, &set(2)).await).await;
    assert_eq!(changed.unwrap(), 1);
    counted
        .admin("ALTER TABLE fenced ALTER COLUMN n TYPE int2")
        .await;
    let (stale, asked) = counted
        .asked(async |tx| run_kept(tx, &set(40_000)).await)
        .await;
    let error = refused(stale);
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("statement_stale"), "{error}");
    assert!(error.to_string().contains("22003"), "{error}");
    assert!(!error.to_string().contains("40000"), "{error}");
    assert_eq!(asked, counts(1, 1, 0), "the kept statement was run by name");
    assert_eq!(counted.kept.count(), 0, "every kept statement is let go");
    let (narrow, asked) = counted
        .asked(async |tx| run_kept(tx, &set(40_000)).await)
        .await;
    let error = refused(narrow);
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert!(error.to_string().contains("int2"), "{error}");
    assert_eq!(asked, counts(1, 0, 1), "prepared again, and run not at all");
    let (changed, _) = counted.asked(async |tx| run_kept(tx, &set(3)).await).await;
    assert_eq!(changed.unwrap(), 1);
}

/// A kept query whose rows' types changed since it was prepared is refused by the server as a
/// cached plan that must not change its result type: stale, and read as the column is once
/// prepared again.
#[tokio::test]
async fn a_kept_query_whose_rows_changed_type_is_stale_then_read_as_they_are() {
    let Some(mut counted) = Counted::new().await else {
        return;
    };
    let setup = statement("CREATE TABLE owned (name text, pipeline text)", vec![]);
    counted
        .asked(async |tx| run(tx, &setup).await)
        .await
        .0
        .unwrap();
    let fill = statement("INSERT INTO owned VALUES ('t', 'p')", vec![]);
    counted
        .asked(async |tx| run(tx, &fill).await)
        .await
        .0
        .unwrap();
    let owner = statement(
        "SELECT pipeline FROM owned WHERE name = $1",
        vec![SqlValue::Text("t".to_owned())],
    );
    let (rows, _) = counted.asked(async |tx| query(tx, &owner).await).await;
    assert_eq!(rows.unwrap(), [[SqlValue::Text("p".to_owned())]]);
    counted
        .admin("ALTER TABLE owned ALTER COLUMN pipeline TYPE varchar(40)")
        .await;
    let (stale, _) = counted.asked(async |tx| query(tx, &owner).await).await;
    let error = refused(stale);
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("statement_stale"), "{error}");
    assert!(error.to_string().contains("0A000"), "{error}");
    let (rows, asked) = counted.asked(async |tx| query(tx, &owner).await).await;
    assert_eq!(rows.unwrap(), [[SqlValue::Text("p".to_owned())]]);
    assert_eq!(asked, counts(2, 1, 1), "prepared again");
}

/// Takes the lock of `locked` as a flush takes its staging table's, a table that is gone refused
/// as unowned.
async fn lock(tx: &Tx<'_>) -> nurt_connector::Result<()> {
    let lock = statement("LOCK TABLE locked IN ROW EXCLUSIVE MODE", vec![]);
    let gone = |refused: ConnectorError| refused.with_code("table_unowned");
    let mut locking = Flight::default();
    locking.answered_kept(lock, SqlState::UNDEFINED_TABLE, gone);
    locking.send(tx).await.map(drop)
}

/// A kept `LOCK` names its table as the text says at each run: one dropped and made again is the
/// new one, and one dropped is refused as missing, which its answer takes.
#[tokio::test]
async fn a_kept_lock_finds_its_table_by_name_at_each_run() {
    let Some(mut counted) = Counted::new().await else {
        return;
    };
    let create = statement("CREATE TABLE locked (n int8)", vec![]);
    counted
        .asked(async |tx| run(tx, &create).await)
        .await
        .0
        .unwrap();
    counted.asked(async |tx| lock(tx).await).await.0.unwrap();
    let user = counted.database.user.clone();
    counted
        .admin(&format!(
            "DROP TABLE locked; CREATE TABLE locked (n int8); ALTER TABLE locked OWNER TO \"{user}\""
        ))
        .await;
    let (relocked, asked) = counted.asked(async |tx| lock(tx).await).await;
    relocked.unwrap();
    assert_eq!(asked, counts(1, 1, 0), "run by name");
    counted.admin("DROP TABLE locked").await;
    let (missing, _) = counted.asked(async |tx| lock(tx).await).await;
    assert_eq!(refused(missing).code(), Some("table_unowned"));
    assert_eq!(counted.kept.count(), 0, "a refused statement is let go");
}

/// A kept statement that reads its table through the destination's own columns is not stale for
/// a change of a column it does not read.
#[tokio::test]
async fn a_kept_statement_is_not_stale_for_a_column_it_does_not_read() {
    let Some(mut counted) = Counted::new().await else {
        return;
    };
    let create = statement("CREATE TABLE wide (n int8, m int4)", vec![]);
    counted
        .asked(async |tx| run(tx, &create).await)
        .await
        .0
        .unwrap();
    let read = statement(
        "SELECT n FROM wide WHERE n = $1",
        vec![SqlValue::Integer(1)],
    );
    counted
        .asked(async |tx| query(tx, &read).await)
        .await
        .0
        .unwrap();
    counted
        .admin("ALTER TABLE wide ALTER COLUMN m TYPE int8")
        .await;
    let (rows, asked) = counted.asked(async |tx| query(tx, &read).await).await;
    assert!(rows.unwrap().is_empty());
    assert_eq!(asked, counts(1, 1, 0), "run by name");
}
