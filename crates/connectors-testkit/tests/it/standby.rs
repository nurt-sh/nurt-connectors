//! A primary and a streaming standby: what the standby holds and refuses, and what a promotion
//! leaves of either.

use std::time::{Duration, Instant};

use connectors_testkit::{Database, Proxy, StandbyPair};
use tokio_postgres::error::SqlState;

/// The rows of `kept`, read on `database`'s server.
async fn kept(database: &Database) -> Vec<i32> {
    let admin = database.admin().await;
    let rows = admin.query("SELECT n FROM kept ORDER BY n", &[]).await;
    let rows = rows.unwrap_or_else(|error| panic!("{}", database.said(&error)));
    rows.iter().map(|row| row.get(0)).collect()
}

#[tokio::test]
async fn a_standby_holds_what_its_primary_commits_and_takes_no_write() {
    let Some(pair) = StandbyPair::started().await else {
        return;
    };
    let database = pair.primary().database().await;
    database
        .execute("CREATE TABLE kept (n integer); INSERT INTO kept VALUES (1), (2)")
        .await;
    pair.caught_up().await;
    let standby = pair.on_standby(&database);
    assert_eq!(kept(&standby).await, [1, 2], "replayed on the standby");
    let refused = standby
        .admin()
        .await
        .batch_execute("INSERT INTO kept VALUES (3)")
        .await
        .expect_err("a standby takes no write");
    assert_eq!(refused.code(), Some(&SqlState::READ_ONLY_SQL_TRANSACTION));
    // The settings a change stream's slot needs, on both.
    for (server, on) in [("primary", &database), ("standby", &standby)] {
        let admin = on.admin().await;
        let level: String = admin.query_one("SHOW wal_level", &[]).await.unwrap().get(0);
        assert_eq!(level, "logical", "{server}");
    }
    let feedback: String = standby
        .admin()
        .await
        .query_one("SHOW hot_standby_feedback", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(feedback, "on");
    pair.remove().await;
}

/// A promotion stops the primary, and the standby, holding every transaction the primary
/// answered was committed, takes writes; a proxy pointed at it reaches it as the address the
/// clients dial.
#[tokio::test]
async fn a_promoted_standby_holds_what_was_committed_and_takes_writes() {
    let Some(pair) = StandbyPair::started().await else {
        return;
    };
    let database = pair.primary().database().await;
    let proxy = Proxy::before(&database).await;
    // Committed through the proxy, and not waited for on the standby: the promotion holds it.
    proxy
        .database()
        .execute("CREATE TABLE kept (n integer); INSERT INTO kept VALUES (1)")
        .await;
    pair.promote().await;
    proxy.point_at(&pair.on_standby(&database));
    let through = proxy.database();
    through.execute("INSERT INTO kept VALUES (2)").await;
    assert_eq!(kept(&through).await, [1, 2], "the standby, promoted");
    let recovering: bool = through
        .admin()
        .await
        .query_one("SELECT pg_is_in_recovery()", &[])
        .await
        .unwrap()
        .get(0);
    assert!(!recovering, "the standby is a primary");
    pair.remove().await;
}

/// From 17, a failover slot the primary held is on the standby, synchronized, once `promote`
/// returns, and stays a slot of the new primary's.
#[tokio::test]
async fn a_failover_slot_of_the_primary_s_survives_a_promotion() {
    let Some(pair) = StandbyPair::started().await else {
        return;
    };
    if pair.primary().major() < 17 {
        pair.remove().await;
        return;
    }
    let database = pair.primary().database().await;
    database
        .execute(
            "SELECT pg_create_logical_replication_slot('nurt_failover', 'pgoutput', false, \
             false, true)",
        )
        .await;
    // A consumer of the slot moves it on, as a change stream's does: the standby keeps its copy
    // only once the primary's slot has moved past where the copy began.
    let primary = database.admin().await;
    let standby = pair.on_standby(&database).admin().await;
    let until = Instant::now() + Duration::from_secs(90);
    loop {
        primary
            .batch_execute(
                "SELECT pg_logical_emit_message(false, 'nurt', 'moved'); \
                 SELECT pg_replication_slot_advance('nurt_failover', pg_current_wal_lsn())",
            )
            .await
            .unwrap();
        let kept: bool = standby
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_replication_slots \
                 WHERE slot_name = 'nurt_failover' AND synced AND NOT temporary)",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        if kept {
            break;
        }
        assert!(
            Instant::now() < until,
            "the standby kept no copy of the slot"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    pair.promote().await;
    let promoted = pair.on_standby(&database).admin().await;
    let row = promoted
        .query_one(
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'nurt_failover' \
             AND NOT temporary AND invalidation_reason IS NULL",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        row.get::<_, i64>(0),
        1,
        "the slot, valid on the new primary"
    );
    pair.remove().await;
}
