//! The statements a connection keeps: found by their text, closed once let go, and no more than
//! [`KEPT`] of them, whichever was used longest ago let go first.

use connectors_testkit::Postgres;
use tokio_postgres::{Client, SimpleQueryMessage};

use super::{Generation, KEPT, Statements};
use crate::connect::tests::server::connected;

/// How many statements the server holds prepared for `client`'s session, asked by a simple query,
/// which prepares none.
async fn prepared_on(client: &Client) -> usize {
    let answer = client
        .simple_query("SELECT count(*) FROM pg_catalog.pg_prepared_statements")
        .await
        .expect("the prepared statements are counted");
    let count = answer.iter().find_map(|message| match message {
        SimpleQueryMessage::Row(row) => row.get(0).map(str::to_owned),
        _ => None,
    });
    count
        .expect("a count")
        .parse()
        .expect("a count is a number")
}

/// Prepares and keeps the statement of the text `sql` on `client`.
async fn keep(client: &Client, kept: &Statements, sql: &str) {
    let statement = client
        .prepare(sql)
        .await
        .expect("the statement is prepared");
    kept.keep(sql, statement);
}

#[tokio::test]
async fn a_kept_statement_is_found_by_its_text_and_closed_once_let_go() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = connected(&database).await;
    let kept = Statements::default();
    keep(&client, &kept, "SELECT 1::int8").await;
    keep(&client, &kept, "SELECT 2::int8").await;
    let found = kept.get("SELECT 1::int8").expect("the statement is kept");
    let row = client.query_one(&found, &[]).await.expect("a row");
    assert_eq!(row.get::<_, i64>(0), 1);
    // A row holds its statement, as the statement found does, which keeps it from being closed.
    drop((row, found));
    assert!(kept.get("SELECT 3::int8").is_none());
    assert_eq!((kept.count(), prepared_on(&client).await), (2, 2));
    kept.forget("SELECT 1::int8");
    assert!(kept.get("SELECT 1::int8").is_none());
    // The close is sent as the statement is dropped, ahead of the count's query.
    assert_eq!((kept.count(), prepared_on(&client).await), (1, 1));
    kept.stale();
    assert_eq!((kept.count(), prepared_on(&client).await), (0, 0));
    assert_eq!(format!("{kept:?}"), "Statements { kept: 0, .. }");
}

#[tokio::test]
async fn past_its_limit_the_statement_used_longest_ago_is_let_go() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = connected(&database).await;
    let kept = Statements::default();
    let text = |index: usize| format!("SELECT {index}::int8");
    for index in 0..KEPT {
        keep(&client, &kept, &text(index)).await;
    }
    // The first is used again, so the second was used longest ago.
    assert!(kept.get(&text(0)).is_some());
    keep(&client, &kept, &text(KEPT)).await;
    assert_eq!(kept.count(), KEPT);
    assert!(kept.get(&text(1)).is_none(), "used longest ago");
    for index in [0, 2, KEPT - 1, KEPT] {
        assert!(kept.get(&text(index)).is_some(), "{index}");
    }
    assert_eq!(prepared_on(&client).await, KEPT);
    // Its texts are never shown, only how many there are.
    assert_eq!(
        format!("{kept:?}"),
        format!("Statements {{ kept: {KEPT}, .. }}")
    );
}

/// A lookup that finds a statement is a use of it: statements found again are let go in the order
/// they were found, whatever order they were kept in.
#[tokio::test]
async fn statements_found_again_are_let_go_in_the_order_they_were_found() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = connected(&database).await;
    let kept = Statements::default();
    let text = |index: usize| format!("SELECT {index}::int8");
    for index in 0..KEPT {
        keep(&client, &kept, &text(index)).await;
    }
    // Each is found again, the last kept first, so the last kept was used longest ago.
    for index in (0..KEPT).rev() {
        assert!(kept.get(&text(index)).is_some(), "{index}");
    }
    for index in KEPT..KEPT + 3 {
        keep(&client, &kept, &text(index)).await;
    }
    assert_eq!(kept.count(), KEPT);
    for index in [KEPT - 1, KEPT - 2, KEPT - 3] {
        assert!(
            kept.get(&text(index)).is_none(),
            "{index} was found longest ago"
        );
    }
    for index in [0, KEPT - 4, KEPT, KEPT + 2] {
        assert!(kept.get(&text(index)).is_some(), "{index}");
    }
    assert_eq!(prepared_on(&client).await, KEPT);
}

/// A statement one connection meets stale may be stale on every connection of the destination:
/// each lets go of what it kept before it next uses a statement, and keeps what it prepares after.
#[tokio::test]
async fn statements_made_stale_on_one_connection_are_let_go_on_every_other() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let (first, second) = (connected(&database).await, connected(&database).await);
    let generation = Generation::default();
    let (staled, sharing) = (Statements::of(&generation), Statements::of(&generation));
    let apart = Statements::default();
    for (client, kept) in [(&first, &staled), (&second, &sharing), (&second, &apart)] {
        keep(client, kept, "SELECT 1::int8").await;
    }
    staled.stale();
    assert_eq!(staled.count(), 0);
    assert!(
        sharing.get("SELECT 1::int8").is_none(),
        "a sharing connection kept its statement"
    );
    assert_eq!(sharing.count(), 0);
    assert!(
        apart.get("SELECT 1::int8").is_some(),
        "a connection apart let its statement go"
    );
    keep(&second, &sharing, "SELECT 2::int8").await;
    assert!(
        sharing.get("SELECT 2::int8").is_some(),
        "a statement prepared since is kept"
    );
}
