//! Statements kept prepared that a change outside the destination left stale: the connection that
//! meets one lets go of its own, and every other connection of the destination lets go of its own
//! before it uses one, so the change costs one try, not one a connection.

use connectors_testkit::Postgres;
use nurt_connector::{ConnectorError, Result, SegmentId};

use super::{Committing, NAMED, named, table};

/// The most tries refused as stale that any call is given.
const TRIES: usize = 4;

/// What `trying` returns once it is not refused as stale, and how many times it was.
async fn past_stale<T>(mut trying: impl AsyncFnMut() -> Result<T>) -> (T, usize) {
    let mut stale = 0;
    loop {
        match trying().await {
            Ok(done) => return (done, stale),
            Err(error) if error.code() == Some("statement_stale") && stale < TRIES => stale += 1,
            Err(error) => panic!("{error}"),
        }
    }
}

#[tokio::test]
async fn a_stale_statement_costs_one_try_whatever_connections_kept_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let (t, u) = (table("t"), table("u"));
    committing.create(&t, &NAMED).await;
    committing.create(&u, &NAMED).await;
    let session = &mut committing.opened.session;
    let mut writing_t = session.writer(&t).await.expect("a table writer");
    let mut writing_u = session.writer(&u).await.expect("a table writer");
    // Two flushes at once take two pooled connections, which each keep a flush's statements.
    let written = (
        writing_t.write(SegmentId(1), named(&[1])).await,
        writing_u.write(SegmentId(1), named(&[2])).await,
    );
    assert!(matches!(written, (Ok(()), Ok(()))), "{written:?}");
    let flushed = tokio::join!(writing_t.flush(), writing_u.flush());
    assert!(matches!(flushed, (Ok(_), Ok(_))), "{flushed:?}");
    // The session's connection keeps a commit's statements.
    committing.publish(&[1]).await;
    // Every connection kept the owner read, whose rows' type this changes.
    super::execute(
        &committing.database,
        "ALTER TABLE _nurt_owners ALTER COLUMN pipeline TYPE varchar(200)",
    )
    .await;
    let written = (
        writing_t.write(SegmentId(2), named(&[3])).await,
        writing_u.write(SegmentId(2), named(&[4])).await,
    );
    assert!(matches!(written, (Ok(()), Ok(()))), "{written:?}");
    let (_, stale_t) = past_stale(async || writing_t.flush().await).await;
    let (_, stale_u) = past_stale(async || writing_u.flush().await).await;
    let meta = committing.meta(&[2]);
    let (_, stale_commit) =
        past_stale(async || -> Result<_, ConnectorError> { committing.commit(&meta).await }).await;
    assert_eq!(
        [stale_t, stale_u, stale_commit].iter().sum::<usize>(),
        1,
        "tries refused as stale: the first flush's, the second's, the commit's"
    );
    assert_eq!(committing.table("t", "id", "id").await, ["(1)", "(3)"]);
    assert_eq!(committing.table("u", "id", "id").await, ["(2)", "(4)"]);
}
