//! Pipelines that share a database: two load tables of their own side by side and neither may
//! take the other's, and two runs of one pipeline, started together, land every row once.

use connectors_testkit::Postgres;
use nurt::{Commit, ErrorKind, Pipeline, ReadMode, RunStatus, Stream};
use serde_json::json;

use super::{destination, generated, generated_rows, generator, host, logged, logs, messages};
use crate::{run, succeeded, within};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_pipelines_share_a_database() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    let loading = |pipeline: &str, stream: &str| {
        let source = generator(13, &[("alpha", 100), ("beta", 150)]);
        Pipeline::builder(pipeline, source, destination(&database)).stream(Stream::new(stream))
    };
    succeeded(run(&host, loading("first", "alpha")).await);
    succeeded(run(&host, loading("second", "beta")).await);
    assert_eq!(
        generated_rows(&database, "alpha").await,
        generated(13, 0..100)
    );
    assert_eq!(
        generated_rows(&database, "beta").await,
        generated(13, 0..150)
    );
    // The second pipeline loading the first's stream names a table the first owns.
    let refused = run(&host, loading("second", "alpha")).await;
    assert_eq!(refused.status(), RunStatus::Failed);
    let error = refused.error.expect("the run is refused");
    assert_eq!(
        (error.kind(), error.connector_code()),
        (ErrorKind::Config, Some("table_owned")),
        "{error}"
    );
    assert_eq!(
        generated_rows(&database, "alpha").await,
        generated(13, 0..100)
    );
    assert_eq!(
        generated_rows(&database, "beta").await,
        generated(13, 0..150)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn racing_runs_land_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    // Appended, a row published twice shows; read incrementally, each run reads from the cursors
    // the other committed.
    let stream = json!({
        "name": "events", "partitions": 4, "messages": 1500, "bounded": true, "batch_rows": 50,
    });
    let builder = Pipeline::builder(
        "racing",
        logs(11, "racing", &stream),
        destination(&database),
    )
    .stream(Stream::new("events").read(ReadMode::Incremental))
    .commit(Commit::new().rows(500));
    let (one, two) = tokio::join!(
        within(builder.clone().build(&host)),
        within(builder.build(&host))
    );
    let (one, two) = (one.expect("built"), two.expect("built"));
    let (first, second) = tokio::join!(within(one.start()), within(two.start()));
    for outcome in [&first, &second] {
        match &outcome.error {
            None => assert_eq!(outcome.status(), RunStatus::Succeeded),
            // A run whose session the other's opened after it may commit nothing more.
            Some(error) => assert_eq!(error.kind(), ErrorKind::Fenced, "{error}"),
        }
    }
    assert!(
        first.error.is_none() || second.error.is_none(),
        "neither run succeeded: {:?} {:?}",
        first.error,
        second.error
    );
    let expected = logged(11, "events", &[1500; 4]);
    assert_eq!(messages(&database, "events").await, expected);
}
