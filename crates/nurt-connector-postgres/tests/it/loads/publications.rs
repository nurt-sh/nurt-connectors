//! Loads into a database with a publication, as one that feeds logical replicas or change data
//! capture has: Postgres refuses to delete from, or update, a table a publication publishes deletes
//! or updates of where the table has no replica identity.

use std::error::Error as _;

use connectors_testkit::{Database, Postgres};
use nurt::{
    DeleteMode, Error, ErrorKind, Host, Outcome, Pipeline, PipelineBuilder, ReadMode, RunStatus,
    Stream, WriteMode,
};
use nurt_connector_reference::changes::ChangedStream;

use super::changes::{merged, modeled, orders, source};
use super::{
    destination, generated, generated_rows, generator, host, relations, run, succeeded, within,
};

/// The code of a run refused for a publication.
const PUBLICATION_NEEDS_IDENTITY: &str = "publication_needs_identity";

/// Runs `sql` in `database` as its superuser.
async fn execute(database: &Database, sql: &str) {
    database
        .admin()
        .await
        .batch_execute(sql)
        .await
        .expect("the statement runs");
}

/// `outcome`, of a run refused for a publication, whose message names each of `named`.
fn refused(outcome: &Outcome, named: &[&str]) {
    assert_eq!(outcome.status(), RunStatus::Failed);
    for_publication(outcome.error.as_ref().expect("the run is refused"), named);
}

/// `error`, a refusal for a publication, whose message names each of `named`.
fn for_publication(error: &Error, named: &[&str]) {
    assert_eq!(
        (error.kind(), error.connector_code()),
        (ErrorKind::Config, Some(PUBLICATION_NEEDS_IDENTITY)),
        "{error}"
    );
    let mut message = error.to_string();
    let mut cause = error.source();
    while let Some(inner) = cause {
        message = format!("{message}: {inner}");
        cause = inner.source();
    }
    for name in named {
        assert!(message.contains(name), "{name}: {message}");
    }
}

/// The run of the pipeline `merged` that merges the generator's table `keyed` under `seed`.
async fn merge(host: &Host, database: &Database, seed: u64) -> Outcome {
    let builder = Pipeline::builder(
        "merged",
        generator(seed, &[("keyed", 300)]),
        destination(database),
    )
    .stream(Stream::new("keyed").write(WriteMode::merge(["id"])));
    run(host, builder).await
}

/// The run of the pipeline `versioned` that keeps the versions of the generator's table
/// `versioned` under `seed`.
async fn version(host: &Host, database: &Database, seed: u64) -> Outcome {
    let builder = Pipeline::builder(
        "versioned",
        generator(seed, &[("versioned", 300)]),
        destination(database),
    )
    .stream(Stream::new("versioned").write(WriteMode::history(["id"])));
    run(host, builder).await
}

/// The pipeline `appended`, which appends the generator's table `events`.
fn appending(database: &Database) -> PipelineBuilder {
    Pipeline::builder(
        "appended",
        generator(1, &[("events", 300)]),
        destination(database),
    )
    .stream(Stream::new("events"))
}

/// A run of [`appending`].
async fn append(host: &Host, database: &Database) -> Outcome {
    run(host, appending(database)).await
}

/// Merges the change source's table `orders` into `database`, its deletes doing as `deletes`
/// says, in two runs, the second reading on from the change the first committed to the last;
/// checks the table against the source's model, and returns the commits of both runs.
async fn merge_changes(host: &Host, database: &Database, deletes: DeleteMode) -> u64 {
    let stream = orders(&[150]);
    let mut commits = 0;
    for changes in [100, stream.changes] {
        let read = ChangedStream {
            changes,
            ..stream.clone()
        };
        let changing = Pipeline::builder(
            "changed",
            source(21, "changed", &read),
            destination(database),
        )
        .stream(
            Stream::new("orders")
                .read(ReadMode::Cdc)
                .write(WriteMode::merge(["id"]))
                .deletes(deletes),
        );
        commits += succeeded(run(host, changing).await).report.commits;
    }
    let soft = deletes == DeleteMode::Soft;
    assert_eq!(merged(database, soft).await, modeled(21, &stream, deletes));
    commits
}

/// A new database of `postgres` with a publication of every table that publishes inserts alone.
async fn inserts_published(postgres: &Postgres) -> Database {
    let database = postgres.database().await;
    execute(
        &database,
        "CREATE PUBLICATION inserts FOR ALL TABLES WITH (publish = 'insert')",
    )
    .await;
    database
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_deletes_from_every_table_refuses_a_pipeline_before_it_stages() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    // A pipeline built before the publication is made is refused as its run opens.
    let built = within(appending(&database).build(&host))
        .await
        .expect("the pipeline builds");
    execute(&database, "CREATE PUBLICATION every FOR ALL TABLES").await;
    refused(&within(built.start()).await, &["\"every\""]);
    // One built after it is refused by the destination's check, as it builds.
    let error = within(appending(&database).build(&host))
        .await
        .expect_err("the build is refused");
    for_publication(&error, &["\"every\""]);
    let staging = relations(&database, "\\_nurt\\_staging\\_%").await;
    assert_eq!(staging, [] as [String; 0], "a staging table is made");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_inserts_alone_takes_appends_merges_history_and_change_merges() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = inserts_published(postgres).await;
    let host = host();
    // Each way of loading commits twice, in two runs: the second run's open discards what an
    // older session staged, and its commit deletes from staging and from the table it replaces
    // rows of, or updates the versions it closes.
    for (way, seeds) in [("append", [1, 1]), ("merge", [5, 6]), ("history", [5, 6])] {
        let mut commits = 0;
        for seed in seeds {
            let outcome = match way {
                "append" => append(&host, &database).await,
                "merge" => merge(&host, &database, seed).await,
                _ => version(&host, &database, seed).await,
            };
            commits += succeeded(outcome).report.commits;
        }
        assert!(commits >= 2, "{way}: {commits}");
    }
    let once = generated(1, 0..300);
    let twice: Vec<_> = once
        .iter()
        .flat_map(|row| [row.clone(), row.clone()])
        .collect();
    assert_eq!(generated_rows(&database, "events").await, twice);
    assert_eq!(
        generated_rows(&database, "keyed").await,
        generated(6, 0..300)
    );
    // A change merge deletes from its tombstones too; one with soft deletes, from a database of
    // its own, as the table's name is the stream's.
    let commits = merge_changes(&host, &database, DeleteMode::Hard).await;
    assert!(commits >= 2, "{commits}");
    let soft = inserts_published(postgres).await;
    let commits = merge_changes(&host, &soft, DeleteMode::Soft).await;
    assert!(commits >= 2, "{commits}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_a_merged_table_s_deletes_needs_the_table_to_have_an_identity() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    succeeded(append(&host, &database).await);
    succeeded(merge(&host, &database, 5).await);
    // A merge deletes the rows it replaces, and an append changes no row its table holds; a user
    // took the identity the destination gave each.
    execute(
        &database,
        "ALTER TABLE events REPLICA IDENTITY NOTHING; \
         ALTER TABLE keyed REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION named FOR TABLE events, keyed WITH (publish = 'delete')",
    )
    .await;
    succeeded(append(&host, &database).await);
    let named = [
        "\"named\"",
        "ALTER TABLE \"public\".\"keyed\" REPLICA IDENTITY FULL",
    ];
    refused(&merge(&host, &database, 6).await, &named);
    assert_eq!(
        generated_rows(&database, "keyed").await,
        generated(5, 0..300),
        "the refused merge changed the table"
    );
    // A merge updates no row.
    execute(
        &database,
        "ALTER PUBLICATION named SET (publish = 'update')",
    )
    .await;
    succeeded(merge(&host, &database, 6).await);
    execute(
        &database,
        "ALTER PUBLICATION named SET (publish = 'delete'); \
         ALTER TABLE keyed REPLICA IDENTITY FULL",
    )
    .await;
    succeeded(merge(&host, &database, 5).await);
    assert_eq!(
        generated_rows(&database, "keyed").await,
        generated(5, 0..300)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_a_history_table_s_updates_needs_the_table_to_have_an_identity() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    succeeded(version(&host, &database, 5).await);
    // History updates the versions it closes, and deletes no row of its table; a user took the
    // identity the destination gave it.
    execute(
        &database,
        "ALTER TABLE versioned REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION named FOR TABLE versioned WITH (publish = 'delete')",
    )
    .await;
    succeeded(version(&host, &database, 6).await);
    execute(
        &database,
        "ALTER PUBLICATION named SET (publish = 'update')",
    )
    .await;
    let named = [
        "\"named\"",
        "ALTER TABLE \"public\".\"versioned\" REPLICA IDENTITY FULL",
    ];
    refused(&version(&host, &database, 5).await, &named);
    execute(&database, "ALTER TABLE versioned REPLICA IDENTITY FULL").await;
    succeeded(version(&host, &database, 5).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_the_schema_or_of_every_table_takes_a_keyed_table_it_leaves_in() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    succeeded(version(&host, &database, 5).await);
    // Neither publishes deletes, which the destination's own tables take; a user took the
    // identity the destination gave the table.
    execute(
        &database,
        "ALTER TABLE versioned REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION of_schema FOR TABLES IN SCHEMA public WITH (publish = 'update')",
    )
    .await;
    refused(&version(&host, &database, 6).await, &["\"of_schema\""]);
    execute(
        &database,
        "DROP PUBLICATION of_schema; \
         CREATE PUBLICATION every FOR ALL TABLES WITH (publish = 'update')",
    )
    .await;
    refused(&version(&host, &database, 6).await, &["\"every\""]);
    // Postgres 19's `EXCEPT` leaves the table out.
    if postgres.major() >= 19 {
        execute(
            &database,
            "DROP PUBLICATION every; CREATE PUBLICATION every FOR ALL TABLES \
             EXCEPT (TABLE versioned) WITH (publish = 'update')",
        )
        .await;
        succeeded(version(&host, &database, 6).await);
    }
}
