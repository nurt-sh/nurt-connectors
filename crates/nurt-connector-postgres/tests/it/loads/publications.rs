//! Loads into a database with a publication, as one that feeds logical replicas or change data
//! capture has: Postgres refuses to delete from, or update, a table a publication publishes deletes
//! or updates of where the table has no replica identity, which every table the destination
//! creates has.

use std::error::Error as _;

use connectors_testkit::{Database, Postgres};
use nurt::{
    Connector, DeleteMode, Error, ErrorKind, Host, Nested, Outcome, Pipeline, PipelineBuilder,
    ReadMode, RunStatus, Side, Stream, WriteMode,
};
use nurt_connector::{
    ConnectContext, ConnectorError, ConnectorErrorKind, Destination, OpenContext, PipelineId,
    destination_factory,
};
use nurt_connector_postgres::PostgresDestination;
use nurt_connector_reference::changes::ChangedStream;
use serde_json::{Value, json};

use super::changes::{merged, modeled, orders, source};
use super::{
    Generated, destination, generated, generated_rows, generator, host, run, succeeded, within,
};
use crate::config;

/// The code of a run refused for a publication.
const PUBLICATION_NEEDS_IDENTITY: &str = "publication_needs_identity";

/// The code of an open refused for a table it left without an identity, which a later open gives
/// it.
const IDENTITY_PENDING: &str = "identity_pending";

/// `outcome`, of a run refused for a publication, which names each of `named`, as
/// [`for_publication`] says.
fn refused(outcome: &Outcome, named: &[&str]) {
    assert_eq!(outcome.status(), RunStatus::Failed);
    for_publication(outcome.error.as_ref().expect("the run is refused"), named);
}

/// `error`, a refusal for a publication, which names each of `named`: a statement that gives a
/// table its identity in its connector's hint, which says how to mend it, and any other name in
/// its message.
fn for_publication(error: &Error, named: &[&str]) {
    assert_eq!(
        (error.kind(), error.connector_code()),
        (ErrorKind::Config, Some(PUBLICATION_NEEDS_IDENTITY)),
        "{error}"
    );
    let message = chained(error);
    let hint = error.connector_hint().unwrap_or_default();
    assert!(hint.contains("REPLICA IDENTITY FULL"), "{message}: {hint}");
    for name in named {
        let said = if name.starts_with("ALTER TABLE") {
            hint
        } else {
            &message
        };
        assert!(said.contains(name), "{name}: {message}; its hint: {hint}");
    }
}

/// `error` and its sources, each after the error it caused.
fn chained(error: &Error) -> String {
    let mut message = error.to_string();
    let mut cause = error.source();
    while let Some(inner) = cause {
        message = format!("{message}: {inner}");
        cause = inner.source();
    }
    message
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

/// The run of the pipeline `replaced` that replaces the generator's table `replaced` with `rows`
/// rows.
async fn replace(host: &Host, database: &Database, rows: u64) -> Outcome {
    let builder = Pipeline::builder(
        "replaced",
        generator(3, &[("replaced", rows)]),
        destination(database),
    )
    .stream(Stream::new("replaced").write(WriteMode::Replace));
    run(host, builder).await
}

/// The run of the pipeline `baskets` that merges `rows`, baskets each holding an array `items`,
/// which normalizes into the child table `baskets__items`.
async fn merge_baskets(host: &Host, database: &Database, rows: Value) -> Outcome {
    let source = Side::new(Connector::new("sh.nurt.memory"))
        .config(json!({ "streams": { "baskets": rows } }));
    let builder = Pipeline::builder("baskets", source, destination(database)).stream(
        Stream::new("baskets")
            .nested(Nested::Normalize { max_depth: 3 })
            .write(WriteMode::merge(["id"])),
    );
    run(host, builder).await
}

/// How many rows the table `table` of `database` holds.
async fn count(database: &Database, table: &str) -> i64 {
    let sql = format!("SELECT count(*) FROM \"{table}\"");
    database
        .admin()
        .await
        .query_one(&sql, &[])
        .await
        .expect("the table reads")
        .get(0)
}

/// The current version of each key of the table `versioned` of `database`, by id.
async fn current_versions(database: &Database) -> Vec<Generated> {
    database
        .admin()
        .await
        .query(
            "SELECT id, value, name FROM versioned WHERE _nurt_is_current ORDER BY id",
            &[],
        )
        .await
        .expect("the table reads")
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

/// A new database of `postgres` with the publication `every`, made `FOR` `publishing`.
async fn published(postgres: &Postgres, publishing: &str) -> Database {
    let database = postgres.database().await;
    database
        .execute(&format!("CREATE PUBLICATION every FOR {publishing}"))
        .await;
    database
}

/// Loads each way, under the publication `every`, made `FOR` `publishing` before anything was
/// loaded, into new databases of `postgres`, and reads back what each load left.
///
/// Each way of loading commits twice, in two runs: the second run's open discards what an older
/// session staged, and its commit deletes from staging and from the table it replaces rows of, or
/// updates the versions it closes, or empties a replaced table, or deletes the children of the
/// baskets it replaces from a child table that staged nothing.
async fn takes_every_load(postgres: &Postgres, publishing: &str) {
    let database = published(postgres, publishing).await;
    let host = host();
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
    // The second run changed every value, so each key has closed its first version.
    assert_eq!(count(&database, "versioned").await, 600);
    assert_eq!(current_versions(&database).await, generated(6, 0..300));
    succeeded(replace(&host, &database, 200).await);
    assert_eq!(count(&database, "replaced").await, 200);
    succeeded(replace(&host, &database, 0).await);
    assert_eq!(count(&database, "replaced").await, 0);
    let filled = json!([
        { "id": 1, "items": [{ "sku": "x" }, { "sku": "y" }] },
        { "id": 2, "items": [{ "sku": "z" }] },
    ]);
    succeeded(merge_baskets(&host, &database, filled).await);
    assert_eq!(count(&database, "baskets__items").await, 3);
    let emptied = json!([{ "id": 1, "items": [] }, { "id": 2, "items": [] }]);
    succeeded(merge_baskets(&host, &database, emptied).await);
    assert_eq!(count(&database, "baskets__items").await, 0);
    // A change merge deletes from its tombstones too, and truncates; one with soft deletes, from a
    // database of its own, as the table's name is the stream's.
    let commits = merge_changes(&host, &database, DeleteMode::Hard).await;
    assert!(commits >= 2, "{commits}");
    let soft = published(postgres, publishing).await;
    let commits = merge_changes(&host, &soft, DeleteMode::Soft).await;
    assert!(commits >= 2, "{commits}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_inserts_alone_takes_every_load() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    takes_every_load(postgres, "ALL TABLES WITH (publish = 'insert')").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_every_table_takes_every_load() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    takes_every_load(postgres, "ALL TABLES").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_the_destination_s_schema_takes_every_load() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    takes_every_load(postgres, "TABLES IN SCHEMA public").await;
}

/// The destination of `database`.
async fn connected(database: &Database) -> Box<dyn Destination> {
    destination_factory::<PostgresDestination>()
        .connect(config(database), ConnectContext::new())
        .await
        .expect("a destination")
}

/// An open of a session of `pipeline` on `destination`.
async fn open(destination: &dyn Destination, pipeline: &str) -> Result<(), ConnectorError> {
    let pipeline = PipelineId::parse(pipeline).expect("a pipeline id");
    within(destination.open(&OpenContext { pipeline }))
        .await
        .map(drop)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_left_without_an_identity_under_a_publication_is_refused_until_it_has_one() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    succeeded(append(&host, &database).await);
    // The staging table has the identity of one a database made before holds, and a reader holds
    // it as the next open would give it one: the open leaves it to a later one, and refuses its
    // pipeline as retryable rather than meet Postgres's refusal of the discard.
    database
        .execute(
            "ALTER TABLE _nurt_staging__events REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await;
    let reader = database.admin().await;
    reader
        .batch_execute("BEGIN; LOCK TABLE _nurt_staging__events IN ACCESS SHARE MODE")
        .await
        .expect("the lock is held");
    let destination = connected(&database).await;
    let refused = open(&*destination, "appended")
        .await
        .expect_err("the open is refused");
    assert_eq!(
        (refused.kind(), refused.code()),
        (ConnectorErrorKind::Transient, Some(IDENTITY_PENDING)),
        "{refused}"
    );
    // Refused by the open itself, before its discard would meet Postgres's refusal, its hint the
    // statement that gives it one now, which waits for the lock where an open does not.
    let later = "a later open gives them one";
    for named in ["\"every\"", "_nurt_staging__events", later] {
        assert!(refused.to_string().contains(named), "{named}: {refused}");
    }
    let remedy = "ALTER TABLE \"public\".\"_nurt_staging__events\" REPLICA IDENTITY FULL";
    let hint = refused.hint().unwrap_or_default();
    assert!(
        hint.starts_with(&format!("to give one now, run {remedy}")),
        "{hint}"
    );
    // What an open gives itself is no refusal of `check`'s.
    within(destination.check())
        .await
        .expect("check passes where an open gives the table its identity");
    reader
        .batch_execute("COMMIT")
        .await
        .expect("the lock is released");
    succeeded(append(&host, &database).await);
    assert_eq!(count(&database, "events").await, 600);
}

/// The replica identity of the table `table` of `public`: `d` the default, `f` all its columns,
/// `n` none, `i` an index.
async fn identity(database: &Database, table: &str) -> String {
    database
        .admin()
        .await
        .query_one(
            "SELECT relreplident::text FROM pg_class \
             WHERE relnamespace = 'public'::regnamespace AND relname = $1",
            &[&table],
        )
        .await
        .expect("the table stands")
        .get(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_target_left_without_an_identity_holds_back_no_load_that_lands() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    succeeded(append(&host, &database).await);
    // The table has the identity of one a database made before holds, and a reader holds it as
    // the next open would give it one, under a publication of its deletes, which an append never
    // makes.
    database
        .execute(
            "ALTER TABLE events REPLICA IDENTITY DEFAULT; CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await;
    let reader = database.admin().await;
    reader
        .batch_execute("BEGIN; LOCK TABLE events IN ACCESS SHARE MODE")
        .await
        .expect("the lock is held");
    succeeded(append(&host, &database).await);
    assert_eq!(identity(&database, "events").await, "d");
    reader
        .batch_execute("COMMIT")
        .await
        .expect("the lock is released");
    assert_eq!(count(&database, "events").await, 600);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_pipeline_s_table_left_without_an_identity_is_left_to_its_own_open() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    succeeded(append(&host, &database).await);
    succeeded(merge(&host, &database, 5).await);
    // The merging pipeline's staging table has the identity of one a database made before holds.
    database
        .execute(
            "ALTER TABLE _nurt_staging__keyed REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await;
    succeeded(append(&host, &database).await);
    assert_eq!(identity(&database, "_nurt_staging__keyed").await, "d");
    succeeded(merge(&host, &database, 6).await);
    assert_eq!(identity(&database, "_nurt_staging__keyed").await, "f");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_table_a_user_took_the_identity_of_is_refused_as_its_children_are_replaced() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    let filled = json!([{ "id": 1, "items": [{ "sku": "x" }, { "sku": "y" }] }]);
    succeeded(merge_baskets(&host, &database, filled).await);
    // A target, which the open cannot tell is one whose children a commit deletes, and which
    // stages nothing in the next run, so no table writer of it opens.
    database
        .execute(
            "ALTER TABLE baskets__items REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await;
    let emptied = json!([{ "id": 1, "items": [] }]);
    let named = [
        "\"every\"",
        "ALTER TABLE \"public\".\"baskets__items\" REPLICA IDENTITY FULL",
    ];
    refused(&merge_baskets(&host, &database, emptied).await, &named);
    assert_eq!(count(&database, "baskets__items").await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_of_the_destination_s_a_user_took_the_identity_of_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let host = host();
    succeeded(append(&host, &database).await);
    // No identity, then an index that is gone; each table, the statement that takes its
    // identity, and the statement that gives it back.
    let taken = [
        (
            "_nurt_staging__events",
            "ALTER TABLE _nurt_staging__events REPLICA IDENTITY NOTHING",
            "ALTER TABLE _nurt_staging__events REPLICA IDENTITY FULL",
        ),
        (
            "_nurt_epochs",
            "CREATE UNIQUE INDEX gone ON _nurt_epochs (pipeline); \
             ALTER TABLE _nurt_epochs REPLICA IDENTITY USING INDEX gone; \
             DROP INDEX gone",
            "ALTER TABLE _nurt_epochs REPLICA IDENTITY DEFAULT",
        ),
    ];
    database
        .execute("CREATE PUBLICATION every FOR ALL TABLES")
        .await;
    for (table, take, give) in taken {
        // A pipeline built before the identity is taken is refused as its run opens.
        let built = within(appending(&database).build(&host))
            .await
            .expect("the pipeline builds");
        database.execute(take).await;
        let named = [
            "\"every\"".to_owned(),
            format!("ALTER TABLE \"public\".\"{table}\" REPLICA IDENTITY FULL"),
        ];
        let named: Vec<&str> = named.iter().map(String::as_str).collect();
        refused(&within(built.start()).await, &named);
        // `check` refuses one built after it, as it builds.
        let error = within(appending(&database).build(&host))
            .await
            .expect_err("the build is refused");
        for_publication(&error, &named);
        database.execute(give).await;
        succeeded(append(&host, &database).await);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_some_columns_of_a_merged_table_is_refused_by_postgres_as_42p10() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    // All of the table's columns are its identity, which a list of some of them does not cover.
    listed(postgres, Listed::Merged, |_| "id".to_owned()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_every_column_of_a_merged_table_is_refused_by_postgres_as_42p10() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    listed(postgres, Listed::Merged, |columns| columns.join(", ")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_some_columns_of_a_history_is_refused_by_postgres_as_42p10() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    listed(postgres, Listed::Versioned, |_| "id".to_owned()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_publication_of_every_column_of_a_history_is_refused_by_postgres_as_42p10() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    listed(postgres, Listed::Versioned, |columns| columns.join(", ")).await;
}

/// A table a publication lists columns of, and the change Postgres checks its identity for.
#[derive(Clone, Copy)]
enum Listed {
    /// `keyed`, which a merge deletes the replaced rows of.
    Merged,
    /// `versioned`, a history, whose closed versions a load updates.
    Versioned,
}

impl Listed {
    /// The table, and the change a publication of it publishes.
    const fn table_and_change(self) -> (&'static str, &'static str) {
        match self {
            Self::Merged => ("keyed", "delete"),
            Self::Versioned => ("versioned", "update"),
        }
    }

    /// Loads the table from `host` into `database` under `seed`.
    async fn load(self, host: &Host, database: &Database, seed: u64) -> Outcome {
        match self {
            Self::Merged => merge(host, database, seed).await,
            Self::Versioned => version(host, database, seed).await,
        }
    }

    /// The rows the table holds as a load under the seed 5 left them: each row, or each current
    /// version.
    async fn held(self, database: &Database) -> Vec<Generated> {
        match self {
            Self::Merged => generated_rows(database, "keyed").await,
            Self::Versioned => current_versions(database).await,
        }
    }
}

/// Loads `listed`, then has a publication of the change Postgres checks its identity for list the
/// columns `list` names of all of them, and holds that the next load fails untyped, as Postgres
/// refuses its delete or update with `42P10`, its rows as they were.
async fn listed(postgres: &Postgres, listed: Listed, list: impl FnOnce(&[String]) -> String) {
    let database = postgres.database().await;
    let host = host();
    let (table, change) = listed.table_and_change();
    succeeded(listed.load(&host, &database, 5).await);
    let columns: Vec<String> = database
        .admin()
        .await
        .query(
            "SELECT quote_ident(attname) FROM pg_attribute \
             WHERE attrelid = $1::text::regclass AND attnum > 0 AND NOT attisdropped \
             ORDER BY attnum",
            &[&table],
        )
        .await
        .expect("the columns read")
        .iter()
        .map(|row| row.get(0))
        .collect();
    let publication = format!(
        "CREATE PUBLICATION listed FOR TABLE {table} ({}) WITH (publish = '{change}')",
        list(&columns)
    );
    database.execute(&publication).await;
    let outcome = listed.load(&host, &database, 6).await;
    assert_eq!(outcome.status(), RunStatus::Failed);
    let error = outcome.error.as_ref().expect("the run is refused");
    // The destination's own failure, untyped, as an `Internal` error of the connector is to the
    // engine, which no attempt retries.
    assert_eq!(
        (error.kind(), error.connector_code(), error.is_retryable()),
        (ErrorKind::Destination, None, false),
        "{}",
        chained(error)
    );
    assert!(chained(error).contains("42P10"), "{}", chained(error));
    assert_eq!(listed.held(&database).await, generated(5, 0..300));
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
    database
        .execute(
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
    database
        .execute("ALTER PUBLICATION named SET (publish = 'update')")
        .await;
    succeeded(merge(&host, &database, 6).await);
    database
        .execute(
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
    database
        .execute(
            "ALTER TABLE versioned REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION named FOR TABLE versioned WITH (publish = 'delete')",
        )
        .await;
    succeeded(version(&host, &database, 6).await);
    database
        .execute("ALTER PUBLICATION named SET (publish = 'update')")
        .await;
    let named = [
        "\"named\"",
        "ALTER TABLE \"public\".\"versioned\" REPLICA IDENTITY FULL",
    ];
    refused(&version(&host, &database, 5).await, &named);
    database
        .execute("ALTER TABLE versioned REPLICA IDENTITY FULL")
        .await;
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
    database
        .execute(
            "ALTER TABLE versioned REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION of_schema FOR TABLES IN SCHEMA public WITH (publish = 'update')",
        )
        .await;
    refused(&version(&host, &database, 6).await, &["\"of_schema\""]);
    database
        .execute(
            "DROP PUBLICATION of_schema; \
         CREATE PUBLICATION every FOR ALL TABLES WITH (publish = 'update')",
        )
        .await;
    refused(&version(&host, &database, 6).await, &["\"every\""]);
    // Postgres 19's `EXCEPT` leaves the table out.
    if postgres.major() >= 19 {
        database
            .execute(
                "DROP PUBLICATION every; CREATE PUBLICATION every FOR ALL TABLES \
             EXCEPT (TABLE versioned) WITH (publish = 'update')",
            )
            .await;
        succeeded(version(&host, &database, 6).await);
    }
}
