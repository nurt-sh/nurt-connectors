//! The replica identity of the tables the destination keeps, which Postgres needs to delete a
//! table's rows, or update them, while a publication of those changes takes the table: none of
//! them has a key, so each is given all its columns as its identity, `REPLICA IDENTITY FULL`, in
//! the transaction that creates it.

use std::collections::BTreeMap;

use connectors_testkit::{Database, Postgres};
use nurt::{Connector, DeleteMode, Host, Nested, Pipeline, ReadMode, Side, Stream, WriteMode};
use nurt_connector::{
    ConnectContext, Destination, GenerationId, OpenContext, OpenedSession, PipelineId,
    SchemaVersion, TablePath, TableRef, destination_factory,
};
use nurt_connector_postgres::PostgresDestination;
use nurt_connector_reference::changes::ChangedStream;
use serde_json::{Value, json};

use super::changes::{orders, source};
use super::{destination, generator, host, run, succeeded, within};
use crate::config;

/// The pipelines [`load_every_kind`] runs, each loading a table of its own name.
const PIPELINES: [&str; 8] = [
    "appended",
    "merged",
    "versioned",
    "hard",
    "soft",
    "logged",
    "replaced",
    "baskets",
];

/// The replica identity of each ordinary table of `public` that has no primary key, by name: `d`
/// the default, which is none for such a table, `f` all its columns, `n` none, `i` an index.
async fn identities(database: &Database) -> BTreeMap<String, String> {
    database
        .admin()
        .await
        .query(
            "SELECT c.relname::text, c.relreplident::text FROM pg_class c \
             WHERE c.relnamespace = 'public'::regnamespace AND c.relkind = 'r' \
             AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid \
                             AND i.indisprimary)",
            &[],
        )
        .await
        .expect("the catalog answers")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// The memory source, holding two rows of the stream `baskets`: one with an array of objects,
/// the other with an empty array.
fn baskets() -> Side {
    let rows = json!([
        { "id": 1, "items": [{ "sku": "x" }, { "sku": "y" }] },
        { "id": 2, "items": [] },
    ]);
    Side::new(Connector::new("sh.nurt.memory")).config(json!({ "streams": { "baskets": rows } }))
}

/// The change source's stream `name`, of the changes [`orders`] makes, truncates among them.
fn changed(name: &str) -> ChangedStream {
    ChangedStream {
        name: name.into(),
        ..orders(&[50])
    }
}

/// Loads `database` with a pipeline of each of [`PIPELINES`], each loading the table of its name
/// once: appended, merged, kept as history, a change stream merged with hard deletes, one with
/// soft deletes, a change stream kept as a log, replaced, and a nested stream merged, whose
/// arrays normalize into a child table.
async fn load_every_kind(host: &Host, database: &Database) {
    let generated = |pipeline: &str, mode: WriteMode| {
        Pipeline::builder(
            pipeline,
            generator(5, &[(pipeline, 300)]),
            destination(database),
        )
        .stream(Stream::new(pipeline).write(mode))
    };
    let merging = |pipeline: &str, deletes: DeleteMode| {
        Pipeline::builder(
            pipeline,
            source(21, pipeline, &changed(pipeline)),
            destination(database),
        )
        .stream(
            Stream::new(pipeline)
                .read(ReadMode::Cdc)
                .write(WriteMode::merge(["id"]))
                .deletes(deletes),
        )
    };
    let logging = Pipeline::builder(
        "logged",
        source(25, "logged", &changed("logged")),
        destination(database),
    )
    .stream(Stream::new("logged").read(ReadMode::Cdc));
    let nesting = Pipeline::builder("baskets", baskets(), destination(database)).stream(
        Stream::new("baskets")
            .nested(Nested::Normalize { max_depth: 3 })
            .write(WriteMode::merge(["id"])),
    );
    for builder in [
        generated("appended", WriteMode::Append),
        generated("merged", WriteMode::merge(["id"])),
        generated("versioned", WriteMode::history(["id"])),
        merging("hard", DeleteMode::Hard),
        merging("soft", DeleteMode::Soft),
        logging,
        generated("replaced", WriteMode::Replace),
        nesting,
    ] {
        succeeded(run(host, builder).await);
    }
}

/// The destination of `config`.
async fn connected(config: Value) -> Box<dyn Destination> {
    destination_factory::<PostgresDestination>()
        .connect(config, ConnectContext::new())
        .await
        .expect("a destination")
}

/// A session of `pipeline` on `destination`, opened as the engine opens one.
async fn opened(destination: &dyn Destination, pipeline: &str) -> OpenedSession {
    let pipeline = PipelineId::parse(pipeline).expect("a pipeline id");
    within(destination.open(&OpenContext { pipeline }))
        .await
        .expect("an open session")
}

/// The configuration of a destination of `database` that waits for a lock at most a second.
fn short_locks(database: &Database) -> Value {
    let mut config = config(database);
    config["timeouts"] = json!({ "lock": "1s" });
    config
}

/// Has the pipeline `replaced` ready its table's next generation, as a load of it does before it
/// stages a row, and leaves it unfinished.
async fn ready_a_generation(database: &Database) {
    let destination = connected(config(database)).await;
    let mut opened = opened(&*destination, "replaced").await;
    let generation = TableRef {
        path: TablePath::new(["replaced"]).expect("a table path"),
        name: "replaced".into(),
        version: SchemaVersion(1),
        generation: Some(GenerationId(99)),
        merge: None,
    };
    opened
        .session
        .writer(&generation)
        .await
        .expect("a table writer of a generation");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_table_the_destination_creates_takes_all_its_columns_as_its_identity() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    load_every_kind(&host(), &database).await;
    ready_a_generation(&database).await;
    let identities = identities(&database).await;
    let mut kept = vec![
        "_nurt_segments".to_owned(),
        "_nurt_tombstones__hard".to_owned(),
        "_nurt_tombstones__soft".to_owned(),
        "baskets__items".to_owned(),
        "_nurt_staging__baskets__items".to_owned(),
    ];
    for pipeline in PIPELINES {
        kept.extend([pipeline.to_owned(), format!("_nurt_staging__{pipeline}")]);
    }
    for table in &kept {
        assert!(identities.contains_key(table), "{table}: {identities:?}");
    }
    let generations = identities
        .keys()
        .filter(|table| table.starts_with("_nurt_generation_"))
        .count();
    assert_eq!(generations, 1, "{identities:?}");
    let unidentified: Vec<_> = identities
        .iter()
        .filter(|(_, identity)| *identity != "f")
        .collect();
    assert!(unidentified.is_empty(), "{unidentified:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_alters_no_catalog_table_that_stands() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(short_locks(&database)).await;
    drop(opened(&*destination, "reopened").await);
    // A reader of `_nurt_segments` holds off, for as long as it reads, any statement that changes
    // the table's identity: an open that ran one would wait for it, and fail once its lock's
    // second ran out.
    let reader = database.admin().await;
    reader
        .batch_execute("BEGIN; LOCK TABLE _nurt_segments IN ACCESS SHARE MODE")
        .await
        .expect("the lock is held");
    drop(opened(&*destination, "reopened").await);
    reader
        .batch_execute("COMMIT")
        .await
        .expect("the lock is released");
}
