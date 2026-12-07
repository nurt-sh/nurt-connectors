//! The index by pipeline, epoch and segment that a database made before keeps on a staging
//! table, `_nurt_staged__…`, which the destination no longer makes: a pipeline's open drops it
//! from the stagings of its own tables, where it can lock them at once, and keeps the index by
//! epoch and segment that a commit reads by.

use std::time::Duration;

use connectors_testkit::{Database, Postgres};
use nurt_connector::{
    ConnectContext, Destination, Field, LogicalType, OpenContext, OpenedSession, PipelineId,
    SchemaVersion, TableChange, TablePath, TableRef, TableSchema, destination_factory,
};
use nurt_connector_postgres::PostgresDestination;
use tokio::time;

use crate::config;

/// The longest an open may take here, which it passes only where it waits for a lock.
const PATIENCE: Duration = Duration::from_secs(20);

/// The longest name Postgres keeps.
const MAX_IDENTIFIER: usize = 63;

/// A destination of `database`.
async fn connected(database: &Database) -> Box<dyn Destination> {
    destination_factory::<PostgresDestination>()
        .connect(config(database), ConnectContext::new())
        .await
        .expect("a destination")
}

/// A session of `pipeline`, opened within [`PATIENCE`].
async fn opened(destination: &dyn Destination, pipeline: &str) -> OpenedSession {
    let context = OpenContext {
        pipeline: PipelineId::parse(pipeline).expect("a pipeline id"),
    };
    time::timeout(PATIENCE, destination.open(&context))
        .await
        .expect("the open waits for no lock")
        .expect("an open session")
}

/// Creates the appending table `name` in `opened`'s session and opens a table writer of it, which
/// indexes its staging.
async fn created(opened: &mut OpenedSession, name: &str) {
    let table = TableRef {
        path: TablePath::new([name]).expect("a table path"),
        name: name.into(),
        version: SchemaVersion(1),
        generation: None,
        merge: None,
    };
    let fields = vec![Field::new("id", LogicalType::Int64, true)];
    let create = TableChange::Create {
        table: table.clone(),
        schema: TableSchema::new(fields).expect("a schema"),
    };
    opened
        .session
        .apply_schema(&create)
        .await
        .expect("the table is created");
    drop(opened.session.writer(&table).await.expect("a table writer"));
}

/// `derived`, a name the planner derives, as it cuts one past Postgres's longest: the prefix of
/// cut names and the SHA-256 of the whole, in base 32, which the server computes.
async fn fitted(database: &Database, derived: &str) -> String {
    if derived.len() <= MAX_IDENTIFIER {
        return derived.to_owned();
    }
    let digest: Vec<u8> = database
        .admin()
        .await
        .query_one("SELECT sha256(convert_to($1, 'UTF8'))", &[&derived])
        .await
        .expect("the digest")
        .get(0);
    format!("_nurt_fit_{}", base32(&digest))
}

/// `bytes` in the base 32 of the planner's cut names: `a` to `z`, then `2` to `7`, unpadded.
fn base32(bytes: &[u8]) -> String {
    let digit = |bits: u32| match u8::try_from(bits & 31).expect("five bits") {
        letter @ 0..26 => char::from(b'a' + letter),
        number => char::from(b'2' + (number - 26)),
    };
    let mut text = String::new();
    let (mut held, mut bits) = (0_u32, 0_u32);
    for byte in bytes {
        held = (held << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            text.push(digit(held >> bits));
        }
    }
    if bits > 0 {
        text.push(digit(held << (5 - bits)));
    }
    text
}

/// The staging table of `name`, as the planner names it.
async fn staging(database: &Database, name: &str) -> String {
    fitted(database, &format!("_nurt_staging__{name}")).await
}

/// Makes on the staging of `name` the index by pipeline, epoch and segment, under the name an
/// open of the engine before `48f716480` gave it; returns that name.
async fn made_before(database: &Database, name: &str) -> String {
    let staging = staging(database, name).await;
    let index = fitted(database, &format!("_nurt_staged__{staging}")).await;
    database
        .admin()
        .await
        .batch_execute(&format!(
            "CREATE INDEX \"{index}\" ON \"{staging}\" \
             (\"_nurt_pipeline\", \"_nurt_epoch\", \"_nurt_segment\")"
        ))
        .await
        .expect("the index is made");
    index
}

/// The names of the indexes of the staging of `name`, in order.
async fn indexes(database: &Database, name: &str) -> Vec<String> {
    let staging = staging(database, name).await;
    database
        .admin()
        .await
        .query(
            "SELECT i.relname::text FROM pg_index x \
             JOIN pg_class i ON i.oid = x.indexrelid JOIN pg_class r ON r.oid = x.indrelid \
             WHERE r.relname = $1 ORDER BY 1",
            &[&staging],
        )
        .await
        .expect("the catalog answers")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

#[tokio::test]
async fn an_open_drops_the_staged_index_a_database_made_before_and_keeps_the_new() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    // A name whose staging's retired index, but not its staging, is cut to Postgres's longest.
    let long = "orders_by_region_and_by_customer_segment";
    let mut first = opened(&*destination, "mine").await;
    for name in ["t", long] {
        created(&mut first, name).await;
    }
    let mut kept = Vec::new();
    for name in ["t", long] {
        kept.push(indexes(&database, name).await);
        let index = made_before(&database, name).await;
        assert!(indexes(&database, name).await.contains(&index), "{index}");
    }
    let staged = staging(&database, long).await;
    let cut = fitted(&database, &format!("_nurt_staged__{staged}")).await;
    assert!(cut.starts_with("_nurt_fit_"), "{cut}");
    drop(opened(&*destination, "mine").await);
    for (name, kept) in ["t", long].into_iter().zip(kept) {
        assert_eq!(indexes(&database, name).await, kept, "{name}");
    }
}

#[tokio::test]
async fn an_open_leaves_another_pipelines_staged_index() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut theirs = opened(&*destination, "theirs").await;
    created(&mut theirs, "u").await;
    let mut mine = opened(&*destination, "mine").await;
    created(&mut mine, "t").await;
    let index = made_before(&database, "u").await;
    drop(opened(&*destination, "mine").await);
    assert!(indexes(&database, "u").await.contains(&index));
    // Its own open drops it.
    drop(opened(&*destination, "theirs").await);
    assert!(!indexes(&database, "u").await.contains(&index));
}

#[tokio::test]
async fn an_open_leaves_an_index_of_the_retired_name_on_a_users_copy_of_a_staging() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut first = opened(&*destination, "mine").await;
    created(&mut first, "t").await;
    // A copy of the staging, indexed under the name the staging's index had: the staging holds
    // none of that name, and the copy's is the user's.
    let staging = staging(&database, "t").await;
    let index = fitted(&database, &format!("_nurt_staged__{staging}")).await;
    let copied = format!(
        "CREATE TABLE t_copy (LIKE \"{staging}\"); CREATE INDEX \"{index}\" ON t_copy \
         (\"_nurt_pipeline\", \"_nurt_epoch\", \"_nurt_segment\")"
    );
    database
        .admin()
        .await
        .batch_execute(&copied)
        .await
        .expect("the copy is made");
    drop(opened(&*destination, "mine").await);
    let kept = database
        .admin()
        .await
        .query(
            "SELECT 1 FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid \
             JOIN pg_class r ON r.oid = x.indrelid WHERE i.relname = $1 AND r.relname = 't_copy'",
            &[&index],
        )
        .await
        .expect("the catalog answers");
    assert_eq!(kept.len(), 1, "{index} on t_copy");
}

#[tokio::test]
async fn a_first_open_beside_a_users_index_led_by_the_pipeline_column_leaves_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    // Before any pipeline opens, so no table of the destination's catalog stands.
    let users = "CREATE TABLE audit (id bigint PRIMARY KEY, \"_nurt_pipeline\" text); \
                 CREATE INDEX audit_by_pipeline ON audit (\"_nurt_pipeline\")";
    database
        .admin()
        .await
        .batch_execute(users)
        .await
        .expect("a table of the user's");
    let destination = connected(&database).await;
    drop(opened(&*destination, "mine").await);
    let kept = database
        .admin()
        .await
        .query(
            "SELECT 1 FROM pg_class WHERE relname = 'audit_by_pipeline'",
            &[],
        )
        .await
        .expect("the catalog answers");
    assert_eq!(kept.len(), 1);
}

#[tokio::test]
async fn an_open_that_may_not_drop_a_staged_index_fails_and_keeps_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut first = opened(&*destination, "mine").await;
    created(&mut first, "t").await;
    let index = made_before(&database, "t").await;
    // Another role's now, the destination's keeping every privilege on it, so it locks the
    // staging but may not drop its index, which only the owner may: no lock another session
    // holds, so the open is refused rather than leaving the index to a later one.
    let handed = format!(
        "ALTER TABLE \"_nurt_staging__t\" OWNER TO CURRENT_USER; \
         GRANT ALL ON \"_nurt_staging__t\" TO \"{}\"",
        database.user
    );
    database
        .admin()
        .await
        .batch_execute(&handed)
        .await
        .expect("the staging changes hands");
    let context = OpenContext {
        pipeline: PipelineId::parse("mine").expect("a pipeline id"),
    };
    let Err(refused) = time::timeout(PATIENCE, destination.open(&context))
        .await
        .expect("the open waits for no lock")
    else {
        panic!("the open is refused");
    };
    assert_eq!(refused.code(), Some("permission_denied"), "{refused}");
    assert!(indexes(&database, "t").await.contains(&index), "kept");
}

#[tokio::test]
async fn an_open_leaves_a_staging_another_session_holds_to_a_later_open() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let destination = connected(&database).await;
    let mut first = opened(&*destination, "mine").await;
    created(&mut first, "t").await;
    let index = made_before(&database, "t").await;
    // A reader of the staging, whose lock the drop's would wait for.
    let reader = database.admin().await;
    reader
        .batch_execute("BEGIN; SELECT count(*) FROM \"_nurt_staging__t\"")
        .await
        .expect("the staging is read");
    drop(opened(&*destination, "mine").await);
    assert!(indexes(&database, "t").await.contains(&index), "kept");
    reader
        .batch_execute("ROLLBACK")
        .await
        .expect("the reader ends");
    drop(opened(&*destination, "mine").await);
    assert!(!indexes(&database, "t").await.contains(&index), "dropped");
}
