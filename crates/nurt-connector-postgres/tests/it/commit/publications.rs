//! A commit Postgres refuses with `55000` for a publication that takes a table without a replica
//! identity, which no check before the commit saw: told, once its transaction ended, as the
//! refusal it is, and as Postgres's own error where it is not that.

use connectors_testkit::Postgres;
use nurt_connector::{ConnectorError, ConnectorErrorKind, GenerationId};
use serde_json::json;

use super::{Committing, NAMED, SEQUENCED, execute, keyed, named, refused, sequenced, table};
use crate::config;

/// The replica identity of the table `table` of `public` in `committing`'s database.
async fn identity(committing: &Committing, table: &str) -> String {
    let rows = committing
        .rows(&format!(
            "SELECT relreplident::text FROM pg_class \
             WHERE relnamespace = 'public'::regnamespace AND relname = '{table}'"
        ))
        .await;
    rows.into_iter().next().expect("the table stands")
}

/// `error`, Postgres's own refusal of a commit with `55000`, untold.
fn untold(error: &ConnectorError) {
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Internal, None),
        "{error}"
    );
    assert!(error.to_string().contains("55000"), "{error}");
}

#[tokio::test]
async fn a_table_left_without_an_identity_is_given_one_and_the_commit_sent_again_lands() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    // Made after the session opened: a publication of every table, and a staging table with the
    // identity of one a database made before holds.
    execute(
        &committing.database,
        "ALTER TABLE _nurt_staging__t REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES",
    )
    .await;
    let meta = committing.meta(&[1]);
    let pending = refused(committing.commit(&meta).await);
    assert_eq!(
        (pending.kind(), pending.code()),
        (ConnectorErrorKind::Transient, Some("identity_pending")),
        "{pending}"
    );
    assert!(
        pending.to_string().contains("_nurt_staging__t"),
        "{pending}"
    );
    assert_eq!(identity(&committing, "_nurt_staging__t").await, "f");
    // The engine sends it again on the same session.
    committing
        .commit(&meta)
        .await
        .expect("the commit sent again lands");
    assert_eq!(committing.rows("SELECT count(*)::text FROM t").await, ["2"]);
}

#[tokio::test]
async fn a_table_whose_identity_was_taken_as_it_loaded_is_told_the_statement_that_gives_it_one() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let k = keyed("k");
    committing.create(&k, &SEQUENCED).await;
    execute(
        &committing.database,
        "CREATE PUBLICATION every FOR ALL TABLES",
    )
    .await;
    committing.stage(&k, 1, sequenced(&[1, 2])).await;
    // Taken after its table writer opened, which found it.
    execute(
        &committing.database,
        "ALTER TABLE k REPLICA IDENTITY NOTHING",
    )
    .await;
    let meta = committing.meta(&[1]);
    let taken = refused(committing.commit(&meta).await);
    assert_eq!(
        (taken.kind(), taken.code()),
        (
            ConnectorErrorKind::Config,
            Some("publication_needs_identity")
        ),
        "{taken}"
    );
    let statement = "ALTER TABLE \"public\".\"k\" REPLICA IDENTITY FULL";
    assert!(taken.to_string().contains(statement), "{taken}");
    assert_eq!(committing.rows("SELECT count(*)::text FROM k").await, ["0"]);
    assert_eq!(committing.staged("k").await, 2);
}

#[tokio::test]
async fn a_replaced_table_whose_identity_was_taken_is_refused_as_a_commit_empties_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    committing.publish(&[1]).await;
    execute(
        &committing.database,
        "ALTER TABLE t REPLICA IDENTITY NOTHING; CREATE PUBLICATION every FOR ALL TABLES",
    )
    .await;
    // A generation no row reached was never made: ending it empties the table it replaces.
    let mut meta = committing.meta(&[]);
    meta.finish_generations = vec![(t.path.clone(), GenerationId(9))];
    let taken = refused(committing.commit(&meta).await);
    assert_eq!(
        (taken.kind(), taken.code()),
        (
            ConnectorErrorKind::Config,
            Some("publication_needs_identity")
        ),
        "{taken}"
    );
    let statement = "ALTER TABLE \"public\".\"t\" REPLICA IDENTITY FULL";
    assert!(taken.to_string().contains(statement), "{taken}");
    assert_eq!(committing.rows("SELECT count(*)::text FROM t").await, ["2"]);
}

#[tokio::test]
async fn a_refusal_of_another_cause_stays_postgres_s_own() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    // A trigger that refuses every row with 55000, beside a publication every table answers.
    execute(
        &committing.database,
        "CREATE FUNCTION refusing() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'not now' USING ERRCODE = '55000'; END $$; \
         CREATE TRIGGER refusing BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION refusing(); \
         CREATE PUBLICATION every FOR ALL TABLES",
    )
    .await;
    committing.stage(&t, 1, named(&[1])).await;
    let meta = committing.meta(&[1]);
    untold(&refused(committing.commit(&meta).await));
}

#[tokio::test]
async fn a_refusal_of_another_state_is_not_read_for_identities() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    // A staging table without an identity under a publication of every table, which the commit
    // would delete from, but a trigger refuses its rows with a value's error first.
    execute(
        &committing.database,
        "ALTER TABLE _nurt_staging__t REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES; \
         CREATE FUNCTION refusing() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'not this' USING ERRCODE = '22012'; END $$; \
         CREATE TRIGGER refusing BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION refusing()",
    )
    .await;
    let meta = committing.meta(&[1]);
    let error = refused(committing.commit(&meta).await);
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Data, Some("value_refused")),
        "{error}"
    );
    assert_eq!(identity(&committing, "_nurt_staging__t").await, "d");
}

#[tokio::test]
async fn a_refusal_whose_tables_cannot_be_read_stays_postgres_s_own() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut configured = config(&database);
    configured["timeouts"] = json!({ "lock": "1s" });
    let mut committing = Committing::with(database, configured).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    execute(
        &committing.database,
        "ALTER TABLE _nurt_staging__t REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES",
    )
    .await;
    // Another session holds the schema's lock, which the read of what was refused takes, and an
    // appending commit does not.
    let holder = committing.database.admin().await;
    holder
        .batch_execute(
            "SELECT pg_catalog.pg_advisory_lock(\
             pg_catalog.hashtextextended('sh.nurt.postgres/public', 0))",
        )
        .await
        .expect("the schema's lock is held");
    let meta = committing.meta(&[1]);
    untold(&refused(committing.commit(&meta).await));
    assert_eq!(identity(&committing, "_nurt_staging__t").await, "d");
}
