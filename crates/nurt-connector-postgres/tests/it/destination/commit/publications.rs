//! A commit, a schema change or a table writer's readying Postgres refuses with `55000`
//! for a publication that takes a table without a replica identity, which no check before it saw:
//! told, once its transaction ended, as the refusal it is where the refused statement deletes
//! from or updates such a table, in each shape the planner's statements do, Postgres's own error
//! its source, and as Postgres's own error where it is not that, whatever else is exposed.

use std::error::Error as _;

use connectors_testkit::Postgres;
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::{ConnectorError, ConnectorErrorKind, GenerationId, TableRef};
use serde_json::json;

use super::merges::{upserts, versioned, versions};
use super::{Committing, NAMED, SEQUENCED, creating, keyed, named, refused, sequenced, set, table};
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

/// `error`, a refusal told as `kind` and `code`, whose source is Postgres's own, `55000`.
fn told(error: &ConnectorError, (kind, code): (ConnectorErrorKind, &str)) {
    assert_eq!((error.kind(), error.code()), (kind, Some(code)), "{error}");
    let source = error.source().map(ToString::to_string);
    assert!(
        source
            .as_deref()
            .is_some_and(|source| source.contains("55000")),
        "{error}: {source:?}"
    );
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
    committing
        .database
        .execute(
            "ALTER TABLE _nurt_staging__t REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await;
    let meta = committing.meta(&[1]);
    let pending = refused(committing.commit(&meta).await);
    told(
        &pending,
        (ConnectorErrorKind::Transient, "identity_pending"),
    );
    let gave = "this session gave _nurt_staging__t one";
    assert!(pending.to_string().contains(gave), "{pending}");
    assert_eq!(identity(&committing, "_nurt_staging__t").await, "f");
    // The engine sends it again on the same session.
    committing
        .commit(&meta)
        .await
        .expect("the commit sent again lands");
    assert_eq!(committing.rows("SELECT count(*)::text FROM t").await, ["2"]);
}

#[tokio::test]
async fn a_table_left_without_an_identity_that_another_session_holds_is_told_how_to_give_one() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    committing
        .database
        .execute(
            "ALTER TABLE _nurt_staging__t REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await;
    // A session that holds the staging table, as an autovacuum of it would: a commit's delete
    // waits for it no more than an insert does, and the classifier's lock, taken without
    // waiting, is refused.
    let reader = committing.database.admin().await;
    reader
        .batch_execute("BEGIN; LOCK TABLE _nurt_staging__t IN ACCESS SHARE MODE")
        .await
        .expect("the staging table is held");
    let meta = committing.meta(&[1]);
    let held = refused(committing.commit(&meta).await);
    told(&held, (ConnectorErrorKind::Transient, "identity_pending"));
    let left = "another session held a lock on _nurt_staging__t, left without one";
    assert!(held.to_string().ends_with(left), "{held}");
    // Run by hand, the statement its hint gives waits for the lock, and every later reader and
    // writer of the table queues behind it as it does.
    let hint = held.hint().unwrap_or_default();
    for clause in [
        &format!("to give one now, run {}", remedy("_nurt_staging__t")),
        "after SET lock_timeout = '1s', again until it lands",
        "every later reader and writer of the table queues behind it as it waits",
    ] {
        assert!(hint.contains(clause), "{hint}");
    }
    assert_eq!(identity(&committing, "_nurt_staging__t").await, "d");
    reader.batch_execute("COMMIT").await.expect("the hold ends");
    let pending = refused(committing.commit(&meta).await);
    let gave = "this session gave _nurt_staging__t one";
    assert!(pending.to_string().contains(gave), "{pending}");
    committing
        .commit(&meta)
        .await
        .expect("the commit sent again lands");
}

#[tokio::test]
async fn a_table_whose_identity_was_taken_as_it_loaded_is_told_the_statement_that_gives_it_one() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let k = keyed("k");
    committing.create(&k, &SEQUENCED).await;
    committing
        .database
        .execute("CREATE PUBLICATION every FOR ALL TABLES")
        .await;
    committing.stage(&k, 1, sequenced(&[1, 2])).await;
    // Taken after its table writer opened, which found it.
    committing
        .database
        .execute("ALTER TABLE k REPLICA IDENTITY NOTHING")
        .await;
    let meta = committing.meta(&[1]);
    let taken = refused(committing.commit(&meta).await);
    told(
        &taken,
        (ConnectorErrorKind::Config, "publication_needs_identity"),
    );
    let statement = "ALTER TABLE \"public\".\"k\" REPLICA IDENTITY FULL";
    assert!(
        taken.hint().is_some_and(|hint| hint.contains(statement)),
        "{taken}: {:?}",
        taken.hint()
    );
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
    committing
        .database
        .execute("ALTER TABLE t REPLICA IDENTITY NOTHING; CREATE PUBLICATION every FOR ALL TABLES")
        .await;
    // A generation no row reached was never made: ending it empties the table it replaces.
    let mut meta = committing.meta(&[]);
    meta.finish_generations = vec![(t.path.clone(), GenerationId(9))];
    let taken = refused(committing.commit(&meta).await);
    told(
        &taken,
        (ConnectorErrorKind::Config, "publication_needs_identity"),
    );
    let statement = "ALTER TABLE \"public\".\"t\" REPLICA IDENTITY FULL";
    assert!(
        taken.hint().is_some_and(|hint| hint.contains(statement)),
        "{taken}: {:?}",
        taken.hint()
    );
    assert_eq!(committing.rows("SELECT count(*)::text FROM t").await, ["2"]);
}

/// The statement that gives the table `table` of `public` all its columns as its identity.
fn remedy(table: &str) -> String {
    format!("ALTER TABLE \"public\".\"{table}\" REPLICA IDENTITY FULL")
}

/// `error`, refused for `table`, whose identity a user took: `Config`, its hint the statement
/// that gives it one.
fn taken_from(error: &ConnectorError, table: &str) {
    told(
        error,
        (ConnectorErrorKind::Config, "publication_needs_identity"),
    );
    let hint = error.hint().unwrap_or_default();
    assert!(hint.contains(&remedy(table)), "{error}: {hint}");
}

#[tokio::test]
async fn a_history_whose_identity_was_taken_is_refused_as_a_commit_closes_its_versions() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let versions = versions();
    committing.create(&versions, &versioned()).await;
    committing
        .stage(&versions, 1, upserts(&[(1, "a", 1)], 10))
        .await;
    committing.publish(&[1]).await;
    committing
        .stage(&versions, 2, upserts(&[(1, "a2", 2)], 20))
        .await;
    // Taken after its table writer opened, which found it: an update closes the open version.
    committing
        .database
        .execute(
            "ALTER TABLE versions REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION updates FOR TABLE versions WITH (publish = 'update')",
        )
        .await;
    let meta = committing.meta(&[2]);
    taken_from(&refused(committing.commit(&meta).await), "versions");
    let count = "SELECT count(*)::text FROM versions";
    assert_eq!(committing.rows(count).await, ["1"]);
}

#[tokio::test]
async fn a_catalog_table_whose_identity_was_taken_after_the_open_is_refused_as_a_commit_changes_it()
{
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    // `_nurt_segments`, which a commit forgets what it published from, and `_nurt_epochs`, whose
    // fence row it lands in.
    for (catalog, published) in [("_nurt_segments", "delete"), ("_nurt_epochs", "update")] {
        let mut committing = Committing::new(postgres).await;
        let t = table("t");
        committing.create(&t, &NAMED).await;
        committing.stage(&t, 1, named(&[1])).await;
        committing
            .database
            .execute(&format!(
                "ALTER TABLE {catalog} REPLICA IDENTITY NOTHING; \
                 CREATE PUBLICATION catalog FOR TABLE {catalog} WITH (publish = '{published}')"
            ))
            .await;
        let meta = committing.meta(&[1]);
        taken_from(&refused(committing.commit(&meta).await), catalog);
        assert_eq!(committing.rows("SELECT count(*)::text FROM t").await, ["0"]);
    }
}

/// A user's taking of the identity of `_nurt_tables` in `committing`'s database, under a
/// publication of its updates, after the session opened.
async fn registrations_taken(committing: &Committing) {
    committing
        .database
        .execute(
            "ALTER TABLE _nurt_tables REPLICA IDENTITY NOTHING; \
         CREATE PUBLICATION registrations FOR TABLE _nurt_tables WITH (publish = 'update')",
        )
        .await;
}

#[tokio::test]
async fn registrations_whose_identity_was_taken_are_refused_as_a_create_registers_a_table() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    registrations_taken(&committing).await;
    // A registration is an insert that a conflict with one standing updates.
    let created = committing
        .opened
        .session
        .apply_schema(&creating(&table("t"), &NAMED))
        .await
        .expect_err("the create is refused");
    taken_from(&created, "_nurt_tables");
    assert!(!committing.exists("t").await);
}

#[tokio::test]
async fn registrations_whose_identity_was_taken_are_refused_as_a_generation_is_readied() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    registrations_taken(&committing).await;
    let generation = TableRef {
        generation: Some(GenerationId(1)),
        ..t
    };
    // Readying the generation registers it in place of the table, which updates the table's row.
    let readied = committing.opened.session.writer(&generation).await;
    let Err(readied) = readied else {
        panic!("the readying of the generation is not refused");
    };
    taken_from(&readied, "_nurt_tables");
}

#[tokio::test]
async fn an_abandon_from_a_table_left_without_an_identity_is_refused_until_it_has_one() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    committing
        .database
        .execute(
            "ALTER TABLE _nurt_staging__t REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await;
    // The load abandons what it staged, which deletes it from the staging table.
    let mut meta = committing.meta(&[]);
    meta.abandoned = set(&[1]);
    let pending = refused(committing.commit(&meta).await);
    told(
        &pending,
        (ConnectorErrorKind::Transient, "identity_pending"),
    );
    assert_eq!(identity(&committing, "_nurt_staging__t").await, "f");
    committing
        .commit(&meta)
        .await
        .expect("the commit sent again lands");
    assert_eq!(committing.staged("t").await, 0);
}

/// Makes a trigger refuse every row inserted into `t` with `55000`, in `committing`'s database,
/// beside a publication of every table and `taken`, statements that leave a table without an
/// identity.
async fn refusing(committing: &Committing, taken: &str) {
    committing
        .database
        .execute(&format!(
            "CREATE FUNCTION refusing() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'not now' USING ERRCODE = '55000'; END $$; \
             CREATE TRIGGER refusing BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION refusing(); \
             CREATE PUBLICATION every FOR ALL TABLES; {taken}"
        ))
        .await;
}

#[tokio::test]
async fn a_55000_of_another_cause_beside_a_pending_table_stays_postgres_s_own() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    // The commit would delete from the staging table, but its insert is refused first.
    refusing(
        &committing,
        "ALTER TABLE _nurt_staging__t REPLICA IDENTITY DEFAULT",
    )
    .await;
    let meta = committing.meta(&[1]);
    untold(&refused(committing.commit(&meta).await));
    assert_eq!(identity(&committing, "_nurt_staging__t").await, "d");
}

#[tokio::test]
async fn a_55000_of_another_cause_beside_a_taken_table_stays_postgres_s_own() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    // An appended table, which a commit only inserts into.
    refusing(&committing, "ALTER TABLE t REPLICA IDENTITY NOTHING").await;
    let meta = committing.meta(&[1]);
    untold(&refused(committing.commit(&meta).await));
}

#[tokio::test]
async fn a_55000_of_another_cause_on_a_delete_from_a_table_with_an_identity_stays_postgres_s_own() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    // The commit's delete from staging, which has its identity, is refused by a trigger before
    // the commit forgets its segment, beside `_nurt_segments`, which has none: only the table the
    // refused statement deletes from is read.
    committing
        .database
        .execute(
            "CREATE FUNCTION refusing() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'not now' USING ERRCODE = '55000'; END $$; \
         CREATE TRIGGER refusing BEFORE DELETE ON _nurt_staging__t \
         FOR EACH ROW EXECUTE FUNCTION refusing(); \
         ALTER TABLE _nurt_segments REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await;
    let meta = committing.meta(&[1]);
    untold(&refused(committing.commit(&meta).await));
    assert_eq!(identity(&committing, "_nurt_segments").await, "d");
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
    committing
        .database
        .execute(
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
    committing
        .database
        .execute(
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

/// The rows a load stages where its commit would empty its staging: as many as a staging alone in
/// a commit must hold to be emptied.
const ALONE: i64 = 10_000;

/// A batch of [`ALONE`] ids and their names, from `first`.
fn alone(first: i64) -> RecordBatch {
    let ids: Vec<i64> = (first..first + ALONE).collect();
    named(&ids)
}

#[tokio::test]
async fn a_55000_after_a_refused_lock_is_told_as_the_refusal_that_ended_the_commit() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, alone(0)).await;
    committing
        .database
        .execute(
            "ALTER TABLE _nurt_staging__t REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await;
    // A reader of the staging refuses the commit's lock of it, so the commit deletes from it
    // instead, which Postgres refuses: the lock's refusal, recovered, is not what is told.
    let reader = committing.database.admin().await;
    reader
        .batch_execute("BEGIN; SELECT count(*) FROM \"_nurt_staging__t\"")
        .await
        .expect("the staging is read");
    let meta = committing.meta(&[1]);
    let pending = refused(committing.commit(&meta).await);
    told(
        &pending,
        (ConnectorErrorKind::Transient, "identity_pending"),
    );
    reader
        .batch_execute("ROLLBACK")
        .await
        .expect("the reader ends");
}

#[tokio::test]
async fn a_55000_after_an_emptying_is_told_as_the_refusal_it_is() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, alone(0)).await;
    // The commit empties its staging, then forgets its segment, which Postgres refuses.
    committing
        .database
        .execute(
            "ALTER TABLE _nurt_segments REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await;
    let meta = committing.meta(&[1]);
    let pending = refused(committing.commit(&meta).await);
    told(
        &pending,
        (ConnectorErrorKind::Transient, "identity_pending"),
    );
    assert_eq!(identity(&committing, "_nurt_segments").await, "f");
    // The emptying rolled back with the commit, so the commit sent again publishes every row.
    committing
        .commit(&meta)
        .await
        .expect("the commit sent again lands");
    let published = committing.rows("SELECT count(*)::text FROM t").await;
    assert_eq!(published, [ALONE.to_string()]);
    assert_eq!(committing.staged("t").await, 0);
}

#[tokio::test]
async fn a_delete_owed_before_another_stagings_lock_is_refused_as_itself() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let (a, b) = (table("a"), table("b"));
    committing.create(&a, &NAMED).await;
    committing.create(&b, &NAMED).await;
    // `a` has a segment staged after the commit's, so the commit deletes from its staging, in
    // the flight that then locks the staging of `b`, alone in the commit.
    committing.stage(&a, 1, alone(0)).await;
    committing.stage(&a, 2, alone(ALONE)).await;
    committing.stage(&b, 1, alone(0)).await;
    committing
        .database
        .execute(
            "ALTER TABLE _nurt_staging__a REPLICA IDENTITY DEFAULT; \
         CREATE PUBLICATION every FOR ALL TABLES",
        )
        .await;
    let meta = committing.meta(&[1]);
    let pending = refused(committing.commit(&meta).await);
    told(
        &pending,
        (ConnectorErrorKind::Transient, "identity_pending"),
    );
    assert_eq!(identity(&committing, "_nurt_staging__a").await, "f");
    committing
        .commit(&meta)
        .await
        .expect("the commit sent again lands");
    let rows = |table: &str| format!("SELECT count(*)::text FROM {table}");
    assert_eq!(committing.rows(&rows("a")).await, [ALONE.to_string()]);
    assert_eq!(committing.rows(&rows("b")).await, [ALONE.to_string()]);
}
