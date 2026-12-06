//! What a commit checks of an append before it lands: that its insert inserted the rows its
//! segments staged, unless a trigger or a rule of the table may change what an insert counts, in
//! which case the commit lands uncounted and deletes its staging rather than emptying it.

use connectors_testkit::Postgres;
use nurt_connector::ConnectorErrorKind;

use super::{Committing, NAMED, PIPELINE, execute, named, refused, table};

/// What the commit of `committing`'s segment 1, of the two rows `t` staged, comes to where the
/// database counts its insert as having inserted `inserted`: refused as `Internal` before it
/// lands, its staging as it was.
async fn refused_as_counted(committing: &mut Committing, inserted: u64) {
    let meta = committing.meta(&[1]);
    let error = refused(committing.commit(&meta).await);
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    assert_eq!(
        error.to_string(),
        format!(
            "table t: the commit inserted {inserted} rows where its segments staged 2, as where a \
             staged row was changed outside the destination"
        )
    );
    assert!(committing.table("t", "id", "id").await.is_empty());
    assert_eq!(committing.recorded().await, ["(1,t)"]);
    assert_eq!(committing.reopen().await.landed, None);
}

#[tokio::test]
async fn a_commit_whose_append_inserted_fewer_rows_than_staged_lands_nothing() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    // Triggers that cannot change what an insert counts leave the count checked: one disabled,
    // and one that fires after each row.
    execute(
        &committing.database,
        "CREATE FUNCTION passed() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$; \
         CREATE TRIGGER disabled BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION passed(); \
         ALTER TABLE t DISABLE TRIGGER disabled; \
         CREATE TRIGGER after AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION passed()",
    )
    .await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    execute(
        &committing.database,
        "DELETE FROM \"_nurt_staging__t\" WHERE id = 1",
    )
    .await;
    refused_as_counted(&mut committing, 1).await;
}

#[tokio::test]
async fn a_commit_whose_append_inserted_more_rows_than_staged_lands_nothing() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    // A row staged behind the destination as the commit's own, which no record names.
    let epoch = committing.opened.epoch.0;
    execute(
        &committing.database,
        &format!(
            "INSERT INTO \"_nurt_staging__t\" (\"_nurt_pipeline\", \"_nurt_epoch\", \
             \"_nurt_segment\", \"_nurt_generation\", id, name) \
             VALUES ('{PIPELINE}', {epoch}, 1, NULL, 3, 'n3')"
        ),
    )
    .await;
    refused_as_counted(&mut committing, 3).await;
}

/// The rows a load stages for the test of a table that inserts otherwise: as many as a staging
/// alone in its commit must hold to be emptied.
const ROWS: i64 = 10_000;

#[tokio::test]
async fn a_target_with_an_insert_trigger_is_published_and_its_staging_deleted() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    // A trigger that puts each row elsewhere and inserts none, and a rule that does so instead.
    let redirections = [
        "CREATE FUNCTION elsewhere() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         INSERT INTO elsewhere VALUES (NEW.id, NEW.name); RETURN NULL; END $$; \
         CREATE TRIGGER elsewhere BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION elsewhere()",
        "CREATE RULE elsewhere AS ON INSERT TO t DO INSTEAD \
         INSERT INTO elsewhere VALUES (NEW.id, NEW.name)",
    ];
    for redirection in redirections {
        let mut committing = Committing::new(postgres).await;
        let t = table("t");
        committing.create(&t, &NAMED).await;
        execute(
            &committing.database,
            &format!(
                "CREATE TABLE elsewhere (id bigint, name text); \
                 GRANT INSERT ON elsewhere TO PUBLIC; {redirection}"
            ),
        )
        .await;
        let ids: Vec<i64> = (0..ROWS).collect();
        committing.stage(&t, 1, named(&ids)).await;
        let receipt = committing.publish(&[1]).await;
        assert_eq!(i64::try_from(receipt.rows), Ok(ROWS), "{redirection}");
        assert!(committing.table("t", "id", "id").await.is_empty());
        let moved = committing
            .rows("SELECT count(*)::text FROM elsewhere")
            .await;
        assert_eq!(moved, [ROWS.to_string()], "{redirection}");
        assert_eq!(committing.staged("t").await, 0, "{redirection}");
        assert!(committing.recorded().await.is_empty(), "{redirection}");
    }
}
