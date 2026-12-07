//! What a commit clears from staging once it has published every table: the rows it published
//! and those its abandoned segments staged, whatever the table's write mode, and never the rows
//! of a segment staged after it, which the next commit publishes once.

use std::sync::Arc;

use connectors_testkit::Postgres;
use nurt_connector::arrow_array::{
    ArrayRef, BinaryArray, Int8Array, Int64Array, RecordBatch, StringArray,
};
use nurt_connector::{
    ChangeColumns, ChangeOp, ConnectorErrorKind, Deletion, LogicalType, TableRef,
};

use super::{Committing, batch, keyed, refused, set, table};
use crate::config;

/// The rows a segment of these tests stages: as many as a staging alone in a commit must hold to
/// be emptied rather than deleted from.
const ROWS: i64 = 10_000;

/// How a table of these tests takes its rows.
#[derive(Clone, Copy, Debug)]
enum Kind {
    /// Each row appended.
    Append,
    /// One row a key, the newest by sequence.
    Merge,
    /// A change stream, its deletes removing rows.
    HardChanges,
    /// A change stream, its deletes marking rows deleted.
    SoftChanges,
}

/// Every kind, each a staging the commit counts differently.
const KINDS: [Kind; 4] = [
    Kind::Append,
    Kind::Merge,
    Kind::HardChanges,
    Kind::SoftChanges,
];

impl Kind {
    /// The table `name`, taking its rows as this kind does.
    fn table(self, name: &str) -> TableRef {
        let deletion = match self {
            Self::Append => return table(name),
            Self::Merge => return keyed(name),
            Self::HardChanges => Deletion::Hard,
            Self::SoftChanges => Deletion::Soft {
                at: "deleted_at".into(),
            },
        };
        let mut changes = keyed(name);
        if let Some(key) = &mut changes.merge {
            key.changes = Some(ChangeColumns {
                op: "op".into(),
                unchanged: None,
                deletion,
            });
        }
        changes
    }

    /// The columns of the table, every one nullable.
    fn columns(self) -> Vec<(&'static str, LogicalType)> {
        let mut columns = vec![("id", LogicalType::Int64), ("name", LogicalType::Utf8)];
        if !matches!(self, Self::Append) {
            columns.push(("seq", LogicalType::Binary));
        }
        if matches!(self, Self::SoftChanges) {
            columns.push(("deleted_at", LogicalType::Int64));
        }
        columns
    }

    /// A batch of a row each of `ids`, each a key's first, inserted where the table takes
    /// changes.
    fn rows(self, ids: std::ops::Range<i64>) -> RecordBatch {
        let ids: Vec<i64> = ids.collect();
        let names = ids.iter().map(|id| format!("n{id}"));
        let mut columns: Vec<(&str, ArrayRef)> = vec![
            ("id", Arc::new(Int64Array::from(ids.clone()))),
            ("name", Arc::new(StringArray::from_iter_values(names))),
        ];
        if !matches!(self, Self::Append) {
            let seqs = ids.iter().map(|id| sequence(*id));
            columns.push(("seq", Arc::new(BinaryArray::from_iter_values(seqs))));
        }
        if matches!(self, Self::HardChanges | Self::SoftChanges) {
            let inserts = vec![ChangeOp::Insert.code(); ids.len()];
            columns.push(("op", Arc::new(Int8Array::from(inserts))));
        }
        if matches!(self, Self::SoftChanges) {
            let undeleted: Vec<Option<i64>> = vec![None; ids.len()];
            columns.push(("deleted_at", Arc::new(Int64Array::from(undeleted))));
        }
        batch(columns)
    }
}

/// The 16-byte sequence of the row of `id`: its id, big-endian, in its last eight bytes.
fn sequence(id: i64) -> [u8; 16] {
    let mut sequence = [0; 16];
    sequence[8..].copy_from_slice(&id.to_be_bytes());
    sequence
}

/// The integer the query `sql` answers, its only value.
async fn counted(committing: &Committing, sql: &str) -> i64 {
    let rows = committing.rows(&format!("SELECT ({sql})::text")).await;
    rows[0].parse().expect("a count")
}

/// What the staging of `t` holds: its rows of each of the segments `segments`, then all of its
/// rows.
async fn staged(committing: &Committing, segments: &[u64]) -> Vec<i64> {
    let mut held = Vec::new();
    for segment in segments {
        let sql = format!(
            "SELECT count(*) FROM \"_nurt_staging__t\" WHERE \"_nurt_segment\" = {segment}"
        );
        held.push(counted(committing, &sql).await);
    }
    held.push(counted(committing, "SELECT count(*) FROM \"_nurt_staging__t\"").await);
    held
}

/// The file the staging of `t` holds its rows in, which emptying it replaces and deleting from it
/// keeps.
async fn filenode(committing: &Committing) -> String {
    let sql = "SELECT pg_relation_filenode('\"_nurt_staging__t\"')::text";
    committing.rows(sql).await.remove(0)
}

#[tokio::test]
async fn a_commit_keeps_the_segments_staged_after_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for kind in KINDS {
        let mut committing = Committing::new(postgres).await;
        let t = kind.table("t");
        committing.create(&t, &kind.columns()).await;
        committing.stage(&t, 1, kind.rows(0..ROWS)).await;
        committing.stage(&t, 2, kind.rows(ROWS..2 * ROWS)).await;
        let staging = filenode(&committing).await;
        let first = committing.publish(&[1]).await;
        assert_eq!(i64::try_from(first.rows), Ok(ROWS), "{kind:?}");
        assert_eq!(counted(&committing, "SELECT count(*) FROM t").await, ROWS);
        // Only the segment staged after it, whole, deleted around.
        assert_eq!(
            staged(&committing, &[2]).await,
            [ROWS, ROWS],
            "{kind:?}: the staging after the first commit"
        );
        assert_eq!(committing.recorded().await, ["(2,t)"], "{kind:?}");
        assert_eq!(
            filenode(&committing).await,
            staging,
            "{kind:?}: deleted from"
        );
        committing.publish(&[2]).await;
        let published = "SELECT count(DISTINCT id) FROM t WHERE id >= 0 AND id < 20000";
        assert_eq!(counted(&committing, published).await, 2 * ROWS, "{kind:?}");
        assert_eq!(
            counted(&committing, "SELECT count(*) FROM t").await,
            2 * ROWS,
            "{kind:?}: each row published once"
        );
        assert_eq!(staged(&committing, &[]).await, [0], "{kind:?}");
        assert!(committing.recorded().await.is_empty(), "{kind:?}");
        // The second commit, alone in its staging, empties it.
        assert_ne!(filenode(&committing).await, staging, "{kind:?}: emptied");
    }
}

#[tokio::test]
async fn a_commit_alone_in_its_staging_empties_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for kind in KINDS {
        let mut committing = Committing::new(postgres).await;
        let t = kind.table("t");
        committing.create(&t, &kind.columns()).await;
        committing.stage(&t, 1, kind.rows(0..ROWS)).await;
        let staging = filenode(&committing).await;
        let receipt = committing.publish(&[1]).await;
        assert_eq!(i64::try_from(receipt.rows), Ok(ROWS), "{kind:?}");
        assert_eq!(counted(&committing, "SELECT count(*) FROM t").await, ROWS);
        assert_eq!(staged(&committing, &[]).await, [0], "{kind:?}");
        assert_ne!(filenode(&committing).await, staging, "{kind:?}: emptied");
        assert!(committing.recorded().await.is_empty(), "{kind:?}");
    }
}

#[tokio::test]
async fn a_lone_append_reads_its_staging_in_order_and_a_later_publish_by_its_index() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let (a, b) = (table("a"), table("b"));
    for appended in [&a, &b] {
        committing.create(appended, &Kind::Append.columns()).await;
    }
    // What each append's insert runs under: a trigger once a statement, which changes no count.
    committing
        .database
        .execute(
            "CREATE TABLE seen (appended text, indexed text, bitmapped text); \
         GRANT INSERT ON seen TO PUBLIC; \
         CREATE FUNCTION seen() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         INSERT INTO seen VALUES (TG_TABLE_NAME, current_setting('enable_indexscan'), \
         current_setting('enable_bitmapscan')); RETURN NULL; END $$; \
         CREATE TRIGGER seen AFTER INSERT ON a FOR EACH STATEMENT EXECUTE FUNCTION seen(); \
         CREATE TRIGGER seen AFTER INSERT ON b FOR EACH STATEMENT EXECUTE FUNCTION seen()",
        )
        .await;
    // `a` alone in its staging; `b` with a segment staged after the commit's.
    committing.stage(&a, 1, Kind::Append.rows(0..ROWS)).await;
    committing.stage(&b, 1, Kind::Append.rows(0..ROWS)).await;
    committing
        .stage(&b, 2, Kind::Append.rows(ROWS..2 * ROWS))
        .await;
    committing.publish(&[1]).await;
    let seen = committing
        .rows("SELECT row(appended, indexed, bitmapped)::text FROM seen ORDER BY appended")
        .await;
    assert_eq!(seen, ["(a,off,off)", "(b,on,on)"]);
}

/// Records in `scans` the scans of the staging of `t` its backend counted before and after each
/// insert into `t`, by triggers once a statement, which change no count; and turns autovacuum
/// off on that staging, whose lock would refuse an emptying a test does not refuse.
async fn counting_scans(committing: &Committing) {
    committing
        .database
        .execute(
            "ALTER TABLE \"_nurt_staging__t\" SET (autovacuum_enabled = false); \
         CREATE TABLE scans (n bigserial, at text, seq bigint, idx bigint); \
         GRANT INSERT ON scans TO PUBLIC; GRANT USAGE ON SEQUENCE scans_n_seq TO PUBLIC; \
         CREATE FUNCTION scans() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
         INSERT INTO scans (at, seq, idx) VALUES (TG_WHEN, \
         (SELECT seq_scan FROM pg_stat_xact_user_tables WHERE relname = '_nurt_staging__t'), \
         (SELECT idx_scan FROM pg_stat_xact_user_tables WHERE relname = '_nurt_staging__t')); \
         RETURN NULL; END $$; \
         CREATE TRIGGER scans_before BEFORE INSERT ON t FOR EACH STATEMENT \
         EXECUTE FUNCTION scans(); \
         CREATE TRIGGER scans_after AFTER INSERT ON t FOR EACH STATEMENT \
         EXECUTE FUNCTION scans()",
        )
        .await;
}

/// How each insert into `t` read its staging, `sequential` or `index`, from what
/// [`counting_scans`] recorded: the backend's counts not yet reported run on across
/// transactions, so an insert's are the difference of its two.
async fn scanned(committing: &Committing) -> Vec<String> {
    committing
        .rows(
            "SELECT CASE WHEN seq > 0 AND idx = 0 THEN 'sequential' \
             WHEN idx > 0 AND seq = 0 THEN 'index' ELSE seq || ' and ' || idx END \
             FROM (SELECT n, at, seq - lag(seq) OVER (ORDER BY n) AS seq, \
             idx - lag(idx) OVER (ORDER BY n) AS idx FROM scans) AS run \
             WHERE at = 'AFTER' ORDER BY n",
        )
        .await
}

/// Commits `segment` of `t`, beside a reader of its staging, which refuses its emptying, where
/// `held` says; how the commit cleared the staging, `emptied` where its file is new.
async fn published_beside(committing: &mut Committing, segment: u64, held: bool) -> &'static str {
    let before = filenode(committing).await;
    let reader = committing.database.admin().await;
    if held {
        reader
            .batch_execute("BEGIN; SELECT count(*) FROM \"_nurt_staging__t\"")
            .await
            .expect("the staging is read");
    }
    committing.publish(&[segment]).await;
    if held {
        reader
            .batch_execute("ROLLBACK")
            .await
            .expect("the reader ends");
    }
    if filenode(committing).await == before {
        "deleted"
    } else {
        "emptied"
    }
}

#[tokio::test]
async fn each_commit_of_a_session_scans_its_staging_as_it_finds_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &Kind::Append.columns()).await;
    counting_scans(&committing).await;
    // Each commit of one session: the segments staged before it, the segment it publishes, and
    // whether a reader holds the staging, which refuses its emptying.
    let commits: [(&[u64], u64, bool); 9] = [
        (&[1], 1, false),
        (&[2], 2, true),
        (&[3, 4], 3, false),
        (&[], 4, false),
        (&[5], 5, true),
        (&[6], 6, false),
        (&[7, 8], 7, false),
        (&[], 8, false),
        (&[9, 10], 9, false),
    ];
    let mut cleared = Vec::new();
    for (staged, published, held) in commits {
        for &segment in staged {
            let first = i64::try_from(segment).expect("a small segment") * ROWS;
            committing
                .stage(&t, segment, Kind::Append.rows(first..first + ROWS))
                .await;
        }
        cleared.push(published_beside(&mut committing, published, held).await);
    }
    let seen: Vec<String> = scanned(&committing)
        .await
        .into_iter()
        .zip(cleared)
        .map(|(scan, cleared)| format!("{scan}, {cleared}"))
        .collect();
    assert_eq!(
        seen,
        [
            "sequential, emptied",
            "sequential, deleted",
            "index, deleted",
            "sequential, emptied",
            "sequential, deleted",
            "sequential, emptied",
            "index, deleted",
            "sequential, emptied",
            "index, deleted",
        ]
    );
}

#[tokio::test]
async fn a_commit_that_abandons_a_segment_empties_a_staging_holding_its_rows_alone() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &Kind::Append.columns()).await;
    committing.stage(&t, 1, Kind::Append.rows(0..ROWS)).await;
    committing
        .stage(&t, 2, Kind::Append.rows(ROWS..2 * ROWS))
        .await;
    let staging = filenode(&committing).await;
    let mut meta = committing.meta(&[1]);
    meta.abandoned = set(&[2]);
    let receipt = committing.commit(&meta).await.expect("the commit lands");
    assert_eq!(i64::try_from(receipt.rows), Ok(ROWS));
    assert_eq!(counted(&committing, "SELECT count(*) FROM t").await, ROWS);
    assert_eq!(staged(&committing, &[]).await, [0]);
    assert_ne!(filenode(&committing).await, staging, "emptied");
    assert!(committing.recorded().await.is_empty(), "both forgotten");
}

#[tokio::test]
async fn a_keyed_commit_whose_staged_row_went_missing_lands_nothing() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let keyed = [Kind::Merge, Kind::HardChanges, Kind::SoftChanges];
    for (kind, ahead) in keyed
        .into_iter()
        .flat_map(|kind| [(kind, false), (kind, true)])
    {
        let mut committing = Committing::new(postgres).await;
        let t = kind.table("t");
        committing.create(&t, &kind.columns()).await;
        committing.stage(&t, 1, kind.rows(0..ROWS)).await;
        // A segment staged ahead keeps the staging from being emptied.
        if ahead {
            committing.stage(&t, 2, kind.rows(ROWS..2 * ROWS)).await;
        }
        let missing = "DELETE FROM \"_nurt_staging__t\" WHERE id = 7";
        committing.database.execute(missing).await;
        let staging = filenode(&committing).await;
        let error = refused(committing.commit(&committing.meta(&[1])).await);
        assert_eq!(
            error.kind(),
            ConnectorErrorKind::Internal,
            "{kind:?} {error}"
        );
        let refusal = if ahead {
            format!("the commit deleted {} staged rows", ROWS - 1)
        } else {
            "its staging holds fewer rows than the commit's segments recorded".to_owned()
        };
        assert!(error.to_string().contains(&refusal), "{kind:?}: {error}");
        assert_eq!(counted(&committing, "SELECT count(*) FROM t").await, 0);
        assert_eq!(filenode(&committing).await, staging, "{kind:?}");
        assert_eq!(committing.reopen().await.landed, None, "{kind:?}");
    }
}

#[tokio::test]
async fn a_keyed_staging_holding_a_row_no_record_names_is_deleted_from_rather_than_emptied() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = Kind::Merge.table("t");
    committing.create(&t, &Kind::Merge.columns()).await;
    committing.stage(&t, 1, Kind::Merge.rows(0..ROWS)).await;
    // A row an older session staged, whose record is gone: nothing publishes it.
    committing
        .database
        .execute(
            "INSERT INTO \"_nurt_staging__t\" (\"_nurt_pipeline\", \"_nurt_epoch\", \
         \"_nurt_segment\", \"_nurt_generation\", id, name, seq) \
         VALUES ('stray', 1, 1, NULL, -1, 'stray', '\\x00')",
        )
        .await;
    let staging = filenode(&committing).await;
    committing.publish(&[1]).await;
    assert_eq!(counted(&committing, "SELECT count(*) FROM t").await, ROWS);
    assert_eq!(staged(&committing, &[]).await, [1], "the stray row stays");
    assert_eq!(filenode(&committing).await, staging, "deleted from");
}

#[tokio::test]
async fn a_role_without_truncate_deletes_instead() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &Kind::Append.columns()).await;
    committing.stage(&t, 1, Kind::Append.rows(0..ROWS)).await;
    // The staging's owner, the destination's role, no longer holds TRUNCATE on it.
    committing
        .database
        .execute(
            "DO $$ BEGIN EXECUTE format('REVOKE TRUNCATE ON %I FROM %I', '_nurt_staging__t', \
         (SELECT tableowner FROM pg_tables WHERE tablename = '_nurt_staging__t')); END $$",
        )
        .await;
    let staging = filenode(&committing).await;
    let receipt = committing.publish(&[1]).await;
    assert_eq!(i64::try_from(receipt.rows), Ok(ROWS));
    assert_eq!(counted(&committing, "SELECT count(*) FROM t").await, ROWS);
    assert_eq!(staged(&committing, &[]).await, [0]);
    assert_eq!(filenode(&committing).await, staging, "deleted from");
    assert!(committing.recorded().await.is_empty());
}

#[tokio::test]
async fn a_commit_clears_at_read_committed_whatever_the_databases_default() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for default in ["repeatable read", "serializable"] {
        let database = postgres.database().await;
        let alter = format!(
            "ALTER DATABASE \"{}\" SET default_transaction_isolation TO '{default}'",
            database.name
        );
        database.execute(&alter).await;
        let mut committing = Committing::with(database.clone(), config(&database)).await;
        let isolation = committing.rows("SHOW default_transaction_isolation").await;
        assert_eq!(isolation, [default]);
        let t = table("t");
        committing.create(&t, &Kind::Append.columns()).await;
        // What the commit's transaction runs at, as its insert sees it: a trigger once a
        // statement, which changes no count, so the staging is still emptied.
        database
            .execute(
                "CREATE TABLE seen (isolation text); GRANT INSERT ON seen TO PUBLIC; \
             CREATE FUNCTION seen() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO seen VALUES (current_setting('transaction_isolation')); RETURN NULL; \
             END $$; \
             CREATE TRIGGER seen AFTER INSERT ON t FOR EACH STATEMENT EXECUTE FUNCTION seen()",
            )
            .await;
        committing.stage(&t, 1, Kind::Append.rows(0..ROWS)).await;
        let staging = filenode(&committing).await;
        committing.publish(&[1]).await;
        let seen = committing.rows("SELECT isolation FROM seen").await;
        assert_eq!(seen, ["read committed"], "under a default of {default}");
        assert_ne!(filenode(&committing).await, staging, "emptied, {default}");
    }
}
