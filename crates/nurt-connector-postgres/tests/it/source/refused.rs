//! What a read refuses before it sends anything: a table that no longer stands as the source
//! found it, or that the role may no longer read whole, refused as `check` refuses it, and what
//! `check` lets through read as found; a view whose query writes; and a cursor or a partition no
//! plan of the stream gives.

use std::time::Duration;

use connectors_testkit::Postgres;
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::testing::Drain;
use nurt_connector::{ConnectorErrorKind, Cursor, Exclusion, Partition, PartitionId, ReadRequest};
use serde_json::{Value, json};
use tokio::time;

use super::{
    CHANGED, CONNECT_AGAIN, UNCHANGED, Unreadable, arrow_and_checkpoints, batches, begun,
    connected, given, granted, named_once, names, planned_ids, range, reader, reader_settings,
    stream, unreadable, waiting_for_a_lock, whole,
};

/// A table changed since the source connected only as [`UNCHANGED`] says is read as `check` lets
/// it through: each of the columns the source found, and none it did not.
#[tokio::test]
async fn a_table_changed_as_check_lets_through_is_read_as_found() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = reader(postgres).await;
    database
        .execute("INSERT INTO kept VALUES (1, 'a', now()); INSERT INTO other VALUES (2)")
        .await;
    let source = connected(&database, reader_settings()).await;
    for change in UNCHANGED {
        database.execute(change).await;
        source
            .check()
            .await
            .unwrap_or_else(|error| panic!("{change}: {error}"));
        for (table, found) in [("kept", &["k", "v", "at"][..]), ("other", &["i"])] {
            // `kept` is read by its cursor column, and ends at a checkpoint after its row.
            let request = begun(&*source, table).await;
            let read = Drain::new(request).run(&*source).await;
            arrow_and_checkpoints(&read);
            let batches: Vec<RecordBatch> = read.emitted::<Value>(1).batches().cloned().collect();
            let [batch] = &batches[..] else {
                panic!("{change}: one batch of {table}, not {}", batches.len());
            };
            assert_eq!(names(batch), found, "{change}");
            assert_eq!(batch.num_rows(), 1, "{change}");
        }
    }
}

/// A read of a table changed since the source connected, as [`CHANGED`] says, is refused before
/// any row as `check` refuses it, `stream_changed`, a `Config` error: binary `COPY` carries no
/// types, so a column retyped would be read as its old type.
#[tokio::test]
async fn a_table_changed_since_connect_is_refused_before_any_row_as_check_refuses_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for (table, change, said) in CHANGED {
        let database = reader(postgres).await;
        let source = connected(&database, reader_settings()).await;
        database.execute(change).await;
        let error = Drain::new(begun(&*source, table).await)
            .run(&*source)
            .await
            .refused();
        named_once(&error, "public", table);
        assert_eq!(
            error.kind(),
            ConnectorErrorKind::Config,
            "{change}: {error}"
        );
        assert_eq!(error.code(), Some("stream_changed"), "{change}: {error}");
        let message = error.to_string();
        assert!(message.contains(said), "{change}: {message}");
        assert_eq!(error.hint(), Some(CONNECT_AGAIN), "{message}");
        let checked = source.check().await.expect_err(change);
        assert_eq!(checked.to_string(), message, "a read refuses as check does");
        assert_eq!(checked.hint(), error.hint(), "a read hints as check does");
    }
}

/// A change a transaction holds the table's lock for as a read starts, and commits while the read
/// waits for the lock, is refused before any row.
///
/// The read takes its snapshot after its lock, so it reads the catalog as the change left it. A
/// snapshot taken before would hold the catalog as it was, and none of the rows the change wrote
/// again.
///
/// The changes are a column retyped, and the table renamed while a new table takes its name,
/// which the read's lock, taken by name, then locks.
#[tokio::test]
async fn a_table_changed_while_a_read_waits_for_its_lock_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for (change, said) in [
        (
            "ALTER TABLE other ALTER COLUMN i TYPE bigint",
            "its column \"i\" changed type",
        ),
        (
            "ALTER TABLE other RENAME TO moved; CREATE TABLE other (i integer); \
             INSERT INTO other VALUES (9)",
            "it was renamed",
        ),
    ] {
        let database = reader(postgres).await;
        database.execute("INSERT INTO other VALUES (1), (2)").await;
        let source = connected(&database, reader_settings()).await;
        let holder = database.admin().await;
        holder
            .batch_execute(&format!("BEGIN; {change}"))
            .await
            .expect("a change held");
        let committing = async {
            waiting_for_a_lock(&database).await;
            holder
                .batch_execute("COMMIT")
                .await
                .expect("the change commits");
        };
        let (read, ()) = tokio::join!(
            Drain::new(whole(&*source, "public", "other").await).run(&*source),
            committing
        );
        let error = read.refused();
        named_once(&error, "public", "other");
        assert_eq!(
            error.kind(),
            ConnectorErrorKind::Config,
            "{change}: {error}"
        );
        assert_eq!(error.code(), Some("stream_changed"), "{change}: {error}");
        assert!(error.to_string().contains(said), "{change}: {error}");
    }
}

/// A materialized view, which Postgres does not lock, made again of another type of the same
/// width while a read of it waits to run its `COPY`, is refused before any row, on every major,
/// with rows or none.
///
/// On Postgres 17 and later a materialized view is made with rows any snapshot sees: the read
/// meets them, and holds the relation each comes from to the view the source found, where it
/// would read the new view's `real`s as the old view's `integer`s. Before 17 its rows are none the
/// read's snapshot holds, and a view made again with no row has none on any major: a read that
/// read no row asks which relation the view's name finds now, never reporting the view empty.
#[tokio::test]
async fn a_materialized_view_made_again_while_a_read_waits_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for rows in ["", " WHERE false"] {
        let database = reader(postgres).await;
        let source = connected(&database, reader_settings()).await;
        let holder = database.admin().await;
        holder
            .batch_execute(&format!(
                "BEGIN; DROP MATERIALIZED VIEW shown; \
                 CREATE MATERIALIZED VIEW shown AS SELECT 1.5::real AS i{rows}; \
                 GRANT SELECT ON shown TO \"{}\"",
                database.user
            ))
            .await
            .expect("a view made again, held");
        let committing = async {
            waiting_for_a_lock(&database).await;
            holder
                .batch_execute("COMMIT")
                .await
                .expect("the view commits");
        };
        let (read, ()) = tokio::join!(
            Drain::new(whole(&*source, "public", "shown").await).run(&*source),
            committing
        );
        let error = read.refused();
        assert_eq!(error.kind(), ConnectorErrorKind::Config, "{rows}: {error}");
        assert_eq!(error.code(), Some("stream_changed"), "{rows}: {error}");
        named_once(&error, "public", "shown");
        assert!(
            error.to_string().contains("another stands under its name"),
            "{rows}: {error}"
        );
    }
}

/// A materialized view, which Postgres does not lock, dropped and not made again while a read of
/// it waits to run its `COPY`, is refused as `check` refuses it, `stream_changed`, never as a
/// failure no retry mends.
///
/// The `COPY` finds no relation by the view's name as it starts, which aborts the read's
/// transaction, so nothing more can be asked in it; and so does a read by a cursor column of the
/// view, whose columns may all hold nulls, as it asks for a null in it before its `COPY`.
#[tokio::test]
async fn a_materialized_view_dropped_while_a_read_waits_is_refused_as_check_refuses_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let cursored = json!({"tables": {"public": {"shown": {"cursor": "i"}}}});
    for (settings, by_cursor) in [(reader_settings(), false), (cursored, true)] {
        let database = reader(postgres).await;
        let source = connected(&database, settings).await;
        let request = if by_cursor {
            let id = planned_ids(&*source, "public", "shown").await.remove(0);
            ReadRequest::new(
                stream("public", "shown"),
                Partition::new(PartitionId::parse(id).expect("a partition id")),
                None,
            )
        } else {
            whole(&*source, "public", "shown").await
        };
        let holder = database.admin().await;
        holder
            .batch_execute("BEGIN; DROP MATERIALIZED VIEW shown")
            .await
            .expect("a view dropped, held");
        let committing = async {
            waiting_for_a_lock(&database).await;
            holder
                .batch_execute("COMMIT")
                .await
                .expect("the drop commits");
        };
        let (read, ()) = tokio::join!(Drain::new(request).run(&*source), committing);
        let error = read.refused();
        assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
        assert_eq!(error.code(), Some("stream_changed"), "{error}");
        named_once(&error, "public", "shown");
        let message = error.to_string();
        assert!(message.contains("it is gone"), "{message}");
        let checked = source.check().await.expect_err("the view is gone");
        assert_eq!(checked.to_string(), message, "a read refuses as check does");
    }
}

/// A materialized view, which Postgres does not lock, emptied while a read of it waits to run its
/// `COPY` is refused as `check` refuses it, `stream_changed`, as one that holds no data until
/// refreshed: the `COPY` finds the view unpopulated as it starts.
#[tokio::test]
async fn a_materialized_view_emptied_while_a_read_waits_is_refused_as_check_refuses_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = reader(postgres).await;
    let source = connected(&database, reader_settings()).await;
    let holder = database.admin().await;
    holder
        .batch_execute("BEGIN; REFRESH MATERIALIZED VIEW shown WITH NO DATA")
        .await
        .expect("a view emptied, held");
    let committing = async {
        waiting_for_a_lock(&database).await;
        holder
            .batch_execute("COMMIT")
            .await
            .expect("the emptying commits");
    };
    let (read, ()) = tokio::join!(
        Drain::new(whole(&*source, "public", "shown").await).run(&*source),
        committing
    );
    let error = read.refused();
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("stream_changed"), "{error}");
    named_once(&error, "public", "shown");
    let message = error.to_string();
    assert!(
        message.contains("holds no data until refreshed"),
        "{message}"
    );
    let checked = source.check().await.expect_err("the view holds no data");
    assert_eq!(checked.to_string(), message, "a read refuses as check does");
}

/// A materialized view, which Postgres does not lock, changed while a read of it waits to run its
/// `COPY` so that a column the read selects is gone is refused, `stream_changed`, saying so: a view
/// made again without it, a view made under its name, which has no `tableoid`, and a column
/// renamed.
#[tokio::test]
async fn a_materialized_view_that_lost_a_column_while_a_read_waits_is_refused() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for change in [
        "DROP MATERIALIZED VIEW shown; CREATE MATERIALIZED VIEW shown AS SELECT 1 AS j",
        "DROP MATERIALIZED VIEW shown; CREATE VIEW shown AS SELECT 1 AS i",
        "ALTER MATERIALIZED VIEW shown RENAME COLUMN i TO j",
    ] {
        let database = reader(postgres).await;
        let source = connected(&database, reader_settings()).await;
        let holder = database.admin().await;
        holder
            .batch_execute(&format!(
                "BEGIN; {change}; GRANT SELECT ON shown TO \"{}\"",
                database.user
            ))
            .await
            .expect("a view changed, held");
        let committing = async {
            waiting_for_a_lock(&database).await;
            holder
                .batch_execute("COMMIT")
                .await
                .expect("the change commits");
        };
        let (read, ()) = tokio::join!(
            Drain::new(whole(&*source, "public", "shown").await).run(&*source),
            committing
        );
        let error = read.refused();
        assert_eq!(
            error.kind(),
            ConnectorErrorKind::Config,
            "{change}: {error}"
        );
        assert_eq!(error.code(), Some("stream_changed"), "{change}: {error}");
        named_once(&error, "public", "shown");
        assert!(
            error
                .to_string()
                .contains("a column the read selects is gone from the relation its name finds"),
            "{change}: {error}"
        );
    }
}

/// A read of a relation the role may no longer read whole, as [`unreadable`] says, is refused
/// before any row as `check` refuses it, never read in part: a policy of row-level security added
/// since the source connected among it, for a role that owns nothing.
#[tokio::test]
async fn a_relation_the_role_may_no_longer_read_whole_is_refused_as_check_refuses_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let owner = postgres.database().await;
    let grantee = owner.grantee().await;
    granted(&owner, &grantee).await;
    for Unreadable {
        schema,
        name,
        change,
        kind,
        code,
        said,
        hint,
    } in unreadable(&owner, &grantee)
    {
        let source = connected(&grantee, json!({})).await;
        owner.execute(&change).await;
        let error = Drain::new(whole(&*source, schema, name).await)
            .run(&*source)
            .await
            .refused();
        named_once(&error, schema, name);
        assert_eq!(error.kind(), kind, "{change}: {error}");
        assert_eq!(error.code(), Some(code), "{change}: {error}");
        let message = error.to_string();
        assert!(message.contains(said), "{change}: {message}");
        assert_eq!(error.hint(), Some(hint), "{change}: {message}");
        assert!(!message.contains(grantee.user.as_str()), "{message}");
        let checked = source.check().await.expect_err(&change);
        assert_eq!(checked.to_string(), message, "a read refuses as check does");
        assert_eq!(checked.hint(), Some(hint), "a read hints as check does");
    }
}

/// A view whose query takes a sequence's next value, a write the source's read-only transaction
/// refuses, is a stream, as discovery runs its query for no row; its read is refused before any
/// row as the view's own, `view_writes`, a `Config` error, since every read would meet it again,
/// its hint saying what to read instead.
#[tokio::test]
async fn a_view_whose_query_writes_is_refused_as_the_views_own() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    // A view's query runs its functions as the role that reads it, which the grant lets take the
    // sequence's next value: the server refuses a privilege the role lacks before the write.
    given(
        &database,
        &format!(
            "CREATE SEQUENCE counter; \
             CREATE VIEW counted AS SELECT pg_catalog.nextval('counter') AS n; \
             GRANT USAGE ON SEQUENCE counter TO \"{}\"",
            database.user
        ),
        &["counted"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let error = Drain::new(whole(&*source, "public", "counted").await)
        .run(&*source)
        .await
        .refused();
    named_once(&error, "public", "counted");
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("view_writes"), "{error}");
    let message = error.to_string();
    assert!(
        message.contains("25006: cannot execute nextval() in a read-only transaction"),
        "{message}"
    );
    assert_eq!(
        error.hint(),
        Some("read a table, or a view whose query only reads"),
        "{message}"
    );
}

/// A whole read starts at its start: a cursor past a key or a value, which no read of it sends, is
/// refused before anything is pushed, as the reference generator refuses a cursor of another
/// partition.
///
/// A read by a cursor column starts there or past a value, and a key is refused so too. A
/// partition no plan of the stream names is refused, as `whole` and a range of a table read by its
/// cursor column are.
#[tokio::test]
async fn a_cursor_of_another_shape_is_refused_before_any_push() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = reader(postgres).await;
    let source = connected(&database, reader_settings()).await;
    let key = json!({"key": ["7"]});
    let no_key = json!({"key": []});
    let value = json!({"value": "2026-12-08 10:00:00+00"});
    for (table, cursor) in [
        ("kept", &key),
        ("kept", &no_key),
        ("other", &key),
        ("other", &no_key),
        ("other", &value),
    ] {
        let begun = begun(&*source, table).await;
        let request = ReadRequest::new(
            begun.stream,
            begun.partition,
            Some(Cursor::encode(1, cursor).unwrap()),
        );
        let error = Drain::new(request).run(&*source).await.refused();
        named_once(&error, "public", table);
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{cursor}: {error}");
        assert_eq!(error.code(), Some("cursor_invalid"), "{cursor}: {error}");
    }
    for cursor in [json!("start"), value] {
        let begun = begun(&*source, "kept").await;
        let request = ReadRequest::new(
            begun.stream,
            begun.partition,
            Some(Cursor::encode(1, &cursor).unwrap()),
        );
        let read_out = batches(&Drain::new(request).run(&*source).await);
        assert!(read_out.is_empty(), "{cursor}");
    }
    let ranged = PartitionId::parse(range(Some("1"), Some("9"))).unwrap();
    for id in [ranged, PartitionId::whole()] {
        let request = ReadRequest::new(stream("public", "kept"), Partition::new(id), None);
        let error = Drain::new(request).run(&*source).await.refused();
        named_once(&error, "public", "kept");
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
        assert_eq!(error.code(), Some("partition_invalid"), "{error}");
    }
}

/// A host that excludes a column of a stream's key, which the engine never does, has its read
/// refused before anything is sent, as the engine's mistake, naming the column: the read never
/// reads around it.
#[tokio::test]
async fn an_excluded_key_column_is_refused_before_any_push() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = reader(postgres).await;
    database
        .execute("INSERT INTO kept VALUES (1, 'a', now())")
        .await;
    let source = connected(&database, reader_settings()).await;
    let excluded = begun(&*source, "kept")
        .await
        .excluding(Exclusion::new(["k"]));
    let error = Drain::new(excluded).run(&*source).await.refused();
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    named_once(&error, "public", "kept");
    assert!(error.to_string().contains("column \"k\""), "{error}");
}

/// An excluded column of the key is refused before the read takes a connection, its lock or the
/// catalog: a change that holds the table's lock delays nothing, and no retry is asked for, as a
/// lock not had in time would ask.
#[tokio::test]
async fn an_excluded_key_column_is_refused_before_the_read_waits_for_anything() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = reader(postgres).await;
    let source = connected(&database, json!({"timeouts": {"lock": "200ms"}})).await;
    // Its partition is named before the lock is held, which a plan of a table read by its key
    // waits for.
    let kept = whole(&*source, "public", "kept").await;
    let holder = database.admin().await;
    holder
        .batch_execute("BEGIN; LOCK TABLE public.kept IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("a lock held");
    let excluded = kept.excluding(Exclusion::new(["k"]));
    let error = Drain::new(excluded).run(&*source).await.refused();
    assert_eq!(error.kind(), ConnectorErrorKind::Internal, "{error}");
    named_once(&error, "public", "kept");
    assert!(error.to_string().contains("column \"k\""), "{error}");
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("the lock let go");
}

/// A lock a read waits for past the session's lock timeout, as one a change of the table holds,
/// is refused as a retry mends it, `lock_timeout`, naming the table: the catalog, read as `check`
/// reads it, finds nothing the matter with the table.
#[tokio::test]
async fn a_lock_not_had_in_time_is_refused_as_a_retry_mends_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = reader(postgres).await;
    let settings = json!({"timeouts": {"lock": "200ms"}});
    let source = connected(&database, settings).await;
    let holder = database.admin().await;
    holder
        .batch_execute("BEGIN; LOCK TABLE public.other IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("a lock held");
    let error = Drain::new(whole(&*source, "public", "other").await)
        .run(&*source)
        .await
        .refused();
    named_once(&error, "public", "other");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("lock_timeout"), "{error}");
    assert!(
        error
            .to_string()
            .starts_with("table \"public\".\"other\": locking the table: 55P03"),
        "{error}"
    );
    holder
        .batch_execute("ROLLBACK")
        .await
        .expect("the lock let go");
    let other = whole(&*source, "public", "other").await;
    assert!(batches(&Drain::new(other).run(&*source).await).is_empty());
}

/// A read that waits for its lock past a `transaction_timeout` its role is given, on Postgres 17
/// and later, is refused as a retry mends it, `transaction_timeout`, naming the table: the server
/// ends the session as it refuses, and the read says why, never the connection it then finds
/// lost.
#[tokio::test]
async fn a_transaction_timeout_met_waiting_for_the_lock_is_refused_as_such() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    if postgres.major() < 17 {
        return;
    }
    let database = reader(postgres).await;
    database
        .execute(&format!(
            "ALTER ROLE \"{}\" IN DATABASE \"{}\" SET transaction_timeout TO '1s'",
            database.user, database.name
        ))
        .await;
    let source = connected(&database, json!({})).await;
    let holder = database.admin().await;
    holder
        .batch_execute("BEGIN; LOCK TABLE public.other IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("a lock held");
    let letting_go = async {
        time::sleep(Duration::from_secs(3)).await;
        holder
            .batch_execute("ROLLBACK")
            .await
            .expect("the lock let go");
    };
    let (read, ()) = tokio::join!(
        Drain::new(whole(&*source, "public", "other").await).run(&*source),
        letting_go
    );
    let error = read.refused();
    named_once(&error, "public", "other");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("transaction_timeout"), "{error}");
}
