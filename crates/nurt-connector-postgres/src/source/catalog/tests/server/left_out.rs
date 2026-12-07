//! What discovery leaves out though the role may select from it: what a read could not read
//! whole, or at all.
//!
//! Each test discovers as a grantee, a role that owns nothing, which row-level security binds
//! and which holds only what the test grants it.

use connectors_testkit::Database;
use nurt_connector::ConnectorErrorKind;
use serde_json::json;

use super::{database, discovered, names, owned, refused};

/// Relations of `owner`'s database, each granted to `grantee`, which a read could not read
/// whole, beside three it can: `plain`, the view `seen` and the materialized view `filled`.
async fn shelf(owner: &Database, grantee: &Database) {
    let (role, keeper) = (&grantee.user, format!("{}_keeper", owner.name));
    owner
        .execute(&format!(
            "CREATE TABLE plain (i integer); \
             CREATE TABLE secret (owner_name text); \
             ALTER TABLE secret ENABLE ROW LEVEL SECURITY; \
             CREATE POLICY mine ON secret USING (owner_name = current_user); \
             CREATE TABLE \"_nurt_state\" (i integer); \
             CREATE TABLE \"_NURT_Upper\" (i integer); \
             CREATE TABLE nurt_kept (i integer); \
             CREATE MATERIALIZED VIEW empty AS SELECT 1 AS i WITH NO DATA; \
             CREATE MATERIALIZED VIEW filled AS SELECT 1 AS i; \
             CREATE TABLE base (i integer); \
             CREATE ROLE \"{keeper}\" NOLOGIN; \
             CREATE VIEW kept AS SELECT i FROM base; \
             ALTER VIEW kept OWNER TO \"{keeper}\"; \
             CREATE VIEW invoked WITH (security_invoker = true) AS SELECT i FROM base; \
             CREATE VIEW seen AS SELECT i FROM plain; \
             CREATE FOREIGN DATA WRAPPER \"{keeper}_wrapper\"; \
             CREATE SERVER \"{keeper}_server\" FOREIGN DATA WRAPPER \"{keeper}_wrapper\"; \
             CREATE FOREIGN TABLE far (i integer) SERVER \"{keeper}_server\"; \
             GRANT SELECT ON plain, secret, \"_nurt_state\", \"_NURT_Upper\", nurt_kept, empty, \
                 filled, kept, invoked, seen, far TO \"{role}\""
        ))
        .await;
}

/// A table under row-level security, a name the engine keeps, an unpopulated materialized view,
/// views whose query the role may not run, and a foreign table are left out.
#[tokio::test]
async fn what_a_read_could_not_read_whole_is_left_out() {
    let Some((_, owner)) = database().await else {
        return;
    };
    let grantee = owner.grantee().await;
    shelf(&owner, &grantee).await;
    let tables = discovered(&grantee, json!({})).await.expect("discovery");
    assert_eq!(
        names(&tables),
        [
            ("public", "filled"),
            ("public", "nurt_kept"),
            ("public", "plain"),
            ("public", "seen"),
        ]
    );
}

/// An owner reads its table whole, past its row-level security, unless the table forces the
/// security on its owner too.
#[tokio::test]
async fn row_security_an_owner_forces_on_itself_leaves_its_table_out() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(
        &database,
        "CREATE TABLE bypassed (owner_name text); \
         ALTER TABLE bypassed ENABLE ROW LEVEL SECURITY; \
         CREATE POLICY mine ON bypassed USING (owner_name = current_user); \
         CREATE TABLE forced (owner_name text); \
         ALTER TABLE forced ENABLE ROW LEVEL SECURITY; \
         ALTER TABLE forced FORCE ROW LEVEL SECURITY; \
         CREATE POLICY mine ON forced USING (owner_name = current_user)",
    )
    .await;
    let tables = discovered(&database, json!({})).await.expect("discovery");
    assert_eq!(names(&tables), [("public", "bypassed")]);
}

/// An entry of `tables` naming a relation discovery leaves out is refused, saying why.
#[tokio::test]
async fn a_tables_entry_naming_what_is_left_out_says_why() {
    let Some((_, owner)) = database().await else {
        return;
    };
    let grantee = owner.grantee().await;
    shelf(&owner, &grantee).await;
    owner
        .execute(&format!(
            "CREATE TABLE hidden (i integer); \
             CREATE VIEW unseen AS SELECT 1 AS i; \
             CREATE SCHEMA closed; CREATE TABLE closed.t (i integer); \
             GRANT SELECT ON closed.t TO \"{}\"; \
             CREATE TABLE measured (at date) PARTITION BY RANGE (at); \
             CREATE TABLE measured_2026 PARTITION OF measured \
                 FOR VALUES FROM ('2026-01-01') TO ('2027-01-01'); \
             GRANT SELECT ON measured, measured_2026 TO \"{}\"",
            grantee.user, grantee.user
        ))
        .await;
    for (schema, table, why) in [
        ("public", "secret", "row-level security"),
        ("public", "_nurt_state", "_nurt_"),
        ("public", "_NURT_Upper", "_nurt_"),
        ("public", "empty", "holds no data"),
        ("public", "kept", "whose query the role may not run"),
        ("public", "invoked", "whose query the role may not run"),
        ("public", "hidden", "may not select from it"),
        // A view left out for one reason is not run for another, which would say a reason not
        // the first.
        ("public", "unseen", "may not select from it"),
        ("closed", "t", "may not use its schema"),
        ("public", "measured_2026", "partition"),
        ("public", "far", "does not exist"),
        ("public", "nowhere", "does not exist"),
    ] {
        let settings = json!({"tables": {schema: {table: {}}}});
        refused(
            discovered(&grantee, settings).await,
            "table_missing",
            &[&format!("\"{schema}\".\"{table}\""), why],
        );
    }
}

/// A view the server refuses to run for any reason a statement is refused for is left out, as
/// one whose query divides by zero, or whose owner row security binds; a `tables` entry naming
/// one says the server's reason.
#[tokio::test]
async fn a_view_the_server_refuses_to_run_is_left_out() {
    let Some((_, owner)) = database().await else {
        return;
    };
    let grantee = owner.grantee().await;
    let keeper = format!("{}_keeper", owner.name);
    owner
        .execute(&format!(
            "CREATE TABLE plain (i integer); \
             CREATE VIEW broken AS SELECT 1 / 0 AS x; \
             CREATE ROLE \"{keeper}\" NOLOGIN; \
             CREATE TABLE guarded (owner_name text); \
             ALTER TABLE guarded ENABLE ROW LEVEL SECURITY; \
             GRANT SELECT ON guarded TO \"{keeper}\"; \
             CREATE VIEW bound AS SELECT owner_name FROM guarded; \
             ALTER VIEW bound OWNER TO \"{keeper}\"; \
             GRANT SELECT ON plain, broken, bound TO \"{role}\"",
            role = grantee.user
        ))
        .await;
    let tables = discovered(&grantee, json!({})).await.expect("discovery");
    assert_eq!(names(&tables), [("public", "plain")]);
    for (table, why) in [
        ("broken", "whose query the server refuses: 22012"),
        ("bound", "as where row security binds the view's owner"),
    ] {
        let settings = json!({"tables": {"public": {table: {}}}});
        refused(
            discovered(&grantee, settings).await,
            "table_missing",
            &[&format!("\"public\".\"{table}\""), why],
        );
    }
}

/// A view whose query ends the session, as one whose planning terminates its own backend, fails
/// the connection, as transient: a view is left out only where the server refuses its statement.
#[tokio::test]
async fn a_view_whose_query_ends_the_session_fails_discovery() {
    let Some((_, database)) = database().await else {
        return;
    };
    owned(
        &database,
        "CREATE FUNCTION ending() RETURNS integer LANGUAGE plpgsql IMMUTABLE \
             AS $$ BEGIN PERFORM pg_terminate_backend(pg_backend_pid()); RETURN 1; END $$; \
         CREATE VIEW ends AS SELECT ending() AS x",
    )
    .await;
    let error = discovered(&database, json!({}))
        .await
        .expect_err("a lost session");
    assert_eq!(error.kind(), ConnectorErrorKind::Transient, "{error}");
    assert_eq!(error.code(), Some("connection_lost"), "{error}");
}
