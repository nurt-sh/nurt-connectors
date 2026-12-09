//! The tag of an ordering as the catalog gives a server's columns, against a server, the
//! testkit's, which these skip where none can run: it digests what orders a column, as the
//! server's catalog holds it, and no setting of the session that reads it moves it.

use connectors_testkit::{Database, Postgres};
use nurt_connector::StreamName;
use serde_json::json;
use tokio_postgres::Client;

use crate::connect::Dialer;
use crate::source::catalog::ordering::Ordering;
use crate::source::catalog::tests::server::config;
use crate::source::catalog::{Table, TableKind, columns};
use crate::source::part;
use crate::source::purpose;
use crate::types::reading;

/// A session of the source's, as its role, of `database`, or of the database `name` on its
/// server where one is given.
async fn session(database: &Database, name: Option<&str>) -> Client {
    let settings = match name {
        Some(name) => json!({ "database": name }),
        None => json!({}),
    };
    let config = config(database, settings);
    Dialer::new(&config.connection)
        .expect("a dialer")
        .dial(&purpose())
        .await
        .expect("a session")
}

/// The tag of the key of `relation`, a table of one column, as `client`'s session reads its
/// column from the catalog.
async fn tag_of(client: &Client, relation: &str) -> String {
    let oid: u32 = client
        .query_one(
            "SELECT pg_catalog.to_regclass($1)::pg_catalog.oid",
            &[&relation],
        )
        .await
        .expect("the table's oid")
        .get(0);
    let mut attributes = columns(client, &[oid]).await.expect("the columns");
    let column = attributes.remove(0).column;
    let read = reading(&column, false);
    let table = Table {
        schema: "public".to_owned(),
        name: "t".to_owned(),
        oid,
        stream: StreamName::with_namespace("public", "t").unwrap(),
        kind: TableKind::Table,
        columns: vec![(column, read)],
        key: vec![0],
        compared: vec![Ordering::of("pg_catalog")],
        cursor: None,
    };
    part::tag(&table).expect("a table read by its key has a tag")
}

/// No setting of the session moves a tag: a role whose sessions quote every identifier, as
/// `quote_all_identifiers` does, which a role or a database may set, reads the same tags as one
/// whose sessions do not.
#[tokio::test]
async fn a_tag_moves_with_no_setting_of_the_session() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute(&format!(
            "CREATE TABLE quoted (k text PRIMARY KEY); GRANT SELECT ON quoted TO \"{}\"",
            database.user
        ))
        .await;
    let plain = tag_of(&session(&database, None).await, "public.quoted").await;
    database
        .execute(&format!(
            "ALTER ROLE \"{}\" SET quote_all_identifiers = on",
            database.user
        ))
        .await;
    let quoting = tag_of(&session(&database, None).await, "public.quoted").await;
    assert_eq!(quoting, plain, "a role that quotes every identifier");
}

/// A `text` column of no collation of its own takes its database's, `default`, and the tag tells
/// what that is: databases of one server made with the same locale give one tag, and ones made
/// with another locale, or another provider, give others.
#[tokio::test]
async fn a_tag_tells_the_order_of_a_database_s_default_collation() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let made = [
        ("c", "LOCALE 'C'"),
        ("again", "LOCALE 'C'"),
        ("english", "LOCALE 'en_US.utf8'"),
        ("icu", "LOCALE_PROVIDER icu ICU_LOCALE 'en' LOCALE 'C'"),
    ];
    let mut tags = Vec::with_capacity(made.len());
    for (suffix, locale) in made {
        let name = format!("{}_{suffix}", database.name);
        database
            .execute(&format!(
                "CREATE DATABASE \"{name}\" TEMPLATE template0 ENCODING 'UTF8' {locale}"
            ))
            .await;
        let client = session(&database, Some(&name)).await;
        client
            .batch_execute(
                "START TRANSACTION READ WRITE; \
                 CREATE TEMPORARY TABLE ordered (k text PRIMARY KEY) ON COMMIT PRESERVE ROWS; \
                 COMMIT",
            )
            .await
            .expect("a table of the session's own");
        tags.push(tag_of(&client, "pg_temp.ordered").await);
        drop(client);
        database
            .execute(&format!("DROP DATABASE \"{name}\" WITH (FORCE)"))
            .await;
    }
    assert_eq!(tags[0], tags[1], "two databases made alike");
    assert_ne!(tags[0], tags[2], "C and en_US.utf8");
    assert_ne!(tags[0], tags[3], "libc C and ICU en");
    assert_ne!(tags[2], tags[3], "libc en_US.utf8 and ICU en");
}

/// The tag of a key is the same on every major the source reads: `k integer`, and
/// `k text COLLATE "C"`, whose collation every major from 15 to 19 holds as libc's `C`,
/// deterministic.
#[tokio::test]
async fn a_tag_is_the_same_on_every_major() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute(&format!(
            "CREATE TABLE counted (k integer PRIMARY KEY); \
             CREATE TABLE collated (k text COLLATE \"C\" PRIMARY KEY); \
             GRANT SELECT ON counted, collated TO \"{}\"",
            database.user
        ))
        .await;
    let client = session(&database, None).await;
    assert_eq!(tag_of(&client, "public.counted").await, "0b951a851022f304");
    assert_eq!(tag_of(&client, "public.collated").await, "13fefc91a14f0b09");
}
