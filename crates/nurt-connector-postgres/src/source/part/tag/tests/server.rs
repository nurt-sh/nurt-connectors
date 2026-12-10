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
/// column from the catalog; none where the source orders no such key.
async fn key_tag(client: &Client, relation: &str) -> Option<String> {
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
    part::tag(&table)
}

/// The tag of the key of `relation`, a table of one column the source orders, as `client`'s
/// session reads its column from the catalog.
async fn tag_of(client: &Client, relation: &str) -> String {
    key_tag(client, relation)
        .await
        .expect("a table read by its key has a tag")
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

/// A database of `database`'s server made `UTF8` from `template0` with `locale`, its locale's
/// clauses, and named after `database`'s with `suffix`, and a session of the source's of it.
async fn made(database: &Database, suffix: &str, locale: &str) -> (String, Client) {
    let name = format!("{}_{suffix}", database.name);
    database
        .execute(&format!(
            "CREATE DATABASE \"{name}\" TEMPLATE template0 ENCODING 'UTF8' {locale}"
        ))
        .await;
    let client = session(database, Some(&name)).await;
    (name, client)
}

/// Drops the database `name` of `database`'s server, once `client`, a session of it, is gone.
async fn dropped(database: &Database, name: &str, client: Client) {
    drop(client);
    database
        .execute(&format!("DROP DATABASE \"{name}\" WITH (FORCE)"))
        .await;
}

/// The tags of keys of each of `keys`, a column's type and collation, in a database of
/// `database`'s server made `UTF8` from `template0` with `locale`, its locale's clauses, and
/// dropped once they are read; the database is named after `database`'s, with `suffix`.
async fn tags_in(database: &Database, suffix: &str, locale: &str, keys: &[&str]) -> Vec<String> {
    let (name, client) = made(database, suffix, locale).await;
    let mut tags = Vec::with_capacity(keys.len());
    for (place, key) in keys.iter().enumerate() {
        client
            .batch_execute(&format!(
                "START TRANSACTION READ WRITE; \
                 CREATE TEMPORARY TABLE ordered_{place} (k {key} PRIMARY KEY) \
                     ON COMMIT PRESERVE ROWS; \
                 COMMIT"
            ))
            .await
            .expect("a table of the session's own");
        tags.push(tag_of(&client, &format!("pg_temp.ordered_{place}")).await);
    }
    dropped(database, &name, client).await;
    tags
}

/// A `jsonb` key carries no tag, so the source orders no such key: `jsonb` compares its strings
/// by the database's default collation, which no column's collation names, so two databases whose
/// defaults order `"B"` and `"a"` otherwise would give it one tag.
#[tokio::test]
async fn a_jsonb_key_carries_no_tag() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut tags = Vec::new();
    for (suffix, locale, order) in [
        ("c", "LOCALE 'C'", ["\"B\"", "\"a\""]),
        ("english", "LOCALE 'en_US.utf8'", ["\"a\"", "\"B\""]),
    ] {
        let (name, client) = made(&database, suffix, locale).await;
        client
            .batch_execute(
                "START TRANSACTION READ WRITE; \
                 CREATE TEMPORARY TABLE documents (k jsonb PRIMARY KEY) ON COMMIT PRESERVE ROWS; \
                 INSERT INTO pg_temp.documents VALUES ('\"a\"'), ('\"B\"'); \
                 COMMIT",
            )
            .await
            .expect("a table of the session's own");
        let read: Vec<String> = client
            .query(
                "SELECT d.k::pg_catalog.text FROM pg_temp.documents AS d ORDER BY d.k",
                &[],
            )
            .await
            .expect("the keys")
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(read, order, "{suffix}");
        tags.push(key_tag(&client, "pg_temp.documents").await);
        dropped(&database, &name, client).await;
    }
    assert_eq!(tags, [None, None], "C and en_US.utf8");
}

/// A `citext` key of a collation other than the database's default carries no tag, so the source
/// orders no such key: `citext` lower-cases its strings by the database's default collation,
/// whatever the column's, which then names no field of it, so two databases whose defaults fold
/// `É` otherwise would give it one tag.
#[tokio::test]
async fn a_citext_key_of_another_collation_carries_no_tag() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let mut tags = Vec::new();
    for (suffix, locale, order) in [
        ("c", "LOCALE 'C'", ["f", "Éb", "éa"]),
        ("english", "LOCALE 'en_US.utf8'", ["f", "éa", "Éb"]),
    ] {
        let (name, client) = made(&database, suffix, locale).await;
        database
            .execute(&format!(
                "ALTER DATABASE \"{name}\" OWNER TO \"{}\"",
                database.user
            ))
            .await;
        client
            .batch_execute(
                "START TRANSACTION READ WRITE; \
                 CREATE EXTENSION IF NOT EXISTS citext SCHEMA public; \
                 CREATE TEMPORARY TABLE folded (k public.citext COLLATE \"C\" PRIMARY KEY) \
                     ON COMMIT PRESERVE ROWS; \
                 INSERT INTO pg_temp.folded VALUES ('Éb'), ('éa'), ('f'); \
                 COMMIT",
            )
            .await
            .expect("a table of the session's own");
        let read: Vec<String> = client
            .query(
                "SELECT f.k::pg_catalog.text FROM pg_temp.folded AS f ORDER BY f.k",
                &[],
            )
            .await
            .expect("the keys")
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(read, order, "{suffix}");
        tags.push(key_tag(&client, "pg_temp.folded").await);
        dropped(&database, &name, client).await;
    }
    assert_eq!(tags, [None, None], "C and en_US.utf8");
}

/// A `text` column of no collation of its own takes its database's, `default`, and the tag tells
/// what that is: databases of one server made with the same locale give one tag, and ones made
/// with another locale, or another provider, give others.
///
/// The tags of a libc `C` database's default and an ICU `en` database's are held to their
/// literals, on every major: the named collations' they equal, `COLLATE "C"`'s and
/// `COLLATE "en-x-icu"`'s, each major's columns of the locale read alike.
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
        tags.extend(tags_in(&database, suffix, locale, &["text"]).await);
    }
    assert_eq!(tags[0], tags[1], "two databases made alike");
    assert_ne!(tags[0], tags[2], "C and en_US.utf8");
    assert_ne!(tags[0], tags[3], "libc C and ICU en");
    assert_ne!(tags[2], tags[3], "libc en_US.utf8 and ICU en");
    assert_eq!(tags[0], "13fefc91a14f0b09", "libc C");
    assert_eq!(tags[3], "8b3683b6d1ff4b58", "ICU en over C");
}

/// The default collation of an ICU database orders by its ICU locale alone, never by the libc
/// locale `LOCALE` gives the database beside it: two databases of one ICU locale over other libc
/// locales give one tag, and so does the named ICU collation of that locale.
#[tokio::test]
async fn a_tag_of_an_icu_default_holds_no_libc_locale() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let keys = ["text", "text COLLATE \"en-x-icu\""];
    let icu = "LOCALE_PROVIDER icu ICU_LOCALE 'en'";
    let under_c = tags_in(&database, "icu_c", &format!("{icu} LOCALE 'C'"), &keys).await;
    let under_english = tags_in(
        &database,
        "icu_english",
        &format!("{icu} LOCALE 'en_US.utf8'"),
        &keys,
    )
    .await;
    assert_eq!(under_c[0], under_english[0], "ICU en over C and en_US.utf8");
    assert_eq!(under_c[0], under_c[1], "ICU en's default and en-x-icu");
}

/// The default collation of a database of the builtin provider, which Postgres has from 17,
/// orders by its builtin locale alone, never by the libc locale `LOCALE` gives the database beside
/// it: two databases of its `C.UTF-8` over other libc locales give one tag.
#[tokio::test]
async fn a_tag_of_a_builtin_default_holds_no_libc_locale() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    if postgres.major() < 17 {
        return;
    }
    let database = postgres.database().await;
    let builtin = "LOCALE_PROVIDER builtin BUILTIN_LOCALE 'C.UTF-8'";
    let under_c = tags_in(
        &database,
        "builtin_c",
        &format!("{builtin} LOCALE 'C'"),
        &["text"],
    )
    .await;
    let under_english = tags_in(
        &database,
        "builtin_english",
        &format!("{builtin} LOCALE 'en_US.utf8'"),
        &["text"],
    )
    .await;
    assert_eq!(
        under_c, under_english,
        "builtin C.UTF-8 over C and en_US.utf8"
    );
}

/// The tag of a key is the same on every major the source reads: `k integer`;
/// `k text COLLATE "C"`, whose collation every major from 15 to 19 holds as libc's `C`,
/// deterministic; and `k text COLLATE "en-x-icu"`, whose ICU locale `en` 15 and 16 hold in
/// `colliculocale` and 17 and later in `colllocale`.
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
             CREATE TABLE english (k text COLLATE \"en-x-icu\" PRIMARY KEY); \
             GRANT SELECT ON counted, collated, english TO \"{}\"",
            database.user
        ))
        .await;
    let client = session(&database, None).await;
    assert_eq!(tag_of(&client, "public.counted").await, "0b951a851022f304");
    assert_eq!(tag_of(&client, "public.collated").await, "13fefc91a14f0b09");
    assert_eq!(tag_of(&client, "public.english").await, "8b3683b6d1ff4b58");
}

/// The fields no other test holds to a literal are held to literal tags on every major that has
/// them: a key of a nondeterministic ICU collation, whose field 6 is `false`; a key of a libc
/// collation whose `LC_CTYPE`, field 8, is not its `LC_COLLATE`, field 7; and on 16 and later,
/// which hold ICU rules, a key of an ICU collation with rules, whose field 10 holds them.
///
/// `k text COLLATE loose_en` digests `k\0pg_catalog\0text\0-1\0i\0false\0\0\0en\0\0`;
/// `k text COLLATE typed` `k\0pg_catalog\0text\0-1\0c\0true\0C\0en_US.utf8\0\0\0`, as the
/// default of a libc database of those locales does; and `k text COLLATE ruled`
/// `k\0pg_catalog\0text\0-1\0i\0true\0\0\0en\0&b < a\0`.
#[tokio::test]
async fn a_tag_holds_a_collation_s_determinism_and_its_rules() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let with_rules = postgres.major() >= 16;
    let database = postgres.database().await;
    let (made, tables) = if with_rules {
        (
            "CREATE COLLATION ruled (provider = icu, locale = 'en', rules = '&b < a'); \
             CREATE TABLE ruled (k text COLLATE ruled PRIMARY KEY); ",
            "loose, ruled",
        )
    } else {
        ("", "loose")
    };
    database
        .execute(&format!(
            "CREATE COLLATION loose_en (provider = icu, locale = 'en', deterministic = false); \
             CREATE TABLE loose (k text COLLATE loose_en PRIMARY KEY); \
             CREATE COLLATION typed (provider = libc, lc_collate = 'C', lc_ctype = 'en_US.utf8'); \
             CREATE TABLE typed (k text COLLATE typed PRIMARY KEY); {made}\
             GRANT SELECT ON typed, {tables} TO \"{}\"",
            database.user
        ))
        .await;
    let client = session(&database, None).await;
    assert_eq!(tag_of(&client, "public.loose").await, "59b4dfdad809fea3");
    assert_eq!(tag_of(&client, "public.typed").await, "7995450f8964ec21");
    if with_rules {
        assert_eq!(tag_of(&client, "public.ruled").await, "c4bd1117fb3a7afd");
    }
}

/// A database's default collation is held by its fields too, on every major that has them: the
/// default of a libc database whose `LC_CTYPE` is not its `LC_COLLATE`, field 8 against field 7;
/// and on 16 and later, the default of an ICU database with rules, which equals the named
/// collation of the same locale and rules.
///
/// The libc default digests `k\0pg_catalog\0text\0-1\0c\0true\0C\0en_US.utf8\0\0\0`, and the
/// ICU one `k\0pg_catalog\0text\0-1\0i\0true\0\0\0en\0&b < a\0`.
#[tokio::test]
async fn a_tag_holds_a_default_s_lc_ctype_and_its_rules() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let typed = "LC_COLLATE 'C' LC_CTYPE 'en_US.utf8'";
    assert_eq!(
        tags_in(&database, "ctype", typed, &["text"]).await,
        ["7995450f8964ec21"]
    );
    if postgres.major() >= 16 {
        let ruled = "LOCALE_PROVIDER icu ICU_LOCALE 'en' ICU_RULES '&b < a' LOCALE 'C'";
        assert_eq!(
            tags_in(&database, "rules", ruled, &["text"]).await,
            ["c4bd1117fb3a7afd"]
        );
    }
}
