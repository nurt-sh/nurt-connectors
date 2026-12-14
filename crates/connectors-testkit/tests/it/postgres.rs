use std::sync::Arc;
use std::time::Duration;

use connectors_testkit::{Database, Login, Postgres};
use rustls::{ClientConfig, RootCertStore};
use tokio::time;
use tokio_postgres::config::SslMode;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Config, NoTls, SimpleQueryMessage};
use tokio_postgres_rustls::MakeRustlsConnect;

async fn connect_plain(database: &Database) -> Client {
    let (client, connection) = config(database)
        .connect(NoTls)
        .await
        .expect("a plain connection");
    tokio::spawn(connection);
    client
}

fn config(database: &Database) -> Config {
    let mut config = Config::new();
    config
        .host(&database.host)
        .port(database.port)
        .dbname(&database.name)
        .user(&database.user)
        .password(&database.password);
    config
}

async fn connect_tls(database: &Database, ca: &[u8]) -> Result<Client, tokio_postgres::Error> {
    let mut roots = RootCertStore::empty();
    for certificate in certificates(ca) {
        roots
            .add(certificate)
            .expect("a certificate rustls accepts");
    }
    let tls = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let mut config = config(database);
    config.ssl_mode(SslMode::Require);
    let (client, connection) = config.connect(MakeRustlsConnect::new(tls)).await?;
    tokio::spawn(connection);
    Ok(client)
}

fn certificates(pem: &[u8]) -> Vec<rustls::pki_types::CertificateDer<'static>> {
    use rustls::pki_types::CertificateDer;
    use rustls::pki_types::pem::PemObject;
    CertificateDer::pem_slice_iter(pem)
        .map(|certificate| certificate.expect("a PEM certificate"))
        .collect()
}

/// The major the server `postgres` says it is, asked over SQL.
async fn served(postgres: &Postgres) -> u32 {
    let database = postgres.database().await;
    let admin = database.admin().await;
    let row = admin
        .query_one(
            "SELECT current_setting('server_version_num')::int / 10000",
            &[],
        )
        .await
        .expect("the server says its version");
    u32::try_from(row.get::<_, i32>(0)).expect("a server version is positive")
}

#[tokio::test]
async fn the_server_is_the_version_asked_for() {
    let named: Option<u32> = std::env::var("NURT_POSTGRES_VERSION")
        .ok()
        .map(|major| major.trim().parse().expect("a major version"));
    // A server the testkit starts is of the major the variable names, 18 where it names none.
    let Some(dedicated) = Postgres::dedicated().await else {
        return;
    };
    let started = (dedicated.major(), served(&dedicated).await);
    dedicated.remove().await;
    let asked = named.unwrap_or(18);
    assert_eq!(started, (asked, asked), "the server started, as it says");
    // The run's shared server, which each CI job starts as the variable says, is that major too.
    if let Some(named) = named {
        let shared = Postgres::shared().await.expect("a server, as one started");
        let shared = (shared.major(), served(shared).await);
        assert_eq!(shared, (named, named), "the shared server, as it says");
    }
}

#[tokio::test]
async fn a_database_is_dropped_as_its_last_clone_is() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let looking = postgres.database().await;
    let admin = looking.admin().await;
    let database = postgres.database().await;
    let name = database.name.clone();
    let counted = async || -> i64 {
        admin
            .query_one(
                "SELECT count(*) FROM pg_database WHERE datname = $1",
                &[&name],
            )
            .await
            .expect("the databases are counted")
            .get(0)
    };
    let clone = database.clone();
    drop(database);
    assert_eq!(counted().await, 1, "a clone holds the database");
    let connected = connect_plain(&clone).await;
    drop(clone);
    assert_eq!(counted().await, 0, "the last clone dropped it");
    let ended = connected.simple_query("SELECT 1").await;
    assert!(ended.is_err(), "its connections ended with it");
}

/// A database's roles are dropped with it: its own, each grantee's, and each a test names after
/// the database, as one that owns a table of it, so a server that many runs reuse does not keep
/// them.
#[tokio::test]
async fn a_databases_roles_are_dropped_with_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let looking = postgres.database().await;
    let admin = looking.admin().await;
    let database = postgres.database().await;
    let grantee = database.grantee().await;
    let keeper = format!("{}_keeper", database.name);
    database
        .execute(&format!(
            "CREATE ROLE \"{keeper}\" NOLOGIN; CREATE TABLE kept (i integer); \
             ALTER TABLE kept OWNER TO \"{keeper}\""
        ))
        .await;
    let roles = vec![database.user.clone(), grantee.user.clone(), keeper];
    let counted = async || -> i64 {
        admin
            .query_one(
                "SELECT count(*) FROM pg_roles WHERE rolname = ANY ($1)",
                &[&roles],
            )
            .await
            .expect("the roles are counted")
            .get(0)
    };
    assert_eq!(counted().await, 3, "{roles:?}");
    drop(grantee);
    drop(database);
    assert_eq!(counted().await, 0, "{roles:?}");
}

/// A database made in a locale has it for its default collation, whatever the server's own, so
/// its text orders by it: `B` before `a` in `C`, which orders by bytes, and after it in
/// `en_US.utf8`.
///
/// Its role makes and reads a table in it, over TLS its CA verifies, and holds no more than the
/// role of a database [`Postgres::database`] makes.
#[tokio::test]
async fn a_database_in_a_locale_orders_its_text_by_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for (locale, collation, order) in [
        ("LOCALE 'C'", "C", ["B", "a"]),
        ("LOCALE 'en_US.utf8'", "en_US.utf8", ["a", "B"]),
    ] {
        let database = postgres.database_in(locale).await;
        let made = database
            .admin()
            .await
            .query_one(
                "SELECT datcollate, datctype, pg_encoding_to_char(encoding)::text \
                 FROM pg_database WHERE datname = current_database()",
                &[],
            )
            .await
            .expect("the database's locale");
        let made: [String; 3] = [made.get(0), made.get(1), made.get(2)];
        assert_eq!(made, [collation, collation, "UTF8"], "{locale}");
        let ca = std::fs::read(&database.ca).unwrap();
        let client = connect_tls(&database, &ca).await.unwrap();
        client
            .batch_execute("CREATE TABLE t (k text); INSERT INTO t VALUES ('a'), ('B')")
            .await
            .unwrap();
        let read: Vec<String> = client
            .query("SELECT k FROM t ORDER BY k", &[])
            .await
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(read, order, "{locale}");
        let refused = client.batch_execute("CREATE SCHEMA s").await.unwrap_err();
        assert_eq!(
            refused.code(),
            Some(&SqlState::INSUFFICIENT_PRIVILEGE),
            "{locale}"
        );
    }
}

/// A database made in a locale, and its role, are dropped as its last clone is, as a database
/// [`Postgres::database`] makes is, where that clone goes as its test panics: a clone a test's
/// future holds is dropped as the panic unwinds it, ending the test's connections first.
#[tokio::test]
async fn a_database_in_a_locale_is_dropped_with_its_role_as_its_test_panics() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let looking = postgres.database().await;
    let admin = looking.admin().await;
    let database = postgres.database_in("LOCALE 'C'").await;
    let (name, user) = (database.name.clone(), database.user.clone());
    let counted = async || -> (i64, i64) {
        let row = admin
            .query_one(
                "SELECT (SELECT count(*) FROM pg_database WHERE datname = $1), \
                 (SELECT count(*) FROM pg_roles WHERE rolname = $2)",
                &[&name, &user],
            )
            .await
            .expect("the database and its role are counted");
        (row.get(0), row.get(1))
    };
    let clone = database.clone();
    drop(database);
    assert_eq!(
        counted().await,
        (1, 1),
        "a clone holds the database and its role"
    );
    let failing = tokio::spawn(async move {
        let connected = connect_plain(&clone).await;
        connected.simple_query("SELECT 1").await.expect("an answer");
        panic!("the test fails, holding the last clone and a connection");
    });
    let ended = failing.await.expect_err("the test panics");
    assert!(ended.is_panic(), "the test panics");
    assert_eq!(
        counted().await,
        (0, 0),
        "the panic dropped the database and its role"
    );
}

/// A setup that fails once its role is made, as one of a database in a locale the server lacks
/// fails, leaves no role: the database's drop is taken as the role is made, and drops it.
///
/// The server is the test's own, so no other test's role is counted.
#[tokio::test]
async fn a_setup_that_fails_after_its_role_is_made_leaves_no_role() {
    let Some(postgres) = Postgres::dedicated().await else {
        return;
    };
    let postgres = Arc::new(postgres);
    let looking = postgres.database().await;
    let admin = looking.admin().await;
    let counted = async || -> i64 {
        admin
            .query_one("SELECT count(*) FROM pg_roles", &[])
            .await
            .expect("the roles are counted")
            .get(0)
    };
    let before = counted().await;
    let failing = Arc::clone(&postgres);
    let setting_up = tokio::spawn(async move {
        failing.database_in("LOCALE 'no_such_locale'").await;
    });
    let Err(failed) = setting_up.await else {
        panic!("a database in a locale the server lacks is made");
    };
    let said = *failed
        .into_panic()
        .downcast::<String>()
        .expect("the panic says why");
    let after = counted().await;
    drop(admin);
    drop(looking);
    postgres.remove().await;
    assert!(said.contains("no_such_locale"), "{said}");
    assert_eq!(after, before, "the roles, after a setup that failed");
}

#[tokio::test]
async fn a_database_is_its_own() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let (first, second) = (postgres.database().await, postgres.database().await);
    assert_ne!(first.name, second.name);
    first
        .admin()
        .await
        .batch_execute("CREATE TABLE t ()")
        .await
        .unwrap();
    let found = second
        .admin()
        .await
        .query_one("SELECT count(*) FROM pg_tables WHERE tablename = 't'", &[])
        .await
        .unwrap();
    assert_eq!(found.get::<_, i64>(0), 0);
}

/// A grantee of a database logs in to it and holds nothing until a test grants it something:
/// it owns nothing, so row-level security binds it.
#[tokio::test]
async fn a_grantee_holds_only_what_it_is_granted() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute(
            "CREATE TABLE kept (owner_name text); \
             INSERT INTO kept VALUES ('nobody'); \
             ALTER TABLE kept ENABLE ROW LEVEL SECURITY; \
             CREATE POLICY none ON kept USING (owner_name = current_user)",
        )
        .await;
    let grantee = database.grantee().await;
    assert_ne!(grantee.user, database.user);
    assert_eq!(grantee.name, database.name);
    let client = connect_plain(&grantee).await;
    let refused = client.query("SELECT * FROM kept", &[]).await.unwrap_err();
    assert_eq!(refused.code(), Some(&SqlState::INSUFFICIENT_PRIVILEGE));
    assert!(database.said(&refused).starts_with("42501: "));
    let refused = client.batch_execute("CREATE TABLE t ()").await.unwrap_err();
    assert_eq!(refused.code(), Some(&SqlState::INSUFFICIENT_PRIVILEGE));
    database
        .execute(&format!("GRANT SELECT ON kept TO \"{}\"", grantee.user))
        .await;
    let rows = client.query("SELECT * FROM kept", &[]).await.unwrap();
    assert!(rows.is_empty(), "row-level security binds a grantee");
    let again = database.grantee().await;
    assert_ne!(again.user, grantee.user);
}

/// A schema a test makes is its database's role's, which may create in it.
#[tokio::test]
async fn a_schema_is_its_databases_roles() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database.schema("Quoted \"Name\"").await;
    let client = connect_plain(&database).await;
    client
        .batch_execute("CREATE TABLE \"Quoted \"\"Name\"\"\".t ()")
        .await
        .unwrap();
    let owner: String = client
        .query_one(
            "SELECT nspowner::regrole::text FROM pg_namespace WHERE nspname = $1",
            &[&"Quoted \"Name\""],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(owner.trim_matches('"'), database.user);
}

/// What `database`'s [`Database::execute`] of `statement`, which the server refuses, panics with.
async fn refusal(database: &Database, statement: String) -> String {
    let database = database.clone();
    let ran = tokio::spawn(async move { database.execute(&statement).await }).await;
    let panic = ran
        .expect_err("the server refuses the statement")
        .into_panic();
    *panic.downcast::<String>().expect("the panic says why")
}

/// A statement a test runs that the server refuses says why, its `SQLSTATE` and what is left of
/// the statement and the server's message once each of the database's secrets, and each name and
/// literal the statement quotes, are left out: the database's name, its role and password, and a
/// password the statement plants.
#[tokio::test]
async fn a_refused_statement_names_no_secret() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let planted = "canary-planted-6f1d";
    let (name, user, password) = (&database.name, &database.user, &database.password);
    let cast = format!("SELECT '{planted} {user} {password}'::text::integer");
    let named = format!("SELECT * FROM \"{name}\"");
    let refused = [
        (refusal(&database, cast).await, "22P02"),
        (refusal(&database, named).await, "42P01"),
    ];
    for (said, sqlstate) in refused {
        assert!(said.contains(sqlstate), "{said}");
        for secret in [planted, name.as_str(), user.as_str(), password.as_str()] {
            assert!(!said.contains(secret), "{said}");
        }
    }
    let admin = database.admin().await;
    // A letter before the password makes its cast's refusal one of syntax, `22P02`, always: one
    // password in 1,845 is all decimal digits, which alone are refused as out of range, `22003`.
    let refused = admin
        .batch_execute(&format!("SELECT 'x{password}'::text::integer"))
        .await
        .expect_err("the server refuses the cast");
    let said = database.said(&refused);
    assert!(said.starts_with("22P02: "), "{said}");
    assert!(!said.contains(password.as_str()), "{said}");
}

#[tokio::test]
#[should_panic(expected = "CREATE TABLE (: 42601: syntax error")]
async fn a_statement_the_server_refuses_says_why() {
    let Some(postgres) = Postgres::shared().await else {
        panic!("CREATE TABLE (: 42601: syntax error, with no server to say so");
    };
    postgres.database().await.execute("CREATE TABLE (").await;
}

#[tokio::test]
async fn a_databases_role_holds_only_what_a_destination_needs() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = connect_plain(&database).await;
    client
        .batch_execute("CREATE TABLE public.t ()")
        .await
        .unwrap();
    let refused = client.batch_execute("CREATE SCHEMA s").await.unwrap_err();
    assert_eq!(refused.code(), Some(&SqlState::INSUFFICIENT_PRIVILEGE));
    let row = client
        .query_one(
            "SELECT rolsuper, rolreplication FROM pg_roles WHERE rolname = current_user",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        (row.get::<_, bool>(0), row.get::<_, bool>(1)),
        (false, false)
    );
}

#[tokio::test]
async fn the_server_speaks_tls_its_ca_verifies() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let ca = std::fs::read(&database.ca).unwrap();
    let client = connect_tls(&database, &ca).await.unwrap();
    let ssl = client.query_one(
        "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
        &[],
    );
    assert!(
        ssl.await.unwrap().get::<_, bool>(0),
        "the connection is not encrypted"
    );

    let unrelated = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let refused = connect_tls(&database, unrelated.cert.pem().as_bytes()).await;
    assert!(
        refused.is_err(),
        "a client trusting an unrelated CA connected"
    );
}

#[tokio::test]
async fn the_certificate_is_for_the_name_localhost_alone() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut database = postgres.database().await;
    let ca = std::fs::read(&database.ca).unwrap();
    "127.0.0.1".clone_into(&mut database.host);
    let refused = connect_tls(&database, &ca).await;
    assert!(
        refused.is_err(),
        "a client dialing an address the certificate lacks connected"
    );
}

#[tokio::test]
async fn a_server_that_speaks_tls_also_speaks_plain() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let client = connect_plain(&database).await;
    let ssl = client.query_one(
        "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
        &[],
    );
    assert!(!ssl.await.unwrap().get::<_, bool>(0));
}

#[tokio::test]
async fn terminate_ends_other_connections() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let (client, connection) = config(&database).connect(NoTls).await.unwrap();
    let ended = tokio::spawn(connection);
    client.simple_query("SELECT 1").await.unwrap();

    postgres.terminate(&database).await;

    let ended = time::timeout(Duration::from_secs(10), ended)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ended.unwrap_err().code(), Some(&SqlState::ADMIN_SHUTDOWN));
    assert!(client.simple_query("SELECT 1").await.is_err());
    let fresh = connect_plain(&database).await;
    let rows = fresh.simple_query("SELECT 1").await.unwrap();
    assert!(
        rows.iter()
            .any(|message| matches!(message, SimpleQueryMessage::Row(_)))
    );
}

#[tokio::test]
async fn restart_keeps_the_data() {
    let Some(postgres) = Postgres::dedicated().await else {
        return;
    };
    assert!(postgres.restartable());
    let database = postgres.database().await;
    database
        .admin()
        .await
        .batch_execute("CREATE TABLE kept AS SELECT 1 AS n")
        .await
        .unwrap();
    postgres.restart().await;
    let row = database
        .admin()
        .await
        .query_one("SELECT n FROM kept", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i32>(0), 1);
    postgres.remove().await;
}

/// The rows the server counted inserted into `kept` of `database`, once it has counted those of
/// a session that ended, which it counts once the session's backend has gone; waited for until
/// there are `at_least`, for a minute at most.
async fn counted_inserts(database: &Database, at_least: i64) -> i64 {
    let admin = database.admin().await;
    let until = time::Instant::now() + Duration::from_secs(60);
    loop {
        let counted: i64 = admin
            .query_one(
                "SELECT coalesce(sum(n_tup_ins), 0)::bigint FROM pg_stat_user_tables \
                 WHERE relname = 'kept'",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        if counted >= at_least || time::Instant::now() >= until {
            return counted;
        }
        time::sleep(Duration::from_millis(50)).await;
    }
}

/// A crash keeps every transaction the server answered was committed, ends every session, an
/// open transaction's lost with it, and answers again as it returns.
///
/// It is a crash, not a clean stop: the server's counts of a table are lost with it, which a
/// restart keeps.
#[tokio::test]
async fn a_crash_keeps_what_was_committed_and_loses_what_a_clean_stop_keeps() {
    let Some(postgres) = Postgres::dedicated().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute("CREATE TABLE kept (n integer); INSERT INTO kept VALUES (1)")
        .await;
    assert_eq!(counted_inserts(&database, 1).await, 1, "counted before");
    postgres.restart().await;
    assert_eq!(counted_inserts(&database, 1).await, 1, "kept by a restart");
    let open = database.admin().await;
    let begun = open.batch_execute("BEGIN; INSERT INTO kept VALUES (2)");
    begun.await.unwrap();
    postgres.crash().await;
    assert!(
        open.simple_query("SELECT 1").await.is_err(),
        "a session outlived the crash"
    );
    let admin = database.admin().await;
    let rows = admin.query("SELECT n FROM kept", &[]).await.unwrap();
    let kept: Vec<i32> = rows.iter().map(|row| row.get(0)).collect();
    assert_eq!(
        kept,
        [1],
        "what was committed, and not the open transaction's"
    );
    assert_eq!(counted_inserts(&database, 0).await, 0, "lost with a crash");
    postgres.remove().await;
}

#[tokio::test]
#[should_panic(expected = "crash needs a server of the test's own")]
async fn the_shared_server_is_not_crashed() {
    let Some(postgres) = Postgres::shared().await else {
        panic!("crash needs a server of the test's own, and there is no server to refuse it");
    };
    postgres.crash().await;
}

#[tokio::test]
async fn a_database_on_a_tmpfs_fills_it_until_its_tables_move_off() {
    // Eight MiB, and 16,000 rows of a kilobyte each, about twice what fits.
    let Some(postgres) = Postgres::on_tmpfs(8 << 20).await else {
        return;
    };
    let database = postgres.database().await;
    let admin = database.admin().await;
    let autovacuum: String = admin
        .query_one("SHOW autovacuum", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(autovacuum, "off");
    let client = connect_plain(&database).await;
    client
        .batch_execute("CREATE TABLE filled (filler text)")
        .await
        .unwrap();
    let tablespace = "SELECT t.spcname FROM pg_class c JOIN pg_tablespace t \
                      ON t.oid = c.reltablespace WHERE c.relname = 'filled'";
    let on: String = admin.query_one(tablespace, &[]).await.unwrap().get(0);
    assert_eq!(on, "nurt_tmpfs");
    let filling = "INSERT INTO filled SELECT repeat('x', 1000) FROM generate_series(1, 16000)";
    let refused = client.batch_execute(filling).await.unwrap_err();
    assert_eq!(refused.code(), Some(&SqlState::DISK_FULL), "{refused}");
    postgres.off_tmpfs(&database).await;
    assert!(admin.query_opt(tablespace, &[]).await.unwrap().is_none());
    client.batch_execute(filling).await.unwrap();
    let count = client
        .query_one("SELECT count(*) FROM filled", &[])
        .await
        .unwrap();
    assert_eq!(count.get::<_, i64>(0), 16_000);
    postgres.remove().await;
}

#[tokio::test]
async fn a_role_logs_in_the_way_it_was_made_for() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for login in [Login::Password, Login::Md5] {
        let database = match postgres.database_with(login).await {
            Ok(database) => database,
            Err(reason) => {
                assert_eq!(login, Login::Md5, "{reason}");
                continue;
            }
        };
        let client = connect_plain(&database).await;
        client.simple_query("SELECT 1").await.expect("an answer");
        let admin = database.admin().await;
        let method: String = admin
            .query_one(
                "SELECT CASE WHEN rolpassword LIKE 'md5%' THEN 'md5' ELSE 'other' END \
                 FROM pg_authid WHERE rolname = $1",
                &[&database.user],
            )
            .await
            .expect("the role")
            .get(0);
        assert_eq!(method == "md5", login == Login::Md5);
    }
}
