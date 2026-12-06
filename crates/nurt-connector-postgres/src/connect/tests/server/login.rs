//! Logging in as roles the server asks for a password, an MD5 digest or the password itself.

use connectors_testkit::{Database, Postgres};
use nurt_connector::ConnectorErrorKind;
use serde_json::json;

use super::{configuration, dial, trusting};
use crate::ConnectionConfig;

/// A login that must bind to the TLS channel logs in, which it does only with
/// `SCRAM-SHA-256-PLUS` and the channel's binding passed up through the stream that watches the
/// login.
#[tokio::test]
async fn a_login_bound_to_the_tls_channel_logs_in() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let verified = trusting(&database);
    for tls in [verified, json!({ "mode": "require" })] {
        let mut config = configuration(&database, "localhost", &tls);
        config.login.channel_binding = crate::ChannelBinding::Require;
        let client = dial(&config).await.expect("a login bound to the channel");
        let row = client.query_one("SELECT 1", &[]).await.expect("an answer");
        assert_eq!(row.get::<_, i32>(0), 1, "{tls}");
    }
}

#[tokio::test]
async fn a_wrong_password_is_an_auth_error_that_does_not_quote_it() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let password = "wr@ng/p%ss";
    let mut config = configuration(&database, "localhost", &trusting(&database));
    config.password = Some(nurt_connector::Secret::new(password.to_owned()));
    let error = dial(&config).await.expect_err("a refused login");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth);
    assert_eq!(error.code(), Some("login_failed"));
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(!text.contains(password), "{text}");
        assert!(!text.contains("wr@ng"), "{text}");
        assert!(!text.contains(&database.user), "{text}");
        assert!(!text.contains(&database.name), "{text}");
    }
}

/// A login the server refuses after the password, as the role may not connect to the database or
/// holds as many connections as it may, is said by its condition: the server's words name the
/// role or the database.
#[tokio::test]
async fn a_login_refused_after_the_password_names_no_role_and_no_database() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let (name, user) = (&database.name, &database.user);
    let config = configuration(&database, "localhost", &trusting(&database));
    let admin = database.admin().await;
    for (refusal, restored, kind, code) in [
        (
            format!("REVOKE CONNECT ON DATABASE \"{name}\" FROM \"{user}\""),
            format!("GRANT CONNECT ON DATABASE \"{name}\" TO \"{user}\""),
            ConnectorErrorKind::Config,
            "permission_denied",
        ),
        (
            format!("ALTER ROLE \"{user}\" CONNECTION LIMIT 0"),
            format!("ALTER ROLE \"{user}\" CONNECTION LIMIT -1"),
            ConnectorErrorKind::Transient,
            "too_many_connections",
        ),
    ] {
        admin
            .batch_execute(&refusal)
            .await
            .expect("the role is refused");
        let error = dial(&config).await.expect_err("a refused login");
        admin
            .batch_execute(&restored)
            .await
            .expect("the role is restored");
        assert_eq!((error.kind(), error.code()), (kind, Some(code)), "{error}");
        for text in [error.to_string(), format!("{error:?}")] {
            assert!(!text.contains(user.as_str()), "{text}");
            assert!(!text.contains(name.as_str()), "{text}");
        }
    }
}

/// A database whose role the server asks to log in as `login` says, or `None` where the server
/// refuses to make one, after saying why.
async fn asked_for(postgres: &Postgres, login: connectors_testkit::Login) -> Option<Database> {
    match postgres.database_with(login).await {
        Ok(database) => Some(database),
        Err(reason) => {
            assert_eq!(login, connectors_testkit::Login::Md5, "{reason}");
            eprintln!("skipped, the server makes no role that logs in with MD5: {reason}");
            None
        }
    }
}

#[tokio::test]
async fn an_md5_role_is_refused_unless_allowed() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let Some(database) = asked_for(postgres, connectors_testkit::Login::Md5).await else {
        return;
    };
    let tls = trusting(&database);
    let mut config = configuration(&database, "localhost", &tls);
    let error = dial(&config).await.expect_err("an MD5 login not allowed");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth);
    assert_eq!(error.code(), Some("login_method_refused"));
    assert!(!error.to_string().contains(&database.password), "{error}");
    config.login.allow_md5 = true;
    let client = dial(&config).await.expect("an MD5 login that is allowed");
    client.query_one("SELECT 1", &[]).await.expect("an answer");
}

#[tokio::test]
async fn a_cleartext_role_is_refused_unless_allowed() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let Some(database) = asked_for(postgres, connectors_testkit::Login::Password).await else {
        return;
    };
    let tls = trusting(&database);
    let mut config = configuration(&database, "localhost", &tls);
    let error = dial(&config)
        .await
        .expect_err("a clear-text login not allowed");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth);
    assert_eq!(error.code(), Some("login_method_refused"));
    assert!(!error.to_string().contains(&database.password), "{error}");
    // MD5 being allowed is not clear-text being allowed.
    config.login.allow_md5 = true;
    assert_eq!(
        dial(&config).await.expect_err("still refused").code(),
        Some("login_method_refused")
    );
    config.login.allow_cleartext = true;
    let client = dial(&config)
        .await
        .expect("a clear-text login that is allowed");
    client.query_one("SELECT 1", &[]).await.expect("an answer");
}

#[tokio::test]
async fn a_password_of_any_characters_connects_through_the_fields_and_a_dsn() {
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};

    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let password = "p@ss/w%rd: \"q\" 'x' ü?#&=+";
    database
        .admin()
        .await
        .batch_execute(&format!(
            "ALTER ROLE \"{}\" PASSWORD '{}'",
            database.user,
            password.replace('\'', "''")
        ))
        .await
        .expect("a password");
    let tls = trusting(&database);
    let mut fields = configuration(&database, "localhost", &tls);
    fields.password = Some(nurt_connector::Secret::new(password.to_owned()));
    let from_dsn = |password: &str| -> ConnectionConfig {
        serde_json::from_value(json!({
            "dsn": format!(
                "postgres://{}:{}@localhost:{}/{}",
                database.user,
                utf8_percent_encode(password, NON_ALPHANUMERIC),
                database.port,
                database.name
            ),
            "tls": tls,
        }))
        .expect("a configuration")
    };
    for config in [fields, from_dsn(password)] {
        let client = dial(&config).await.expect("a connection");
        client.query_one("SELECT 1", &[]).await.expect("an answer");
    }
    // A wrong one of such characters is refused, and quoted nowhere.
    let wrong = "p@ss/w%rd: \"q\" 'y'";
    let error = dial(&from_dsn(wrong)).await.expect_err("a wrong password");
    assert_eq!(error.code(), Some("login_failed"));
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(
            !text.contains("p@ss") && !text.contains("w%rd") && !text.contains("w%25rd"),
            "{text}"
        );
    }
}
