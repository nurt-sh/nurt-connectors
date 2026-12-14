//! The refusals and the readings of the connection's configuration.

use std::fmt::Write as _;
use std::net::{Ipv4Addr, Ipv6Addr};

use nurt_connector::{ConnectorError, ConnectorErrorKind, Secret};
use proptest::prelude::*;
use proptest::test_runner::TestRunner;
use schemars::schema_for;
use serde_json::{Value, json};

use super::*;
use crate::tests::properties;

/// The configuration `value` says.
fn config(value: Value) -> ConnectionConfig {
    serde_json::from_value(value).expect("a configuration")
}

/// The refusal of `value`, which must carry `code`, be a `Config` error and quote none of
/// `secrets`.
fn refused(value: Value, code: &str, secrets: &[&str]) {
    let error = config(value).resolved().expect_err("a refusal");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some(code));
    quotes_none(&error, secrets);
}

fn quotes_none(error: &ConnectorError, secrets: &[&str]) {
    let shown = format!("{error} {error:?}");
    for secret in secrets {
        assert!(!shown.contains(secret), "the error quotes {secret}");
    }
}

/// What the refusal of `value` says of how to mend it.
fn hint(value: Value) -> Option<String> {
    let error = config(value).resolved().expect_err("a refusal");
    error.hint().map(str::to_owned)
}

const PEM: &str = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
const KEY: &str = "-----BEGIN PRIVATE KEY-----\nAAAAAAAA\n-----END PRIVATE KEY-----\n";

#[test]
fn a_dsn_with_fields_is_ambiguous() {
    for field in [
        json!({"host": "h"}),
        json!({"port": 1}),
        json!({"database": "d"}),
        json!({"user": "u"}),
        json!({"password": "hunter2"}),
    ] {
        let mut value = json!({"dsn": "postgres://u:hunter2@h/d"});
        value
            .as_object_mut()
            .unwrap()
            .extend(field.as_object().unwrap().clone());
        refused(
            value.clone(),
            CONNECTION_AMBIGUOUS,
            &["hunter2", "postgres://"],
        );
        assert_eq!(
            hint(value).as_deref(),
            Some("give it as a dsn or as fields, not both")
        );
    }
}

#[test]
fn no_target_is_missing() {
    refused(json!({}), CONNECTION_MISSING, &[]);
    refused(
        json!({"user": "u", "password": "hunter2"}),
        CONNECTION_MISSING,
        &["hunter2"],
    );
}

#[test]
fn plaintext_needs_its_allowance() {
    let secrets = ["hunter2"];
    let plain = json!({"host": "h", "password": "hunter2", "tls": {"mode": "disable"}});
    refused(plain.clone(), PLAINTEXT_REFUSED, &secrets);
    assert_eq!(
        hint(plain).as_deref(),
        Some("set allow_plaintext to accept it")
    );
    let allowed = config(json!({
        "host": "h", "password": "hunter2", "tls": {"mode": "disable"}, "allow_plaintext": true
    }));
    assert!(allowed.resolved().is_ok());
}

#[test]
fn a_client_identity_comes_whole() {
    refused(
        json!({"host": "h", "tls": {"client_cert": PEM}}),
        CLIENT_IDENTITY_INCOMPLETE,
        &[PEM],
    );
    refused(
        json!({"host": "h", "tls": {"client_key": KEY}}),
        CLIENT_IDENTITY_INCOMPLETE,
        &[KEY, "AAAAAAAA"],
    );
    let whole = config(json!({"host": "h", "tls": {"client_cert": PEM, "client_key": KEY}}));
    assert!(whole.resolved().is_ok());
}

#[test]
fn tls_material_is_pem() {
    let secret_text = "/etc/nurt/key.pem";
    refused(
        json!({"host": "h", "tls": {"ca": secret_text}}),
        TLS_MATERIAL_INVALID,
        &[secret_text],
    );
    refused(
        json!({"host": "h", "tls": {"ca": KEY}}),
        TLS_MATERIAL_INVALID,
        &["AAAAAAAA"],
    );
    refused(
        json!({"host": "h", "tls": {"client_cert": PEM, "client_key": secret_text}}),
        TLS_MATERIAL_INVALID,
        &[secret_text],
    );
    refused(
        json!({"host": "h", "tls": {"client_cert": PEM, "client_key": PEM}}),
        TLS_MATERIAL_INVALID,
        &["AAAA"],
    );
    for broken in [
        "",
        "-----BEGIN CERTIFICATE-----\nAAAA\n",
        "-----BEGIN CERTIFICATE-----\nAAAA\n-----END PRIVATE KEY-----\n",
        "-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n",
        "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n",
        "-----BEGIN CERTIFICATE-----\nA===\n-----END CERTIFICATE-----\n",
        // Text with no block, or with a line that starts a block and is not one.
        "# a label, and no certificate\n",
        "# a label\n-----BEGIN CERTIFICATE\nAAAA\n-----END CERTIFICATE-----\n",
        "-----END CERTIFICATE-----\n",
    ] {
        refused(
            json!({"host": "h", "tls": {"ca": broken}}),
            TLS_MATERIAL_INVALID,
            &[],
        );
    }
    let plus = "-----BEGIN CERTIFICATE-----\nAA+/\n-----END CERTIFICATE-----";
    assert!(
        config(json!({"host": "h", "tls": {"ca": plus}}))
            .resolved()
            .is_ok()
    );
    let chain = format!("{PEM}\n{PEM}");
    assert!(
        config(json!({"host": "h", "tls": {"ca": chain}}))
            .resolved()
            .is_ok()
    );
    let rsa = "-----BEGIN RSA PRIVATE KEY-----\nAA==\n-----END RSA PRIVATE KEY-----";
    let identity = json!({"client_cert": PEM, "client_key": rsa});
    assert!(
        config(json!({"host": "h", "tls": identity}))
            .resolved()
            .is_ok()
    );
}

/// Text outside the blocks explains them, as RFC 7468 allows: a distribution's CA bundle labels
/// each certificate on a line before it, and `openssl pkcs12` writes its bag's attributes.
#[test]
fn pem_may_hold_text_outside_its_blocks() {
    for ca in [
        format!("# ISRG Root X1\n{PEM}"),
        format!("{PEM}# the second\n\n{PEM}"),
        format!("{PEM}trailing words\n"),
        format!("subject=CN = a CA\nissuer=CN = a CA\n{PEM}-----END CERTIFICATE-----\n"),
    ] {
        config(json!({"host": "h", "tls": {"ca": ca}}))
            .resolved()
            .unwrap_or_else(|error| panic!("{error}: {ca}"));
    }
    let bagged = format!(
        "Bag Attributes\n    localKeyID: 01 00 00 00\nKey Attributes: <No Attributes>\n{KEY}"
    );
    let cert = format!("Bag Attributes\n    friendlyName: client\n{PEM}");
    config(json!({"host": "h", "tls": {"client_cert": cert, "client_key": bagged}}))
        .resolved()
        .expect("a client identity with its bags' attributes");
    // Text never stands in for a block: a block is still whole, base64 and of its field's kind.
    for ca in [
        format!("# a label\n{KEY}"),
        format!("{PEM}# a label\n-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n"),
        format!("{PEM}# a label\n-----BEGIN CERTIFICATE-----\nAAAA\n"),
    ] {
        refused(
            json!({"host": "h", "tls": {"ca": ca}}),
            TLS_MATERIAL_INVALID,
            &[],
        );
    }
}

/// TLS material is held to what the dial reads of it, by the reader the dial reads it with: a
/// block's lines at the start of their lines and nothing but spaces after a `BEGIN` line's dashes,
/// and a key of a kind the dial reads, never an encrypted one or another program's; and, as that
/// reader reads them, a body of base64 without its padding, text after an `END` line's dashes,
/// lines each ended by a carriage return alone, and a block of a label it does not know beside
/// one it reads, which it skips.
#[test]
fn tls_material_is_what_the_dial_reads() {
    let for_ca = |ca: &str| json!({"host": "h", "tls": {"ca": ca}});
    let for_key = |key: &str| json!({"host": "h", "tls": {"client_cert": PEM, "client_key": key}});
    let indented: Vec<String> = PEM.lines().map(|line| format!(" {line}")).collect();
    for ca in [
        indented.join("\n"),
        PEM.replace("-----END", "  -----END"),
        PEM.replace("CERTIFICATE-----\nAAAA", "CERTIFICATE-----\t\nAAAA"),
    ] {
        refused(for_ca(&ca), TLS_MATERIAL_INVALID, &[]);
    }
    for label in [
        "ENCRYPTED PRIVATE KEY",
        "OPENSSH PRIVATE KEY",
        "DSA PRIVATE KEY",
    ] {
        let key = KEY.replace("PRIVATE KEY", label);
        refused(for_key(&key), TLS_MATERIAL_INVALID, &["AAAAAAAA"]);
    }
    for ca in [
        "-----BEGIN CERTIFICATE-----\nAAA\n-----END CERTIFICATE-----\n".to_owned(),
        PEM.replace(
            "-----END CERTIFICATE-----",
            "-----END CERTIFICATE----- # a label",
        ),
        PEM.replace('\n', "\r"),
        format!(
            "-----BEGIN TRUSTED CERTIFICATE-----\nAAAA\n-----END TRUSTED CERTIFICATE-----\n{PEM}"
        ),
    ] {
        config(for_ca(&ca))
            .resolved()
            .unwrap_or_else(|error| panic!("{error}: {ca:?}"));
    }
    let parameters = format!(
        "-----BEGIN EC PARAMETERS-----\nBggqhkjOPQMBBw==\n-----END EC PARAMETERS-----\n{}",
        KEY.replace("PRIVATE KEY", "EC PRIVATE KEY")
    );
    config(for_key(&parameters))
        .resolved()
        .expect("a key after its parameters");
}

#[test]
fn a_client_certificate_is_pem_of_certificates() {
    let error = config(json!({"host": "h", "tls": {"client_cert": KEY, "client_key": KEY}}))
        .resolved()
        .expect_err("a key is no certificate");
    assert_eq!(error.kind(), ConnectorErrorKind::Config);
    assert_eq!(error.code(), Some(TLS_MATERIAL_INVALID));
    assert!(error.to_string().contains("tls.client_cert"), "{error}");
    quotes_none(&error, &["AAAAAAAA"]);
}

#[test]
fn a_dsn_is_a_postgres_url_with_one_parameter() {
    for dsn in [
        "mysql://u:hunter2@h/d",
        "not a url hunter2",
        "postgres://u:hunter2@h/d?application_name=x",
        "postgres://u:hunter2@h/d?sslmode=verify-full&sslmode=verify-full",
        "postgres://u:hunter2@h/d?sslmode=bogus",
        "postgres://u:hunter2@h/d#fragment",
        "postgres://u:hunter2@/d",
        "postgres:///d",
        "postgres://",
        "postgres://u:hunter2@h/d/e",
        "postgres://u:hunter2@h:99999/d",
        "postgres://u:hunter2@h/%FF",
    ] {
        refused(json!({ "dsn": dsn }), DSN_INVALID, &["hunter2", dsn]);
    }
    assert!(config(json!({"dsn": "postgresql://h"})).resolved().is_ok());
}

#[test]
fn a_dsn_may_not_weaken_tls() {
    let dsn = "postgres://u:hunter2@h/d?sslmode=require";
    refused(
        json!({ "dsn": dsn }),
        CONNECTION_AMBIGUOUS,
        &["hunter2", dsn],
    );
    for weak in ["disable", "allow", "prefer"] {
        let dsn = format!("postgres://u:hunter2@h/d?sslmode={weak}");
        let tls = json!({"mode": "require"});
        refused(
            json!({"dsn": dsn, "tls": tls}),
            CONNECTION_AMBIGUOUS,
            &["hunter2"],
        );
    }
    for (sslmode, mode) in [
        ("verify-full", "verify-full"),
        ("verify-full", "verify-ca"),
        ("verify-ca", "verify-ca"),
        ("require", "require"),
        ("verify-ca", "require"),
    ] {
        let dsn = format!("postgres://h/d?sslmode={sslmode}");
        let mut tls = json!({ "mode": mode });
        if mode == "verify-ca" {
            tls["ca"] = json!(PEM);
        }
        assert!(
            config(json!({"dsn": dsn, "tls": tls})).resolved().is_ok(),
            "{sslmode} {mode}"
        );
    }
    let weaker = json!({"dsn": "postgres://h/d?sslmode=verify-ca"});
    refused(weaker.clone(), CONNECTION_AMBIGUOUS, &[]);
    assert_eq!(hint(weaker).as_deref(), Some("drop the sslmode"));
}

fn target(host: &str, port: u16, database: &str, user: &str, password: &str) -> Target {
    Target {
        host: host.into(),
        port,
        database: Some(database.into()),
        user: Some(user.into()),
        password: Some(Secret::new(password.into())),
    }
}

#[test]
fn fields_and_a_dsn_name_the_same_target() {
    let fields =
        config(json!({"host": "h", "port": 6432, "database": "d", "user": "u", "password": "p"}));
    let dsn = config(json!({"dsn": "postgres://u:p@h:6432/d"}));
    assert_eq!(fields.resolved().unwrap(), dsn.resolved().unwrap());
    assert_eq!(fields.resolved().unwrap(), target("h", 6432, "d", "u", "p"));
}

/// A dsn names its database by its path as written, as libpq reads it: `.` and `..`, escaped or
/// not, which a URL's reader takes as steps of a path, name the databases of those names, and a
/// path of such steps is a database's name with a slash; the path is read as the rest of the
/// URL is, without the tabs and line breaks in it and the spaces around it.
#[test]
fn a_dsn_names_its_database_by_its_path_as_written() {
    for (dsn, database) in [
        ("postgres://h/.", "."),
        ("postgres://h/..", ".."),
        ("postgres://h/%2e", "."),
        ("postgres://h/.%2E", ".."),
        ("postgres://u:p@h:6432/%2E%2e?sslmode=verify-full", ".."),
        (" postgres://h/d\tb\n", "db"),
    ] {
        let target = config(json!({ "dsn": dsn })).resolved().unwrap();
        assert_eq!(target.database.as_deref(), Some(database), "{dsn}");
    }
    for dsn in [
        "postgres://h/./d",
        "postgres://h/../d",
        "postgres://h/d/..",
        "postgres://h/d/.",
    ] {
        refused(json!({ "dsn": dsn }), DSN_INVALID, &[dsn]);
    }
}

/// Where a drawn connection's server is, as text: a name of any characters, an address of IPv4,
/// or one of IPv6, in a dsn in brackets where it says so and else escaped as a name; its `Debug`
/// names none of them.
#[derive(Clone)]
enum Address {
    Name(String),
    V4(String),
    V6 { text: String, bracketed: bool },
}

/// The parts of a drawn connection, which a test never shows: its `Debug` names none of them.
#[derive(Clone)]
struct Parts {
    address: Address,
    port: Option<u16>,
    database: Option<String>,
    user: Option<String>,
    password: Option<String>,
    /// Whether the dsn escapes each byte of a part, or each but a URL's unreserved.
    every: bool,
}

impl fmt::Debug for Address {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Address").finish_non_exhaustive()
    }
}

impl fmt::Debug for Parts {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Parts").finish_non_exhaustive()
    }
}

/// A part of a connection of `least` characters or more: most often of the characters a URL
/// reserves or escapes, else of any printable ASCII or any character; at times a step of a path,
/// `.` or `..`, as written or as a URL's reader takes it escaped, or such a step beside a slash.
fn part(least: usize) -> impl Strategy<Value = String> {
    let reserved: Vec<char> = ":/?#[]@!$&'()*+,;=% \"<>\\^`{|}~.-_".chars().collect();
    let character = prop_oneof![
        3 => prop::sample::select(reserved),
        2 => prop::char::range('!', '~'),
        1 => any::<char>(),
    ];
    let steps = vec![".", "..", "%2e", ".%2E", "./", "/.."];
    prop_oneof![
        6 => prop::collection::vec(character, least..12)
            .prop_map(|characters| characters.into_iter().collect()),
        1 => prop::sample::select(steps).prop_map(ToOwned::to_owned),
    ]
}

/// `address` as text: canonical, its groups of hex digits in full, its groups of four digits each,
/// or those in upper case, by `form`.
fn ipv6_text(address: Ipv6Addr, form: u8) -> String {
    let groups: Vec<String> = address
        .segments()
        .iter()
        .map(|group| match form {
            1 => format!("{group:x}"),
            2 => format!("{group:04x}"),
            _ => format!("{group:04X}"),
        })
        .collect();
    if form == 0 {
        address.to_string()
    } else {
        groups.join(":")
    }
}

/// The parts of a connection, its server's name never empty, an address in any of its texts.
fn parts() -> impl Strategy<Value = Parts> {
    let v4 = (any::<Ipv4Addr>(), any::<bool>()).prop_map(|(address, zeros)| {
        let octets = address.octets().map(|octet| format!("{octet:03}"));
        Address::V4(if zeros {
            octets.join(".")
        } else {
            address.to_string()
        })
    });
    let v6 = (any::<Ipv6Addr>(), 0_u8..4, any::<bool>()).prop_map(|(address, form, bracketed)| {
        Address::V6 {
            text: ipv6_text(address, form),
            bracketed,
        }
    });
    let address = prop_oneof![
        4 => part(1).prop_map(Address::Name),
        1 => v4,
        1 => v6,
    ];
    let texts = || prop::option::of(part(0));
    (
        address,
        prop::option::of(any::<u16>()),
        texts(),
        texts(),
        texts(),
        any::<bool>(),
    )
        .prop_map(|(address, port, database, user, password, every)| Parts {
            address,
            port,
            database,
            user,
            password,
            every,
        })
}

/// `text` as a dsn writes a part of it: each byte escaped where `every` says so, else each but a
/// URL's unreserved.
fn escaped(text: &str, every: bool) -> String {
    let mut written = String::with_capacity(3 * text.len());
    for byte in text.bytes() {
        if !every && (byte.is_ascii_alphanumeric() || b"-._~".contains(&byte)) {
            written.push(char::from(byte));
        } else {
            write!(written, "%{byte:02X}").unwrap();
        }
    }
    written
}

/// The dsn that names `parts`.
fn dsn(parts: &Parts) -> String {
    let part = |text: &String| escaped(text, parts.every);
    let mut dsn = String::from("postgres://");
    let user = parts.user.as_ref().map(part).unwrap_or_default();
    match &parts.password {
        Some(password) => write!(dsn, "{user}:{}@", part(password)).unwrap(),
        None if parts.user.is_some() => write!(dsn, "{user}@").unwrap(),
        None => {}
    }
    match &parts.address {
        Address::V6 {
            text,
            bracketed: true,
        } => write!(dsn, "[{text}]").unwrap(),
        Address::Name(text) | Address::V4(text) | Address::V6 { text, .. } => {
            dsn.push_str(&part(text));
        }
    }
    if let Some(port) = parts.port {
        write!(dsn, ":{port}").unwrap();
    }
    if let Some(database) = &parts.database {
        write!(dsn, "/{}", part(database)).unwrap();
    }
    dsn
}

/// A dsn names the target the same fields name: for drawn hosts, ports, databases, users and
/// passwords, most often of the characters a URL reserves, each escaped as a URL escapes it or
/// each byte escaped, and addresses in any of their texts, of IPv6 in brackets or escaped.
///
/// Nothing drawn reaches the test's output: a failure names the field that differs, and no value.
#[test]
fn a_dsn_names_the_target_of_the_same_fields() {
    let resolved = |value: Value| -> Result<Target, TestCaseError> {
        let config: ConnectionConfig = serde_json::from_value(value)
            .map_err(|_| TestCaseError::fail("the fields are no configuration"))?;
        config.resolved().map_err(|error| {
            TestCaseError::fail(format!("a configuration refused, coded {:?}", error.code()))
        })
    };
    TestRunner::new(properties(256))
        .run(&parts(), |parts| {
            let (Address::Name(host) | Address::V4(host) | Address::V6 { text: host, .. }) =
                &parts.address;
            let fields = resolved(json!({
                "host": host,
                "port": parts.port,
                "database": parts.database,
                "user": parts.user,
                "password": parts.password,
            }))?;
            let named = resolved(json!({ "dsn": dsn(&parts) }))?;
            for (field, same) in [
                ("host", named.host == fields.host),
                ("port", named.port == fields.port),
                ("database", named.database == fields.database),
                ("user", named.user == fields.user),
                ("password", named.password == fields.password),
            ] {
                prop_assert!(same, "the dsn names another {} than the fields", field);
            }
            Ok(())
        })
        .unwrap_or_else(|failure| panic!("{failure}"));
}

#[test]
fn the_port_defaults() {
    let fields = config(json!({"host": "h"})).resolved().unwrap();
    let dsn = config(json!({"dsn": "postgres://h"})).resolved().unwrap();
    assert_eq!(fields.port, 5432);
    assert_eq!(dsn.port, 5432);
    assert_eq!(dsn.database, None);
    assert_eq!(dsn.user, None);
    assert_eq!(dsn.password, None);
}

#[test]
fn credentials_keep_their_characters() {
    let user = "a@b:c";
    let password = "p@ss/w%rd :'\"";
    let fields = config(json!({"host": "h", "user": user, "password": password}));
    assert_eq!(
        fields.resolved().unwrap(),
        Target {
            database: None,
            ..target("h", 5432, "", user, password)
        }
    );
    let dsn = config(json!({
        "dsn": "postgres://a%40b%3Ac:p%40ss%2Fw%25rd%20%3A%27%22@h/my%20db"
    }));
    assert_eq!(
        dsn.resolved().unwrap(),
        target("h", 5432, "my db", user, password)
    );
}

#[test]
fn an_unknown_field_is_refused() {
    for value in [
        json!({"host": "h", "hots": "x"}),
        json!({"host": "h", "tls": {"mod": "require"}}),
        json!({"host": "h", "login": {"allow_md": true}}),
        json!({"host": "h", "timeouts": {"patience": "1s"}}),
    ] {
        assert!(serde_json::from_value::<ConnectionConfig>(value).is_err());
    }
}

#[test]
fn defaults_are_the_safe_ones() {
    let config = config(json!({"host": "h"}));
    assert_eq!(config.tls.mode, TlsMode::VerifyFull);
    assert_eq!(config.login.channel_binding, ChannelBinding::Prefer);
    assert!(!config.login.allow_md5 && !config.login.allow_cleartext);
    assert!(!config.allow_plaintext);
    assert_eq!(config.timeouts.connect, Duration::from_secs(10));
    assert_eq!(config.timeouts.statement, Duration::from_mins(30));
    assert_eq!(config.timeouts.lock, Duration::from_secs(30));
    assert_eq!(
        config.timeouts.idle_in_transaction,
        Duration::from_secs(300)
    );
    assert_eq!(config.timeouts.silence, Duration::from_secs(120));
}

#[test]
fn a_silence_is_from_eight_seconds_to_eight_hours() {
    for (text, seconds) in [("8s", 8), ("10s", 10), ("2m", 120), ("8h", 8 * 3600)] {
        let config = config(json!({"host": "h", "timeouts": {"silence": text}}));
        assert_eq!(
            config.timeouts.silence,
            Duration::from_secs(seconds),
            "{text}"
        );
    }
    for refused in ["7999ms", "7s", "0s", "28801s", "9h"] {
        let error = serde_json::from_value::<ConnectionConfig>(
            json!({"host": "h", "timeouts": {"silence": refused}}),
        )
        .expect_err(refused)
        .to_string();
        assert!(error.contains("from 8s to 8h"), "{refused}: {error}");
        assert!(!error.contains(refused), "{refused}: {error}");
    }
}

#[test]
fn modes_are_kebab_case() {
    let config = config(json!({
        "host": "h",
        "tls": {"mode": "verify-ca"},
        "login": {"channel_binding": "require"}
    }));
    assert_eq!(config.tls.mode, TlsMode::VerifyCa);
    assert_eq!(config.login.channel_binding, ChannelBinding::Require);
}

#[test]
fn timeouts_are_written_as_a_document_writes_durations() {
    let config = config(json!({
        "host": "h",
        "timeouts": {
            "connect": "250ms", "statement": "5m", "lock": "2h", "idle_in_transaction": "0s",
            "silence": "90s"
        }
    }));
    assert_eq!(config.timeouts.connect, Duration::from_millis(250));
    assert_eq!(config.timeouts.statement, Duration::from_mins(5));
    assert_eq!(config.timeouts.lock, Duration::from_secs(7200));
    assert_eq!(config.timeouts.idle_in_transaction, Duration::ZERO);
    assert_eq!(config.timeouts.silence, Duration::from_secs(90));
}

#[test]
fn a_timeout_the_grammar_refuses_quotes_nothing() {
    for bad in [
        json!("10"),
        json!("s"),
        json!("1.5s"),
        json!("10 s"),
        json!("-1s"),
        json!("10d"),
        json!("1s "),
        json!(""),
        json!("99999999999999999999999999999999999999h"),
        json!(10),
        json!(-10),
        json!(1.5),
        json!(true),
        json!(null),
        json!(["10s"]),
    ] {
        let value = json!({"host": "h", "timeouts": {"connect": bad}});
        let error = serde_json::from_value::<ConnectionConfig>(value).expect_err("refused");
        let shown = error.to_string();
        assert!(shown.contains("a duration such as 10s"), "{shown}");
        for part in ["10d", "99999", "1.5", "10 s"] {
            assert!(!shown.contains(part), "{shown}");
        }
    }
}

#[test]
fn units_span_what_the_grammar_says() {
    assert_eq!(units::parse_duration("1ns"), Some(Duration::from_nanos(1)));
    assert_eq!(units::parse_duration("1us"), Some(Duration::from_micros(1)));
    assert_eq!(units::parse_duration("1h"), Some(Duration::from_secs(3600)));
    assert_eq!(
        units::parse_duration("1500ms"),
        Some(Duration::from_millis(1500))
    );
    assert_eq!(
        units::parse_duration("18446744073709551615s"),
        Some(Duration::from_secs(u64::MAX))
    );
    assert_eq!(units::parse_duration("18446744073709551616s"), None);
}

#[test]
fn debug_prints_no_secret() {
    let config = config(json!({
        "host": "h", "user": "u", "password": "hunter2",
        "tls": {"client_cert": PEM, "client_key": KEY}
    }));
    let shown = format!("{config:?}");
    assert!(
        !shown.contains("hunter2") && !shown.contains("AAAAAAAA"),
        "{shown}"
    );
    let dsn = self::config(json!({"dsn": "postgres://u:hunter2@h/d"}));
    let shown = format!("{dsn:?} {:?}", dsn.resolved().unwrap());
    assert!(
        !shown.contains("hunter2") && !shown.contains("postgres://"),
        "{shown}"
    );
}

/// The host, port, database and user are parts of a connection string, which `Debug` names none
/// of; it shows how the connection is secured and bounded.
#[test]
fn debug_prints_no_part_of_a_connection_string() {
    let config = config(json!({
        "host": "canary-host", "port": 6543, "database": "canary-database",
        "user": "canary-user", "timeouts": { "connect": "7s" }
    }));
    let shown = format!("{config:?}");
    let parts = ["canary-host", "6543", "canary-database", "canary-user"];
    for part in parts {
        assert!(!shown.contains(part), "{part} in {shown}");
    }
    assert!(
        shown.starts_with("ConnectionConfig {") && shown.contains("connect: 7s"),
        "{shown}"
    );
    // The connection it resolves to is shown as a target, and none of its parts.
    let target = format!("{:?}", config.resolved().expect("a target"));
    for part in parts {
        assert!(!target.contains(part), "{part} in {target}");
    }
    assert_eq!(target, "Target { .. }");
}

#[test]
fn the_schema_marks_secrets() {
    let schema = serde_json::to_value(schema_for!(ConnectionConfig)).unwrap();
    let secret = serde_json::to_value(schema_for!(Secret<String>)).unwrap();
    let mut secret = secret.as_object().unwrap().clone();
    secret.remove("$schema");
    secret.remove("title");
    let rendered = |property: &Value| {
        // `Option<Secret<String>>` renders the secret's schema, or it beside a null.
        let mut found = property.clone();
        if let Some(any) = property.get("anyOf") {
            found = any[0].clone();
        }
        if let Some(reference) = found.get("$ref").and_then(Value::as_str) {
            let name = reference.rsplit('/').next().unwrap();
            found = schema["$defs"][name].clone();
        }
        found
    };
    let password = rendered(&schema["properties"]["password"]);
    let dsn = rendered(&schema["properties"]["dsn"]);
    let key = rendered(&schema["$defs"]["TlsConfig"]["properties"]["client_key"]);
    for found in [password, dsn, key] {
        for (name, value) in &secret {
            assert_eq!(found.get(name), Some(value), "{name}");
        }
    }
    assert_ne!(
        schema["properties"]["host"],
        schema["properties"]["password"]
    );
}

#[test]
fn a_timeout_is_not_read_from_other_types() {
    use serde::de::IntoDeserializer as _;
    use serde::de::value::{BytesDeserializer, Error};
    assert!(
        units::duration::deserialize(
            1u128.into_deserializer() as serde::de::value::U128Deserializer<Error>
        )
        .is_err()
    );
    assert!(
        units::duration::deserialize(
            1i128.into_deserializer() as serde::de::value::I128Deserializer<Error>
        )
        .is_err()
    );
    assert!(units::duration::deserialize(BytesDeserializer::<Error>::new(b"10s")).is_err());
}

#[test]
fn the_schema_says_what_a_timeout_is() {
    let schema = serde_json::to_value(schema_for!(ConnectionConfig)).unwrap();
    let connect = &schema["$defs"]["Timeouts"]["properties"]["connect"];
    assert_eq!(connect["type"], "string");
    assert_eq!(connect["pattern"], "^[0-9]{1,29}(ns|us|ms|s|m|h)$");
}

/// The JSON type names of `value`, as a schema's `type` says them.
fn type_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Every default in `schema`, which must be of a type its own schema allows.
fn defaults_fit(schema: &Value, found: &mut usize) {
    match schema {
        Value::Object(map) => {
            if let (Some(default), Some(allowed)) = (map.get("default"), map.get("type")) {
                *found += 1;
                let allowed: Vec<&str> = match allowed {
                    Value::String(one) => vec![one.as_str()],
                    other => other
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter_map(Value::as_str)
                        .collect(),
                };
                assert!(allowed.contains(&type_of(default)), "{map:?}");
            }
            map.values().for_each(|value| defaults_fit(value, found));
        }
        Value::Array(items) => items.iter().for_each(|value| defaults_fit(value, found)),
        _ => {}
    }
}

#[test]
fn every_default_in_the_schema_fits_its_schema() {
    let schema = serde_json::to_value(schema_for!(ConnectionConfig)).unwrap();
    let mut found = 0;
    defaults_fit(&schema, &mut found);
    assert!(found >= 9, "{found}");
    let timeouts = &schema["$defs"]["Timeouts"]["properties"];
    for (name, text) in [
        ("connect", "10s"),
        ("statement", "30m"),
        ("lock", "30s"),
        ("idle_in_transaction", "5m"),
        ("silence", "2m"),
    ] {
        assert_eq!(timeouts[name]["default"], text, "{name}");
        assert_eq!(
            units::parse_duration(text),
            Some(duration_of(name)),
            "{name}"
        );
    }
}

/// The schema shows the safe defaults a document gets where it names no mode, as the text it
/// would write.
#[test]
fn the_schema_says_the_safe_modes() {
    let schema = serde_json::to_value(schema_for!(ConnectionConfig)).unwrap();
    let defs = &schema["$defs"];
    assert_eq!(
        defs["TlsConfig"]["properties"]["mode"]["default"],
        "verify-full"
    );
    assert_eq!(
        defs["Login"]["properties"]["channel_binding"]["default"],
        "prefer"
    );
}

/// The default of the timeout `name`.
fn duration_of(name: &str) -> Duration {
    let timeouts = Timeouts::default();
    match name {
        "connect" => timeouts.connect,
        "statement" => timeouts.statement,
        "lock" => timeouts.lock,
        "silence" => timeouts.silence,
        _ => timeouts.idle_in_transaction,
    }
}

#[test]
fn an_ipv6_host_is_the_same_in_fields_and_a_dsn() {
    let fields = config(json!({"host": "::1", "port": 5432, "user": "u", "password": "p"}));
    let dsn = config(json!({"dsn": "postgres://u:p@[::1]:5432"}));
    assert_eq!(fields.resolved().unwrap(), dsn.resolved().unwrap());
    assert_eq!(dsn.resolved().unwrap().host, "::1");
}

/// An address is held as its canonical text, whatever text names it: in the fields, in a dsn's
/// brackets, or escaped as a name in a dsn; a host that is no address, as one of zeros before an
/// octet, is held as it is written.
#[test]
fn an_address_is_held_as_its_canonical_text_in_fields_and_a_dsn() {
    let host = |value: Value| config(value).resolved().unwrap().host;
    for (written, escaped, canonical) in [
        ("0:0:0:0:0:0:0:1", "0%3A0%3A0%3A0%3A0%3A0%3A0%3A1", "::1"),
        ("0000:0000::0001", "0000%3A0000%3A%3A0001", "::1"),
        ("::FFFF:A00:1", "%3A%3AFFFF%3AA00%3A1", "::ffff:10.0.0.1"),
        ("127.0.0.1", "%31%32%37.0.0.1", "127.0.0.1"),
        ("127.000.000.001", "127.000.000.001", "127.000.000.001"),
    ] {
        assert_eq!(host(json!({ "host": written })), canonical, "{written}");
        let named = format!("postgres://{escaped}");
        assert_eq!(host(json!({ "dsn": named })), canonical, "{named}");
        if written.contains(':') {
            let bracketed = format!("postgres://[{written}]");
            assert_eq!(host(json!({ "dsn": bracketed })), canonical, "{bracketed}");
        }
    }
}

#[test]
fn an_ipv4_host_is_the_same_in_fields_and_a_dsn() {
    let fields = config(json!({"host": "127.0.0.1", "user": "u", "password": "p"}));
    let dsn = config(json!({"dsn": "postgres://u:p@127.0.0.1"}));
    assert_eq!(fields.resolved().unwrap(), dsn.resolved().unwrap());
    assert_eq!(dsn.resolved().unwrap().host, "127.0.0.1");
}

#[test]
fn under_disable_a_dsn_takes_any_sslmode() {
    for sslmode in [
        "disable",
        "allow",
        "prefer",
        "require",
        "verify-ca",
        "verify-full",
    ] {
        let dsn = format!("postgres://h/d?sslmode={sslmode}");
        config(json!({"dsn": dsn, "allow_plaintext": true, "tls": {"mode": "disable"}}))
            .resolved()
            .expect("an sslmode tls.mode disable does not weaken");
    }
}

#[test]
fn an_empty_text_is_none_in_fields_and_a_dsn() {
    let fields = config(json!({"host": "h", "user": "", "password": "", "database": ""}));
    let dsn = config(json!({"dsn": "postgres://:@h/"}));
    let none = Target {
        host: "h".into(),
        port: 5432,
        database: None,
        user: None,
        password: None,
    };
    assert_eq!(fields.resolved().unwrap(), none);
    assert_eq!(dsn.resolved().unwrap(), none);
}

#[test]
fn a_ca_is_never_silently_unused() {
    let unused = json!({"host": "h", "tls": {"mode": "require", "ca": PEM}});
    refused(unused.clone(), CONNECTION_AMBIGUOUS, &["AAAA"]);
    assert_eq!(
        hint(unused).as_deref(),
        Some("use verify-ca or verify-full")
    );
    // Where it is used, it is accepted.
    for mode in ["verify-ca", "verify-full"] {
        config(json!({"host": "h", "tls": {"mode": mode, "ca": PEM}}))
            .resolved()
            .expect("a CA that is used");
    }
}

/// The system's roots never stand in for a CA where the server's name is not checked: any of
/// them signs a certificate for a name its holder controls, which verify-ca would then trust.
#[test]
fn verify_ca_needs_a_ca_of_its_own() {
    refused(
        json!({"host": "h", "tls": {"mode": "verify-ca"}}),
        TLS_CA_MISSING,
        &[],
    );
    refused(
        json!({"dsn": "postgres://u:hunter2@h/d", "tls": {"mode": "verify-ca"}}),
        TLS_CA_MISSING,
        &["hunter2", "postgres://"],
    );
    let error = config(json!({"host": "h", "tls": {"mode": "verify-ca"}}))
        .resolved()
        .expect_err("verify-ca without a CA");
    assert!(error.to_string().contains("tls.ca"), "{error}");
    assert_eq!(error.hint(), Some("set tls.ca, or use verify-full"));
    config(json!({"host": "h", "tls": {"mode": "verify-ca", "ca": PEM}}))
        .resolved()
        .expect("verify-ca with a CA of its own");
    config(json!({"host": "h", "tls": {"mode": "verify-full"}}))
        .resolved()
        .expect("verify-full checks the name against the system's roots");
}

/// A login bound to the TLS channel needs one: under `disable`, `require` would fail every login.
#[test]
fn a_required_channel_binding_needs_tls() {
    let plain = |binding: &str| {
        json!({
            "host": "h", "allow_plaintext": true, "tls": {"mode": "disable"},
            "login": {"channel_binding": binding},
        })
    };
    refused(plain("require"), CONNECTION_AMBIGUOUS, &[]);
    let error = config(plain("require"))
        .resolved()
        .expect_err("a binding with no channel");
    assert!(
        error.to_string().contains("login.channel_binding"),
        "{error}"
    );
    for binding in ["prefer", "disable"] {
        config(plain(binding))
            .resolved()
            .expect("a binding that does not need a channel");
    }
    for mode in ["verify-full", "require"] {
        config(json!({
            "host": "h", "tls": {"mode": mode}, "login": {"channel_binding": "require"},
        }))
        .resolved()
        .expect("a binding over TLS");
    }
}

#[test]
fn require_without_a_ca_is_taken() {
    config(json!({"host": "h", "tls": {"mode": "require"}}))
        .resolved()
        .expect("require with no CA");
}

#[test]
fn no_tls_material_is_silently_unused_under_disable() {
    for tls in [
        json!({"mode": "disable", "ca": PEM}),
        json!({"mode": "disable", "client_cert": PEM}),
        json!({"mode": "disable", "client_key": KEY}),
        json!({"mode": "disable", "client_cert": PEM, "client_key": KEY}),
    ] {
        refused(
            json!({"host": "h", "allow_plaintext": true, "tls": tls}),
            CONNECTION_AMBIGUOUS,
            &["AAAA"],
        );
    }
    config(json!({"host": "h", "allow_plaintext": true, "tls": {"mode": "disable"}}))
        .resolved()
        .expect("disable with no material");
}
