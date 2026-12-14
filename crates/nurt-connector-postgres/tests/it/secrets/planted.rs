//! The values the scan plants: a password, a whole `dsn` with its variants, and a client key,
//! each of text found nowhere else, and the role, the host and the store that make them real.
//!
//! The `dsn`'s user is a role of its own, made with the planted password and named after its
//! database, which drops it, and its host an address of the loopback other than `127.0.0.1`,
//! where a forwarder of this test listens: both are parts of a connection string, and the scan
//! looks for each on its own.

use std::collections::BTreeMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher as _;
use std::net::{IpAddr, Ipv4Addr};
use std::{fs, io};

use connectors_testkit::{Database, Proxy};
use nurt::{BoxFuture, Secret, SecretFault, SecretKind, SecretReference, SecretResolver};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};

use super::sink::OWN;

/// What a URL leaves unescaped in a password beside letters and digits, as the engine's scan
/// writes a value percent-encoded.
const ESCAPED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// How a planted value is put into a configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Plant {
    /// As a reference the host resolves, `${secret:<name>}`: the host knows the value as a
    /// secret, and scrubs it from what a connector says in the forms it knows.
    Referenced,
    /// Written out: nothing knows it is a secret, so nothing scrubs it, and whatever of it is
    /// found is what the connector or the engine said.
    WrittenOut,
}

/// The planted values, and what reaches the database by them.
pub(super) struct Planted {
    /// Each secret, by the name a reference gives it.
    secrets: BTreeMap<&'static str, String>,
    /// The role the `dsn` logs in as.
    pub(super) user: String,
    /// The address the `dsn` dials.
    pub(super) host: String,
    /// The port of the forwarder to the database itself.
    pub(super) port: u16,
    /// The port of the forwarder to the proxy.
    proxied: u16,
    /// The database's name.
    database: String,
    /// The CA that signed the server's certificate, as PEM.
    ca: String,
    /// The certificate of the planted client key, as PEM.
    cert: String,
    /// The schema the role may use and not create in.
    pub(super) locked: &'static str,
    /// What the planted host forwards, kept for as long as the values are.
    _forwarders: [Forwarder; 2],
}

/// A value the scan looks for: its name, and its text.
pub(super) type Scanned = (String, String);

impl Planted {
    /// Values of text found nowhere else, the `dsn` reaching `database` directly and through
    /// `proxy` from the planted host, and the role it logs in as, made with a password other
    /// than the planted one; the error where the planted host cannot be listened on, as on a
    /// system whose loopback holds `127.0.0.1` alone.
    ///
    /// # Panics
    ///
    /// Where the role or the schema cannot be made.
    pub(super) async fn new(database: &Database, proxy: &Proxy) -> io::Result<Self> {
        let token = || format!("{:016x}", RandomState::new().hash_one(0_u8));
        let (first, second) = (token(), token());
        let octet = |at: usize| {
            let byte = u8::from_str_radix(&first[at..at + 2], 16).expect("hex digits");
            100 + byte % 150
        };
        let address = IpAddr::from(Ipv4Addr::new(127, octet(0), octet(2), octet(4)));
        let proxied = proxy.database();
        let forwarders = [
            Forwarder::new(address, (database.host.clone(), database.port)).await?,
            Forwarder::new(address, (proxied.host, proxied.port)).await?,
        ];
        // Named after the database, so the testkit leaves it out where it says the database's
        // secrets, and the database's drop drops it.
        let user = format!("{}_canaryuser{first}", database.name);
        let host = address.to_string();
        let password = format!("canary pass \"{second}\" \\ {first}");
        let certified = rcgen::generate_simple_self_signed(vec!["canary".to_owned()])
            .expect("a client certificate is made");
        let key = certified.signing_key.serialize_pem();
        let mut planted = Self {
            secrets: BTreeMap::new(),
            user,
            host,
            port: forwarders[0].port,
            proxied: forwarders[1].port,
            database: database.name.clone(),
            ca: fs::read_to_string(&database.ca).expect("the CA file"),
            cert: certified.cert.pem(),
            locked: "locked",
            _forwarders: forwarders,
        };
        planted.secrets = planted.secrets_of(&password, &key);
        planted.made(database).await;
        Ok(planted)
    }

    /// The planted password and key, and every `dsn` the scan plants: a `dsn` each boundary
    /// that dials uses, a `dsn` through the proxy, and a `dsn` of each way the connector refuses
    /// a `dsn`; the key unended, and garbled.
    fn secrets_of(&self, password: &str, key: &str) -> BTreeMap<&'static str, String> {
        let (user, host, port, database) = (&self.user, &self.host, self.port, &self.database);
        let login = format!("{user}:{}", utf8_percent_encode(password, ESCAPED));
        let dsn = format!("postgres://{login}@{host}:{port}/{database}");
        let proxied = format!("postgres://{login}@{host}:{}/{database}", self.proxied);
        let lines: Vec<&str> = key.lines().collect();
        let (begin, end) = (lines[0], lines[lines.len() - 1]);
        let body = &lines[1..lines.len() - 1];
        BTreeMap::from([
            ("password", password.to_owned()),
            ("dsn", dsn.clone()),
            ("proxied", proxied),
            ("dsn_weak", format!("{dsn}?sslmode=disable")),
            (
                "dsn_scheme",
                format!("mysql://{login}@{host}:{port}/{database}"),
            ),
            ("dsn_parameter", format!("{dsn}?application_name=canary")),
            ("dsn_sslmode", format!("{dsn}?sslmode=sometimes")),
            ("dsn_fragment", format!("{dsn}#canary")),
            ("dsn_hostless", format!("postgres://{login}@/{database}")),
            ("dsn_slash", format!("{dsn}/more")),
            (
                "dsn_port",
                format!("postgres://{login}@{host}:99999/{database}"),
            ),
            (
                "dsn_escape",
                format!("postgres://{login}@{host}:{port}/%FF"),
            ),
            ("key", key.to_owned()),
            (
                "key_unended",
                format!("{}\n", lines[..lines.len() - 1].join("\n")),
            ),
            (
                "key_garbled",
                format!("{begin}\n{}\n{end}\n", body[1..].join("\n")),
            ),
        ])
    }

    /// Makes the role the `dsn` logs in as, able to load into the database and with a password
    /// other than the planted one, and a schema it may use and not create in.
    async fn made(&self, database: &Database) {
        let (user, name, locked) = (&self.user, &database.name, self.locked);
        let statements = [
            format!("CREATE ROLE \"{user}\" LOGIN PASSWORD 'not the planted one'"),
            format!("GRANT CONNECT ON DATABASE \"{name}\" TO \"{user}\""),
            format!("GRANT USAGE, CREATE ON SCHEMA public TO \"{user}\""),
            format!("CREATE SCHEMA \"{locked}\""),
            format!("GRANT USAGE ON SCHEMA \"{locked}\" TO \"{user}\""),
        ];
        for statement in statements {
            own(database, &statement).await;
        }
    }

    /// Sets the role's password to the planted one, its connections limited to `limit`, none
    /// where `-1`.
    pub(super) async fn role(&self, database: &Database, limit: i32) {
        let password = self.secrets["password"].replace('\'', "''");
        let user = &self.user;
        let statement =
            format!("ALTER ROLE \"{user}\" PASSWORD '{password}' CONNECTION LIMIT {limit}");
        own(database, &statement).await;
    }

    /// Grants the role `CONNECT` on the database where `granted`, and revokes it elsewhere.
    pub(super) async fn connect(&self, database: &Database, granted: bool) {
        let (user, name) = (&self.user, &self.database);
        let statement = if granted {
            format!("GRANT CONNECT ON DATABASE \"{name}\" TO \"{user}\"")
        } else {
            format!("REVOKE CONNECT ON DATABASE \"{name}\" FROM \"{user}\"")
        };
        own(database, &statement).await;
    }

    /// Makes the view `name` of `public`, which the role may select from and whose query the
    /// server refuses as it plans it: it casts the planted password, `dsn` and key, written out,
    /// to an integer, and the server's refusal says the text it could not cast.
    pub(super) async fn refused_view(&self, database: &Database, name: &str) {
        let planted = ["password", "dsn", "key"].map(|secret| self.secrets[secret].as_str());
        let text = planted.join(" ").replace('\'', "''");
        let user = &self.user;
        let statement = format!(
            "CREATE VIEW public.\"{name}\" AS SELECT ('{text}'::text)::integer AS refused; \
             GRANT SELECT ON public.\"{name}\" TO \"{user}\""
        );
        own(database, &statement).await;
    }

    /// Makes the schema `schema`, which the role may use, holding what it may select from: the
    /// table `nulled`, whose cursor column `c` holds a null, and the view `slow`, whose rows
    /// come a minute after it is asked for them.
    pub(super) async fn readable(&self, database: &Database, schema: &str, nulled: &str) {
        let user = &self.user;
        let statement = format!(
            "CREATE SCHEMA \"{schema}\"; \
             GRANT USAGE ON SCHEMA \"{schema}\" TO \"{user}\"; \
             CREATE TABLE \"{schema}\".\"{nulled}\" (n bigint PRIMARY KEY, c integer); \
             INSERT INTO \"{schema}\".\"{nulled}\" VALUES (1, 1), (2, NULL); \
             CREATE VIEW \"{schema}\".slow AS SELECT 1 AS i FROM pg_catalog.pg_sleep(60); \
             GRANT SELECT ON ALL TABLES IN SCHEMA \"{schema}\" TO \"{user}\""
        );
        own(database, &statement).await;
    }

    /// The secret `name`, as `plant` puts it into a configuration.
    pub(super) fn secret(&self, name: &str, plant: Plant) -> Value {
        match plant {
            Plant::Referenced => Value::String(format!("${{secret:{name}}}")),
            Plant::WrittenOut => Value::String(self.secrets[name].clone()),
        }
    }

    /// The TLS of `mode`, trusting the server's CA and presenting the planted key.
    pub(super) fn tls(&self, mode: &str, plant: Plant) -> Value {
        json!({
            "mode": mode,
            "ca": self.ca,
            "client_cert": self.cert,
            "client_key": self.secret("key", plant),
        })
    }

    /// The configuration that reaches the database by the planted `dsn` named `dsn`, checking
    /// the server's chain and not its name, which the planted host is not.
    pub(super) fn by_dsn(&self, dsn: &str, plant: Plant) -> Value {
        json!({ "dsn": self.secret(dsn, plant), "tls": self.tls("verify-ca", plant) })
    }

    /// The configuration that reaches the database by fields, the password planted.
    pub(super) fn by_fields(&self, plant: Plant) -> Value {
        json!({
            "host": self.host,
            "port": self.port,
            "database": self.database,
            "user": self.user,
            "password": self.secret("password", plant),
            "tls": self.tls("verify-ca", plant),
        })
    }

    /// The configuration that reaches the database through the proxy, in the clear, as the
    /// proxy reads it.
    pub(super) fn through_the_proxy(&self, plant: Plant) -> Value {
        json!({
            "dsn": self.secret("proxied", plant),
            "tls": { "mode": "disable" },
            "allow_plaintext": true,
        })
    }

    /// The store the host resolves a configuration's `${secret:<name>}` with.
    pub(super) fn vault(&self) -> Vault {
        Vault(self.secrets.clone())
    }

    /// Each value the scan looks for, by its name: every secret, the `dsn`'s user, host and
    /// database, and each line of the key's base64, which a text cut a line at a time could hold
    /// alone.
    ///
    /// The database's name is the testkit's, of a token found nowhere else; the port, a number,
    /// is no text that could be told from others.
    pub(super) fn values(&self) -> Vec<Scanned> {
        let mut values: Vec<Scanned> = self
            .secrets
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect();
        values.push(("user".to_owned(), self.user.clone()));
        values.push(("host".to_owned(), self.host.clone()));
        values.push(("database".to_owned(), self.database.clone()));
        let lines = self.secrets["key"].lines();
        for (index, line) in lines.filter(|line| !line.starts_with("-----")).enumerate() {
            values.push((format!("key line {}", index + 1), line.to_owned()));
        }
        values
    }
}

/// Runs `statement`, one of the test's own, as the database's superuser, marked so that the sink
/// does not hear the driver log it: it holds what it plants.
pub(super) async fn own(database: &Database, statement: &str) {
    database
        .admin()
        .await
        .batch_execute(&format!("{OWN} {statement}"))
        .await
        .unwrap_or_else(|error| panic!("the scan's own statement failed: {error}"));
}

/// Resolves `${secret:<name>}` to the planted secret of that name.
#[derive(Clone)]
pub(super) struct Vault(BTreeMap<&'static str, String>);

impl std::fmt::Debug for Vault {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Vault")
    }
}

impl SecretResolver for Vault {
    fn resolve<'a>(
        &'a self,
        reference: &'a SecretReference,
    ) -> BoxFuture<'a, Result<Secret<String>, SecretFault>> {
        Box::pin(async move {
            match (reference.kind, self.0.get(reference.name.as_str())) {
                (SecretKind::Named, Some(secret)) => Ok(Secret::new(secret.clone())),
                _ => Err(SecretFault::Missing),
            }
        })
    }
}

/// A listener on a port of its own of one address, which forwards each connection it accepts to
/// one upstream, until it is dropped.
struct Forwarder {
    port: u16,
    accepting: JoinHandle<()>,
}

impl Forwarder {
    /// A forwarder listening on `address`, to `upstream`.
    async fn new(address: IpAddr, upstream: (String, u16)) -> io::Result<Self> {
        let listener = TcpListener::bind((address, 0)).await?;
        let port = listener.local_addr()?.port();
        let accepting = tokio::spawn(async move {
            let mut forwarding = JoinSet::new();
            while let Ok((mut client, _)) = listener.accept().await {
                let upstream = upstream.clone();
                forwarding.spawn(async move {
                    if let Ok(mut server) = TcpStream::connect(upstream).await {
                        tokio::io::copy_bidirectional(&mut client, &mut server)
                            .await
                            .ok();
                    }
                });
            }
        });
        Ok(Self { port, accepting })
    }
}

impl Drop for Forwarder {
    /// Ends the forwarder's connections with it.
    fn drop(&mut self) {
        self.accepting.abort();
    }
}
