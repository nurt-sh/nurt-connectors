//! The secret scan: a password, a whole `dsn` and a client key planted at every boundary the
//! destination fails, stops or reports at, and at five of the source's, its failed login, a read
//! it refuses as `cursor_null`, a read stopped while it waits, its certification report, and where
//! it leaves out a view whose query the server refuses with the three in its words; and none of
//! them, nor the `dsn`'s user, host or database, in anything the connector or the engine says
//! there, in any form the engine's own scan looks for.
//!
//! Beside them, the values of rows (`valued`): a row's value planted beside a value the
//! destination's server refuses and one the source refuses, which nothing said at any boundary
//! may hold either; and a key and a range's bound a stream's state holds, which the source's
//! refusal of them may not hold.
//!
//! The source's other boundaries say what the code the destination's scanned ones reach says: the
//! SDK reads a configuration and `ConnectionConfig::resolved` refuses one, `Dialer` dials, logs in
//! and handshakes TLS, and the mappers of `connect` word each refusal of the server, in the same
//! words whether it is a connection's, the destination's or the source's. What the source words
//! itself names schemas, tables, columns and partitions, and it reads its connection's
//! configuration through `resolved` and `Dialer` alone.
//!
//! The forms are the engine's: `nurt_testkit::secrets::{forms, leaks}`, public, reused as they
//! are. Each value is planted twice: by a reference the host resolves, as an operator plants a
//! secret, and written out, where nothing knows it is one and nothing scrubs it, so what is found
//! is what was said. What is read at each boundary: the error, as `Display` and `Debug` down its
//! causes, its own `Debug` as the report a program prints and in full, and as its report in JSON;
//! a run's report in JSON and its events, a line of JSON each; a certification's report, plain
//! and in JSON; everything the process traces at every level and logs, the driver's log among it,
//! from the scan's start to its end, which holds what a host logs of a spawned connector's
//! standard error: a binary of the tests' own, which panics once its session is open, is spawned
//! so that its panic, written there, is heard and read; and every panic the process's panic hook
//! is shown, a hook installed before any connector's code runs, as an embedder installs its own,
//! which an in-process connector's panic reaches only scrubbed.

mod panicking;
mod planted;
mod sink;
mod valued;

use std::env;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::time::{Duration, Instant};

use connectors_testkit::{Cut, Database, Postgres, Proxy};
use nurt::{
    Commit, Connector, Event, EventKind, Host, Outcome, Pipeline, PipelineBuilder, Retry,
    RunStatus, Side, StopMode, Stream, WriteMode,
};
use nurt_certify::{Target, Unprobed, Verdict};
use nurt_connector::{ConnectorId, Role};
use nurt_connector_postgres::{PostgresDestination, PostgresSource};
use nurt_connector_reference::{GeneratorSource, MemoryDestination, forget};
use nurt_testkit::secrets::{forms, leaks};
use serde_json::{Value, json};
use tempfile::TempDir;

use self::panicking::{Panicking, Telling};
use self::planted::{Plant, Planted, Scanned};
use self::sink::{Heard, Watched};
use super::destination::loads::generator;
use super::{ID, SHIPPED, within};

/// The binary that panics once its session is open, built with the `panicking` feature alone.
const PANICKING: &str = env!("CARGO_BIN_EXE_nurt-connector-postgres-panicking");

/// What starts the panicking binary's panic, as the binary writes it: text found nowhere else,
/// which the scan must hear its host log, so it is seen to read a connector's standard error.
const SPAWNED_PANIC: &str = "canary-spawned-panic-said-4c8e";

/// How long the drain of a spawned connector's standard error is given, once the connector has
/// ended, to read the pipe's end and log what was left in it.
///
/// A wait in place of a signal: the host says nothing once it has drained a connector's
/// standard error, so a leak written as a connector exits and logged after this would be missed.
/// The engine is to say when it has drained one (engine issue pending), and this wait then waits
/// for that.
const DRAINED: Duration = Duration::from_millis(200);

/// A schema of text found nowhere else, which the connector names on purpose where it is
/// missing: the scan must find it where it is said, so it is seen to look there.
const SCHEMA: &str = "canary_schema_5e2b";

/// A view of text found nowhere else, whose query the server refuses, which the source names on
/// purpose as it leaves it out: the scan must hear its warning, so it is seen to look there.
const VIEW: &str = "canary_view_8d3a";

/// The schema the source reads, which the scan makes for it alone.
const SOURCED: &str = "sourced";

/// A table of text found nowhere else, whose cursor column holds a null, which the source names on
/// purpose as it refuses to read it: the scan must find it where it is said, so it is seen to look
/// there.
const NULLED: &str = "canary_nulled_2a7e";

/// The memory destination's id, which the source's reads load into.
const MEMORY: &str = "sh.nurt.memory";

/// The store of the memory destination the source's reads load into.
const STORE: &str = "secret-scan";

/// The pipeline's name, of text found nowhere else, which every event of a run and the engine's
/// span of a run name on purpose: the scan must find it where it is said, so it is seen to look
/// there.
const PIPELINE: &str = "canary-pipeline-3b9d";

/// The seed of the generated rows.
const SEED: u64 = 17;

/// Both ways a value is planted.
const PLANTS: [Plant; 2] = [Plant::Referenced, Plant::WrittenOut];

/// What one boundary said: each text, by where it was said, and what the process traced and
/// logged as it was crossed.
struct Said {
    boundary: String,
    texts: Vec<(&'static str, String)>,
    heard: Heard,
}

impl Said {
    /// The text said at `place`.
    fn at(&self, place: &str) -> &str {
        let found = self.texts.iter().find(|(at, _)| *at == place);
        found.map_or("", |(_, text)| text)
    }
}

/// Every text `error` holds, its own and each cause's, as `Display` and `Debug`, its own `Debug`
/// both the report a program's `main` prints and every field in the alternate form; and its
/// report as JSON.
fn error_texts(error: &nurt::Error) -> Vec<(&'static str, String)> {
    let mut chain = format!("{error} {error:?} {error:#?}");
    let mut cause = std::error::Error::source(error);
    while let Some(error) = cause {
        write!(chain, " {error} {error:?}").expect("a string takes what is written");
        cause = error.source();
    }
    let report = serde_json::to_string(&error.report()).expect("an error's report serializes");
    vec![("error", chain), ("error report", report)]
}

/// What a run said: its error, its report as JSON and in `Debug`, and each event it `told` as a
/// line of JSON.
fn run_texts(outcome: &Outcome, told: &[Event]) -> Vec<(&'static str, String)> {
    let mut texts = outcome.error.as_ref().map(error_texts).unwrap_or_default();
    let report = serde_json::to_string(&outcome.report).expect("a report serializes");
    texts.push(("report", report));
    texts.push(("report in Debug", format!("{:?}", outcome.report)));
    let mut events = String::new();
    for event in told {
        let line = serde_json::to_string(event).expect("an event serializes");
        writeln!(events, "{line}").expect("a string takes what is written");
    }
    texts.push(("events", events));
    texts
}

/// A host running the generator, the source, the destination and the memory destination in
/// process, the destination with a panic injected beside it, resolving references from the
/// planted store.
fn in_process(planted: &Planted) -> Host {
    Host::new()
        .source::<GeneratorSource>()
        .source::<PostgresSource>()
        .destination::<PostgresDestination>()
        .destination::<Panicking>()
        .destination::<Telling>()
        .destination::<MemoryDestination>()
        .secret_store(planted.vault())
}

/// A directory holding the binary `built` alone, under the name a host finds it by, `name`: no
/// process but those the scan spawns runs from it.
fn found(built: &str, name: &str) -> TempDir {
    let directory = tempfile::tempdir().expect("a temporary directory");
    std::fs::copy(built, directory.path().join(name)).expect("the binary is copied");
    directory
}

/// Whether a process runs a binary from one of `directories`: any process, as Linux's `/proc`
/// lists them, whoever started it.
#[cfg(target_os = "linux")]
fn running_from(directories: &[&Path]) -> bool {
    let processes = std::fs::read_dir("/proc").expect("the system lists its processes");
    processes.flatten().any(|process| {
        let binary = std::fs::read_link(process.path().join("exe"));
        binary.is_ok_and(|binary| directories.iter().any(|dir| binary.starts_with(dir)))
    })
}

/// Whether a connector this process spawned has not been seen to end, as its host lists them:
/// where no `/proc` lists every process, the scan sees only those the host and certification
/// spawned, each through `nurt_host`, which are every one it spawns, and not where they run from.
#[cfg(not(target_os = "linux"))]
fn running_from(_: &[&Path]) -> bool {
    !nurt_host::spawned().is_empty()
}

/// What was heard once every connector the scan spawned from `directories` has ended and its
/// standard error was drained: what a connector writes as it exits is heard there.
async fn after_every_boundary(directories: &[&Path]) -> Said {
    for _ in 0..1_000 {
        if !running_from(directories) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        !running_from(directories),
        "a spawned connector outlives the scan"
    );
    tokio::time::sleep(DRAINED).await;
    Said {
        boundary: "after every boundary, every spawned connector ended".to_owned(),
        texts: Vec::new(),
        heard: sink::finish(),
    }
}

/// A host running the generator and the memory destination in process and spawning a binary from
/// `found`, trusted, resolving references from the planted store.
fn spawning(planted: &Planted, found: &Path) -> Host {
    Host::new()
        .source::<GeneratorSource>()
        .destination::<MemoryDestination>()
        .trust_binaries()
        .connectors(found)
        .secret_store(planted.vault())
}

/// A pipeline of `rows` generated rows merged into the destination `id` configured by `config`.
fn merging(id: &str, config: Value, rows: u64) -> PipelineBuilder {
    let destination = Side::new(Connector::new(id)).config(config);
    Pipeline::builder(PIPELINE, generator(SEED, &[("events", rows)]), destination)
        .stream(Stream::new("events").write(WriteMode::merge(["id"])))
}

/// A pipeline of the source configured by `config`, reading the stream `name` of the scan's
/// schema into the memory destination, once.
fn reading(config: Value, name: &str) -> PipelineBuilder {
    let source = Side::new(Connector::new(ID)).config(config);
    let destination = Side::new(Connector::new(MEMORY)).config(json!({ "store": STORE }));
    Pipeline::builder(PIPELINE, source, destination)
        .stream(Stream::new(format!("{SOURCED}.{name}")))
        .retry(Retry::new().max_attempts(1))
}

/// The source's configuration by the planted `dsn`, its values planted as `plant` puts them: it
/// discovers the scan's schema alone, and reads [`NULLED`] by its cursor column, `c`.
fn sourced(planted: &Planted, plant: Plant) -> Value {
    let mut config = planted.by_dsn("dsn", plant);
    config["schemas"] = json!([SOURCED]);
    config["tables"] = json!({ SOURCED: { NULLED: { "cursor": "c" } } });
    config
}

/// Builds `builder` on `host`, which fails, coded `code`, as its source or destination is placed
/// or checked: what it said.
async fn failed(host: &Host, boundary: String, builder: PipelineBuilder, code: &str) -> Said {
    let (built, heard) = sink::hearing(within(builder.build(host))).await;
    let Err(error) = built else {
        panic!("{boundary}: the pipeline builds");
    };
    assert_eq!(error.connector_code(), Some(code), "{boundary}: {error}");
    Said {
        boundary,
        texts: error_texts(&error),
        heard,
    }
}

/// Builds `builder` on `host` and runs it to its end, telling `told` each event as it comes:
/// how it ended, and every event.
async fn ran(
    host: &Host,
    builder: PipelineBuilder,
    mut told: impl FnMut(&Event),
) -> (Outcome, Vec<Event>) {
    let pipeline = within(builder.build(host))
        .await
        .expect("the pipeline builds");
    let running = pipeline.start();
    let mut events = running.events();
    let telling = async {
        let mut all = Vec::new();
        while let Some(event) = events.next().await {
            let event = event.expect("no event is missed");
            told(&event);
            all.push(event);
        }
        all
    };
    tokio::join!(within(running), telling)
}

/// A refusal of a configuration: what it refuses, the code it is refused with, and the
/// configuration.
type Refusal = (&'static str, &'static str, Value);

/// The configuration by the planted `dsn` named `dsn`, its `field` set to `value`.
fn by(planted: &Planted, plant: Plant, dsn: &str, (field, value): (&str, Value)) -> Value {
    let mut config = planted.by_dsn(dsn, plant);
    config[field] = value;
    config
}

/// Each refusal the connector makes of a configuration it read, of how it reaches the server and
/// where, its values planted as `plant` puts them.
fn refusals(planted: &Planted, plant: Plant) -> Vec<Refusal> {
    let secret = |name: &str| planted.secret(name, plant);
    let tls = |mode: &str| ("tls", planted.tls(mode, plant));
    let mut fields = planted.by_fields(plant);
    fields["dsn"] = secret("dsn");
    let mut material = by(planted, plant, "dsn", tls("disable"));
    material["allow_plaintext"] = json!(true);
    let no_host = json!({ "user": planted.user, "password": secret("password") });
    let ambiguous = "connection_ambiguous";
    let mut refusals = vec![
        ("a dsn beside fields", ambiguous, fields),
        (
            "a dsn weaker than tls.mode",
            ambiguous,
            by(planted, plant, "dsn_weak", tls("verify-full")),
        ),
        (
            "a CA that require ignores",
            ambiguous,
            by(planted, plant, "dsn", tls("require")),
        ),
        ("TLS material without TLS", ambiguous, material),
        ("no host", "connection_missing", no_host),
        (
            "a reserved schema",
            "schema_reserved",
            by(planted, plant, "dsn", ("schema", json!("pg_canary"))),
        ),
    ];
    refusals.extend(tls_refusals(planted, plant));
    for name in [
        "dsn_scheme",
        "dsn_parameter",
        "dsn_sslmode",
        "dsn_fragment",
        "dsn_hostless",
        "dsn_slash",
        "dsn_port",
        "dsn_escape",
    ] {
        refusals.push((name, "dsn_invalid", planted.by_dsn(name, plant)));
    }
    refusals
}

/// Each refusal the connector makes of a configuration's TLS, its values planted as `plant` puts
/// them.
fn tls_refusals(planted: &Planted, plant: Plant) -> Vec<Refusal> {
    let tls = |value: Value| by(planted, plant, "dsn", ("tls", value));
    let keyed = |key: &str| {
        let mut keyed = planted.tls("verify-ca", plant);
        keyed["client_key"] = planted.secret(key, plant);
        tls(keyed)
    };
    let unkeyed = json!({ "client_key": planted.secret("key", plant) });
    let invalid = "tls_material_invalid";
    vec![
        (
            "plaintext not allowed",
            "plaintext_refused",
            tls(json!({ "mode": "disable" })),
        ),
        (
            "a key without its certificate",
            "client_identity_incomplete",
            tls(unkeyed),
        ),
        ("a key that is not PEM", invalid, keyed("key_unended")),
        ("a key that is no key", invalid, keyed("key_garbled")),
    ]
}

/// Each configuration the engine refuses as it reads it for the connector, a planted value where
/// a field holds what is not its type: words of the engine's, whose values serde quotes.
fn misread(planted: &Planted, plant: Plant) -> Vec<Refusal> {
    let password = planted.secret("password", plant);
    let dsn = planted.secret("dsn", plant);
    let fields = [
        ("a port of text", "port", password.clone()),
        ("a TLS mode of no name", "tls", json!({ "mode": password })),
        (
            "a timeout of no duration",
            "timeouts",
            json!({ "connect": password }),
        ),
        (
            "a channel binding of no name",
            "login",
            json!({ "channel_binding": password }),
        ),
        ("a JSON column of no type", "json", password.clone()),
        ("writers of text", "writers", password.clone()),
        ("plaintext of text", "allow_plaintext", password.clone()),
        ("a field of no name", "passwd", password),
        ("a dsn in a list", "dsn", json!([dsn])),
        ("a dsn in an object", "dsn", json!({ "value": dsn })),
        ("TLS of text", "tls", planted.secret("key", plant)),
    ];
    let misread = fields.into_iter().map(|(what, field, value)| {
        let mut config = planted.by_dsn("dsn", plant);
        config[field] = value;
        (what, "config_invalid", config)
    });
    misread.collect()
}

/// Every refusal of a configuration, in process and spawned, each way a value is planted.
async fn refused(planted: &Planted, hosts: &[(&str, Host)]) -> Vec<Said> {
    let mut said = Vec::new();
    for (placed, host) in hosts {
        for plant in PLANTS {
            let all = refusals(planted, plant).into_iter();
            for (refusal, code, config) in all.chain(misread(planted, plant)) {
                let boundary = format!("a configuration refused, {refusal}, {placed}, {plant:?}");
                said.push(failed(host, boundary, merging(ID, config, 10), code).await);
            }
        }
    }
    said
}

/// The login the server refuses, the role's password not the planted one: by the `dsn` and by
/// fields, of the destination and of the source, in process and spawned.
async fn login_failed(planted: &Planted, hosts: &[(&str, Host)]) -> Vec<Said> {
    let mut said = Vec::new();
    for (placed, host) in hosts {
        for plant in PLANTS {
            for (by, config) in [
                ("by the dsn", planted.by_dsn("dsn", plant)),
                ("by fields", planted.by_fields(plant)),
            ] {
                let boundary = format!("a failed login {by}, {placed}, {plant:?}");
                let loading = merging(ID, config.clone(), 10);
                said.push(failed(host, boundary, loading, "login_failed").await);
                let boundary = format!("a failed login of the source {by}, {placed}, {plant:?}");
                let read = reading(config, "slow");
                said.push(failed(host, boundary, read, "login_failed").await);
            }
        }
    }
    said
}

/// A TLS handshake that fails, the server's certificate not for the planted host, and checks
/// that fail once logged in: a schema that is missing, named in what is said as the connector
/// names it, and one the role may not create in.
async fn checks_failed(planted: &Planted, host: &Host) -> Vec<Said> {
    let mut said = Vec::new();
    for plant in PLANTS {
        let tls = planted.tls("verify-full", plant);
        let untrusted = json!({ "dsn": planted.secret("dsn", plant), "tls": tls });
        let schema = |name: &str| {
            let mut config = planted.by_dsn("dsn", plant);
            config["schema"] = json!(name);
            config
        };
        for (boundary, config, code) in [
            ("a TLS failure", untrusted, "tls_untrusted"),
            (
                "a check of a missing schema",
                schema(SCHEMA),
                "schema_missing",
            ),
            (
                "a check of a schema the role may not create in",
                schema(planted.locked),
                "permission_denied",
            ),
        ] {
            let boundary = format!("{boundary}, in process, {plant:?}");
            said.push(failed(host, boundary, merging(ID, config, 10), code).await);
        }
    }
    // Each control finds its boundary, once a plant, so a boundary renamed fails it.
    let missing: Vec<&Said> = said
        .iter()
        .filter(|said| said.boundary.contains("missing schema"))
        .collect();
    assert_eq!(missing.len(), PLANTS.len(), "a missing schema's boundaries");
    for said in missing {
        let boundary = &said.boundary;
        for place in ["error", "error report"] {
            assert!(
                said.at(place).contains(SCHEMA),
                "{boundary}: the scan reads no {place}"
            );
        }
        let heard = said
            .heard
            .found
            .iter()
            .any(|(name, _)| name == "the schema");
        assert!(heard, "{boundary}: the scan hears no log");
    }
    let locked: Vec<&Said> = said
        .iter()
        .filter(|said| said.boundary.contains("may not create in"))
        .collect();
    assert_eq!(locked.len(), PLANTS.len(), "a locked schema's boundaries");
    for said in locked {
        assert_hint(said, "GRANT CREATE ON SCHEMA \"locked\" TO <role>");
    }
    said
}

/// Asserts that the error report of `said` holds `hint`, its connector's, word for word, so a
/// hint missing or reworded fails it: the scan reads a hint as it reads the rest of a report.
fn assert_hint(said: &Said, hint: &str) {
    let report = said.at("error report");
    let report: Value = serde_json::from_str(report).expect("an error report is JSON");
    let boundary = &said.boundary;
    let held = report["connector_hint"].as_str();
    assert_eq!(held, Some(hint), "{boundary}: the scan reads no hint");
}

/// A check that fails as the role may not connect to the database, which the server words with
/// the database's name.
async fn unconnectable(planted: &Planted, host: &Host) -> Vec<Said> {
    let mut said = Vec::new();
    for plant in PLANTS {
        let boundary = format!("a check of a database the role may not connect to, {plant:?}");
        let config = planted.by_dsn("dsn", plant);
        said.push(failed(host, boundary, merging(ID, config, 10), "permission_denied").await);
    }
    said
}

/// A check that fails as the role holds as many connections as it may, which the server words
/// with the role's name.
async fn limited(planted: &Planted, host: &Host) -> Vec<Said> {
    let mut said = Vec::new();
    for plant in PLANTS {
        let boundary = format!("a check of a role at its connection limit, in process, {plant:?}");
        let config = planted.by_dsn("dsn", plant);
        said.push(
            failed(
                host,
                boundary,
                merging(ID, config, 10),
                "too_many_connections",
            )
            .await,
        );
    }
    said
}

/// A certification of the shipped binary at `shipped` as `role`, spawned trusted, whose every
/// clause fails as the role holds as many connections as it may: its report, plain and in JSON.
///
/// A certification sends its configuration as it is given, resolving no reference: the values
/// are written out.
async fn certified(planted: &Planted, shipped: &Path, role: Role) -> Said {
    let id = ConnectorId::parse(ID).expect("a connector id");
    let target = Target::trusted_binary(id, shipped);
    let config = planted.by_dsn("dsn", Plant::WrittenOut);
    let certifying = async {
        match role {
            Role::Source => nurt_certify::certify_source(&target, config).await,
            Role::Destination => {
                nurt_certify::certify_destination(&target, config, &Unprobed).await
            }
        }
    };
    let named = match role {
        Role::Source => "the source",
        Role::Destination => "the destination",
    };
    let (report, heard) = sink::hearing(within(certifying)).await;
    assert_eq!(report.verdict(), Verdict::Failed, "{report}");
    let held = target.held(role);
    let plain = nurt_certify::plain(&report, &held);
    // Failed by the connector, at the server: not refused before it was reached.
    assert!(plain.contains("too_many_connections"), "{plain}");
    let json = nurt_certify::json(&report, &held).to_string();
    Said {
        boundary: format!("a certification report of {named}, spawned, WrittenOut"),
        texts: vec![
            ("certification report", plain),
            ("certification report in JSON", json),
            ("certification report in Debug", format!("{report:?}")),
        ],
        heard,
    }
}

/// A run cut short mid-load: through the proxy, whose connections are cut once the table is
/// created, at the first `COMMIT`, or inside the first flight of a commit, as it makes the commit
/// durable; with one attempt, so the run fails.
async fn cut(planted: &Planted, proxy: &Proxy, host: &Host) -> Vec<Said> {
    let mut said = Vec::new();
    let cuts = [
        ("at a COMMIT", "COMMIT"),
        ("inside a flight", "SELECT pg_catalog.set_config"),
    ];
    for (plant, (place, query)) in PLANTS
        .into_iter()
        .flat_map(|plant| cuts.map(|cut| (plant, cut)))
    {
        let builder = merging(ID, planted.through_the_proxy(plant), 100_000)
            .commit(Commit::new().rows(10_000))
            .retry(Retry::new().max_attempts(1));
        let mut armed = None;
        let arming = |event: &Event| {
            if armed.is_none() && matches!(event.kind, EventKind::SchemaChanged { .. }) {
                armed = Some(proxy.cut_when(Cut::Before(query)));
            }
        };
        let ((outcome, told), heard) = sink::hearing(ran(host, builder, arming)).await;
        let boundary = format!("a run cut mid-load {place}, in process, {plant:?}");
        let fired = armed.is_some_and(|armed| armed.fired());
        assert!(fired, "{boundary}: the cut never fell");
        assert_eq!(outcome.status(), RunStatus::Failed, "{boundary}");
        let error = outcome.error.as_ref().expect("a failed run has an error");
        assert_eq!(
            error.connector_code(),
            Some("connection_lost"),
            "{boundary}: {error}"
        );
        let texts = run_texts(&outcome, &told);
        said.push(Said {
            boundary,
            texts,
            heard,
        });
    }
    said
}

/// A run, in process, as each plant configures it, whose destination meets a statement it kept
/// prepared that a change of its catalog left stale.
///
/// Once the run has created its table, the type of the owner record's pipeline is changed, which
/// its connection's kept owner read returns; the run tries again, and lands.
async fn staled(planted: &Planted, database: &Database, host: &Host) -> Vec<Said> {
    let mut said = Vec::new();
    // Each run creates a table of its own, and changes the type its kept read was prepared with.
    let runs = PLANTS
        .into_iter()
        .zip([("staled_one", "varchar(200)"), ("staled_two", "text")]);
    for (plant, (stream, declared)) in runs {
        let destination = Side::new(Connector::new(ID)).config(planted.through_the_proxy(plant));
        let builder =
            Pipeline::builder(PIPELINE, generator(SEED, &[(stream, 100_000)]), destination)
                .stream(Stream::new(stream).write(WriteMode::merge(["id"])))
                .commit(Commit::new().rows(10_000));
        let alter = format!("ALTER TABLE _nurt_owners ALTER COLUMN pipeline TYPE {declared}");
        let mut altering = None;
        let arming = |event: &Event| {
            if altering.is_none() && matches!(event.kind, EventKind::SchemaChanged { .. }) {
                let (database, alter) = (database.clone(), alter.clone());
                altering = Some(tokio::spawn(async move {
                    let admin = database.admin().await;
                    admin.batch_execute(&alter).await
                }));
            }
        };
        let ((outcome, told), heard) = sink::hearing(ran(host, builder, arming)).await;
        let boundary = format!("a run whose kept statement went stale, in process, {plant:?}");
        let altered = altering.expect("the run created its table").await;
        altered
            .expect("the task ends")
            .expect("the catalog's column is altered");
        assert_eq!(outcome.status(), RunStatus::Succeeded, "{boundary}");
        let stale = told.iter().any(|event| match &event.kind {
            EventKind::Retrying { error, .. } => {
                error.connector_code.as_deref() == Some("statement_stale")
            }
            _ => false,
        });
        let attempts = outcome.report.attempts.iter();
        let failed_stale = attempts
            .filter_map(|attempt| attempt.error.as_ref())
            .any(|error| error.connector_code.as_deref() == Some("statement_stale"));
        assert!(stale || failed_stale, "{boundary}: no statement went stale");
        let texts = run_texts(&outcome, &told);
        said.push(Said {
            boundary,
            texts,
            heard,
        });
    }
    said
}

/// Discovery, in process, as each plant configures the source, of a view whose query the server
/// refuses, the planted password, `dsn` and key in its definition and so in the server's refusal:
/// the source leaves the view out, warning that it does, and refuses a `tables` entry naming it.
async fn left_out(planted: &Planted, database: &Database, host: &Host) -> Vec<Said> {
    planted.refused_view(database, VIEW).await;
    let mut said = Vec::new();
    for plant in PLANTS {
        let discovering = |tables: Value| {
            let mut config = planted.by_dsn("dsn", plant);
            config["tables"] = tables;
            let source = Side::new(Connector::new(ID)).config(config);
            let destination = Side::new(Connector::new(ID)).config(planted.by_dsn("dsn", plant));
            Pipeline::builder(PIPELINE, source, destination)
        };
        let (found, heard) = sink::hearing(within(discovering(json!({})).discover(host))).await;
        let boundary = format!("discovery leaving out a refused view, in process, {plant:?}");
        let catalog = format!("{:?}", found.expect("the source discovers"));
        assert!(!catalog.contains(VIEW), "{boundary}: the view is found");
        said.push(Said {
            boundary,
            texts: vec![("catalog", catalog)],
            heard,
        });
        let entry = json!({ "public": { VIEW: {} } });
        let (found, heard) = sink::hearing(within(discovering(entry).discover(host))).await;
        let boundary = format!("a tables entry naming a refused view, in process, {plant:?}");
        let Err(error) = found else {
            panic!("{boundary}: the view is found");
        };
        assert_eq!(error.connector_code(), Some("table_missing"), "{boundary}");
        let said_it = Said {
            boundary,
            texts: error_texts(&error),
            heard,
        };
        for place in ["error", "error report"] {
            let boundary = &said_it.boundary;
            let read = said_it.at(place).contains(VIEW);
            assert!(read, "{boundary}: the scan reads no {place}");
        }
        said.push(said_it);
    }
    for said in &said {
        let warned = (said.heard.found.iter())
            .any(|(name, record)| name == "the view" && record.contains("leaves out the view"));
        let boundary = &said.boundary;
        assert!(warned, "{boundary}: the scan hears no warning");
    }
    said
}

/// A read the source refuses, in process and spawned, as each plant configures it: of
/// [`NULLED`], whose cursor column holds a null, as `cursor_null`, naming the table, its hint the
/// ways out.
async fn refused_read(planted: &Planted, hosts: &[(&str, Host)]) -> Vec<Said> {
    let hint = "make the column NOT NULL, fill its nulls, or name another cursor column";
    let mut said = Vec::new();
    for (placed, host) in hosts {
        for plant in PLANTS {
            let builder = reading(sourced(planted, plant), NULLED);
            let ((outcome, told), heard) = sink::hearing(ran(host, builder, |_| {})).await;
            let boundary = format!("a read the source refuses, {placed}, {plant:?}");
            assert_eq!(outcome.status(), RunStatus::Failed, "{boundary}");
            let error = outcome.error.as_ref().expect("a failed run has an error");
            assert_eq!(
                error.connector_code(),
                Some("cursor_null"),
                "{boundary}: {error}"
            );
            let said_it = Said {
                boundary,
                texts: run_texts(&outcome, &told),
                heard,
            };
            for place in ["error", "error report"] {
                let boundary = &said_it.boundary;
                let read = said_it.at(place).contains(NULLED);
                assert!(read, "{boundary}: the scan reads no {place}");
            }
            assert_hint(&said_it, hint);
            said.push(said_it);
        }
    }
    said
}

/// A read the run stops while it waits for rows, in process and spawned, as each plant configures
/// it: of the view `slow`, whose rows come a minute after they are asked for, stopped once the
/// server sleeps on its query, and so ending well within that minute.
async fn stopped_read(planted: &Planted, database: &Database, hosts: &[(&str, Host)]) -> Vec<Said> {
    let mut said = Vec::new();
    for (placed, host) in hosts {
        for plant in PLANTS {
            let builder = reading(sourced(planted, plant), "slow");
            let stopping = stopped(host, builder, database);
            let (stopped, heard) = sink::hearing(stopping).await;
            let StoppedRun {
                outcome,
                told,
                ended_in,
            } = stopped;
            let boundary = format!("a read stopped, {placed}, {plant:?}");
            let status = outcome.status();
            let Some(ended_in) = ended_in else {
                let error = &outcome.error;
                panic!("{boundary}: the run ended {status:?} before its read slept: {error:?}");
            };
            assert_eq!(
                status,
                RunStatus::Stopped,
                "{boundary}: {:?}",
                outcome.error
            );
            assert!(
                ended_in < STOPPED_WITHIN,
                "{boundary}: the run ended {ended_in:?} after its stop, as its rows came"
            );
            let said_it = Said {
                boundary,
                texts: run_texts(&outcome, &told),
                heard,
            };
            let events = said_it.at("events");
            let boundary = &said_it.boundary;
            assert!(
                events.contains(PIPELINE),
                "{boundary}: the scan reads no event"
            );
            said.push(said_it);
        }
    }
    forget(STORE);
    said
}

/// How soon a run stopped while its read waits for the view `slow`'s rows ends, at most: well
/// within the minute the rows take to come, so a run that ends sooner was stopped as it waited.
const STOPPED_WITHIN: Duration = Duration::from_secs(20);

/// What a run stopped while its read waits came to: how it ended, every event it told, and how
/// long it took to end once stopped, none where it ended before any read slept.
struct StoppedRun {
    outcome: Outcome,
    told: Vec<Event>,
    ended_in: Option<Duration>,
}

/// Builds `builder` on `host` and runs it to its end, stopping it once a session of `database`
/// sleeps, as a read of the view `slow` does while it waits for its rows; a run that ends first,
/// as one whose read fails before it sleeps, is answered as it ended.
///
/// Each session that sleeps is ended once the run is, so the next run's wait for a sleeper finds
/// its own: a stopped read drops its connection, and the server ends the session it leaves only
/// when it next checks its client, which the source's sessions ask of it every 5 seconds.
async fn stopped(host: &Host, builder: PipelineBuilder, database: &Database) -> StoppedRun {
    let pipeline = within(builder.build(host))
        .await
        .expect("the pipeline builds");
    let running = pipeline.start();
    let control = running.control();
    let mut events = running.events();
    let telling = async {
        let mut all = Vec::new();
        while let Some(event) = events.next().await {
            all.push(event.expect("no event is missed"));
        }
        all
    };
    let mut ran = pin!(async { tokio::join!(within(running), telling) });
    let stopped_at = tokio::select! {
        biased;
        (outcome, told) = &mut ran => {
            woken(database).await;
            return StoppedRun { outcome, told, ended_in: None };
        }
        () = asleep(database) => {
            control.stop(StopMode::AfterCommit);
            Instant::now()
        }
    };
    let (outcome, told) = ran.await;
    let ended_in = Some(stopped_at.elapsed());
    woken(database).await;
    StoppedRun {
        outcome,
        told,
        ended_in,
    }
}

/// The statement that lists the sessions of a database that sleep, by their process ids.
const SLEEPERS: &str = "SELECT pid FROM pg_catalog.pg_stat_activity \
    WHERE datname = pg_catalog.current_database() AND wait_event = 'PgSleep'";

/// Waits, 30 seconds at most, until a session of `database` sleeps.
async fn asleep(database: &Database) {
    let admin = database.admin().await;
    for _ in 0..600 {
        let sleepers = admin.query(SLEEPERS, &[]).await;
        if !sleepers.expect("the sessions are listed").is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no session of the database slept within 30 seconds");
}

/// Ends each session of `database` that sleeps, and waits, 30 seconds at most, until none does.
async fn woken(database: &Database) {
    let admin = database.admin().await;
    for _ in 0..600 {
        let sleepers = admin.query(SLEEPERS, &[]).await;
        let sleepers = sleepers.expect("the sessions are listed");
        if sleepers.is_empty() {
            return;
        }
        for sleeper in sleepers {
            let pid: i32 = sleeper.get(0);
            let ended = "SELECT pg_catalog.pg_terminate_backend($1)";
            admin
                .execute(ended, &[&pid])
                .await
                .expect("a session is ended");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("a session of the database slept on for 30 seconds");
}

/// A run whose destination, configured by fields, panics once its session is open, saying all it
/// was configured with and all it holds.
async fn panicked(planted: &Planted, host: &Host) -> Vec<Said> {
    let mut said = Vec::new();
    for plant in PLANTS {
        let builder = merging(panicking::ID, planted.by_fields(plant), 100)
            .retry(Retry::new().max_attempts(1));
        let ((outcome, told), heard) = sink::hearing(ran(host, builder, |_| {})).await;
        let boundary = format!("a panic injected in the connector, in process, {plant:?}");
        assert_eq!(outcome.status(), RunStatus::Failed, "{boundary}");
        let said_it = Said {
            boundary,
            texts: run_texts(&outcome, &told),
            heard,
        };
        let boundary = &said_it.boundary;
        for place in ["error", "error report", "report"] {
            let text = said_it.at(place);
            assert!(
                text.contains(panicking::SAID),
                "{boundary}: the {place} does not say the panic: {text}"
            );
        }
        let events = said_it.at("events");
        assert!(
            events.contains(PIPELINE),
            "{boundary}: the scan reads no event"
        );
        assert_hooked(&said_it);
        said.push(said_it);
    }
    said
}

/// Asserts that the process's panic hook, installed first, was shown the panic `said` holds,
/// which the scan then looks through as it looks through everything said.
fn assert_hooked(said: &Said) {
    let hooked = (said.heard.found.iter())
        .any(|(name, record)| name == "the panic" && record.starts_with("panic "));
    let boundary = &said.boundary;
    assert!(
        hooked,
        "{boundary}: the scan hears no panic the hook is shown"
    );
}

/// A run whose destination panics once its session is open saying the password it was
/// configured with, planted by reference: the host knows it for a secret, so the panic the
/// process's panic hook is shown, and the run's error, hold it only scrubbed.
async fn told_its_password(planted: &Planted, host: &Host) -> Said {
    let builder = merging(
        panicking::TELLING_ID,
        planted.by_fields(Plant::Referenced),
        100,
    )
    .retry(Retry::new().max_attempts(1));
    let ((outcome, told), heard) = sink::hearing(ran(host, builder, |_| {})).await;
    let boundary = "a panic saying a secret, in process".to_owned();
    assert_eq!(outcome.status(), RunStatus::Failed, "{boundary}");
    let said = Said {
        boundary,
        texts: run_texts(&outcome, &told),
        heard,
    };
    let error = said.at("error");
    assert!(
        error.contains(panicking::SAID),
        "{}: {error}",
        said.boundary
    );
    assert_hooked(&said);
    said
}

/// A merge the shipped binary, spawned, loads.
///
/// No driver runs in this process then, so what names the pipeline there is the engine's
/// `tracing`: its run's span.
async fn spawned_load(planted: &Planted, host: &Host) -> Vec<Said> {
    let mut said = Vec::new();
    for plant in PLANTS {
        let builder = merging(ID, planted.by_dsn("dsn", plant), 1_000);
        let ((outcome, told), heard) = sink::hearing(ran(host, builder, |_| {})).await;
        let boundary = format!("a load, spawned, {plant:?}");
        assert_eq!(
            outcome.status(),
            RunStatus::Succeeded,
            "{boundary}: {:?}",
            outcome.error
        );
        let traced = heard
            .found
            .iter()
            .any(|(name, record)| name == "the pipeline" && record.starts_with("span "));
        assert!(traced, "{boundary}: the scan hears no trace");
        said.push(Said {
            boundary,
            texts: run_texts(&outcome, &told),
            heard,
        });
    }
    said
}

/// A run of the panicking binary, spawned, configured by fields: its panic, which the binary's
/// panic hook writes to its standard error, is heard as its host logs that, and its run's error
/// says it.
async fn spawned_panic(planted: &Planted, host: &Host) -> Vec<Said> {
    let mut said = Vec::new();
    for plant in PLANTS {
        let builder = merging(panicking::ID, planted.by_fields(plant), 100)
            .retry(Retry::new().max_attempts(1));
        let running = async {
            let ran = ran(host, builder, |_| {}).await;
            (
                ran,
                sink::heard("the spawned panic", "a connector wrote output").await,
            )
        };
        let (((outcome, told), written), heard) = sink::hearing(running).await;
        let boundary = format!("a panic of the connector, spawned, {plant:?}");
        assert_eq!(outcome.status(), RunStatus::Failed, "{boundary}");
        assert!(written, "{boundary}: the scan hears no standard error");
        let said_it = Said {
            boundary,
            texts: run_texts(&outcome, &told),
            heard,
        };
        let error = said_it.at("error");
        let boundary = &said_it.boundary;
        assert!(error.contains(SPAWNED_PANIC), "{boundary}: {error}");
        said.push(said_it);
    }
    said
}

/// What the sink watches for: each scanned value in every form the engine's scan looks for, and
/// the texts said on purpose that show it hears.
fn watched(values: &[Scanned]) -> Vec<Watched> {
    let mut watched: Vec<Watched> = values
        .iter()
        .map(|(name, value)| Watched {
            name: name.clone(),
            forms: forms(value),
        })
        .collect();
    for (name, marker) in [
        ("the schema", SCHEMA),
        ("the view", VIEW),
        ("the panic", panicking::SAID),
        ("the pipeline", PIPELINE),
        ("the spawned panic", SPAWNED_PANIC),
    ] {
        let forms = vec![marker.to_owned()];
        watched.push(Watched {
            name: name.to_owned(),
            forms,
        });
    }
    watched
}

/// Each planted value `said` holds, in any form, wherever it was said.
fn leaked(said: &[Said], values: &[Scanned]) -> Vec<String> {
    let mut leaked = Vec::new();
    for said in said {
        let boundary = &said.boundary;
        for (place, text) in &said.texts {
            for (name, value) in values {
                let found = leaks(text, [value.as_str()]);
                if !found.is_empty() {
                    leaked.push(format!(
                        "{boundary}, {place}: the {name} as {found:?}: {text}"
                    ));
                }
            }
        }
        let secrets = values.iter().map(|(name, _)| name);
        for (name, record) in &said.heard.found {
            if secrets.clone().any(|secret| secret == name) {
                leaked.push(format!(
                    "{boundary}, traced or logged: the {name}: {record}"
                ));
            }
        }
    }
    leaked
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_secret_leaves_the_connector() {
    // Before any connector's code runs, so that the hook it installs is wrapped as a host wraps
    // an embedder's, and is shown an in-process connector's panic as the host shows it.
    sink::hear_panics();
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    let planted = match Planted::new(&database, &proxy).await {
        Ok(planted) => planted,
        Err(unbound) => {
            // As a server that cannot run fails the test where one is required.
            let required = env::var("NURT_REQUIRE_POSTGRES").is_ok_and(|required| required == "1");
            assert!(
                !required,
                "NURT_REQUIRE_POSTGRES=1, and the scan cannot plant its host: {unbound}"
            );
            eprintln!(
                "skipped, the scan plants a host of the loopback other than 127.0.0.1, which \
                 cannot be listened on here: {unbound}"
            );
            return;
        }
    };
    let mut values = planted.values();
    values.push(("row's value".to_owned(), valued::ROW_VALUE.to_owned()));
    sink::install(watched(&values));
    let shipped = found(SHIPPED, "nurt-connector-postgres");
    let panicking = found(PANICKING, "nurt-connector-postgres-panicking");
    let hosts = [
        ("in process", in_process(&planted)),
        ("spawned", spawning(&planted, shipped.path())),
    ];
    let shipped_binary = shipped.path().join("nurt-connector-postgres");
    let mut said = boundaries(&planted, &database, &proxy, &hosts, &shipped_binary).await;
    let stored = valued::stored(&planted).await;
    let quoted = valued::quoted(&stored);
    said.extend(stored);
    said.extend(spawned_panic(&planted, &spawning(&planted, panicking.path())).await);
    let directories = [shipped.path(), panicking.path()]
        .map(|directory| std::fs::canonicalize(directory).expect("a directory of the scan's"));
    let directories: Vec<&Path> = directories.iter().map(PathBuf::as_path).collect();
    said.push(after_every_boundary(&directories).await);
    let leaked = leaked(&said, &values);
    assert!(
        leaked.is_empty(),
        "{} leaks:\n{}",
        leaked.len(),
        leaked.join("\n")
    );
    assert!(
        quoted.is_empty(),
        "{} refusals quote what a stream's state holds:\n{}",
        quoted.len(),
        quoted.join("\n")
    );
}

/// The role the scan plants is named after its database: what the testkit says of a refused
/// statement leaves its name out, and the database's drop drops it, so a server that many runs
/// reuse does not keep it.
#[tokio::test]
async fn the_planted_role_goes_with_its_database() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let looking = postgres.database().await;
    let admin = looking.admin().await;
    let database = postgres.database().await;
    let proxy = Proxy::before(&database).await;
    // Where the planted host cannot be listened on, the scan says so.
    let Ok(planted) = Planted::new(&database, &proxy).await else {
        return;
    };
    let user = planted.user.clone();
    let refused = (database.admin().await)
        .batch_execute(&format!("SELECT '{user}'::text::integer"))
        .await
        .expect_err("the server refuses the cast");
    let said = database.said(&refused);
    assert!(!said.contains(&user), "{said}");
    drop((planted, proxy, database));
    let left: i64 = admin
        .query_one("SELECT count(*) FROM pg_roles WHERE rolname = $1", &[&user])
        .await
        .expect("the roles are counted")
        .get(0);
    assert_eq!(left, 0, "the planted role is left");
}

/// Every boundary but the panicking binary's, the role set up for each as it needs; the shipped
/// binary certified at `shipped`.
async fn boundaries(
    planted: &Planted,
    database: &Database,
    proxy: &Proxy,
    hosts: &[(&str, Host)],
    shipped: &Path,
) -> Vec<Said> {
    let (in_process, spawned) = (&hosts[0].1, &hosts[1].1);
    let mut said = refused(planted, hosts).await;
    said.extend(login_failed(planted, hosts).await);
    planted.role(database, -1).await;
    said.extend(checks_failed(planted, in_process).await);
    planted.connect(database, false).await;
    said.extend(unconnectable(planted, in_process).await);
    planted.connect(database, true).await;
    planted.role(database, 0).await;
    said.extend(limited(planted, in_process).await);
    said.push(certified(planted, shipped, Role::Destination).await);
    said.push(certified(planted, shipped, Role::Source).await);
    planted.role(database, -1).await;
    said.extend(cut(planted, proxy, in_process).await);
    said.extend(staled(planted, database, in_process).await);
    said.extend(left_out(planted, database, in_process).await);
    planted.readable(database, SOURCED, NULLED).await;
    said.extend(refused_read(planted, hosts).await);
    said.extend(stopped_read(planted, database, hosts).await);
    said.extend(valued::row_values(planted, database, hosts).await);
    said.extend(panicked(planted, in_process).await);
    said.push(told_its_password(planted, in_process).await);
    said.extend(spawned_load(planted, spawned).await);
    said
}
