//! The source through its public surface: what it discovers, what `check` says of it, what its
//! reads send, and that a refused login names no part of the connection; its calls dropped at
//! each point they wait (`cancel`); its loads through the engine's facade into both destinations,
//! in each read mode and write mode (`loads`); every type read by it and loaded by the destination
//! (`round_trip`); and, drawn, the values of every type it reads, held to what Postgres says each
//! is, the order a read by a cursor column reads in, held to Postgres's own, and names read
//! through every statement it builds (`drawn`).
//!
//! Its certification, its secret scan and its reads ended by faults (`faults::source`) are in the
//! top-level modules of those names, which the shared configuration selects by name.

mod cancel;
mod drawn;
mod incremental;
mod loads;
mod orderings;
mod ranges;
mod reads;
mod refused;
mod round_trip;

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use connectors_testkit::{Database, Postgres};
use nurt_connector::arrow_array::RecordBatch;
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::Int64Type;
use nurt_connector::testing::{Drained, Emitted, PartitionEnd};
use nurt_connector::{
    Catalog, Checkpointing, ColumnPath, ConnectContext, ConnectorError, ConnectorErrorKind,
    DecimalType, Field, LogicalType, Partition, PartitionId, Push, ReadMode, ReadRequest, Source,
    SourceEvent, StreamName, StreamState, TableSchema, TimeUnit, source_factory,
};
use nurt_connector_postgres::PostgresSource;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time;
use tokio_postgres::Client;

use super::config;

/// The schema the loads and the round trip make the tables the source reads in.
const SHOP: &str = "shop";

/// The name the server shows for the source's connections.
const APPLICATION: &str = "nurt-postgres-source";

/// How long what a dropped call, or a connection cut, left of the source's on the server may take
/// to go: its connection's driver, a task of the run's, sends what the call queued, a rollback
/// among it, and ends the connection, or the server finds its client gone; and the server ends its
/// session.
const SETTLED_WITHIN: Duration = Duration::from_secs(10);

/// What a dropped call can leave of the source's on its database's server: the sessions of the
/// source's in a transaction, idle in it or at work; those of them idle in one; the locks its
/// sessions hold; and its sessions.
const LEFT: &str = "WITH sessions AS (SELECT pid, state, xact_start \
         FROM pg_catalog.pg_stat_activity \
         WHERE datname = pg_catalog.current_database() AND application_name = $1) \
     SELECT (SELECT count(*) FROM sessions WHERE xact_start IS NOT NULL), \
         (SELECT count(*) FROM sessions WHERE state LIKE 'idle in transaction%'), \
         (SELECT count(*) FROM pg_catalog.pg_locks AS l JOIN sessions AS s ON s.pid = l.pid), \
         (SELECT count(*) FROM sessions)";

/// Waits until no session of the source's in `database`, as `watcher` sees it, is in a
/// transaction, idle in it or at work, none holds a lock, and they are no more than `readers`, the
/// connections it reads with, as what a dropped call or a cut connection left goes once its
/// connection ends; fails where any is left after [`SETTLED_WITHIN`].
pub(crate) async fn settled(watcher: &Client, database: &Database, readers: i64) {
    let until = Instant::now() + SETTLED_WITHIN;
    loop {
        let left = watcher.query_one(LEFT, &[&APPLICATION]).await;
        let left =
            left.unwrap_or_else(|error| panic!("the source's sessions: {}", database.said(&error)));
        let (busy, idle): (i64, i64) = (left.get(0), left.get(1));
        let (locks, held): (i64, i64) = (left.get(2), left.get(3));
        if busy == 0 && locks == 0 && held <= readers {
            return;
        }
        assert!(
            Instant::now() < until,
            "{held} sessions of the source's, of {readers} it reads with, {busy} of them in a \
             transaction, {idle} idle in it, and {locks} locks they hold, after {SETTLED_WITHIN:?}"
        );
        time::sleep(Duration::from_millis(10)).await;
    }
}

/// What makes the type `odd`, a collatable type stored as `text` is, as `citext` is, and its
/// default btree ordering by its text, by operators of names no built-in type's ordering holds,
/// `~<~`, `~=~`, `~>=~` and `~>~`; and the schema `other`.
///
/// The source orders no such type of a user's, whose definition, as its functions, can change
/// under its name.
const ODD: &str = "CREATE SCHEMA other; \
     CREATE TYPE odd; \
     CREATE FUNCTION odd_in(cstring) RETURNS odd LANGUAGE internal IMMUTABLE STRICT AS 'textin'; \
     CREATE FUNCTION odd_out(odd) RETURNS cstring LANGUAGE internal IMMUTABLE STRICT \
         AS 'textout'; \
     CREATE TYPE odd (INPUT = odd_in, OUTPUT = odd_out, LIKE = text, COLLATABLE = true); \
     CREATE CAST (odd AS text) WITHOUT FUNCTION; \
     CREATE FUNCTION odd_cmp(odd, odd) RETURNS integer IMMUTABLE LANGUAGE sql \
         AS 'SELECT pg_catalog.bttextcmp($1::pg_catalog.text, $2::pg_catalog.text)'; \
     CREATE FUNCTION odd_lt(odd, odd) RETURNS boolean IMMUTABLE LANGUAGE sql \
         AS 'SELECT $1::pg_catalog.text OPERATOR(pg_catalog.<) $2::pg_catalog.text'; \
     CREATE FUNCTION odd_le(odd, odd) RETURNS boolean IMMUTABLE LANGUAGE sql \
         AS 'SELECT $1::pg_catalog.text OPERATOR(pg_catalog.<=) $2::pg_catalog.text'; \
     CREATE FUNCTION odd_eq(odd, odd) RETURNS boolean IMMUTABLE LANGUAGE sql \
         AS 'SELECT $1::pg_catalog.text OPERATOR(pg_catalog.=) $2::pg_catalog.text'; \
     CREATE FUNCTION odd_ge(odd, odd) RETURNS boolean IMMUTABLE LANGUAGE sql \
         AS 'SELECT $1::pg_catalog.text OPERATOR(pg_catalog.>=) $2::pg_catalog.text'; \
     CREATE FUNCTION odd_gt(odd, odd) RETURNS boolean IMMUTABLE LANGUAGE sql \
         AS 'SELECT $1::pg_catalog.text OPERATOR(pg_catalog.>) $2::pg_catalog.text'; \
     CREATE OPERATOR ~<~ (LEFTARG = odd, RIGHTARG = odd, FUNCTION = odd_lt); \
     CREATE OPERATOR ~<=~ (LEFTARG = odd, RIGHTARG = odd, FUNCTION = odd_le); \
     CREATE OPERATOR ~=~ (LEFTARG = odd, RIGHTARG = odd, FUNCTION = odd_eq); \
     CREATE OPERATOR ~>=~ (LEFTARG = odd, RIGHTARG = odd, FUNCTION = odd_ge); \
     CREATE OPERATOR ~>~ (LEFTARG = odd, RIGHTARG = odd, FUNCTION = odd_gt); \
     CREATE OPERATOR CLASS odd_ops DEFAULT FOR TYPE odd USING btree AS \
         OPERATOR 1 ~<~, OPERATOR 2 ~<=~, OPERATOR 3 ~=~, OPERATOR 4 ~>=~, \
         OPERATOR 5 ~>~, FUNCTION 1 odd_cmp(odd, odd)";

/// What makes `citext`, whose operators are an extension's own, of the schema `public`, and the
/// schema `other`, which one of them may be moved to alone, as a read of a `citext` key or cursor
/// of the database's default collation then meets.
const MOVABLE: &str = "CREATE EXTENSION IF NOT EXISTS citext; CREATE SCHEMA other";

/// The ids a plan of `schema`.`name` from empty state names, by `source`.
async fn planned_ids(source: &dyn Source, schema: &str, name: &str) -> Vec<String> {
    source
        .plan(&stream(schema, name), &StreamState::default())
        .await
        .unwrap_or_else(|error| panic!("a plan of {name}: {error}"))
        .partitions
        .iter()
        .map(|partition| partition.id().as_str().to_owned())
        .collect()
}

/// `id`, written bare, as `whole` or a range's `r:<low>:<high>` is, with the tag of the ordering
/// the ids of `schema`.`name` carry, as a plan of it from empty state names them, where they
/// carry one: so a test names a table's partitions as the source writes them now.
async fn tagged(source: &dyn Source, schema: &str, name: &str, id: &str) -> String {
    let planned = planned_ids(source, schema, name).await;
    let tag = planned[0]
        .split_once(':')
        .and_then(|(_, rest)| rest.get(..16))
        .filter(|tag| tag.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let Some(tag) = tag else {
        return id.to_owned();
    };
    match id.strip_prefix("r:") {
        Some(bounds) if !bounds.starts_with(&format!("{tag}:")) => format!("r:{tag}:{bounds}"),
        None if id == "whole" => format!("whole:{tag}"),
        _ => id.to_owned(),
    }
}

/// A read of the whole of `schema`.`name`, from its start, as the partition a plan of it names.
async fn whole(source: &dyn Source, schema: &str, name: &str) -> ReadRequest {
    let id = tagged(source, schema, name, "whole").await;
    ReadRequest::new(
        stream(schema, name),
        Partition::new(PartitionId::parse(id).expect("a partition id")),
        None,
    )
}

/// Where a read of a table by its key checkpoints: past the texts of the key of a batch's last
/// row, in the key's order.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct PastKey {
    key: Vec<String>,
}

/// Asserts that `drained`, a read of the source's, sent Arrow batches and checkpoints alone, as
/// every read of a queried table does: no JSON or change push, no signal to plan again and no
/// lag, which `Drained::emitted` passes over or counts as batches.
#[track_caller]
fn arrow_and_checkpoints(drained: &Drained) {
    let other = drained.events.iter().find(|event| {
        !matches!(
            event,
            SourceEvent::Push(Push::Arrow(_)) | SourceEvent::Checkpoint { .. }
        )
    });
    assert!(
        other.is_none(),
        "a read sends Arrow batches and checkpoints alone, not {other:?}"
    );
}

/// What a read of a table by its key emitted, which ended well, each checkpoint past a key: none
/// after its last batch, so the engine records its partition done; Arrow batches and checkpoints
/// alone.
#[track_caller]
fn keyed(drained: &Drained) -> Emitted<PastKey> {
    arrow_and_checkpoints(drained);
    let emitted = drained.emitted(1);
    assert_ne!(
        emitted.end(),
        PartitionEnd::AtCheckpoint,
        "a checkpoint after the last batch"
    );
    emitted
}

/// The keys of the checkpoints of `emitted`, each after how many of its batches it came.
fn keys(emitted: &Emitted<PastKey>) -> Vec<(usize, Vec<String>)> {
    let checkpoints = emitted.checkpoints.iter();
    checkpoints
        .map(|checkpoint| (checkpoint.after, checkpoint.cursor.key.clone()))
        .collect()
}

/// The batches a read pushed, which ended well, in order, and sent no checkpoint: a read of a
/// table with no key, or of one batch or none; Arrow batches alone.
#[track_caller]
fn batches(drained: &Drained) -> Vec<RecordBatch> {
    arrow_and_checkpoints(drained);
    let emitted = drained.emitted::<Value>(1);
    let checkpoints = &emitted.checkpoints;
    assert!(
        checkpoints.is_empty(),
        "a read sends batches alone: {checkpoints:?}"
    );
    emitted.batches().cloned().collect()
}

/// Waits until a session of `database` waits for a lock another holds, as a read does for a lock
/// a change holds; at most 30 seconds.
async fn waiting_for_a_lock(database: &Database) {
    let watcher = database.admin().await;
    let waiting = "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_locks l \
        JOIN pg_catalog.pg_database d ON d.oid = l.database \
        WHERE NOT l.granted AND d.datname = pg_catalog.current_database())";
    for _ in 0..600 {
        let row = watcher.query_one(waiting, &[]).await.expect("the locks");
        if row.get::<_, bool>(0) {
            return;
        }
        time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no session of the database waited for a lock in 30 seconds");
}

/// Asserts that `error` names the table `schema`.`name` once, quoted as the SDK quotes a name: a
/// `GRANT` its hint gives names it as SQL does, and leaves the role a placeholder, `<role>`.
fn named_once(error: &ConnectorError, schema: &str, name: &str) {
    let message = error.to_string();
    let table = format!("\"{schema}\".\"{name}\"");
    assert_eq!(message.matches(&table).count(), 1, "{table} in {message}");
}

/// Each column's name in `batch`, in order.
fn names(batch: &RecordBatch) -> Vec<String> {
    let schema = batch.schema();
    schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

/// The `bigint` column `n` of `batches`, in order.
fn numbers<'a>(batches: impl IntoIterator<Item = &'a RecordBatch>) -> Vec<i64> {
    let mut numbers = Vec::new();
    for batch in batches {
        let column = batch
            .column_by_name("n")
            .expect("a column n")
            .as_primitive::<Int64Type>();
        numbers.extend(column.values().iter().copied());
    }
    numbers
}

/// The id of the range of a table's key from `low` to `high`, as the source writes it: `r:`, then
/// each bound with each byte of printable ASCII as itself, but `%` and `:`, and every other as `%`
/// and two upper-case hex digits, an open end empty, apart by `:`.
fn range(low: Option<&str>, high: Option<&str>) -> String {
    let mut id = String::from("r:");
    for (place, bound) in [low, high].into_iter().enumerate() {
        if place > 0 {
            id.push(':');
        }
        for byte in bound.unwrap_or_default().bytes() {
            if matches!(byte, b'!'..=b'~') && byte != b'%' && byte != b':' {
                id.push(char::from(byte));
            } else {
                write!(id, "%{byte:02X}").expect("writing to a string");
            }
        }
    }
    id
}

async fn connect(config: Value) -> Result<Box<dyn Source>, ConnectorError> {
    source_factory::<PostgresSource>()
        .connect(config, ConnectContext::new())
        .await
}

/// The source of `database` with `settings`, its own fields, merged into the connection's.
async fn connected(database: &Database, settings: Value) -> Box<dyn Source> {
    connect(configured(database, settings))
        .await
        .expect("a source")
}

/// The source's configuration for `database`: the connection's, with `settings` merged in.
fn configured(database: &Database, settings: Value) -> Value {
    let mut value = config(database);
    let (Value::Object(value), Value::Object(settings)) = (&mut value, settings) else {
        panic!("settings are an object");
    };
    value.extend(settings);
    Value::Object(value.clone())
}

/// Runs `sql` in `database` as its role, made by the superuser and then given to the role.
async fn given(database: &Database, sql: &str, tables: &[&str]) {
    database.execute(sql).await;
    for table in tables {
        database
            .execute(&format!(
                "ALTER TABLE {table} OWNER TO \"{}\"",
                database.user
            ))
            .await;
    }
}

fn stream(schema: &str, name: &str) -> StreamName {
    StreamName::with_namespace(schema, name).expect("a stream name")
}

/// Each stream's name in `catalog`, in its order.
fn named(catalog: &Catalog) -> Vec<String> {
    catalog.iter().map(|spec| spec.name().to_string()).collect()
}

/// Two tables of `database`, the role's: `orders`, keyed, and `log`, with no key.
async fn shop(database: &Database) {
    given(
        database,
        "CREATE TABLE orders (id bigint, line integer, total numeric(12,2) NOT NULL, \
             placed timestamptz NOT NULL, note text, PRIMARY KEY (id, line)); \
         CREATE TABLE log (at timestamp, said jsonb)",
        &["orders", "log"],
    )
    .await;
}

#[tokio::test]
async fn connect_builds_one_stream_a_table_with_its_spec() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    shop(&database).await;
    let source = connected(
        &database,
        json!({"tables": {"public": {"orders": {"cursor": "placed", "as_text": ["total"]}}}}),
    )
    .await;
    let catalog = source.discover().await.expect("a catalog");
    assert_eq!(named(&catalog), ["public.log", "public.orders"]);
    let orders = catalog
        .get(&stream("public", "orders"))
        .expect("the orders");
    let utc = LogicalType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let fields = vec![
        Field::new("id", LogicalType::Int64, false),
        Field::new("line", LogicalType::Int32, false),
        Field::new("total", LogicalType::Utf8, false),
        Field::new("placed", utc, false),
        Field::new("note", LogicalType::Utf8, true),
    ];
    assert_eq!(orders.schema(), Some(&TableSchema::new(fields).unwrap()));
    assert_eq!(
        orders.primary_key(),
        Some([ColumnPath::from("id"), ColumnPath::from("line")].as_slice())
    );
    assert_eq!(
        orders.read_modes(),
        [ReadMode::Full, ReadMode::Incremental],
        "a cursor reads incrementally"
    );
    assert_eq!(orders.checkpointing(), Checkpointing::Natural);
    assert!(orders.is_replayable());
    assert_eq!(orders.change_time(), None);
}

/// A table `tables` does not name is read in full, each column as the type table reads it.
#[tokio::test]
async fn a_table_tables_does_not_name_is_read_in_full_as_the_type_table_says() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    shop(&database).await;
    let source = connected(&database, json!({})).await;
    let catalog = source.discover().await.expect("a catalog");
    let log = catalog.get(&stream("public", "log")).expect("the log");
    let at = LogicalType::Timestamp(TimeUnit::Microsecond, None);
    let fields = vec![
        Field::new("at", at, true),
        Field::new("said", LogicalType::Json, true),
    ];
    assert_eq!(log.schema(), Some(&TableSchema::new(fields).unwrap()));
    assert_eq!(log.primary_key(), None);
    assert_eq!(log.read_modes(), [ReadMode::Full]);
    assert!(log.is_replayable());
    let orders = catalog.get(&stream("public", "orders")).expect("orders");
    let total = orders.schema().and_then(|schema| schema.field("total"));
    let decimal = LogicalType::Decimal(DecimalType::new(12, 2).unwrap());
    assert_eq!(total.map(Field::logical_type), Some(&decimal));
    assert_eq!(orders.read_modes(), [ReadMode::Full]);
}

#[tokio::test]
async fn discover_is_stable() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let role = &database.user;
    given(
        &database,
        &format!(
            "CREATE SCHEMA zeta AUTHORIZATION \"{role}\"; CREATE SCHEMA \"Alpha\" AUTHORIZATION \
             \"{role}\"; CREATE TABLE zeta.b (i integer); CREATE TABLE zeta.a (i integer); \
             CREATE TABLE \"Alpha\".z (i integer); CREATE TABLE public.m (i integer PRIMARY KEY)"
        ),
        &["zeta.b", "zeta.a", "\"Alpha\".z", "public.m"],
    )
    .await;
    let source = connected(&database, json!({})).await;
    let first = source.discover().await.expect("a catalog");
    let second = source.discover().await.expect("a catalog");
    assert_eq!(first, second);
    assert_eq!(
        named(&first),
        ["Alpha.z", "public.m", "zeta.a", "zeta.b"],
        "by schema, then table, as their bytes order them"
    );
    let again = connected(&database, json!({})).await;
    assert_eq!(again.discover().await.expect("a catalog"), first);
}

/// A role that holds what the guide grants: two tables its own, `kept` and `other`, and a
/// materialized view it may select from, `shown`.
async fn reader(postgres: &Postgres) -> Database {
    let database = postgres.database().await;
    given(
        &database,
        "CREATE TABLE kept (k integer PRIMARY KEY, v text, at timestamptz NOT NULL); \
         CREATE TABLE other (i integer); \
         CREATE MATERIALIZED VIEW shown AS SELECT 1 AS i",
        &["kept", "other"],
    )
    .await;
    database
        .execute(&format!("GRANT SELECT ON shown TO \"{}\"", database.user))
        .await;
    database
}

/// Each change of [`reader`]'s relations since the source connected that `check` and a read let
/// through alike: a table made, a column added, which a read of the columns found never meets,
/// a column made `NOT NULL`, whose values its field holds, and a column retyped to a domain over
/// its own type, or one of a domain added, which a read populates its bounds over as it finds
/// them.
const UNCHANGED: [&str; 8] = [
    "CREATE TABLE later (i integer)",
    "ALTER TABLE other ADD COLUMN j integer",
    "ALTER TABLE kept ADD COLUMN added text NOT NULL DEFAULT ''",
    "ALTER TABLE kept ALTER COLUMN v SET NOT NULL",
    "ALTER TABLE other ALTER COLUMN i SET NOT NULL",
    "CREATE DOMAIN whole AS integer; ALTER TABLE other ALTER COLUMN i TYPE whole",
    "CREATE DOMAIN tag AS text NOT NULL; ALTER TABLE other ADD COLUMN tag tag DEFAULT 'x'",
    "CREATE DOMAIN note AS text; ALTER TABLE kept ALTER COLUMN v TYPE note",
];

/// The settings [`reader`]'s source connects with, which name a column of `kept` in each way.
fn reader_settings() -> Value {
    json!({"tables": {"public": {"kept": {"cursor": "at", "as_text": ["v"]}}}})
}

/// A read from its start of `public`.`name`, a relation of [`reader`]'s, of the partition a plan
/// of it under [`reader_settings`] names: the partition of the cursor column `at` for `kept`,
/// which they give it, as a plan names it, and `whole` for any other, which none is keyed.
async fn begun(source: &dyn Source, name: &str) -> ReadRequest {
    let id = if name == "kept" {
        planned_ids(source, "public", name).await.remove(0)
    } else {
        "whole".to_owned()
    };
    ReadRequest::new(
        stream("public", name),
        Partition::new(PartitionId::parse(id).expect("a partition id")),
        None,
    )
}

/// Each change of one of [`reader`]'s relations since the source connected, which `check` and a
/// read refuse alike, as `stream_changed`: the relation, the first in the catalog's order the
/// change changes, the change, and what the refusal says.
///
/// A table dropped or renamed, or its schema renamed, and one renamed whose name a new table took;
/// a column the source read dropped, renamed, retyped, given another collation, or let hold nulls
/// it did not; a primary key changed; and a materialized view made again, of another type.
const CHANGED: [(&str, &str, &str); 13] = [
    ("other", "DROP TABLE other", "it is gone"),
    (
        "other",
        "ALTER TABLE other RENAME TO moved",
        "it was renamed",
    ),
    (
        "other",
        "ALTER TABLE other RENAME TO moved; CREATE TABLE other (i integer)",
        "it was renamed",
    ),
    (
        "kept",
        "ALTER SCHEMA public RENAME TO moved",
        "it was renamed",
    ),
    (
        "other",
        "ALTER TABLE other ALTER COLUMN i TYPE bigint",
        "its column \"i\" changed type",
    ),
    (
        "other",
        "ALTER TABLE other DROP COLUMN i",
        "its column \"i\" is gone",
    ),
    (
        "kept",
        "ALTER TABLE kept ALTER COLUMN v TYPE text COLLATE \"C\"",
        "its column \"v\" changed collation, from pg_catalog.\"default\" to pg_catalog.\"C\"",
    ),
    (
        "kept",
        "ALTER TABLE kept RENAME COLUMN v TO w",
        "its column \"v\" is gone",
    ),
    (
        "kept",
        "ALTER TABLE kept DROP COLUMN v",
        "its column \"v\" is gone",
    ),
    (
        "kept",
        "ALTER TABLE kept ALTER COLUMN at DROP NOT NULL",
        "its column \"at\" may hold nulls",
    ),
    (
        "kept",
        "ALTER TABLE kept DROP CONSTRAINT kept_pkey",
        "its primary key changed",
    ),
    (
        "kept",
        "ALTER TABLE kept DROP CONSTRAINT kept_pkey, ADD PRIMARY KEY (k, at)",
        "its primary key changed",
    ),
    (
        "shown",
        "DROP MATERIALIZED VIEW shown; CREATE MATERIALIZED VIEW shown AS SELECT 1.5::float8 AS i",
        "it is gone",
    ),
];

/// The superuser's relations, of `owner`'s database, that `grantee` may read: a table, a view and
/// a materialized view of `public`, a table of `sales`, and a table a partitioned table can take.
async fn granted(owner: &Database, grantee: &Database) {
    let role = &grantee.user;
    owner
        .execute(&format!(
            "CREATE TABLE secret (owner_name text); \
             CREATE TABLE base (i integer); \
             CREATE VIEW seen AS SELECT i FROM base; \
             CREATE VIEW shown AS SELECT i FROM base; \
             CREATE MATERIALIZED VIEW filled AS SELECT 1 AS i; \
             CREATE TABLE measured (at integer) PARTITION BY RANGE (at); \
             CREATE TABLE loose (at integer); \
             CREATE TABLE lost (i integer); \
             CREATE SCHEMA sales; CREATE TABLE sales.orders (id integer); \
             GRANT SELECT ON secret, seen, shown, filled, loose, lost TO \"{role}\"; \
             GRANT USAGE ON SCHEMA sales TO \"{role}\"; \
             GRANT SELECT ON sales.orders TO \"{role}\""
        ))
        .await;
}

/// A change of one of [`granted`]'s relations that leaves a read unable to read it whole, which
/// `check` and a read refuse alike, as [`unreadable`] lists them.
struct Unreadable {
    /// The relation's schema.
    schema: &'static str,
    /// The relation's name.
    name: &'static str,
    /// The statements that change it.
    change: String,
    /// The kind of the refusal.
    kind: ConnectorErrorKind,
    /// The code of the refusal.
    code: &'static str,
    /// What the refusal says.
    said: &'static str,
    /// How the refusal says to mend it, its hint.
    hint: &'static str,
}

/// How a refusal of a table that changed since the source connected says to mend it.
const CONNECT_AGAIN: &str =
    "connect the source again, as a new run of its pipeline does, to read it as it stands";

/// Each change of one of [`granted`]'s relations that leaves a read unable to read it whole:
/// those [`denied`] says, then those [`changed`] says.
fn unreadable(owner: &Database, grantee: &Database) -> Vec<Unreadable> {
    let mut all = denied(grantee);
    all.extend(changed(owner));
    all
}

/// Row-level security come to bind `grantee`'s role, and a grant revoked from it, which are
/// `permission_denied`, of the role's credentials, `Auth`, mended as their hint says.
fn denied(grantee: &Database) -> Vec<Unreadable> {
    let role = &grantee.user;
    let denied = |schema, name, change, said, hint| Unreadable {
        schema,
        name,
        change,
        kind: ConnectorErrorKind::Auth,
        code: "permission_denied",
        said,
        hint,
    };
    vec![
        denied(
            "public",
            "secret",
            "ALTER TABLE secret ENABLE ROW LEVEL SECURITY; \
             CREATE POLICY mine ON secret USING (owner_name = current_user)"
                .to_owned(),
            "row-level security",
            "give the role BYPASSRLS, or turn the table's row-level security off",
        ),
        denied(
            "public",
            "lost",
            format!("REVOKE SELECT ON lost FROM \"{role}\""),
            "may no longer select from \"public\".\"lost\"",
            "GRANT SELECT ON TABLE \"public\".\"lost\" TO <role>",
        ),
        denied(
            "sales",
            "orders",
            format!("REVOKE USAGE ON SCHEMA sales FROM \"{role}\""),
            "may no longer use the schema of \"sales\".\"orders\"",
            "GRANT USAGE ON SCHEMA \"sales\" TO <role>",
        ),
    ]
}

/// A view the server no longer runs, a materialized view emptied, or a table of `owner`'s made a
/// partition, which are `stream_changed`, `Config`, which connecting again mends.
fn changed(owner: &Database) -> Vec<Unreadable> {
    let keeper = format!("{}_keeper", owner.name);
    let changed = |name, change, said| Unreadable {
        schema: "public",
        name,
        change,
        kind: ConnectorErrorKind::Config,
        code: "stream_changed",
        said,
        hint: CONNECT_AGAIN,
    };
    vec![
        changed(
            "shown",
            "CREATE OR REPLACE VIEW shown AS SELECT (1 / 0)::integer AS i".to_owned(),
            "whose query the server refuses: 22012",
        ),
        changed(
            "seen",
            format!("CREATE ROLE \"{keeper}\"; ALTER VIEW seen OWNER TO \"{keeper}\""),
            "which may not select from one of them",
        ),
        changed(
            "filled",
            "REFRESH MATERIALIZED VIEW filled WITH NO DATA".to_owned(),
            "holds no data",
        ),
        changed(
            "loose",
            "ALTER TABLE measured ATTACH PARTITION loose FOR VALUES FROM (0) TO (10)".to_owned(),
            "partition",
        ),
    ]
}

/// `check` passes where every column the source read still stands as it was, whatever else
/// changed, as [`UNCHANGED`] says.
#[tokio::test]
async fn check_passes_where_reading_can() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = reader(postgres).await;
    let source = connected(&database, reader_settings()).await;
    source.check().await.expect("a check of what stands");
    source.check().await.expect("a check again");
    for change in UNCHANGED {
        database.execute(change).await;
        source
            .check()
            .await
            .unwrap_or_else(|error| panic!("{change}: {error}"));
    }
}

#[tokio::test]
async fn check_fails_where_the_role_lost_select() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    // The tables are the superuser's, and the source reads them as a grantee, which owns none.
    let database = postgres.database().await;
    let grantee = database.grantee().await;
    let role = &grantee.user;
    database
        .execute(&format!(
            "CREATE TABLE other (i integer); GRANT SELECT ON other TO \"{role}\"; \
             CREATE SCHEMA sales; GRANT USAGE ON SCHEMA sales TO \"{role}\"; \
             CREATE TABLE sales.orders (id integer); GRANT SELECT ON sales.orders TO \"{role}\""
        ))
        .await;
    let source = connected(&grantee, json!({})).await;
    database
        .execute(&format!("REVOKE SELECT ON other FROM \"{role}\""))
        .await;
    let error = source.check().await.expect_err("a table the role lost");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth, "{error}");
    assert_eq!(error.code(), Some("permission_denied"), "{error}");
    let message = error.to_string();
    assert_eq!(
        message,
        "the role may no longer select from \"public\".\"other\""
    );
    assert_eq!(
        error.hint(),
        Some("GRANT SELECT ON TABLE \"public\".\"other\" TO <role>")
    );
    database
        .execute(&format!("GRANT SELECT ON other TO \"{role}\""))
        .await;
    source.check().await.expect("the grant is back");

    // `PUBLIC` keeps `USAGE` on `public`, so the schema the role loses is one of its own.
    database
        .execute(&format!("REVOKE USAGE ON SCHEMA sales FROM \"{role}\""))
        .await;
    let error = source.check().await.expect_err("a schema the role lost");
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Auth, Some("permission_denied")),
        "{error}"
    );
    assert_eq!(
        error.to_string(),
        "the role may no longer use the schema of \"sales\".\"orders\""
    );
    assert_eq!(
        error.hint(),
        Some("GRANT USAGE ON SCHEMA \"sales\" TO <role>")
    );
    database
        .execute(&format!("GRANT USAGE ON SCHEMA sales TO \"{role}\""))
        .await;
    source.check().await.expect("the grant is back");
}

/// A view the role may no longer select from fails `check` for that, `permission_denied`, and is
/// not run for another reason, which would say one not the first.
#[tokio::test]
async fn check_fails_where_the_role_lost_select_on_a_view() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let grantee = database.grantee().await;
    let role = &grantee.user;
    database
        .execute(&format!(
            "CREATE VIEW glance AS SELECT 1 AS i; GRANT SELECT ON glance TO \"{role}\""
        ))
        .await;
    let source = connected(&grantee, json!({})).await;
    database
        .execute(&format!("REVOKE SELECT ON glance FROM \"{role}\""))
        .await;
    let error = source.check().await.expect_err("a view the role lost");
    assert_eq!(
        (error.kind(), error.code()),
        (ConnectorErrorKind::Auth, Some("permission_denied")),
        "{error}"
    );
    assert_eq!(
        error.hint(),
        Some("GRANT SELECT ON TABLE \"public\".\"glance\" TO <role>"),
        "{error}"
    );
}

/// A relation a read could no longer read whole fails `check`, as [`unreadable`] says.
#[tokio::test]
async fn check_fails_where_a_read_could_no_longer_read_whole() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let owner = postgres.database().await;
    let grantee = owner.grantee().await;
    granted(&owner, &grantee).await;
    for Unreadable {
        change,
        kind,
        code,
        said,
        hint,
        ..
    } in unreadable(&owner, &grantee)
    {
        let source = connected(&grantee, json!({})).await;
        source.check().await.expect("a check of what stands");
        owner.execute(&change).await;
        let error = source.check().await.expect_err(&change);
        assert_eq!(error.kind(), kind, "{change}: {error}");
        assert_eq!(error.code(), Some(code), "{change}: {error}");
        assert!(error.to_string().contains(said), "{change}: {error}");
        assert_eq!(error.hint(), Some(hint), "{change}: {error}");
    }
}

/// A table changed since the source connected, as [`CHANGED`] says, fails `check` as
/// `stream_changed`, whether or not `tables` names the column: the source must be connected
/// again.
#[tokio::test]
async fn check_fails_where_a_table_changed() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    for (_, change, said) in CHANGED {
        let database = reader(postgres).await;
        let source = connected(&database, reader_settings()).await;
        database.execute(change).await;
        let error = source.check().await.expect_err(change);
        assert_eq!(
            error.kind(),
            ConnectorErrorKind::Config,
            "{change}: {error}"
        );
        assert_eq!(error.code(), Some("stream_changed"), "{change}: {error}");
        let message = error.to_string();
        assert!(message.contains(said), "{change}: {message}");
        assert_eq!(error.hint(), Some(CONNECT_AGAIN), "{message}");
    }
}

/// The statements of the user's guide that make the source's role, from the first SQL block of
/// its page, each without its `;`.
fn guide_grants() -> Vec<String> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/connectors/postgres/source.md");
    let guide = std::fs::read_to_string(&path).expect("the guide's page of the source");
    let block = guide
        .split("```sql\n")
        .nth(1)
        .and_then(|rest| rest.split("```").next())
        .expect("the guide shows its grants in a SQL block");
    block
        .split(';')
        .map(str::trim)
        .filter(|statement| !statement.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

#[tokio::test]
async fn the_guides_grants_are_what_reading_needs() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    // The testkit's database grants `PUBLIC` nothing, so the role holds what the guide grants.
    let database = postgres.database().await;
    database
        .execute("CREATE SCHEMA sales; CREATE TABLE sales.orders (id integer PRIMARY KEY)")
        .await;
    let role = format!("{}_reader", database.user);
    let grants: Vec<String> = guide_grants()
        .iter()
        .map(|statement| {
            statement
                .replace("nurt_reader", &role)
                .replace("shop", &database.name)
        })
        .collect();
    let (last, first) = grants.split_last().expect("the guide grants something");
    for statement in first {
        database.execute(statement).await;
    }
    let mut configured = configured(
        &database,
        json!({"schemas": ["sales"], "tables": {"sales": {"orders": {}}}}),
    );
    configured["user"] = json!(role);
    configured["password"] = json!("a password of its own");
    let error = connect(configured.clone())
        .await
        .err()
        .expect("a role without the guide's last grant is refused");
    assert_eq!(error.code(), Some("table_missing"), "{error}");
    database.execute(last).await;
    let source = connect(configured).await.expect("a source");
    source
        .check()
        .await
        .expect("a role with the guide's grants");
    let catalog = source.discover().await.expect("a catalog");
    assert_eq!(named(&catalog), ["sales.orders"]);
}

#[tokio::test]
async fn a_failed_login_names_no_secret() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    let password = "wr@ng/p%ss-4f1c";
    let mut configured = configured(&database, json!({"schemas": ["public"]}));
    configured["password"] = json!(password);
    let error = connect(configured).await.err().expect("a refused login");
    assert_eq!(error.kind(), ConnectorErrorKind::Auth, "{error}");
    assert_eq!(error.code(), Some("login_failed"), "{error}");
    for text in [error.to_string(), format!("{error:?}")] {
        for part in [
            password,
            "wr@ng",
            database.user.as_str(),
            database.name.as_str(),
            &database.port.to_string(),
            "localhost",
        ] {
            assert!(!text.contains(part), "{part} in {text}");
        }
    }
}
