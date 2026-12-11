//! Loads of the source through the engine's facade: a pipeline of the source and a destination,
//! the Postgres destination or the reference SQLite destination, run in this process, and the
//! table each leaves read by SQL and held to the source's own tables.
//!
//! The source reads two tables of the schema `shop`: `items`, keyed, which a plan reads in two
//! ranges of its key, and `ticks`, which its cursor column, `changed`, reads, four rows to each of
//! its values. A full read loads both into each write mode; an incremental read, and a continuous
//! one (`followed`), load `ticks`, since only a cursor column reads incrementally. The Postgres
//! destination lands in a schema of its own beside `shop`, which the source does not read, and
//! the SQLite destination in a file of its own.
//!
//! `items` is sparse, its pages filled to a tenth, so that its 40 MB of pages split while each of
//! the sixteen loads of the full read reads 3.5 MB of text. A table whose rows fill its pages, so
//! that a plan splits it by their bytes, as it splits a user's, is loaded once here, `wide`, and by
//! each read the faults end (`faults::reads`), and read range by range in `source::ranges`, a
//! million rows of it in `a_large_table_splits_into_ranges_that_cover_every_row_once`.

mod followed;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use connectors_testkit::{Database, Postgres};
use nurt::{
    Connector, Host, Outcome, Pipeline, PipelineBuilder, ReadMode, Side, Stream, WriteMode,
};
use nurt_connector::StreamState;
use nurt_connector_postgres::{PostgresDestination, PostgresSource};
use nurt_connector_reference::SqliteDestination;
use serde_json::{Value, json};

use super::{SHOP, configured, connect, stream};
use crate::loads::{run, succeeded};
use crate::{ID, config, filled};

/// What makes the tables of [`SHOP`].
///
/// A plan splits a table by its size, as `pg_table_size` counts it, one range a 32 MiB of it:
/// `items` holds rows of text that does not compress, filled to a tenth of each page, two rows a
/// page, so its 10,000 rows take 40 MB of pages, and its `ANALYZE` gives the split its histogram.
const TABLES: &str = "\
    CREATE TABLE shop.items (id bigint PRIMARY KEY, body text NOT NULL) WITH (fillfactor = 10); \
    INSERT INTO shop.items SELECT i, repeat(md5(i::text), 11) FROM generate_series(1, 10000) AS i; \
    ANALYZE shop.items; \
    CREATE TABLE shop.ticks (id bigint PRIMARY KEY, n bigint NOT NULL, changed bigint NOT NULL); \
    INSERT INTO shop.ticks SELECT i, i * 7, i / 4 FROM generate_series(1, 3000) AS i";

/// A table of [`SHOP`]: its name, and the text of a row's columns past its key, as both SQL
/// dialects write it.
#[derive(Clone, Copy, Debug)]
struct Table {
    name: &'static str,
    rest: &'static str,
}

/// The table a plan reads in ranges of its key.
const ITEMS: Table = Table {
    name: "items",
    rest: "body",
};

/// The table its cursor column reads.
const TICKS: Table = Table {
    name: "ticks",
    rest: "CAST(n AS TEXT) || ' ' || CAST(changed AS TEXT)",
};

/// Makes [`SHOP`], the role's, and its tables, each the role's.
async fn shop(database: &Database) {
    database.schema(SHOP).await;
    database.execute(TABLES).await;
    for table in [ITEMS, TICKS] {
        database
            .execute(&format!(
                "ALTER TABLE shop.{} OWNER TO \"{}\"",
                table.name, database.user
            ))
            .await;
    }
}

/// The source's settings: it reads [`SHOP`] alone, with two readers, in batches of 1,000 rows,
/// so each partition checkpoints before its end, and `ticks` by its cursor column.
fn settings() -> Value {
    json!({
        "schemas": [SHOP],
        "readers": 2,
        "batch_rows": 1000,
        "tables": { "shop": { "ticks": { "cursor": "changed" } } },
    })
}

/// The source, reading `database` as [`settings`] say.
fn source(database: &Database) -> Side {
    Side::new(Connector::new(ID)).config(configured(database, settings()))
}

/// A host running the source and both destinations in its own process.
fn host() -> Host {
    Host::new()
        .source::<PostgresSource>()
        .destination::<PostgresDestination>()
        .destination::<SqliteDestination>()
}

/// Asserts that a plan of `items` from empty state reads it in two ranges of its key at least, and
/// one of `ticks` in a single partition, which its cursor column reads, so each read shape is
/// loaded.
async fn planned_as_each_shape(database: &Database) {
    let source = connect(configured(database, settings()))
        .await
        .expect("the source connects");
    let ids = |plan: nurt_connector::PartitionPlan| -> Vec<String> {
        let partitions = plan.partitions.iter();
        partitions
            .map(|partition| partition.id().to_string())
            .collect()
    };
    let empty = StreamState::default();
    let items = source.plan(&stream(SHOP, "items"), &empty).await;
    let items = ids(items.expect("items is planned"));
    assert!(items.len() >= 2, "items is planned as {items:?}");
    assert!(items.iter().all(|id| id.starts_with("r:")), "{items:?}");
    let ticks = source.plan(&stream(SHOP, "ticks"), &empty).await;
    let ticks = ids(ticks.expect("ticks is planned"));
    assert!(
        matches!(ticks.as_slice(), [id] if id.starts_with("cursor:")),
        "ticks is planned as {ticks:?}"
    );
}

/// The rows of a table by key: each key, and the text of the row's columns past it.
type Keyed = Vec<(i64, String)>;

/// The rows of `table` in `database`, by key, those whose cursor value is past `past` alone where
/// it is some.
async fn keyed(database: &Database, table: Table, past: Option<i64>) -> Keyed {
    let past = past.map_or_else(String::new, |past| format!(" WHERE changed > {past}"));
    let sql = format!(
        "SELECT id, {} FROM shop.{}{past} ORDER BY id",
        table.rest, table.name
    );
    let rows = database.admin().await.query(&sql, &[]).await;
    let rows = rows.unwrap_or_else(|error| panic!("{sql}: {}", database.said(&error)));
    rows.iter().map(|row| (row.get(0), row.get(1))).collect()
}

/// The last cursor value of `ticks` in `database`.
async fn last_change(database: &Database) -> i64 {
    let admin = database.admin().await;
    let row = admin.query_one("SELECT max(changed) FROM shop.ticks", &[]);
    let row = row.await;
    let row =
        row.unwrap_or_else(|error| panic!("the cursor's last value: {}", database.said(&error)));
    row.get(0)
}

/// `rows` as each of them lands: its key, then the text of its columns past it.
fn shown(rows: &[&Keyed]) -> Vec<String> {
    let mut shown: Vec<String> = rows
        .iter()
        .flat_map(|rows| rows.iter())
        .map(|(id, rest)| format!("{id} {rest}"))
        .collect();
    shown.sort();
    shown
}

/// How a load writes, and what its table holds after the reads it loaded.
#[derive(Clone, Copy, Debug)]
enum Mode {
    Append,
    Replace,
    Merge,
    History,
}

impl Mode {
    fn write(self) -> WriteMode {
        match self {
            Self::Append => WriteMode::Append,
            Self::Replace => WriteMode::Replace,
            Self::Merge => WriteMode::merge(["id"]),
            Self::History => WriteMode::history(["id"]),
        }
    }

    /// The word a pipeline, a schema and a file of the mode are named by.
    fn word(self) -> &'static str {
        match self {
            Self::Append => "appended",
            Self::Replace => "replaced",
            Self::Merge => "merged",
            Self::History => "versioned",
        }
    }

    /// What a table of the mode holds once `reads`, each the rows one read read, have loaded,
    /// in order, as [`Landing::rows`] reads it: every row of every read, appended; the last
    /// read's, replacing; the last row of each key, merged; and every version of each key, one a
    /// row its key's last version is not opens, each whether it is its key's current one.
    fn holds(self, reads: &[&Keyed]) -> Vec<String> {
        match self {
            Self::Append => shown(reads),
            Self::Replace => shown(&reads[reads.len() - 1..]),
            Self::Merge => {
                let mut merged = BTreeMap::new();
                for (id, rest) in reads.iter().flat_map(|rows| rows.iter()) {
                    merged.insert(*id, rest.clone());
                }
                shown(&[&merged.into_iter().collect()])
            }
            Self::History => {
                let mut versions: BTreeMap<i64, Vec<&str>> = BTreeMap::new();
                for (id, rest) in reads.iter().flat_map(|rows| rows.iter()) {
                    let kept = versions.entry(*id).or_default();
                    if kept.last() != Some(&rest.as_str()) {
                        kept.push(rest);
                    }
                }
                let mut shown = Vec::new();
                for (id, kept) in versions {
                    for (index, rest) in kept.iter().enumerate() {
                        let current = u8::from(index + 1 == kept.len());
                        shown.push(format!("{id} {rest} {current}"));
                    }
                }
                shown.sort();
                shown
            }
        }
    }
}

/// Where a load lands: a schema of the source's database, through the Postgres destination, or a
/// file, through the SQLite destination.
enum Landing<'a> {
    Postgres {
        database: &'a Database,
        schema: &'static str,
    },
    Sqlite {
        path: PathBuf,
    },
}

impl Landing<'_> {
    /// The Postgres destination's landing in the schema `schema` of `database`, which it makes,
    /// the role's, and the SQLite destination's in the file `<schema>.db` of `files`.
    async fn both<'a>(
        database: &'a Database,
        schema: &'static str,
        files: &Path,
    ) -> [Landing<'a>; 2] {
        let path = files.join(format!("{schema}.db"));
        [
            Landing::postgres(database, schema).await,
            Landing::Sqlite { path },
        ]
    }

    /// The Postgres destination's landing in the schema `schema` of `database`, which it makes,
    /// the role's.
    async fn postgres<'a>(database: &'a Database, schema: &'static str) -> Landing<'a> {
        database.schema(schema).await;
        Landing::Postgres { database, schema }
    }

    /// The destination that lands here, staging with two writers where it is Postgres's.
    fn side(&self) -> Side {
        match self {
            Self::Postgres { database, schema } => {
                let mut config = config(database);
                config["schema"] = json!(schema);
                config["writers"] = json!(2);
                Side::new(Connector::new(ID)).config(config)
            }
            Self::Sqlite { path } => {
                Side::new(Connector::new("sh.nurt.sqlite")).config(json!({ "path": path }))
            }
        }
    }

    /// The landing as a failure names it.
    fn named(&self) -> String {
        match self {
            Self::Postgres { schema, .. } => format!("Postgres's {schema}"),
            Self::Sqlite { path } => format!("SQLite's {}", path.display()),
        }
    }

    /// Every row of the table `table` landed in, each its key and the text of its columns past
    /// it, and whether it is its key's current version where `versioned`, sorted.
    async fn rows(&self, table: Table, versioned: bool) -> Vec<String> {
        let current = if versioned {
            " || ' ' || CAST(CAST(_nurt_is_current AS INTEGER) AS TEXT)"
        } else {
            ""
        };
        let select = format!("CAST(id AS TEXT) || ' ' || {}{current}", table.rest);
        let mut rows = match self {
            Self::Postgres { database, schema } => {
                let admin = database.admin().await;
                let names = admin
                    .query(
                        "SELECT c.relname::text FROM pg_class c \
                         JOIN pg_namespace n ON n.oid = c.relnamespace \
                         WHERE n.nspname = $1 AND c.relkind = 'r' \
                         AND c.relname NOT LIKE '\\_nurt\\_%' ORDER BY 1",
                        &[schema],
                    )
                    .await
                    .unwrap_or_else(|error| panic!("the catalog: {}", database.said(&error)));
                let names: Vec<String> = names.iter().map(|row| row.get(0)).collect();
                let landed = landed(&names, table);
                // Postgres finds no relation of the stream's name as it is shown, of any kind.
                let dotted = format!("{SHOP}.{}", table.name);
                let found = admin
                    .query_one(
                        "SELECT pg_catalog.to_regclass(pg_catalog.quote_ident($1) || '.' || \
                         pg_catalog.quote_ident($2))::text",
                        &[schema, &dotted],
                    )
                    .await
                    .unwrap_or_else(|error| panic!("the dotted name: {}", database.said(&error)));
                assert_eq!(found.get::<_, Option<String>>(0), None, "{schema}.{dotted}");
                let sql = format!("SELECT {select} FROM \"{schema}\".\"{landed}\"");
                let rows = admin.query(&sql, &[]).await;
                let rows = rows.unwrap_or_else(|error| panic!("{sql}: {}", database.said(&error)));
                rows.iter().map(|row| row.get(0)).collect::<Vec<String>>()
            }
            Self::Sqlite { path } => {
                let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
                let connection =
                    rusqlite::Connection::open_with_flags(path, flags).expect("the database opens");
                let names = sqlite_column(
                    &connection,
                    "SELECT name FROM sqlite_master WHERE type = 'table' \
                     AND name NOT LIKE '\\_nurt\\_%' ESCAPE '\\' ORDER BY 1",
                );
                let landed = landed(&names, table);
                sqlite_column(&connection, &format!("SELECT {select} FROM \"{landed}\""))
            }
        };
        rows.sort();
        rows
    }
}

/// The text of the single column `sql` selects in `connection`, of each row it selects.
fn sqlite_column(connection: &rusqlite::Connection, sql: &str) -> Vec<String> {
    let mut statement = connection
        .prepare(sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    statement
        .query_map([], |row| row.get(0))
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .collect::<Result<_, _>>()
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// The table of `names`, those a destination made, that the stream of `table` landed in: its
/// namespace, the schema, and its name joined by `__`, never the stream as it is shown, a dot
/// between them, in one identifier.
fn landed(names: &[String], table: Table) -> String {
    let landed = format!("{SHOP}__{}", table.name);
    assert!(
        names.contains(&landed),
        "no table of {names:?} is named {landed}, after the stream {SHOP}.{}",
        table.name
    );
    let dotted = format!("{SHOP}.{}", table.name);
    assert!(
        !names.contains(&dotted),
        "a table of {names:?} is named {dotted}"
    );
    landed
}

/// Asserts that `held`, the rows a landing holds, are `expected`, each as many times, naming what
/// differs, at most five of each way, and not every row.
fn same(held: &[String], expected: &[String], what: &str) {
    if held == expected {
        return;
    }
    let (mut extra, mut missing) = (Vec::new(), Vec::new());
    let (mut left, mut right) = (held.iter().peekable(), expected.iter().peekable());
    loop {
        match (left.peek(), right.peek()) {
            (Some(a), Some(b)) if a == b => {
                left.next();
                right.next();
            }
            (Some(a), Some(b)) if a < b => extra.push(left.next().expect("peeked")),
            (Some(_) | None, Some(_)) => missing.push(right.next().expect("peeked")),
            (Some(_), None) => extra.push(left.next().expect("peeked")),
            (None, None) => break,
        }
    }
    let cut = |rows: &[&String]| -> String {
        let mut shown = String::new();
        for row in rows.iter().take(5) {
            let row: String = row.chars().take(80).collect();
            write!(shown, "\n    {row}").expect("writing to a string");
        }
        shown
    };
    panic!(
        "{what}: {} rows held, {} expected; {} held and not expected:{}\n  {} expected and not \
         held:{}",
        held.len(),
        expected.len(),
        extra.len(),
        cut(&extra),
        missing.len(),
        cut(&missing),
    );
}

/// A pipeline named `name`, of the source of `database` and the destination landing at `landing`,
/// reading each of `tables` as `read` says and writing it as `mode` does.
fn pipeline(
    name: &str,
    (database, landing): (&Database, &Landing<'_>),
    tables: &[Table],
    (read, mode): (ReadMode, Mode),
) -> PipelineBuilder {
    let mut builder = Pipeline::builder(name, source(database), landing.side());
    for table in tables {
        let stream = Stream::new(format!("{SHOP}.{}", table.name))
            .read(read)
            .write(mode.write());
        builder = builder.stream(stream);
    }
    builder
}

/// Runs the pipelines `builders` make on `host` at once, each to its end, and asserts each
/// succeeded; their outcomes, in order.
async fn both(host: &Host, builders: [PipelineBuilder; 2]) -> [Outcome; 2] {
    let [first, second] = builders;
    let (first, second) = tokio::join!(Box::pin(run(host, first)), Box::pin(run(host, second)));
    [succeeded(first), succeeded(second)]
}

/// Changes the rows of both tables between two full reads: a tenth updated, a tenth deleted, and
/// rows added past the last key.
const CHANGED: &str = "\
    UPDATE shop.items SET body = upper(body) WHERE id % 10 = 0; \
    DELETE FROM shop.items WHERE id % 10 = 5; \
    INSERT INTO shop.items SELECT i, repeat(md5(i::text), 11) \
        FROM generate_series(10001, 10500) AS i; \
    UPDATE shop.ticks SET n = n + 1000000, changed = 1000 + id WHERE id % 10 = 0; \
    DELETE FROM shop.ticks WHERE id % 10 = 5; \
    INSERT INTO shop.ticks SELECT i, i * 7, 5000 + i / 4 FROM generate_series(3001, 3400) AS i";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_into_append_replace_merge_and_history() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    shop(&database).await;
    planned_as_each_shape(&database).await;
    let files = tempfile::tempdir().expect("a temporary directory");
    let host = host();
    let mut landings = Vec::new();
    for mode in [Mode::Append, Mode::Replace, Mode::Merge, Mode::History] {
        let both = Landing::both(&database, mode.word(), files.path()).await;
        landings.push((mode, both));
    }
    let tables = [ITEMS, TICKS];
    let mut reads: Vec<[Keyed; 2]> = Vec::new();
    for round in 0..2 {
        if round == 1 {
            database.execute(CHANGED).await;
        }
        let items = keyed(&database, ITEMS, None).await;
        reads.push([items, keyed(&database, TICKS, None).await]);
        for (mode, [postgres, sqlite]) in &landings {
            let full = |landing| {
                let read = (ReadMode::Full, *mode);
                pipeline(mode.word(), (&database, landing), &tables, read)
            };
            both(&host, [full(postgres), full(sqlite)]).await;
        }
    }
    for (mode, landed) in &landings {
        for landing in landed {
            for (index, table) in tables.iter().enumerate() {
                let read: Vec<&Keyed> = reads.iter().map(|read| &read[index]).collect();
                let versioned = matches!(mode, Mode::History);
                let held = landing.rows(*table, versioned).await;
                let what = format!("{} read in full into {}", table.name, landing.named());
                same(&held, &mode.holds(&read), &what);
            }
        }
    }
}

/// The table a plan splits by the bytes of its rows, as [`filled`] makes it, each row's text past
/// its key its body's digest, which both sides of a Postgres landing compute.
const WIDE: Table = Table {
    name: "wide",
    rest: "md5(body)",
};

/// A table whose rows fill its pages, which a plan splits by their bytes into two ranges or more,
/// lands each row once in a full read of its ranges into an append.
///
/// It lands in Postgres alone, whose `md5` compares each row's body on both sides.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_split_by_the_bytes_of_its_rows_lands_every_row_once() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    shop(&database).await;
    database.execute(&filled("shop.wide")).await;
    let owned = format!("ALTER TABLE shop.wide OWNER TO \"{}\"", database.user);
    database.execute(&owned).await;
    let source = connect(configured(&database, settings()))
        .await
        .expect("the source connects");
    let (wide, empty) = (stream(SHOP, WIDE.name), StreamState::default());
    let plan = source.plan(&wide, &empty).await;
    let ranges = plan.expect("wide is planned").partitions.len();
    let size = (database.admin().await)
        .query_one("SELECT pg_catalog.pg_table_size('shop.wide')", &[])
        .await
        .unwrap_or_else(|error| panic!("the table's size: {}", database.said(&error)));
    let size: i64 = size.get(0);
    assert!(
        ranges >= 2,
        "wide, of {size} bytes, is planned as {ranges} partitions"
    );
    let landing = Landing::postgres(&database, Mode::Append.word()).await;
    let full = (ReadMode::Full, Mode::Append);
    let outcome = run(
        &host(),
        pipeline("wide", (&database, &landing), &[WIDE], full),
    )
    .await;
    let rows = keyed(&database, WIDE, None).await;
    assert_eq!(succeeded(outcome).report.rows, row_count(&rows));
    let what = format!("wide read in full into {}", landing.named());
    same(&landing.rows(WIDE, false).await, &shown(&[&rows]), &what);
}

/// Updates a tenth of `ticks`, each to a cursor value past every one it held, and adds rows past
/// them.
const UPDATED: &str = "\
    UPDATE shop.ticks SET n = n + 1000000, changed = 1000 + id WHERE id % 10 = 0; \
    INSERT INTO shop.ticks SELECT i, i * 7, 5000 + i / 4 FROM generate_series(3001, 3400) AS i";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_into_append_merge_and_history() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    shop(&database).await;
    let files = tempfile::tempdir().expect("a temporary directory");
    let host = host();
    let mut landings = Vec::new();
    for mode in [Mode::Append, Mode::Merge, Mode::History] {
        let both = Landing::both(&database, mode.word(), files.path()).await;
        landings.push((mode, both));
    }
    let incremental = |mode: Mode, landing| {
        let read = (ReadMode::Incremental, mode);
        pipeline(mode.word(), (&database, landing), &[TICKS], read)
    };
    let first = keyed(&database, TICKS, None).await;
    for (mode, [postgres, sqlite]) in &landings {
        let outcomes = both(
            &host,
            [incremental(*mode, postgres), incremental(*mode, sqlite)],
        );
        for outcome in outcomes.await {
            assert_eq!(outcome.report.rows, row_count(&first), "{mode:?}");
        }
    }
    let past = last_change(&database).await;
    database.execute(UPDATED).await;
    let second = keyed(&database, TICKS, Some(past)).await;
    assert!(!second.is_empty(), "the rows changed past the first read");
    // The second run reads the rows changed past the first, and a third, of nothing changed since,
    // reads none.
    for expected in [row_count(&second), 0] {
        for (mode, [postgres, sqlite]) in &landings {
            let outcomes = both(
                &host,
                [incremental(*mode, postgres), incremental(*mode, sqlite)],
            );
            for outcome in outcomes.await {
                assert_eq!(
                    outcome.report.rows, expected,
                    "{mode:?}: {:?}",
                    outcome.report
                );
            }
        }
    }
    for (mode, landed) in &landings {
        for landing in landed {
            let versioned = matches!(mode, Mode::History);
            let held = landing.rows(TICKS, versioned).await;
            let what = format!("ticks read incrementally into {}", landing.named());
            same(&held, &mode.holds(&[&first, &second]), &what);
        }
    }
}

/// How many rows `rows` holds.
fn row_count(rows: &Keyed) -> u64 {
    u64::try_from(rows.len()).expect("a count of rows fits 64 bits")
}

/// Rows of `ticks` past every key and cursor value it holds, even after [`UPDATED`], added while
/// a run reads it, or between two.
const ADDED: &str =
    "INSERT INTO shop.ticks SELECT i, i * 7, 9000 + i / 4 FROM generate_series(4001, 4200) AS i";

/// Rows of `ticks` added after an incremental read and before a full one, past the cursor value
/// the incremental read ended at, after [`UPDATED`], and before [`ADDED`]'s.
const BEFORE_THE_FULL_READ: &str =
    "INSERT INTO shop.ticks SELECT i, i * 7, 7000 + i / 4 FROM generate_series(5001, 5100) AS i";

/// A full read of `ticks`, between incremental reads of it by the same pipeline, reads every row
/// again from the start, and the incremental read after it reads on from where the full read
/// ended: the rows added and updated since, and none the full read read, not the rows added
/// between the incremental read before it and it, which the older incremental read's end would
/// read again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_read_after_incremental_reads_starts_again() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    shop(&database).await;
    let files = tempfile::tempdir().expect("a temporary directory");
    let host = host();
    let [postgres_landing, sqlite_landing] =
        Landing::both(&database, Mode::Append.word(), files.path()).await;
    let reading = |read: ReadMode| {
        let read = |landing| {
            pipeline(
                "restarted",
                (&database, landing),
                &[TICKS],
                (read, Mode::Append),
            )
        };
        [read(&postgres_landing), read(&sqlite_landing)]
    };
    let counted = |outcomes: [Outcome; 2], rows: &Keyed| {
        for outcome in outcomes {
            assert_eq!(outcome.report.rows, row_count(rows), "{:?}", outcome.report);
        }
    };
    let first = keyed(&database, TICKS, None).await;
    counted(both(&host, reading(ReadMode::Incremental)).await, &first);
    let past = last_change(&database).await;
    database.execute(UPDATED).await;
    let second = keyed(&database, TICKS, Some(past)).await;
    counted(both(&host, reading(ReadMode::Incremental)).await, &second);
    database.execute(BEFORE_THE_FULL_READ).await;
    let whole = keyed(&database, TICKS, None).await;
    counted(both(&host, reading(ReadMode::Full)).await, &whole);
    let past = last_change(&database).await;
    database.execute(ADDED).await;
    database
        .execute("UPDATE shop.ticks SET n = n + 1, changed = 20000 + id WHERE id % 50 = 7")
        .await;
    let last = keyed(&database, TICKS, Some(past)).await;
    assert!(
        last.len() > 200,
        "rows added and updated past the full read"
    );
    counted(both(&host, reading(ReadMode::Incremental)).await, &last);
    let expected = shown(&[&first, &second, &whole, &last]);
    for landing in [&postgres_landing, &sqlite_landing] {
        let what = format!("ticks read again into {}", landing.named());
        same(&landing.rows(TICKS, false).await, &expected, &what);
    }
}
