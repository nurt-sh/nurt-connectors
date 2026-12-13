//! Names drawn through every statement the source builds, and through a load into the
//! destination: a schema, two tables, a key of two columns, a cursor column and another column,
//! each drawn, made, discovered, planned, read whole, in ranges, past a key, by the cursor column
//! from its start and past a value, and landed, the names and the rows held throughout.
//!
//! Each name carries what a statement's quoting, a stream's name, a partition's id, a host's
//! configuration and the table a destination derives turn on, by construction: a name of a
//! schema, a table, the key's leading column and the cursor column starts with an upper-case
//! letter, so it starts no name Postgres or the engine keeps, then holds a double quote, a dot, a
//! space, a lower-case letter, a character past ASCII and `${`, which a host reads in a text of a
//! configuration as the start of a secret reference, then drawn characters; the table read by its
//! key, and the cursor column, are 63 bytes, Postgres's longest, the table's holding `*` and `?`,
//! which a pipeline's stream reads as a pattern; the key's second column is one byte; and the
//! table read by its cursor column and the other column are keywords of SQL, in a drawn mix of
//! cases. The source connected here takes its settings as they are; the pipeline's host takes them
//! with each `${` of a text written `$${`, as the guide says.
//!
//! A case connects the source to the tables it makes, and runs a pipeline of the source and the
//! destination through the engine's facade: it costs a connection and a load besides its reads.

use std::collections::BTreeMap;

use connectors_testkit::{Database, Postgres};
use nurt::{Connector, Host, Pipeline, RunStatus, Side, Stream, WriteMode};
use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::{Array as _, RecordBatch};
use nurt_connector::testing::{Drain, Drained};
use nurt_connector::{
    Catalog, ColumnPath, Cursor, Field, Partition, PartitionId, PartitionState, ReadMode,
    ReadRequest, Source, StreamState, text,
};
use nurt_connector_postgres::{PostgresDestination, PostgresSource};
use proptest::prelude::*;
use serde_json::{Map, Value, json};
use tokio_postgres::Client;
use tokio_postgres::types::ToSql;

use super::{executed, property, runtime};
use crate::source::{
    PastKey, arrow_and_checkpoints, configured, connect, keyed, planned_ids, stream,
};
use crate::{ID, config, run};

/// Cases the property draws where `PROPTEST_CASES` names no other number.
const CASES: u32 = 8;

/// The schema the destination lands in.
const LANDED: &str = "landed";

/// The keywords of SQL a name of the table read by its cursor column, and of the other column, is.
const KEYWORDS: [&str; 10] = [
    "select", "from", "order", "table", "user", "group", "where", "null", "default", "both",
];

/// The rows of the table read by its key: the key's leading column, its second, and the other
/// column, which names each row.
const KEYED: [(i32, &str, &str); 5] = [
    (1, "a", "r1"),
    (1, "b", "r2"),
    (2, "a", "r3"),
    (3, "a", "r4"),
    (3, "c", "r5"),
];

/// The rows of the table read by its cursor column: its key, the cursor column, which holds two
/// runs of a value, and the other column, which names each row.
const CURSORED: [(i32, i32, &str); 5] = [
    (1, 10, "r1"),
    (2, 10, "r2"),
    (3, 20, "r3"),
    (4, 30, "r4"),
    (5, 30, "r5"),
];

/// The names of a case.
#[derive(Clone, Debug)]
struct Names {
    /// The schema.
    schema: String,
    /// The table read by its key, of 63 bytes, holding `*` and `?`.
    keyed: String,
    /// The table read by its cursor column, a keyword.
    cursored: String,
    /// The leading column of the key of each table.
    key: String,
    /// The second column of the key of the table read by its key, of one byte.
    part: String,
    /// The cursor column, of 63 bytes.
    cursor: String,
    /// The other column of each table, a keyword, which names each row.
    column: String,
}

/// `name` as SQL names it: a quoted identifier, each double quote doubled.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// `schema`.`name` as SQL names it.
fn qualified(schema: &str, name: &str) -> String {
    format!("{}.{}", quoted(schema), quoted(name))
}

/// A character of a name: most often one a name's quoting, a stream's name, a partition's id or
/// a destination's derived name turns on, a quote of each kind, a dot, a space, `%`, `:`, `_`, a
/// backslash, or a character past ASCII; else any but `*` and `?`, which a pipeline's stream reads
/// as a pattern, and one no stream's name may hold, which acts on a terminal or hides or reorders
/// text.
fn character() -> impl Strategy<Value = char> {
    let turning = vec![
        '"',
        '.',
        ' ',
        '\'',
        '%',
        ':',
        '_',
        '-',
        '\\',
        'a',
        'Z',
        '0',
        '\u{e9}',
        '\u{df}',
        '\u{4e2d}',
        '\u{1f642}',
    ];
    prop_oneof![
        3 => prop::sample::select(turning),
        1 => any::<char>().prop_map(|character| {
            if matches!(character, '*' | '?' | '\0') || text::deceives(character) {
                'a'
            } else {
                character
            }
        }),
    ]
}

/// A name of at most `most` bytes: an upper-case letter, a double quote, a dot, a space, a
/// lower-case letter, a character past ASCII, `${` and `wild`, then drawn characters while they
/// fit; and where `filled` says, `x` after them until it is `most` bytes.
fn hazardous(most: usize, wild: &'static str, filled: bool) -> impl Strategy<Value = String> {
    let first = prop::sample::select(vec!['A', 'M', 'Q', 'Z']);
    let past = prop::sample::select(vec!['\u{e9}', '\u{df}', '\u{4e2d}', '\u{1f642}']);
    let drawn = prop::collection::vec(character(), 0..=most);
    (first, past, drawn).prop_map(move |(first, past, drawn)| {
        let mut name = format!("{first}\". e{past}${{{wild}");
        for character in drawn {
            if name.len() + character.len_utf8() > most {
                break;
            }
            name.push(character);
        }
        while filled && name.len() < most {
            name.push('x');
        }
        name
    })
}

/// A keyword of SQL, each letter upper-cased where its bit of a drawn mask is set.
fn keyword() -> impl Strategy<Value = String> {
    (prop::sample::select(KEYWORDS.to_vec()), any::<usize>()).prop_map(|(word, mask)| {
        word.chars()
            .enumerate()
            .map(|(place, letter)| {
                if mask & (1 << place) == 0 {
                    letter
                } else {
                    letter.to_ascii_uppercase()
                }
            })
            .collect()
    })
}

/// A name of one byte: a quote of each kind, a dot, a space, `%`, `:`, or a letter of either case.
fn one_byte() -> impl Strategy<Value = String> {
    prop::sample::select(vec!['"', '\'', '.', ' ', '%', ':', 'a', 'Z']).prop_map(String::from)
}

/// The names of a case, as this module says each is drawn; distinct wherever two meet, by their
/// lengths and what they hold.
fn names() -> impl Strategy<Value = Names> {
    (
        hazardous(40, "", false),
        hazardous(63, "*?", true),
        keyword(),
        hazardous(30, "", false),
        one_byte(),
        hazardous(63, "", true),
        keyword(),
    )
        .prop_map(
            |(schema, keyed, cursored, key, part, cursor, column)| Names {
                schema,
                keyed,
                cursored,
                key,
                part,
                cursor,
                column,
            },
        )
}

/// What the property makes its tables in: its database, a superuser's client of it, and a host
/// running the source and the destination in its process.
struct Named {
    database: Database,
    admin: Client,
    host: Host,
}

/// The texts of `column` of `batches`, in order.
fn texts(batches: &[&RecordBatch], column: &str) -> Result<Vec<String>, TestCaseError> {
    let mut texts = Vec::new();
    for batch in batches {
        let Some(array) = batch.column_by_name(column) else {
            return Err(TestCaseError::fail(format!(
                "no column {column:?} in a batch"
            )));
        };
        let array = array.as_string::<i32>();
        texts.extend((0..array.len()).map(|row| array.value(row).to_owned()));
    }
    Ok(texts)
}

/// The rows of [`KEYED`] or [`CURSORED`] from the `first` to the `last`, by the texts of their
/// other column.
fn rows(first: usize, last: usize) -> Vec<String> {
    (first..=last).map(|row| format!("r{row}")).collect()
}

impl Named {
    /// Makes `names`' schema, the role's, and its two tables, each the role's, holding
    /// [`KEYED`] and [`CURSORED`]; and [`LANDED`] anew, the role's: each dropped first where a
    /// case before left it.
    async fn made(&self, names: &Names) -> Result<(), TestCaseError> {
        let Names {
            schema,
            keyed,
            cursored,
            key,
            part,
            cursor,
            column,
        } = names;
        let role = quoted(&self.database.user);
        let (keyed, cursored) = (qualified(schema, keyed), qualified(schema, cursored));
        let [schema, key, part, cursor, column] =
            [schema, key, part, cursor, column].map(|name| quoted(name));
        let keyed_rows: Vec<String> = KEYED
            .iter()
            .map(|(lead, second, named)| format!("({lead}, '{second}', '{named}')"))
            .collect();
        let cursored_rows: Vec<String> = CURSORED
            .iter()
            .map(|(lead, value, named)| format!("({lead}, {value}, '{named}')"))
            .collect();
        let sql = format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE; DROP SCHEMA IF EXISTS {LANDED} CASCADE; \
             CREATE SCHEMA {LANDED} AUTHORIZATION {role}; \
             CREATE SCHEMA {schema} AUTHORIZATION {role}; \
             CREATE TABLE {keyed} ({key} integer, {part} text, {column} text, \
                 PRIMARY KEY ({key}, {part})); \
             CREATE TABLE {cursored} ({key} integer PRIMARY KEY, {cursor} integer, \
                 {column} text); \
             INSERT INTO {keyed} VALUES {}; \
             INSERT INTO {cursored} VALUES {}; \
             ALTER TABLE {keyed} OWNER TO {role}; \
             ALTER TABLE {cursored} OWNER TO {role}",
            keyed_rows.join(", "),
            cursored_rows.join(", ")
        );
        executed(&self.admin, &self.database, &sql).await
    }

    /// Drops `names`' schema and [`LANDED`].
    async fn cleared(&self, names: &Names) -> Result<(), TestCaseError> {
        let sql = format!(
            "DROP SCHEMA {} CASCADE; DROP SCHEMA {LANDED} CASCADE",
            quoted(&names.schema)
        );
        executed(&self.admin, &self.database, &sql).await
    }

    /// The settings of a source of `names`: it reads their schema alone, in batches of two rows,
    /// the table of the cursor by its cursor column and its other column as its text.
    fn settings(names: &Names) -> Value {
        let mut table = Map::new();
        table.insert(
            names.cursored.clone(),
            json!({ "cursor": names.cursor, "as_text": [names.column] }),
        );
        let mut tables = Map::new();
        tables.insert(names.schema.clone(), Value::Object(table));
        json!({ "schemas": [names.schema], "batch_rows": 2, "tables": tables })
    }

    /// `settings` as a host reads a connector's configuration: each `${` of a text value written
    /// `$${`, which the host reads back as `${`, where it reads `${` as the start of a secret
    /// reference; the keys of an object, which the host does not read so, as they are.
    fn hosted(settings: Value) -> Value {
        match settings {
            Value::String(text) => Value::String(text.replace("${", "$${")),
            Value::Array(items) => Value::Array(items.into_iter().map(Self::hosted).collect()),
            Value::Object(fields) => Value::Object(
                fields
                    .into_iter()
                    .map(|(key, value)| (key, Self::hosted(value)))
                    .collect(),
            ),
            other => other,
        }
    }

    /// What a read by `source` of the partition `id` of `names`' table `table` sent from `cursor`,
    /// which ended well, and the texts of its other column, in order.
    async fn read(
        source: &dyn Source,
        names: &Names,
        table: &str,
        id: &str,
        cursor: Option<Value>,
    ) -> Result<(Drained, Vec<String>), TestCaseError> {
        let cursor = cursor.map(|cursor| Cursor::encode(1, &cursor).expect("a cursor"));
        let partition = Partition::new(PartitionId::parse(id).expect("a partition id"));
        let request = ReadRequest::new(stream(&names.schema, table), partition, cursor);
        let drained = Drain::new(request).run(source).await;
        if let Err(error) = &drained.ended {
            return Err(TestCaseError::fail(format!("a read of {id}: {error}")));
        }
        arrow_and_checkpoints(&drained);
        let emitted = drained.emitted::<Value>(1);
        let batches: Vec<&RecordBatch> = emitted.batches().collect();
        let texts = texts(&batches, &names.column)?;
        Ok((drained, texts))
    }

    /// Holds what the source discovers of `names`' tables to them: each stream named by its
    /// schema and its table, in their bytes' order, its columns and its key named as made, and
    /// the table of the cursor read incrementally too.
    fn discovered(names: &Names, catalog: &Catalog) -> Result<(), TestCaseError> {
        let mut tables = [names.keyed.as_str(), names.cursored.as_str()];
        tables.sort_unstable();
        let found: Vec<(Option<&str>, &str)> = catalog
            .iter()
            .map(|spec| (spec.name().namespace(), spec.name().name()))
            .collect();
        let made: Vec<(Option<&str>, &str)> = tables
            .iter()
            .map(|table| (Some(names.schema.as_str()), *table))
            .collect();
        prop_assert_eq!(found, made, "the streams");
        let columns = [
            (
                &names.keyed,
                vec![&names.key, &names.part, &names.column],
                2,
            ),
            (
                &names.cursored,
                vec![&names.key, &names.cursor, &names.column],
                1,
            ),
        ];
        for (table, made, keyed) in columns {
            let spec = catalog
                .get(&stream(&names.schema, table))
                .ok_or_else(|| TestCaseError::fail(format!("no stream of {table:?}")))?;
            let fields: Vec<&str> = spec
                .schema()
                .map(|schema| schema.fields().iter().map(Field::name).collect())
                .unwrap_or_default();
            let made: Vec<&str> = made.iter().map(|name| name.as_str()).collect();
            prop_assert_eq!(&fields, &made, "the columns of {:?}", table);
            let key: Vec<ColumnPath> = made[..keyed]
                .iter()
                .map(|name| ColumnPath::from(*name))
                .collect();
            prop_assert_eq!(
                spec.primary_key(),
                Some(key.as_slice()),
                "the key of {:?}",
                table
            );
        }
        let cursored = catalog.get(&stream(&names.schema, &names.cursored));
        let modes = cursored.map(|spec| spec.read_modes().to_vec());
        prop_assert_eq!(modes, Some(vec![ReadMode::Full, ReadMode::Incremental]));
        Ok(())
    }

    /// Reads `names`' table read by its key: whole, past the key of its first checkpoint, and in
    /// the two ranges a plan from a state naming the first of them names, each holding the rows
    /// it should.
    async fn by_key(&self, source: &dyn Source, names: &Names) -> Result<(), TestCaseError> {
        let table = names.keyed.as_str();
        let ids = planned_ids(source, &names.schema, table).await;
        let [whole] = ids.as_slice() else {
            return Err(TestCaseError::fail(format!(
                "one partition of {table:?}: {ids:?}"
            )));
        };
        let (drained, read) = Self::read(source, names, table, whole, None).await?;
        prop_assert_eq!(&read, &rows(1, 5), "a whole read");
        let emitted = keyed(&drained);
        let first = emitted
            .checkpoints
            .first()
            .ok_or_else(|| TestCaseError::fail("no checkpoint of a whole read"))?;
        let past: &PastKey = &first.cursor;
        prop_assert_eq!(
            &past.key,
            &vec!["1".to_owned(), "b".to_owned()],
            "the first checkpoint"
        );
        let cursor = json!({ "key": past.key });
        let (_, rest) = Self::read(source, names, table, whole, Some(cursor)).await?;
        prop_assert_eq!(&rest, &rows(3, 5), "a read past {:?}", past.key);
        let tag = whole
            .strip_prefix("whole:")
            .ok_or_else(|| TestCaseError::fail(format!("{whole} names the whole of no key")))?;
        let (below, above) = (format!("r:{tag}::2"), format!("r:{tag}:2:"));
        let state = StreamState {
            partitions: BTreeMap::from([(
                PartitionId::parse(&below).expect("an id"),
                PartitionState::Done,
            )]),
            ..StreamState::default()
        };
        let plan = source
            .plan(&stream(&names.schema, table), &state)
            .await
            .map_err(|error| TestCaseError::fail(format!("a plan from state: {error}")))?;
        let mut planned: Vec<String> = plan
            .partitions
            .iter()
            .map(|partition| partition.id().as_str().to_owned())
            .collect();
        planned.sort_unstable();
        let mut ranges = vec![below.clone(), above.clone()];
        ranges.sort_unstable();
        prop_assert_eq!(&planned, &ranges, "a plan from state");
        let (_, low) = Self::read(source, names, table, &below, None).await?;
        prop_assert_eq!(&low, &rows(1, 2), "the range {}", below);
        let (_, high) = Self::read(source, names, table, &above, None).await?;
        prop_assert_eq!(&high, &rows(3, 5), "the range {}", above);
        Ok(())
    }

    /// Reads `names`' table read by its cursor column from its start, which ends at a checkpoint
    /// at its last value, and past the value of its first run.
    async fn by_cursor(&self, source: &dyn Source, names: &Names) -> Result<(), TestCaseError> {
        let table = names.cursored.as_str();
        let ids = planned_ids(source, &names.schema, table).await;
        let [id] = ids.as_slice() else {
            return Err(TestCaseError::fail(format!(
                "one partition of {table:?}: {ids:?}"
            )));
        };
        let (drained, read) = Self::read(source, names, table, id, None).await?;
        prop_assert_eq!(&read, &rows(1, 5), "a read by the cursor column");
        let emitted = drained.emitted::<Value>(1);
        let last = emitted
            .checkpoints
            .last()
            .map(|checkpoint| &checkpoint.cursor);
        let at_last = json!({ "value": "30" });
        prop_assert_eq!(
            last,
            Some(&at_last),
            "the end of a read by the cursor column"
        );
        let past = Some(json!({ "value": "10" }));
        let (_, rest) = Self::read(source, names, table, id, past).await?;
        prop_assert_eq!(&rest, &rows(3, 5), "a read past 10");
        Ok(())
    }

    /// Runs a pipeline of a source of `names`, its settings as a host reads them, and the
    /// destination into [`LANDED`], the table of the cursor appended and the table of the key
    /// merged by it, and holds each table it lands to the source's: its columns, past the engine's
    /// own, named as the source's, and its rows those the source's holds.
    async fn landed(&self, names: &Names) -> Result<(), TestCaseError> {
        let settings = Self::hosted(Self::settings(names));
        let source = Side::new(Connector::new(ID)).config(configured(&self.database, settings));
        let mut landing = config(&self.database);
        landing["schema"] = json!(LANDED);
        let destination = Side::new(Connector::new(ID)).config(landing);
        let pipeline = Pipeline::builder("names", source, destination)
            .stream(
                Stream::new(format!("{}.{}", names.schema, names.cursored))
                    .write(WriteMode::Append),
            )
            .stream(
                Stream::new(format!("{}.{}", names.schema, names.keyed))
                    .write(WriteMode::merge([&names.key, &names.part])),
            );
        let outcome = run(&self.host, pipeline).await;
        if outcome.status() != RunStatus::Succeeded {
            return Err(TestCaseError::fail(format!(
                "the load: {:?}",
                outcome.error
            )));
        }
        self.held_landed(names).await
    }

    /// The text of the first column of each row `sql`, given `parameters`, answers in the
    /// superuser's client.
    async fn texts_of(
        &self,
        sql: &str,
        parameters: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<String>, TestCaseError> {
        let rows = self.admin.query(sql, parameters).await;
        let rows = rows.map_err(|error| TestCaseError::fail(self.database.said(&error)))?;
        Ok(rows.iter().map(|row| row.get(0)).collect())
    }

    /// Holds each table the destination landed in [`LANDED`] to the table of `names` it was read
    /// from: its columns, past the engine's own, named as the source's, and its rows those the
    /// source's holds.
    async fn held_landed(&self, names: &Names) -> Result<(), TestCaseError> {
        let tables = self
            .admin
            .query(
                "SELECT c.oid, c.relname FROM pg_catalog.pg_class c \
                 JOIN pg_catalog.pg_namespace s ON s.oid = c.relnamespace \
                 WHERE s.nspname = $1 AND c.relkind = 'r' AND left(c.relname, 6) <> '_nurt_'",
                &[&LANDED],
            )
            .await
            .map_err(|error| TestCaseError::fail(self.database.said(&error)))?;
        prop_assert_eq!(tables.len(), 2, "the tables landed");
        let sources = [
            (&names.keyed, [&names.key, &names.part, &names.column]),
            (&names.cursored, [&names.key, &names.cursor, &names.column]),
        ];
        for table in tables {
            let (oid, landed): (u32, String) = (table.get(0), table.get(1));
            let columns = self
                .texts_of(
                    "SELECT attname::text FROM pg_catalog.pg_attribute \
                     WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped \
                         AND left(attname, 6) <> '_nurt_' \
                     ORDER BY attnum",
                    &[&oid],
                )
                .await?;
            let Some((made, made_columns)) = sources.iter().find(|(_, made)| {
                let mut made: Vec<&str> = made.iter().map(|name| name.as_str()).collect();
                let mut landed: Vec<&str> = columns.iter().map(String::as_str).collect();
                made.sort_unstable();
                landed.sort_unstable();
                made == landed
            }) else {
                return Err(TestCaseError::fail(format!(
                    "{landed:?} landed columns {columns:?}, of no table made"
                )));
            };
            let selected: Vec<String> = made_columns.iter().map(|name| quoted(name)).collect();
            let row = format!("format('%s', ROW({}))", selected.join(", "));
            let original = format!(
                "SELECT {row} FROM {} ORDER BY 1",
                qualified(&names.schema, made)
            );
            let copied = format!(
                "SELECT {row} FROM {} ORDER BY 1",
                qualified(LANDED, &landed)
            );
            let (original, copied) = (
                self.texts_of(&original, &[]).await?,
                self.texts_of(&copied, &[]).await?,
            );
            prop_assert_eq!(copied, original, "the rows of {:?}", made);
        }
        Ok(())
    }

    /// Makes `names`' tables, reads them with a source connected to them, lands them, and clears
    /// them.
    async fn check(&self, names: &Names) -> Result<(), TestCaseError> {
        self.made(names).await?;
        let checked = async {
            let source = connect(configured(&self.database, Self::settings(names)))
                .await
                .map_err(|error| TestCaseError::fail(format!("connecting: {error}")))?;
            let catalog = source
                .discover()
                .await
                .map_err(|error| TestCaseError::fail(format!("discovering: {error}")))?;
            Self::discovered(names, &catalog)?;
            self.by_key(&*source, names).await?;
            self.by_cursor(&*source, names).await?;
            drop(source);
            self.landed(names).await
        }
        .await;
        self.cleared(names).await?;
        checked
    }
}

/// Names drawn of a schema, its tables and their columns are read and landed as made, through
/// every statement the source builds, as this module says.
#[test]
fn drawn_names_are_read_and_landed_through_every_statement() {
    let runtime = runtime();
    let Some(postgres) = runtime.block_on(Postgres::shared()) else {
        return;
    };
    let named = runtime.block_on(async {
        let database = postgres.database().await;
        let admin = database.admin().await;
        let host = Host::new()
            .source::<PostgresSource>()
            .destination::<PostgresDestination>();
        Named {
            database,
            admin,
            host,
        }
    });
    property(CASES, &names(), |names| {
        runtime.block_on(named.check(&names))
    });
}
