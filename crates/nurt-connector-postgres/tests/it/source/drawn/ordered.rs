//! The order a read by a cursor column reads in, held to Postgres's own: the rows a read sends,
//! the checkpoints it sends between them, and the reads resumed from each checkpoint, each held to
//! what the type's own operators, `<` and `=`, of its schema and under its collation, say of the
//! table's values and the checkpoints' texts.
//!
//! Each case draws a number of rows a batch holds, `batch_rows`, and a multiset of values of each
//! cursor type whose equal values print apart, or which its type holds equal where their texts
//! differ: `numeric`'s `1.0` and `1.00`, `citext`'s `aB` and `Ab`, the strings a nondeterministic
//! collation holds equal, and one instant written in several zones. Every multiset holds a run of
//! one value, by the type's equality, of distinct texts, longer than two batches, so a batch lies
//! within it, beside drawn values of a few, which share values by chance; it fills a table of
//! each, keyed by `n` in a drawn order, reads it from its start, and again past each checkpoint
//! that read sent. It holds that:
//!
//! - each read sends exactly the rows whose value is past the value it resumes from, each once,
//!   so the rows before a checkpoint and those a read resumed from it sends are the table, each
//!   once;
//! - each read sends its rows in the type's order and then the key's;
//! - the checkpoints of each read rise by the type's `>`;
//! - no checkpoint splits a run of one value: it comes after the last row of its value, at that
//!   value, and every row after it is past it;
//! - a read that sends a row ends at a checkpoint.
//!
//! A case costs some twenty reads, and the property draws fewer cases at night ([`MOST`]).
//!
//! The resumed reads are written here, as the source's own tests of a cursor write them: a driver
//! that resumes any source at each of its checkpoints and holds the union of its reads is the
//! SDK's to give, in `nurt_connector::testing`, which does not give it yet.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use connectors_testkit::{Database, Postgres};
use nurt_connector::testing::{Drain, PartitionEnd};
use nurt_connector::{Cursor, Partition, PartitionId, ReadRequest, Source};
use proptest::prelude::*;
use serde::Deserialize;
use serde_json::json;
use tokio_postgres::Client;

use super::{capped, executed, literal, property, runtime};
use crate::source::{arrow_and_checkpoints, connected, numbers, planned_ids, stream};

/// Cases the property draws where `PROPTEST_CASES` names no other number.
const CASES: u32 = 16;

/// The most cases the property draws, below the server cases the night gives the package's
/// properties: 8,000 multisets, two thousand of each cursor type, read from their start and past
/// every checkpoint.
///
/// A case reads each of its four tables from its start and again past every checkpoint, some
/// twenty reads, each a transaction with the table's lock and its catalog read, and cost 0.18 s
/// on CI's runner beside the night's other properties: 4,000 cases took 12 minutes, which, beside
/// the source's other drawn properties, held the differential test of the destination a fifth
/// past its own night's time.
const MOST: u32 = 2_000;

/// Why the property draws no more than [`MOST`] cases.
const HELD: &str = "each case reads its four tables from their start and past every checkpoint, \
    some twenty reads, so 2,000 cases keep the night's server pass to the differential test's own \
    time";

/// The schema of the tables the property reads, the source's only one.
const SCHEMA: &str = "ordered";

/// The rows a batch holds, of each source the property reads with.
const BATCHES: [usize; 3] = [1, 2, 3];

/// A cursor type and the table of a column `c` of it: the table's name, the type, the schema of
/// the operators that compare it, whether `as_text` lists the column, how a value of it is drawn
/// as SQL, and how a run of so many values of it, equal by its type and apart in their texts, is.
struct Ordered {
    table: &'static str,
    declared: &'static str,
    operators: &'static str,
    texted: bool,
    value: fn() -> BoxedStrategy<String>,
    run: fn(usize) -> BoxedStrategy<Vec<String>>,
}

/// Each cursor type the property orders: `numeric`, `citext`, text of a nondeterministic
/// collation, and `timestamptz`, which `as_text` lists, so a read takes its infinities.
const ORDERED: [Ordered; 4] = [
    Ordered {
        table: "t_numeric",
        declared: "numeric",
        operators: "pg_catalog",
        texted: false,
        value: numerics,
        run: number_run,
    },
    Ordered {
        table: "t_citext",
        declared: "ordered.citext",
        operators: SCHEMA,
        texted: false,
        value: words,
        run: word_run,
    },
    Ordered {
        table: "t_loose",
        declared: "text COLLATE ordered.loose",
        operators: "pg_catalog",
        texted: false,
        value: tags,
        run: tag_run,
    },
    Ordered {
        table: "t_tstz",
        declared: "timestamp with time zone",
        operators: "pg_catalog",
        texted: true,
        value: instants,
        run: instant_run,
    },
];

/// The numbers a `numeric` is drawn of, each written with zeros after its digits or not.
const NUMBERS: [&str; 5] = ["-1", "0", "0.5", "1", "2"];

/// The offsets one instant is written at: as many as the longest run, each apart.
const OFFSETS: [(&str, i64); 7] = [
    ("+00", 0),
    ("+01", 60),
    ("-05", -300),
    ("+05:30", 330),
    ("-03:30", -210),
    ("+02", 120),
    ("-01", -60),
];

/// `number` with `zeros` zeros after its last digit, past a point it takes where it has none.
fn zeroed(number: &str, zeros: usize) -> String {
    if zeros == 0 {
        return number.to_owned();
    }
    let point = if number.contains('.') { "" } else { "." };
    format!("{number}{point}{}", "0".repeat(zeros))
}

/// A number of [`NUMBERS`] written with up to two zeros after its digits, or a special value.
fn numerics() -> BoxedStrategy<String> {
    let written = (prop::sample::select(NUMBERS.to_vec()), 0_usize..=2)
        .prop_map(|(number, zeros)| literal(&zeroed(number, zeros)));
    let special = prop::sample::select(vec!["NaN", "Infinity", "-Infinity"]).prop_map(literal);
    prop_oneof![6 => written, 1 => special].boxed()
}

/// `length` writings of one number of [`NUMBERS`], each with as many zeros after its digits as
/// its place: one value whose texts differ.
fn number_run(length: usize) -> BoxedStrategy<Vec<String>> {
    prop::sample::select(NUMBERS.to_vec())
        .prop_map(move |number| {
            (0..length)
                .map(|zeros| literal(&zeroed(number, zeros)))
                .collect()
        })
        .boxed()
}

/// `letters`, each upper-cased where its bit of `mask` is set.
fn cased(letters: &[char], mask: usize) -> String {
    letters
        .iter()
        .enumerate()
        .map(|(place, letter)| {
            if mask & (1 << place) == 0 {
                *letter
            } else {
                letter.to_ascii_uppercase()
            }
        })
        .collect()
}

/// Letters of `a` and `b`, so drawn words often share a value.
fn letters(length: impl Into<prop::collection::SizeRange>) -> impl Strategy<Value = Vec<char>> {
    prop::collection::vec(prop::sample::select(vec!['a', 'b']), length)
}

/// A word of one or two letters, each of either case.
fn words() -> BoxedStrategy<String> {
    (letters(1..=2), any::<usize>())
        .prop_map(|(letters, mask)| literal(&cased(&letters, mask)))
        .boxed()
}

/// `length` writings of one word of three letters, each in another mix of cases, of the eight it
/// has: one value of `citext`, and of a collation that tells no case apart.
fn word_run(length: usize) -> BoxedStrategy<Vec<String>> {
    letters(3)
        .prop_map(move |letters| {
            (0..length)
                .map(|mask| literal(&cased(&letters, mask)))
                .collect()
        })
        .boxed()
}

/// A word, as [`words`] draws one, and a number after it or none, `9` or `10`, which the
/// nondeterministic collation orders as numbers.
fn tags() -> BoxedStrategy<String> {
    let number = prop::sample::select(vec!["", "9", "10"]);
    (letters(1..=2), any::<usize>(), number)
        .prop_map(|(letters, mask, number)| literal(&format!("{}{number}", cased(&letters, mask))))
        .boxed()
}

/// `length` writings of one tag, of a word of three letters in another mix of cases and one
/// number.
fn tag_run(length: usize) -> BoxedStrategy<Vec<String>> {
    (letters(3), prop::sample::select(vec!["", "9", "10"]))
        .prop_map(move |(letters, number)| {
            (0..length)
                .map(|mask| literal(&format!("{}{number}", cased(&letters, mask))))
                .collect()
        })
        .boxed()
}

/// The instant at `minutes` past midnight in `UTC` on 2026-12-08, written at `offset`, its
/// minutes east of `UTC`: the same instant, whatever the offset, within the day for every one of
/// [`OFFSETS`].
fn at(minutes: i64, (offset, east): (&str, i64)) -> String {
    let local = minutes + east;
    let text = format!("2026-12-08 {:02}:{:02}:00{offset}", local / 60, local % 60);
    literal(&text)
}

/// One of a few instants of the morning, from 06:00 to 09:30 in `UTC` on the half hour, written
/// at an offset of [`OFFSETS`], or an infinity.
fn instants() -> BoxedStrategy<String> {
    let instant = (0_i64..8, prop::sample::select(OFFSETS.to_vec()))
        .prop_map(|(half_hours, offset)| at(360 + 30 * half_hours, offset));
    let infinite = prop::sample::select(vec!["infinity", "-infinity"]).prop_map(literal);
    prop_oneof![6 => instant, 1 => infinite].boxed()
}

/// One instant written at the first `length` of [`OFFSETS`], each apart.
fn instant_run(length: usize) -> BoxedStrategy<Vec<String>> {
    (0_i64..8)
        .prop_map(move |half_hours| {
            OFFSETS[..length]
                .iter()
                .map(|offset| at(360 + 30 * half_hours, *offset))
                .collect()
        })
        .boxed()
}

/// A case: the rows a batch holds, and the SQL of the cursor value of each row of each table of
/// [`ORDERED`], in its order, in the order of the rows' keys from 1.
#[derive(Debug)]
struct Case {
    batch_rows: usize,
    values: Vec<Vec<String>>,
}

/// A case: a number of [`BATCHES`], and for each cursor type up to four drawn values and a run of
/// one value of distinct texts, two batches and a row long, in a drawn order.
fn case() -> impl Strategy<Value = Case> {
    prop::sample::select(BATCHES.to_vec())
        .prop_flat_map(|batch_rows| {
            let length = 2 * batch_rows + 1;
            let tables: Vec<BoxedStrategy<Vec<String>>> = ORDERED
                .iter()
                .map(|ordered| {
                    (
                        prop::collection::vec((ordered.value)(), 0..=4),
                        (ordered.run)(length),
                    )
                        .prop_flat_map(|(mut values, run)| {
                            values.extend(run);
                            Just(values).prop_shuffle()
                        })
                        .boxed()
                })
                .collect();
            (Just(batch_rows), tables)
        })
        .prop_map(|(batch_rows, values)| Case { batch_rows, values })
}

/// Where a read by a cursor column checkpoints: past the text of a value.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Past {
    value: String,
}

/// What a read by the cursor column sent, which ended well: the value it resumed past, if any,
/// the `n` of each row, in order, and each checkpoint, by how many of those rows came before it,
/// and its value's text.
#[derive(Debug)]
struct Read {
    past: Option<String>,
    rows: Vec<i64>,
    checkpoints: Vec<(usize, String)>,
}

/// How Postgres orders the values of a case of a table: for each two of its rows, by `n`, and of
/// the checkpoints its reads sent, each by its place from 1 among their texts, negated, whether
/// the first is less than the second by the type's `<`, and whether they are equal by its `=`.
struct Order(BTreeMap<(i64, i64), (bool, bool)>);

impl Order {
    fn less(&self, first: i64, second: i64) -> bool {
        self.0[&(first, second)].0
    }

    fn equal(&self, first: i64, second: i64) -> bool {
        self.0[&(first, second)].1
    }
}

/// What the property reads: its database, a superuser's client of it, a source reading in
/// batches of each of [`BATCHES`], by its rows, and the partition of each table of [`ORDERED`].
struct Tables {
    database: Database,
    admin: Client,
    sources: BTreeMap<usize, Box<dyn Source>>,
    partitions: Vec<String>,
}

/// Makes [`SCHEMA`], the role's, `citext` and the nondeterministic collation in it, and a table of
/// each of [`ORDERED`], each the role's; connects a source reading in batches of each of
/// [`BATCHES`], each table by its cursor column; and plans each table.
async fn made(postgres: &Postgres) -> Tables {
    let database = postgres.database().await;
    database.schema(SCHEMA).await;
    let mut sql = format!(
        "CREATE EXTENSION citext SCHEMA {SCHEMA}; \
         CREATE COLLATION {SCHEMA}.loose \
             (provider = icu, locale = 'und-u-kn-ks-level2', deterministic = false)"
    );
    let mut tables = serde_json::Map::new();
    for ordered in &ORDERED {
        let (table, declared) = (ordered.table, ordered.declared);
        write!(
            sql,
            "; CREATE TABLE {SCHEMA}.{table} (n bigint PRIMARY KEY, c {declared} NOT NULL); \
             ALTER TABLE {SCHEMA}.{table} OWNER TO \"{}\"",
            database.user
        )
        .expect("writing to a string");
        let settings = if ordered.texted {
            json!({"cursor": "c", "as_text": ["c"]})
        } else {
            json!({"cursor": "c"})
        };
        tables.insert(table.to_owned(), settings);
    }
    database.execute(&sql).await;
    let mut sources = BTreeMap::new();
    for batch_rows in BATCHES {
        let settings = json!({
            "schemas": [SCHEMA],
            "batch_rows": batch_rows,
            "tables": { SCHEMA: tables.clone() },
        });
        sources.insert(batch_rows, connected(&database, settings).await);
    }
    let mut partitions = Vec::new();
    for ordered in &ORDERED {
        let ids = planned_ids(&*sources[&BATCHES[0]], SCHEMA, ordered.table).await;
        let [id] = ids.as_slice() else {
            panic!("one partition of {}: {ids:?}", ordered.table);
        };
        partitions.push(id.clone());
    }
    let admin = database.admin().await;
    Tables {
        database,
        admin,
        sources,
        partitions,
    }
}

/// Holds the rows `read` sent to `order`, how Postgres orders the rows of its table, `all`, and
/// the checkpoints' texts, `named`, by their places: exactly those past the value it resumed from,
/// each once, in the type's order and then the key's.
fn sent_in_order(
    order: &Order,
    all: &[i64],
    named: &BTreeMap<String, i64>,
    read: &Read,
) -> Result<(), TestCaseError> {
    let past = read.past.as_ref().map(|value| named[value]);
    let mut expected: Vec<i64> = all
        .iter()
        .copied()
        .filter(|&row| past.is_none_or(|past| order.less(past, row)))
        .collect();
    expected.sort_unstable();
    let mut sent = read.rows.clone();
    sent.sort_unstable();
    prop_assert_eq!(&sent, &expected, "the rows of {:?}", read);
    for pair in read.rows.windows(2) {
        let (first, second) = (pair[0], pair[1]);
        prop_assert!(
            !order.less(second, first),
            "{} before {} in {:?}",
            first,
            second,
            read
        );
        if order.equal(first, second) {
            prop_assert!(
                first < second,
                "{} before {} of one value in {:?}",
                first,
                second,
                read
            );
        }
    }
    Ok(())
}

/// Holds the checkpoints `read` sent to `order`, as [`sent_in_order`] has it: they rise, each
/// comes after a row of its value, every row after it is past it, and the read ends at one where
/// it sent a row.
fn checkpointed(
    order: &Order,
    named: &BTreeMap<String, i64>,
    read: &Read,
) -> Result<(), TestCaseError> {
    for pair in read.checkpoints.windows(2) {
        let (first, second) = (named[&pair[0].1], named[&pair[1].1]);
        prop_assert!(
            order.less(first, second),
            "checkpoints that do not rise in {:?}",
            read
        );
    }
    for (before, value) in &read.checkpoints {
        let checkpoint = named[value];
        prop_assert!(*before > 0, "a checkpoint before any row in {:?}", read);
        let last = read.rows[before - 1];
        prop_assert!(
            order.equal(last, checkpoint),
            "a checkpoint at {:?} after {}, of another value, in {:?}",
            value,
            last,
            read
        );
        for &row in &read.rows[*before..] {
            prop_assert!(
                order.less(checkpoint, row),
                "{} after the checkpoint at {:?}, not past it, in {:?}",
                row,
                value,
                read
            );
        }
    }
    if !read.rows.is_empty() {
        let ended = read.checkpoints.last().map(|(before, _)| *before);
        prop_assert_eq!(ended, Some(read.rows.len()), "the end of {:?}", read);
    }
    Ok(())
}

/// Holds `reads` of a table, the first from its start and each other past a checkpoint the first
/// sent, to `order`, as [`sent_in_order`] and [`checkpointed`] hold each; and holds the rows the
/// first sent before each checkpoint, with those of the read past it, to the table's, each once.
fn held(
    order: &Order,
    all: &[i64],
    named: &BTreeMap<String, i64>,
    reads: &[Read],
) -> Result<(), TestCaseError> {
    for read in reads {
        sent_in_order(order, all, named, read)?;
        checkpointed(order, named, read)?;
    }
    let [full, resumed @ ..] = reads else {
        return Err(TestCaseError::fail("no read"));
    };
    for (read, (before, value)) in resumed.iter().zip(&full.checkpoints) {
        prop_assert_eq!(
            read.past.as_ref(),
            Some(value),
            "the read past each checkpoint"
        );
        let mut union: Vec<i64> = full.rows[..*before].to_vec();
        union.extend(&read.rows);
        union.sort_unstable();
        let mut every = all.to_vec();
        every.sort_unstable();
        prop_assert_eq!(
            union,
            every,
            "the rows before {:?} and the read past it",
            value
        );
    }
    Ok(())
}

impl Tables {
    /// Empties each table of [`ORDERED`] and fills it with `case`'s values.
    async fn fill(&self, case: &Case) -> Result<(), TestCaseError> {
        let tables: Vec<String> = ORDERED
            .iter()
            .map(|ordered| format!("{SCHEMA}.{}", ordered.table))
            .collect();
        let mut sql = format!("TRUNCATE {}", tables.join(", "));
        for (table, values) in tables.iter().zip(&case.values) {
            let rows: Vec<String> = values
                .iter()
                .enumerate()
                .map(|(place, value)| format!("({}, {value})", place + 1))
                .collect();
            write!(
                sql,
                "; INSERT INTO {table} (n, c) VALUES {}",
                rows.join(", ")
            )
            .expect("writing to a string");
        }
        executed(&self.admin, &self.database, &sql).await
    }

    /// What a read by `source` of the table of `ordered`, its partition `partition`, sent from its
    /// start or past the value `past`.
    async fn read(
        source: &dyn Source,
        ordered: &Ordered,
        partition: &str,
        past: Option<&str>,
    ) -> Result<Read, TestCaseError> {
        let cursor =
            past.map(|value| Cursor::encode(1, &json!({ "value": value })).expect("a cursor"));
        let id = PartitionId::parse(partition).expect("a partition id");
        let request = ReadRequest::new(stream(SCHEMA, ordered.table), Partition::new(id), cursor);
        let drained = Drain::new(request).run(source).await;
        if let Err(error) = &drained.ended {
            return Err(TestCaseError::fail(format!(
                "the read of {} past {past:?}: {error}",
                ordered.table
            )));
        }
        arrow_and_checkpoints(&drained);
        let emitted = drained.emitted::<Past>(1);
        let end = emitted.end();
        prop_assert!(
            matches!(end, PartitionEnd::AtCheckpoint | PartitionEnd::Unmoved),
            "a read of {} past {:?} ends at {:?}",
            ordered.table,
            past,
            end
        );
        let checkpoints = emitted
            .checkpoints
            .iter()
            .map(|checkpoint| {
                let before = numbers(emitted.batches().take(checkpoint.after)).len();
                (before, checkpoint.cursor.value.clone())
            })
            .collect();
        Ok(Read {
            past: past.map(ToOwned::to_owned),
            rows: numbers(emitted.batches()),
            checkpoints,
        })
    }

    /// How Postgres orders the rows of the table of `ordered` and the values of `named`, as
    /// [`Order`] says, by the type's own operators.
    async fn order(
        &self,
        ordered: &Ordered,
        named: &BTreeMap<String, i64>,
    ) -> Result<Order, TestCaseError> {
        let mut texts = vec![String::new(); named.len()];
        for (text, place) in named {
            let at = usize::try_from(-place - 1).expect("a place from 1");
            texts[at].clone_from(text);
        }
        let (table, declared, operators) = (ordered.table, ordered.declared, ordered.operators);
        let sql = format!(
            "WITH v (i, x) AS ( \
                 SELECT t.n, t.c FROM {SCHEMA}.{table} t \
                 UNION ALL \
                 SELECT -a.o, a.x::{declared} \
                 FROM unnest($1::text[]) WITH ORDINALITY AS a (x, o)) \
             SELECT a.i, b.i, a.x OPERATOR({operators}.<) b.x, \
                 a.x OPERATOR({operators}.=) b.x \
             FROM v a CROSS JOIN v b"
        );
        let rows = self.admin.query(&sql, &[&texts]).await.map_err(|error| {
            TestCaseError::fail(format!("{sql}: {}", self.database.said(&error)))
        })?;
        let mut order: BTreeMap<(i64, i64), (bool, bool)> = BTreeMap::new();
        for row in rows {
            let pair: (i64, i64) = (row.get(0), row.get(1));
            order.insert(pair, (row.get(2), row.get(3)));
        }
        Ok(Order(order))
    }

    /// Fills the tables with `case`'s values, and holds the reads of each, from its start and past
    /// each checkpoint, to Postgres's order of its values.
    async fn check(&self, case: &Case) -> Result<(), TestCaseError> {
        self.fill(case).await?;
        let source = &*self.sources[&case.batch_rows];
        for ((ordered, partition), values) in ORDERED.iter().zip(&self.partitions).zip(&case.values)
        {
            let full = Self::read(source, ordered, partition, None).await?;
            let mut reads = vec![];
            for (_, value) in &full.checkpoints {
                reads.push(Self::read(source, ordered, partition, Some(value)).await?);
            }
            reads.insert(0, full);
            let mut named = BTreeMap::new();
            let texts: BTreeSet<&String> = reads
                .iter()
                .flat_map(|read| read.checkpoints.iter().map(|(_, value)| value))
                .collect();
            for (place, text) in texts.into_iter().enumerate() {
                let place = i64::try_from(place).expect("a few checkpoints");
                named.insert(text.clone(), -place - 1);
            }
            let order = self.order(ordered, &named).await?;
            let count = i64::try_from(values.len()).expect("a few rows");
            let all: Vec<i64> = (1..=count).collect();
            held(&order, &all, &named, &reads).map_err(|failed| {
                TestCaseError::fail(format!(
                    "{} in batches of {}: {failed}",
                    ordered.table, case.batch_rows
                ))
            })?;
        }
        Ok(())
    }
}

/// A read by a cursor column, from its start and past each checkpoint it sends, reads the table
/// once, in the type's order and then the key's, its checkpoints rising and never within a run of
/// one value, by the type's own equality, as this module says.
#[test]
fn a_read_by_a_cursor_column_reads_in_postgres_s_order_resumed_at_every_checkpoint() {
    let runtime = runtime();
    let Some(postgres) = runtime.block_on(Postgres::shared()) else {
        return;
    };
    let tables = runtime.block_on(made(postgres));
    let cases = capped(CASES, MOST, "the cursor's order", HELD);
    property(cases, &case(), |case| runtime.block_on(tables.check(&case)));
}
