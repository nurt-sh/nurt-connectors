//! The differential test of the dialect: the same commits, staged and committed in the same order
//! through the sessions of the engine's SQLite destination and of this one, leave the same rows
//! and the same tombstones, compared by what each value means.
//!
//! Each case has a table that merges by key and one that merges a change stream, whose deletes
//! remove or mark rows. Their changes are drawn as the engine's own differential of the SQLite
//! destination draws them, their values by `nurt-testkit`, of a type both destinations store.

use std::cell::Cell;
use std::path::Path;
use std::sync::Arc;

use connectors_testkit::{Database, Postgres};
use nurt_connector::arrow_array::{ArrayRef, BinaryArray, Int8Array, Int64Array, RecordBatch};
use nurt_connector::{
    ChangeColumns, ChangeOp, CommitKey, CommitMeta, ConnectContext, ConnectorError,
    DELETED_AT_COLUMN, Deletion, Destination, Field, LogicalType, MergeKey, OP_COLUMN, OpenContext,
    OpenedSession, PipelineId, SEQ_COLUMN, SchemaVersion, SegmentId, SegmentSet, TableChange,
    TablePath, TableRef, TableSchema, UNCHANGED_COLUMN, destination_factory,
};
use nurt_connector_postgres::PostgresDestination;
use nurt_connector_reference::SqliteDestination;
use nurt_testkit::canon::{Canon, float, hex};
use nurt_testkit::drawn::values::value;
use nurt_testkit::drawn::{Encoding, Scalar, Shape, array};
use proptest::prelude::*;
use proptest::test_runner::{Config, TestError, TestRunner};
use rusqlite::types::Value as Stored;
use serde_json::json;

use crate::config;

/// One change: its op, key and region, value and counter, deletion time, the columns it flags
/// unchanged (bit 0 `value`, bit 1 `n`, bit 2 the deletion time) and its sequence.
#[derive(Clone, Debug)]
struct Change {
    op: ChangeOp,
    key: i64,
    region: i64,
    value: Scalar,
    n: Option<i64>,
    at: Option<i64>,
    flags: u8,
    seq: u16,
}

/// A case: the type of both tables' `value` column, whether their key spans the region too,
/// whether the change table's deletes mark rows rather than remove them, and its commits, each of
/// segments of changes.
#[derive(Clone, Debug)]
struct Case {
    shape: Shape,
    regions: bool,
    soft: bool,
    commits: Vec<Vec<Vec<Change>>>,
}

/// The types both destinations store natively, the SQLite destination's, in their plain Arrow
/// encoding, which the engine lowers every other to before a destination sees it.
fn kinds() -> impl Strategy<Value = Shape> {
    use LogicalType as T;
    let kinds = vec![
        T::Bool,
        T::Int8,
        T::Int16,
        T::Int32,
        T::Int64,
        T::Float32,
        T::Float64,
        T::Utf8,
        T::Binary,
    ];
    proptest::sample::select(kinds).prop_map(|logical| Shape {
        logical,
        encoding: Encoding::Plain,
        children: Vec::new(),
    })
}

/// A value of `shape` that both destinations store, or null.
///
/// Text holding NUL is refused by this destination as `text_unstorable`, and a float that is no
/// number or is negative zero by the SQLite destination as `value_unrepresentable`: each a
/// refusal of its own, tested where it is made, and no difference of the dialect.
fn stored(shape: &Shape) -> BoxedStrategy<Scalar> {
    let zero = |float: f64| float == 0.0 && float.is_sign_negative();
    value(shape, true)
        .prop_filter(
            "a value both destinations store",
            move |value| match value {
                Scalar::Utf8(text) => !text.contains('\0'),
                Scalar::Float32(float) => !float.is_nan() && !zero(f64::from(*float)),
                Scalar::Float64(float) => !float.is_nan() && !zero(*float),
                _ => true,
            },
        )
        .boxed()
}

fn change(shape: &Shape) -> impl Strategy<Value = Change> + use<> {
    let op = prop_oneof![
        3 => Just(ChangeOp::Insert),
        3 => Just(ChangeOp::Update),
        2 => Just(ChangeOp::Delete),
        2 => Just(ChangeOp::Truncate),
    ];
    let number = proptest::option::of(0_i64..4);
    let key = (0_i64..4, 0_i64..2);
    // Few sequences: changes sit at a truncate's own, and at a row's.
    (
        op,
        key,
        stored(shape),
        number.clone(),
        number,
        0_u8..8,
        0_u16..24,
    )
        .prop_map(|(op, (key, region), value, n, at, flags, seq)| Change {
            op,
            key,
            region,
            value,
            n,
            at,
            flags,
            seq,
        })
}

/// Two to four commits of changes in one to three segments, as the engine's differential of the
/// SQLite destination draws them: a sequence is one key's change or one truncate, some changes are
/// sent again as they were, and some commits are an earlier commit whole.
///
/// Two changes of one key at one sequence would leave either one to whichever a database meets
/// first, which no destination promises.
fn commits(shape: &Shape) -> impl Strategy<Value = Vec<Vec<Vec<Change>>>> + use<> {
    let segment = proptest::collection::vec((change(shape), any::<Option<u8>>()), 0..7);
    let commit = (
        proptest::collection::vec(segment, 1..=3),
        proptest::option::weighted(0.15, any::<u8>()),
    );
    proptest::collection::vec(commit, 2..=4).prop_map(|drawn| {
        let mut sent: Vec<Change> = Vec::new();
        let mut commits: Vec<Vec<Vec<Change>>> = Vec::new();
        for (segments, replay) in drawn {
            if let Some(replay) = replay.filter(|_| !commits.is_empty()) {
                commits.push(commits[usize::from(replay) % commits.len()].clone());
                continue;
            }
            let commit = segments
                .into_iter()
                .map(|segment| sent_once(segment, &mut sent))
                .collect();
            commits.push(commit);
        }
        commits
    })
}

/// `segment`'s changes, each one `sent` before sent again as it was, or a change whose sequence
/// no change of its key, or for a truncate no truncate, in `sent` has.
fn sent_once(segment: Vec<(Change, Option<u8>)>, sent: &mut Vec<Change>) -> Vec<Change> {
    let subject = |change: &Change| match change.op {
        ChangeOp::Truncate => None,
        _ => Some(change.key),
    };
    let mut changes = Vec::new();
    for (change, again) in segment {
        if let Some(again) = again.filter(|again| again % 4 == 0 && !sent.is_empty()) {
            changes.push(sent[usize::from(again / 4) % sent.len()].clone());
            continue;
        }
        let taken = sent
            .iter()
            .any(|earlier| earlier.seq == change.seq && subject(earlier) == subject(&change));
        if !taken {
            sent.push(change.clone());
            changes.push(change);
        }
    }
    changes
}

fn cases() -> impl Strategy<Value = Case> {
    (kinds(), any::<bool>(), any::<bool>()).prop_flat_map(|(shape, regions, soft)| {
        commits(&shape).prop_map(move |commits| Case {
            shape: shape.clone(),
            regions,
            soft,
            commits,
        })
    })
}

/// The two tables of case `number`: a table that merges by key, and a table that merges a change
/// stream.
fn tables(case: &Case, number: u32) -> [TableRef; 2] {
    let key = |changes: Option<ChangeColumns>| MergeKey {
        columns: if case.regions {
            vec!["id".into(), "region".into()]
        } else {
            vec!["id".into()]
        },
        seq: SEQ_COLUMN.into(),
        root: None,
        changes,
        history: None,
    };
    let table = |name: String, merge: MergeKey| TableRef {
        path: TablePath::new([name.as_str()]).expect("a table path"),
        name: name.into(),
        version: SchemaVersion(1),
        generation: None,
        merge: Some(merge),
    };
    let deletion = if case.soft {
        Deletion::Soft {
            at: DELETED_AT_COLUMN.into(),
        }
    } else {
        Deletion::Hard
    };
    let changes = ChangeColumns {
        op: OP_COLUMN.into(),
        unchanged: Some(UNCHANGED_COLUMN.into()),
        deletion,
    };
    [
        table(format!("merged_{number}"), key(None)),
        table(format!("changes_{number}"), key(Some(changes))),
    ]
}

/// The columns `table` stores: its key and region, the drawn value, a counter and the sequence;
/// and where it merges a change stream whose deletes mark rows, when each was deleted.
fn stored_columns(case: &Case, table: &TableRef) -> Vec<(&'static str, LogicalType)> {
    let mut columns = vec![
        ("id", LogicalType::Int64),
        ("region", LogicalType::Int64),
        ("value", case.shape.logical.clone()),
        ("n", LogicalType::Int64),
        (SEQ_COLUMN, LogicalType::Binary),
    ];
    if changed(table) && case.soft {
        columns.push((DELETED_AT_COLUMN, LogicalType::Int64));
    }
    columns
}

/// Whether `table` merges a change stream.
fn changed(table: &TableRef) -> bool {
    table
        .merge
        .as_ref()
        .is_some_and(|key| key.changes.is_some())
}

/// The schema `table` is created with, its key's columns required.
fn schema(case: &Case, table: &TableRef) -> TableSchema {
    let keyed = |name: &str| name == "id" || (case.regions && name == "region");
    let fields = stored_columns(case, table)
        .into_iter()
        .map(|(name, logical)| Field::new(name, logical, !keyed(name)))
        .collect();
    TableSchema::new(fields).expect("a schema")
}

fn sequence(seq: u16) -> Vec<u8> {
    let mut bytes = vec![0; 16];
    bytes[14..].copy_from_slice(&seq.to_be_bytes());
    bytes
}

/// The columns `table` stores of `changes`, as the engine writes them: the key and region where
/// `keyed` says a change names its key, and the value and counter where `upsert` says it sets
/// them.
fn data(
    case: &Case,
    changes: &[&Change],
    keyed: fn(&Change) -> bool,
    upsert: fn(&Change) -> bool,
) -> Vec<(&'static str, ArrayRef)> {
    let integers = |of: &dyn Fn(&Change) -> Option<i64>| -> ArrayRef {
        Arc::new(changes.iter().map(|c| of(c)).collect::<Int64Array>())
    };
    let values: Vec<&Scalar> = changes
        .iter()
        .map(|c| if upsert(c) { &c.value } else { &Scalar::Null })
        .collect();
    let seqs = BinaryArray::from_iter_values(changes.iter().map(|c| sequence(c.seq)));
    vec![
        ("id", integers(&|c| keyed(c).then_some(c.key))),
        ("region", integers(&|c| keyed(c).then_some(c.region))),
        ("value", array(&case.shape, &values)),
        ("n", integers(&|c| upsert(c).then_some(c.n).flatten())),
        (SEQ_COLUMN, Arc::new(seqs)),
    ]
}

/// `changes` as the engine writes them to `table`: to a table that merges by key, each change
/// but a truncate as a row of its key; to a change table, every change, its deletion time where
/// its deletes mark rows, then its op and the columns it flags unchanged, a bitmap over the
/// batch's fields.
fn written(case: &Case, table: &TableRef, changes: &[Change]) -> RecordBatch {
    let truncate = |c: &Change| c.op == ChangeOp::Truncate;
    if !changed(table) {
        let rows: Vec<&Change> = changes.iter().filter(|c| !truncate(c)).collect();
        let columns = data(case, &rows, |_| true, |_| true);
        return RecordBatch::try_from_iter(columns).expect("a batch");
    }
    let upsert = |c: &Change| matches!(c.op, ChangeOp::Insert | ChangeOp::Update);
    let every: Vec<&Change> = changes.iter().collect();
    let mut columns = data(case, &every, |c| c.op != ChangeOp::Truncate, upsert);
    if case.soft {
        let at = changes.iter().map(|c| c.at).collect::<Int64Array>();
        columns.push((DELETED_AT_COLUMN, Arc::new(at)));
    }
    let ops = Int8Array::from_iter_values(changes.iter().map(|c| c.op.code()));
    columns.push((OP_COLUMN, Arc::new(ops)));
    // Fields 2 and 3 are the value and the counter, 5 the deletion time.
    let flags = changes.iter().map(|c| {
        let at = if case.soft { (c.flags & 4) << 3 } else { 0 };
        let bitmap = ((c.flags & 3) << 2) | at;
        (bitmap != 0 && upsert(c)).then(|| vec![bitmap])
    });
    columns.push((UNCHANGED_COLUMN, Arc::new(flags.collect::<BinaryArray>())));
    RecordBatch::try_from_iter(columns).expect("a batch")
}

/// A destination's session of a case's pipeline, and the key of the commit that landed last.
struct Committing {
    opened: OpenedSession,
    landed: Option<CommitKey>,
}

impl Committing {
    /// A session of `pipeline` that `destination` opens, with `tables` created in it.
    async fn open(
        destination: &dyn Destination,
        pipeline: &str,
        tables: &[(&TableRef, TableSchema)],
    ) -> Result<Self, ConnectorError> {
        let pipeline = PipelineId::parse(pipeline).expect("a pipeline id");
        let mut opened = destination.open(&OpenContext { pipeline }).await?;
        for (table, schema) in tables {
            let create = TableChange::Create {
                table: (*table).clone(),
                schema: schema.clone(),
            };
            opened.session.apply_schema(&create).await?;
        }
        let landed = opened.landed.as_ref().map(|receipt| receipt.key);
        Ok(Self { opened, landed })
    }

    /// Stages each of `staged`'s batches, a table's, in its segment, through a table writer of
    /// the table's own, and commits them all.
    async fn commit(
        &mut self,
        staged: &[(&TableRef, Vec<(SegmentId, RecordBatch)>)],
    ) -> Result<(), ConnectorError> {
        let mut segments = Vec::new();
        for (table, batches) in staged {
            let mut writer = self.opened.session.writer(table).await?;
            for (segment, batch) in batches {
                writer.write(*segment, batch.clone()).await?;
                segments.push(*segment);
            }
            writer.flush().await?;
        }
        let meta = CommitMeta {
            key: CommitKey {
                epoch: self.opened.epoch,
                seq: self.landed.map_or(1, |key| key.seq + 1),
            },
            after: self.landed,
            segments: segments.into_iter().collect(),
            abandoned: SegmentSet::new(),
            state_delta: Vec::new(),
            finish_generations: Vec::new(),
            child_tables: Vec::new(),
            drop_tables: Vec::new(),
        };
        let receipt = self.opened.session.commit(&meta).await?;
        self.landed = Some(receipt.key);
        Ok(())
    }
}

/// What a cell of a column of `logical` that Postgres holds means.
fn postgres_cell(row: &tokio_postgres::Row, index: usize, logical: &LogicalType) -> Canon {
    use LogicalType as T;
    let number = |text: Option<String>| text.map_or(Canon::Null, Canon::Number);
    match logical {
        T::Bool => row
            .get::<_, Option<bool>>(index)
            .map_or(Canon::Null, Canon::Bool),
        // `Int8` and `Int16` are both `smallint`.
        T::Int8 | T::Int16 => number(row.get::<_, Option<i16>>(index).map(|v| v.to_string())),
        T::Int32 => number(row.get::<_, Option<i32>>(index).map(|v| v.to_string())),
        T::Int64 => number(row.get::<_, Option<i64>>(index).map(|v| v.to_string())),
        T::Float32 => number(
            row.get::<_, Option<f32>>(index)
                .map(|v| float(f64::from(v))),
        ),
        T::Float64 => number(row.get::<_, Option<f64>>(index).map(float)),
        T::Utf8 => row
            .get::<_, Option<String>>(index)
            .map_or(Canon::Null, Canon::Text),
        T::Binary => row
            .get::<_, Option<Vec<u8>>>(index)
            .map_or(Canon::Null, |bytes| Canon::Bytes(hex(&bytes))),
        other => panic!("the differential draws no {other}"),
    }
}

/// What a cell of a column of `logical` that SQLite holds means: SQLite keeps a boolean as the
/// integer 0 or 1 and a single-precision float as the double that holds it exactly, its storage
/// classes, which the SQLite destination documents.
fn sqlite_cell(stored: Stored, logical: &LogicalType) -> Canon {
    use LogicalType as T;
    match (stored, logical) {
        (Stored::Null, _) => Canon::Null,
        (Stored::Integer(0), T::Bool) => Canon::Bool(false),
        (Stored::Integer(1), T::Bool) => Canon::Bool(true),
        (Stored::Integer(value), T::Int8 | T::Int16 | T::Int32 | T::Int64) => {
            Canon::Number(value.to_string())
        }
        (Stored::Real(value), T::Float32 | T::Float64) => Canon::Number(float(value)),
        (Stored::Text(text), T::Utf8) => Canon::Text(text),
        (Stored::Blob(bytes), T::Binary) => Canon::Bytes(hex(&bytes)),
        (stored, logical) => panic!("SQLite holds {stored:?} in a column of {logical}"),
    }
}

/// `columns` as one select list of quoted names.
fn listed(columns: &[(&str, LogicalType)]) -> String {
    let quoted: Vec<String> = columns
        .iter()
        .map(|(name, _)| format!("\"{name}\""))
        .collect();
    quoted.join(", ")
}

/// Every row of `table` Postgres holds as `columns` mean them, sorted.
async fn postgres_rows(
    admin: &tokio_postgres::Client,
    table: &str,
    columns: &[(&str, LogicalType)],
) -> Vec<Vec<Canon>> {
    let sql = format!("SELECT {} FROM \"{table}\"", listed(columns));
    let rows = admin.query(&sql, &[]).await.expect("the table reads");
    let mut meant: Vec<Vec<Canon>> = rows
        .iter()
        .map(|row| {
            columns
                .iter()
                .enumerate()
                .map(|(index, (_, logical))| postgres_cell(row, index, logical))
                .collect()
        })
        .collect();
    meant.sort();
    meant
}

/// Every row of `table` the SQLite database at `path` holds as `columns` mean them, sorted.
fn sqlite_rows(path: &Path, table: &str, columns: &[(&str, LogicalType)]) -> Vec<Vec<Canon>> {
    let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY;
    let connection =
        rusqlite::Connection::open_with_flags(path, flags).expect("the database opens");
    let sql = format!("SELECT {} FROM \"{table}\"", listed(columns));
    let mut statement = connection.prepare(&sql).expect("the table reads");
    let mut meant: Vec<Vec<Canon>> = statement
        .query_map([], |row| {
            columns
                .iter()
                .enumerate()
                .map(|(index, (_, logical))| Ok(sqlite_cell(row.get(index)?, logical)))
                .collect()
        })
        .expect("the table reads")
        .collect::<Result<_, _>>()
        .expect("each row reads");
    meant.sort();
    meant
}

/// The destination this one is compared with, and how its tables are read, with the database it
/// loads, which goes as this does.
struct Compared {
    postgres: Box<dyn Destination>,
    admin: tokio_postgres::Client,
    _database: Database,
}

/// Commits case `number`'s commits to a SQLite database at `path` and to Postgres alike,
/// comparing both tables' rows and the change table's tombstones after each.
async fn differ(
    compared: &Compared,
    path: &Path,
    number: u32,
    case: &Case,
) -> Result<(), TestCaseError> {
    let sqlite = destination_factory::<SqliteDestination>()
        .connect(json!({ "path": path }), ConnectContext::new())
        .await
        .expect("the SQLite destination connects");
    let tables = tables(case, number);
    let created: Vec<(&TableRef, TableSchema)> = tables
        .iter()
        .map(|table| (table, schema(case, table)))
        .collect();
    let pipeline = format!("differential-{number}");
    let mut sessions = [
        Committing::open(sqlite.as_ref(), &pipeline, &created).await,
        Committing::open(compared.postgres.as_ref(), &pipeline, &created).await,
    ]
    .map(|opened| opened.expect("a session opens and creates the tables"));
    let [merged, changes] = &tables;
    let mut buried: Vec<(&str, LogicalType)> = vec![("id", LogicalType::Int64)];
    if case.regions {
        buried.push(("region", LogicalType::Int64));
    }
    buried.push((SEQ_COLUMN, LogicalType::Binary));
    for (index, segments) in case.commits.iter().enumerate() {
        let first = u64::try_from(index).expect("a few commits") * 100;
        let staged: Vec<(&TableRef, Vec<(SegmentId, RecordBatch)>)> =
            [(merged, first), (changes, first + 50)]
                .into_iter()
                .map(|(table, base)| {
                    let batches = (base..)
                        .zip(segments)
                        .map(|(segment, changes)| {
                            (SegmentId(segment), written(case, table, changes))
                        })
                        .collect();
                    (table, batches)
                })
                .collect();
        for session in &mut sessions {
            session.commit(&staged).await.expect("the commit lands");
        }
        for table in &tables {
            let columns = stored_columns(case, table);
            let held = postgres_rows(&compared.admin, &table.name, &columns).await;
            let expected = sqlite_rows(path, &table.name, &columns);
            prop_assert_eq!(
                held,
                expected,
                "the rows of {} after commit {}",
                table.name,
                index + 1
            );
        }
        let stones = format!("_nurt_tombstones__{}", changes.name);
        let held = postgres_rows(&compared.admin, &stones, &buried).await;
        let expected = sqlite_rows(path, &stones, &buried);
        prop_assert_eq!(held, expected, "the tombstones after commit {}", index + 1);
    }
    Ok(())
}

#[test]
fn the_same_commits_land_the_same_rows_in_sqlite_and_postgres() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let Some(postgres) = runtime.block_on(Postgres::shared()) else {
        return;
    };
    let compared = runtime.block_on(async {
        let database: Database = postgres.database().await;
        let postgres = destination_factory::<PostgresDestination>()
            .connect(config(&database), ConnectContext::new())
            .await
            .expect("the destination connects");
        Compared {
            postgres,
            admin: database.admin().await,
            _database: database,
        }
    });
    let directory = tempfile::tempdir().expect("a temporary directory");
    let numbered = Cell::new(0_u32);
    let config = Config {
        cases: nurt_testkit::cases(64),
        failure_persistence: None,
        ..Config::default()
    };
    let mut runner = TestRunner::new(config);
    let result = runner.run(&cases(), |case| {
        let number = numbered.get();
        numbered.set(number + 1);
        let path = directory.path().join(format!("{number}.db"));
        runtime.block_on(differ(&compared, &path, number, &case))
    });
    if let Err(failed) = result {
        let shown = match failed {
            TestError::Abort(why) => format!("aborted: {why}"),
            TestError::Fail(why, case) => format!("{why}\nminimal case: {case:#?}"),
        };
        panic!("{shown}");
    }
}
