//! The harness: a session of one pipeline on one connection, calling the planner as the
//! reference's SQLite session does, one transaction a step.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{BufMut as _, Bytes, BytesMut};
use connectors_testkit::{Database, Postgres as Server};
use nurt_connector::sqlgen::{self, Column, Owned, SqlPlanner, SqlValue, Staged, Standing};
use nurt_connector::sqlgen::{Statement, merge_key};
use nurt_connector::{
    CommitKey, CommitMeta, Epoch, Fence, Field, GenerationId, LogicalType, MergeKey, PipelineId,
    Receipt, SchemaVersion, SegmentId, SegmentSet, TableChange, TablePath, TableRef, TableSchema,
    TimeUnit,
};
use tokio_postgres::types::{IsNull, ToSql, Type, to_sql_checked};
use tokio_postgres::{Client, Transaction};

use crate::connect::server_tests;
use crate::destination::database::{columns, integer, query, run, text};
use crate::destination::dialect::Postgres;

/// The columns a table's rows were staged with, by table and generation.
type Noted = BTreeMap<(String, Option<GenerationId>), BTreeSet<String>>;

/// A value staged into a column: what a table writer binds, which the planner's own values do
/// not all hold.
#[derive(Clone, Debug)]
pub(super) enum Cell {
    Null,
    Int(i64),
    Text(String),
    Bytes(Vec<u8>),
    Bool(bool),
    /// A JSON value, as text.
    Json(String),
    Uuid([u8; 16]),
    /// Seconds past 2000-01-01 00:00:00, in a `timestamp`.
    At(i64),
}

impl Cell {
    pub(super) fn text(value: &str) -> Self {
        Self::Text(value.to_owned())
    }

    pub(super) fn name(value: Option<&str>) -> Self {
        value.map_or(Self::Null, Self::text)
    }

    pub(super) fn number(value: Option<i64>) -> Self {
        value.map_or(Self::Null, Self::Int)
    }

    /// A 16-byte sequence whose last byte is `last`.
    pub(super) fn seq(last: u8) -> Self {
        let mut bytes = vec![0; 16];
        bytes[15] = last;
        Self::Bytes(bytes)
    }

    /// The planner's value, where it has one for this cell.
    fn value(&self) -> Option<SqlValue> {
        match self {
            Self::Null => Some(SqlValue::Null),
            Self::Int(integer) => Some(SqlValue::Integer(*integer)),
            Self::Text(text) => Some(SqlValue::Text(text.clone())),
            Self::Bytes(bytes) => Some(SqlValue::Blob(Bytes::copy_from_slice(bytes))),
            Self::Bool(_) | Self::At(_) | Self::Json(_) | Self::Uuid(_) => None,
        }
    }

    fn of(value: &SqlValue) -> Self {
        match value {
            SqlValue::Null => Self::Null,
            SqlValue::Integer(integer) => Self::Int(*integer),
            SqlValue::Text(text) => Self::Text(text.clone()),
            SqlValue::Blob(blob) => Self::Bytes(blob.to_vec()),
        }
    }
}

impl ToSql for Cell {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match self {
            Self::Null => return Ok(IsNull::Yes),
            Self::Int(integer) if *ty == Type::INT2 => out.put_i16(i16::try_from(*integer)?),
            Self::Int(integer) if *ty == Type::INT4 => out.put_i32(i32::try_from(*integer)?),
            Self::Int(integer) if *ty == Type::INT8 => out.put_i64(*integer),
            Self::Text(text) if *ty == Type::TEXT || *ty == Type::VARCHAR => {
                out.put_slice(text.as_bytes());
            }
            Self::Bytes(bytes) if *ty == Type::BYTEA => out.put_slice(bytes),
            Self::Bool(flag) if *ty == Type::BOOL => out.put_u8(u8::from(*flag)),
            Self::Json(text) if *ty == Type::JSONB => {
                out.put_u8(1);
                out.put_slice(text.as_bytes());
            }
            Self::Json(text) if *ty == Type::JSON => out.put_slice(text.as_bytes()),
            Self::Uuid(bytes) if *ty == Type::UUID => out.put_slice(bytes),
            Self::At(seconds) if *ty == Type::TIMESTAMP || *ty == Type::TIMESTAMPTZ => {
                out.put_i64(seconds * 1_000_000);
            }
            other => return Err(format!("{other:?} does not bind as {}", ty.name()).into()),
        }
        Ok(IsNull::No)
    }

    fn accepts(_: &Type) -> bool {
        true
    }

    to_sql_checked!();
}

/// The rows `rows` holds, each as its values in a line: text quoted, null spelled out.
fn shown(rows: &[Vec<SqlValue>]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            let values: Vec<String> = row
                .iter()
                .map(|value| match value {
                    SqlValue::Null => "NULL".to_owned(),
                    SqlValue::Integer(integer) => integer.to_string(),
                    SqlValue::Text(text) => format!("'{text}'"),
                    SqlValue::Blob(blob) => format!("{blob:?}"),
                })
                .collect();
            values.join(", ")
        })
        .collect()
}

/// A table of `name`, merging as `merge` says.
pub(super) fn table(name: &str, merge: Option<MergeKey>) -> TableRef {
    TableRef {
        path: TablePath::new([name]).expect("a table path"),
        name: name.into(),
        version: SchemaVersion(1),
        generation: None,
        merge,
    }
}

pub(super) fn key(columns: &[&str]) -> MergeKey {
    MergeKey {
        columns: columns.iter().map(|&column| column.into()).collect(),
        seq: "seq".into(),
        root: None,
        changes: None,
        history: None,
    }
}

pub(super) fn generation(of: &TableRef, number: u64) -> TableRef {
    TableRef {
        generation: Some(GenerationId(number)),
        ..of.clone()
    }
}

pub(super) type Fields<'a> = &'a [(&'a str, LogicalType, bool)];

fn schema(fields: Fields<'_>) -> TableSchema {
    let fields = fields
        .iter()
        .map(|(name, logical, nullable)| Field::new(*name, logical.clone(), *nullable))
        .collect();
    TableSchema::new(fields).expect("a schema")
}

pub(super) fn timestamp() -> LogicalType {
    LogicalType::Timestamp(TimeUnit::Microsecond, None)
}

/// Runs `statements`, naming the statement the database refuses.
async fn execute(tx: &Transaction<'_>, statements: &[Statement]) {
    for statement in statements {
        if let Err(error) = run(tx, statement).await {
            panic!("{error:?}\n{}", statement.sql);
        }
    }
}

/// The rows `statement` answers, naming it where the database refuses it.
pub(super) async fn answers(tx: &Transaction<'_>, statement: &Statement) -> Vec<Vec<SqlValue>> {
    match query(tx, statement).await {
        Ok(rows) => rows,
        Err(error) => panic!("{error:?}\n{}", statement.sql),
    }
}

async fn described(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    name: &str,
) -> Vec<Column> {
    columns(tx, planner.dialect(), name)
        .await
        .expect("the catalog answers")
}

/// How the table `name` stands in `tx`: who owns it and what the database takes its name for.
async fn standing<'t>(
    tx: &'t Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    name: &str,
) -> Standing<'t> {
    let check = planner.check(name).expect("a name a table may take");
    let owner = answers(tx, check.owner()).await;
    let resolved = answers(tx, check.resolved()).await;
    check.answered(tx, &owner, &resolved).expect("an answer")
}

async fn owned<'t>(
    tx: &'t Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    name: &str,
) -> Owned<'t> {
    standing(tx, planner, name)
        .await
        .owned(pipeline)
        .expect("a table the pipeline owns")
}

/// Refuses a database that takes the name of a table derived from `table` for another table.
async fn derived(tx: &Transaction<'_>, planner: &SqlPlanner<Postgres>, table: &TableRef) {
    for name in planner.derived(table) {
        let found = answers(tx, &planner.resolves(&name)).await;
        planner.exact(&name, &found).expect("a free name");
    }
}

async fn distinct(tx: &Transaction<'_>, planner: &SqlPlanner<Postgres>, table: &TableRef) {
    let owned: Vec<String> = answers(tx, &planner.owned_tables())
        .await
        .iter()
        .map(|row| text(&row[0]).expect("a name"))
        .collect();
    let generations: Vec<(String, String)> = answers(tx, &planner.generation_tables())
        .await
        .iter()
        .map(|row| {
            (
                text(&row[0]).expect("a name"),
                text(&row[1]).expect("a name"),
            )
        })
        .collect();
    planner
        .distinct(table, &owned, &generations)
        .expect("names no other table's derived tables take");
}

async fn fence(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
) -> Fence {
    let rows = answers(tx, &planner.fence(pipeline)).await;
    let [epoch, landed @ ..] = &rows[0][..] else {
        panic!("a fence row has an epoch");
    };
    let epoch = Epoch(sqlgen::unsigned(integer(epoch).expect("an integer")));
    let landed = match landed {
        [
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Null,
            SqlValue::Null,
        ] => None,
        [key, seq, at, rows, bytes] => Some(sqlgen::receipt(
            integer(key).expect("an integer"),
            integer(seq).expect("an integer"),
            integer(at).expect("an integer"),
            integer(rows).expect("an integer"),
            integer(bytes).expect("an integer"),
        )),
        other => panic!("a fence row of {other:?}"),
    };
    Fence { epoch, landed }
}

/// A session of one pipeline on one connection, driving the planner as the reference's does.
pub(super) struct Session {
    pub(super) client: Client,
    pub(super) planner: SqlPlanner<Postgres>,
    pub(super) pipeline: PipelineId,
    pub(super) epoch: Epoch,
    pub(super) landed: Option<CommitKey>,
    commits: u64,
    noted: Noted,
}

impl Session {
    /// Creates the catalog where it is missing and opens `pipeline`, which increments its epoch.
    pub(super) async fn open(database: &Database, pipeline: &str) -> Self {
        let mut client = server_tests::connected(database).await;
        let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
        let pipeline = PipelineId::parse(pipeline).expect("a pipeline id");
        let tx = client.transaction().await.expect("a transaction");
        for name in planner.catalog() {
            let found = answers(&tx, &planner.resolves(name)).await;
            planner
                .exact(name, &found)
                .expect("the catalog's names are free");
        }
        execute(&tx, &planner.bootstrap()).await;
        execute(&tx, &planner.open(&pipeline)).await;
        let fence = fence(&tx, &planner, &pipeline).await;
        tx.commit().await.expect("the open commits");
        Self {
            client,
            planner,
            pipeline,
            epoch: fence.epoch,
            landed: fence.landed.map(|receipt| receipt.key),
            commits: 0,
            noted: Noted::new(),
        }
    }

    /// Creates `table` with `fields`, as the session's schema change does.
    pub(super) async fn create(&mut self, table: &TableRef, fields: Fields<'_>) {
        let change = TableChange::Create {
            table: table.clone(),
            schema: schema(fields),
        };
        let planner = &self.planner;
        let tx = self.client.transaction().await.expect("a transaction");
        let created = standing(&tx, planner, &table.name)
            .await
            .created(&self.pipeline)
            .expect("a name the pipeline may claim");
        derived(&tx, planner, table).await;
        distinct(&tx, planner, table).await;
        let target = described(&tx, planner, &planner.target(table)).await;
        let staging = described(&tx, planner, &planner.staging_table(&table.name)).await;
        let tombstones = described(&tx, planner, &planner.tombstone_table(&table.name)).await;
        let plan = planner
            .change(&created, &change, [&target, &staging, &tombstones])
            .expect("a plan");
        execute(&tx, &plan).await;
        tx.commit().await.expect("the create commits");
    }

    /// Readies `table` for its writer: a change stream's tables, the generation it fills, and the
    /// indexes a commit finds rows by.
    pub(super) async fn ready(&mut self, table: &TableRef) {
        let planner = &self.planner;
        let tx = self.client.transaction().await.expect("a transaction");
        let owner = owned(&tx, planner, &self.pipeline, &table.name).await;
        derived(&tx, planner, table).await;
        let target = described(&tx, planner, &planner.target(table)).await;
        let staging = described(&tx, planner, &planner.staging_table(&table.name)).await;
        let tombstones = described(&tx, planner, &planner.tombstone_table(&table.name)).await;
        let plan = planner
            .change_tables(&owner, table, [&target, &staging, &tombstones])
            .expect("a plan");
        execute(&tx, &plan).await;
        let base = described(&tx, planner, &table.name).await;
        if !base.is_empty() {
            planner
                .merges(table, &base)
                .expect("a merge the table holds");
        }
        if table.generation.is_some() && target.is_empty() {
            distinct(&tx, planner, table).await;
            let plan = planner.generation(&owner, table, &base).expect("a plan");
            execute(&tx, &plan).await;
        }
        let mut indexes = vec![planner.staged_index(&owner, table).expect("an index")];
        indexes.extend(planner.key_indexes(&owner, table).expect("indexes"));
        indexes.extend(planner.root_index(&owner, table).expect("an index"));
        execute(&tx, &indexes).await;
        tx.commit().await.expect("the ready commits");
    }

    /// Stages `rows` of `names` for `table` in `segment`, and records the segment.
    pub(super) async fn stage(
        &mut self,
        table: &TableRef,
        segment: u64,
        names: &[&str],
        rows: Vec<Vec<Cell>>,
    ) {
        let planner = &self.planner;
        let tx = self.client.transaction().await.expect("a transaction");
        let owner = owned(&tx, planner, &self.pipeline, &table.name).await;
        let statement = planner
            .stage(&owner, table, self.epoch, SegmentId(segment), names)
            .expect("a statement");
        for row in &rows {
            let leading: Vec<Cell> = statement.params.iter().map(Cell::of).collect();
            let cells: Vec<&Cell> = leading.iter().chain(row).collect();
            let values: Option<Vec<SqlValue>> = cells.iter().map(|cell| cell.value()).collect();
            if let Some(params) = values {
                let one = Statement {
                    sql: statement.sql.clone(),
                    params,
                };
                execute(&tx, &[one]).await;
            } else {
                let prepared = tx.prepare(&statement.sql).await.expect("a statement");
                let bound: Vec<&(dyn ToSql + Sync)> = cells
                    .iter()
                    .map(|cell| *cell as &(dyn ToSql + Sync))
                    .collect();
                if let Err(error) = tx.execute(&prepared, &bound).await {
                    panic!("{error}\n{}", statement.sql);
                }
            }
        }
        let count = u64::try_from(rows.len()).expect("a count");
        let record = planner
            .record_segment(
                &owner,
                table,
                self.epoch,
                SegmentId(segment),
                [count, 10 * count],
            )
            .expect("a statement");
        execute(&tx, &[record]).await;
        tx.commit().await.expect("the staging commits");
        let noted = self
            .noted
            .entry((table.name.to_string(), table.generation))
            .or_default();
        noted.extend(names.iter().map(|&name| name.to_owned()));
    }

    /// A commit of `segments`, to be changed where it does more.
    pub(super) fn meta(&self, segments: &[u64]) -> CommitMeta {
        CommitMeta {
            key: CommitKey {
                epoch: self.epoch,
                seq: self.commits + 1,
            },
            after: self.landed,
            segments: segments.iter().copied().map(SegmentId).collect(),
            abandoned: SegmentSet::new(),
            state_delta: Vec::new(),
            finish_generations: Vec::new(),
            child_tables: Vec::new(),
            drop_tables: Vec::new(),
        }
    }

    /// The commit `meta`, in one transaction, as the reference's session makes it.
    pub(super) async fn commit(&mut self, meta: &CommitMeta) -> Receipt {
        let planner = &self.planner;
        let tx = self.client.transaction().await.expect("a transaction");
        let pipeline = &self.pipeline;
        if let Some(landed) = fence(&tx, planner, pipeline)
            .await
            .decide(meta)
            .expect("a commit the fence takes")
        {
            return landed;
        }
        let (rows, bytes) = publish(&tx, planner, (pipeline, self.epoch), meta, &self.noted).await;
        finish(&tx, planner, pipeline, meta).await;
        drop_tables(&tx, planner, pipeline, meta).await;
        execute(&tx, &planner.state_changes(pipeline, &meta.state_delta)).await;
        let committed_at = sqlgen::micros(SystemTime::now());
        let receipt = Receipt {
            key: meta.key,
            committed_at: UNIX_EPOCH + Duration::from_micros(committed_at),
            rows,
            bytes,
        };
        execute(&tx, &[planner.land(pipeline, &receipt)]).await;
        tx.commit().await.expect("the commit commits");
        self.landed = Some(meta.key);
        self.commits = meta.key.seq;
        receipt
    }

    /// Commits `segments` and nothing more.
    pub(super) async fn publish(&mut self, segments: &[u64]) -> Receipt {
        let meta = self.meta(segments);
        self.commit(&meta).await
    }

    /// Removes what older sessions of the pipeline staged, and releases the records of tables
    /// with no staging table.
    pub(super) async fn discard(&mut self) {
        let planner = &self.planner;
        let pipeline = &self.pipeline;
        let tx = self.client.transaction().await.expect("a transaction");
        let mut staged = Vec::new();
        for row in answers(&tx, &planner.owned_by(pipeline)).await {
            let name = text(&row[0]).expect("a name");
            let table = owned(&tx, planner, pipeline, &name).await;
            let staging = planner.staging_table(&name);
            if described(&tx, planner, &staging).await.is_empty() {
                execute(&tx, &planner.release(&table)).await;
            } else {
                staged.push(table);
            }
        }
        execute(&tx, &planner.discard(pipeline, self.epoch, &staged)).await;
        tx.commit().await.expect("the discard commits");
    }

    /// The rows `sql` answers, in a transaction that is not kept.
    pub(super) async fn select(&mut self, sql: &str) -> Vec<String> {
        let tx = self.client.transaction().await.expect("a transaction");
        let statement = Statement {
            sql: sql.to_owned(),
            params: Vec::new(),
        };
        shown(&answers(&tx, &statement).await)
    }

    /// The columns of `name`, none where it is missing.
    pub(super) async fn columns_of(&mut self, name: &str) -> Vec<Column> {
        let tx = self.client.transaction().await.expect("a transaction");
        described(&tx, &self.planner, name).await
    }

    pub(super) async fn exists(&mut self, name: &str) -> bool {
        !self.columns_of(name).await.is_empty()
    }

    /// The rows of the catalog table `name` that name `column` as `value`.
    pub(super) async fn recorded(&mut self, catalog: &str, column: &str, value: &str) -> usize {
        let sql = format!("SELECT {column} FROM {catalog} WHERE {column} = '{value}'");
        self.select(&sql).await.len()
    }
}

/// A row of [`SqlPlanner::staged`]: what a table staged, with its rows and bytes.
fn staged_segment(row: &[SqlValue]) -> (Staged, u64) {
    let [name, generation, key, seq, count, size] = row else {
        panic!("a staged segment has six fields");
    };
    let generation = match generation {
        SqlValue::Null => None,
        other => Some(GenerationId(sqlgen::unsigned(
            integer(other).expect("an integer"),
        ))),
    };
    let merge = match (key, seq) {
        (SqlValue::Text(key), SqlValue::Text(seq)) => Some(merge_key(key, seq).expect("a key")),
        _ => None,
    };
    let staged = Staged {
        name: text(name).expect("a name"),
        generation,
        merge,
        rows: sqlgen::unsigned(integer(count).expect("an integer")),
    };
    (staged, sqlgen::unsigned(integer(size).expect("an integer")))
}

/// Publishes what the session staged in `meta`'s segments; returns the rows and bytes.
async fn publish(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    meta: &CommitMeta,
    noted: &Noted,
) -> (u64, u64) {
    let (mut rows, mut bytes) = (0, 0);
    let mut staged = Vec::new();
    let listed = planner
        .staged(pipeline, epoch, &meta.segments)
        .expect("a query");
    for row in answers(tx, &listed).await {
        let (table, size) = staged_segment(&row);
        rows += table.rows;
        bytes += size;
        staged.push(table);
    }
    let written: Vec<String> = staged.iter().map(|staged| staged.name.clone()).collect();
    for staged in planner.publishing(staged, &meta.child_tables) {
        let target = match staged.generation {
            Some(generation) => planner.generation_table(&staged.name, generation),
            None => staged.name.clone(),
        };
        let standing = standing(tx, planner, &staged.name).await;
        let stage = planner.staging_table(&staged.name);
        let staged_columns = described(tx, planner, &stage).await;
        let columns = described(tx, planner, &target).await;
        if columns.is_empty() && standing.unowned() && !written.contains(&staged.name) {
            continue;
        }
        let table = standing.owned(pipeline).expect("a table the pipeline owns");
        let names = noted.get(&(staged.name.clone(), staged.generation));
        let names: Vec<&str> = names.into_iter().flatten().map(String::as_str).collect();
        let tables = [columns.as_slice(), staged_columns.as_slice()];
        let plan = planner
            .publish(&table, &staged, tables, &names, epoch, &meta.segments)
            .expect("a plan");
        execute(tx, &plan).await;
    }
    let forget = planner
        .forget(pipeline, epoch, &meta.segments)
        .expect("a statement");
    execute(tx, &[forget]).await;
    abandon(tx, planner, (pipeline, epoch), &meta.abandoned).await;
    (rows, bytes)
}

/// Removes what the session staged in `abandoned`.
async fn abandon(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    (pipeline, epoch): (&PipelineId, Epoch),
    abandoned: &SegmentSet,
) {
    if abandoned.is_empty() {
        return;
    }
    let listed = planner.staged(pipeline, epoch, abandoned).expect("a query");
    for row in answers(tx, &listed).await {
        let (staged, _) = staged_segment(&row);
        let table = owned(tx, planner, pipeline, &staged.name).await;
        let statement = planner
            .abandon(&table, &staged, (pipeline, epoch), abandoned)
            .expect("a statement");
        execute(tx, &[statement]).await;
    }
    let forget = planner
        .forget(pipeline, epoch, abandoned)
        .expect("a statement");
    execute(tx, &[forget]).await;
}

/// The generation tables of `name`, with their generations.
async fn generation_tables(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    name: &str,
) -> Vec<(String, GenerationId)> {
    answers(tx, &planner.generations(name))
        .await
        .iter()
        .map(|row| {
            let found = integer(&row[1]).expect("an integer");
            (
                text(&row[0]).expect("a name"),
                GenerationId(sqlgen::unsigned(found)),
            )
        })
        .collect()
}

/// Swaps in each generation `meta` finishes.
async fn finish(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    meta: &CommitMeta,
) {
    for (path, generation) in &meta.finish_generations {
        let found = answers(tx, &planner.table_name(pipeline, path)).await;
        let Some(name) = found.first().and_then(|row| row.first()) else {
            continue;
        };
        let table = owned(tx, planner, pipeline, &text(name).expect("a name")).await;
        let generations = generation_tables(tx, planner, table.name()).await;
        let exists = !described(tx, planner, table.name()).await.is_empty();
        let plan = planner
            .swap(&table, exists, *generation, &generations)
            .expect("a plan");
        execute(tx, &plan).await;
        let tombstones = planner.tombstone_table(table.name());
        if !described(tx, planner, &tombstones).await.is_empty() {
            let forget = planner.forget_tombstones(&table).expect("a statement");
            execute(tx, &[forget]).await;
        }
    }
}

/// Drops each table `meta` drops.
async fn drop_tables(
    tx: &Transaction<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    meta: &CommitMeta,
) {
    for dropped in &meta.drop_tables {
        let standing = standing(tx, planner, dropped).await;
        let Some(table) = standing.dropped(pipeline).expect("a table to drop") else {
            continue;
        };
        let generations: Vec<String> = generation_tables(tx, planner, table.name())
            .await
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        let plan = planner.drop_table(&table, &generations).expect("a plan");
        execute(tx, &plan).await;
    }
}

pub(super) async fn database() -> Option<Database> {
    Some(Server::shared().await?.database().await)
}

/// The id and name fields of a table of rows to stage as `(id, name)`.
pub(super) const ORDERS: Fields<'static> = &[
    ("id", LogicalType::Int64, false),
    ("name", LogicalType::Utf8, true),
];

pub(super) fn pair(id: i64, name: &str) -> Vec<Cell> {
    vec![Cell::Int(id), Cell::text(name)]
}

/// The columns of a keyed table of `name`s, each row with its sequence.
pub(super) const KEYED: Fields<'static> = &[
    ("id", LogicalType::Int64, false),
    ("name", LogicalType::Utf8, true),
    ("seq", LogicalType::Binary, false),
];

/// What a row of a change stream does.
#[derive(Clone, Copy, Debug)]
pub(super) enum Op {
    Insert = 0,
    Update = 1,
    Delete = 2,
    Truncate = 3,
}

impl Op {
    /// The value a row holds in its op column.
    pub(super) fn cell(self) -> Cell {
        Cell::Int(self as i64)
    }
}

/// The seconds of a timestamp column since 2000-01-01, as an integer.
pub(super) fn seconds(column: &str) -> String {
    format!("(EXTRACT(EPOCH FROM {column}) - 946684800)::bigint")
}

impl Session {
    /// The staging table of `name`, quoted.
    pub(super) fn staging(&self, name: &str) -> String {
        format!("\"{}\"", self.planner.staging_table(name))
    }

    /// The tombstone table of `name`, quoted.
    pub(super) fn tombstones(&self, name: &str) -> String {
        format!("\"{}\"", self.planner.tombstone_table(name))
    }
}
