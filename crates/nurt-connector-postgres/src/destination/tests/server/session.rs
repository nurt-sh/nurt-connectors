//! The harness: a session of one pipeline on one connection, calling the planner as the
//! reference's SQLite session does, one transaction a step.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use connectors_testkit::Database;
use nurt_connector::sqlgen::Statement;
use nurt_connector::sqlgen::{self, Column, SqlPlanner, SqlValue};
use nurt_connector::{
    CommitKey, CommitMeta, Epoch, PipelineId, Receipt, SegmentId, SegmentSet, TableChange, TableRef,
};
use tokio_postgres::Client;
use tokio_postgres::types::ToSql;

use super::cell::Cell;
use super::fixtures::{Fields, schema};
use super::steps::{
    Noted, answers, derived, described, distinct, drop_tables, execute, fence, finish, owned,
    publish, shown, standing,
};
use crate::connect::Statements;
use crate::connect::tests::server as connect_server;
use crate::destination::database::{Tx, text};
use crate::destination::dialect::Postgres;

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
        let mut client = connect_server::connected(database).await;
        let planner = SqlPlanner::try_new(Postgres::default()).expect("a planner");
        let pipeline = PipelineId::parse(pipeline).expect("a pipeline id");
        let kept = Statements::default();
        let tx = Tx::new(client.transaction().await.expect("a transaction"), &kept);
        let mut standing = Vec::new();
        for name in planner.catalog_objects() {
            let found = answers(&tx, &planner.resolves(name)).await;
            planner
                .exact(name, &found)
                .expect("the catalog's names are free");
            if !found.is_empty() {
                standing.push(name);
            }
        }
        execute(&tx, &planner.bootstrap(&standing)).await;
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
        let kept = Statements::default();
        let tx = Tx::new(
            self.client.transaction().await.expect("a transaction"),
            &kept,
        );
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
        let kept = Statements::default();
        let tx = Tx::new(
            self.client.transaction().await.expect("a transaction"),
            &kept,
        );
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
            let plan = planner
                .generation(&owner, table, [&target, &base])
                .expect("a plan");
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
        let kept = Statements::default();
        let tx = Tx::new(
            self.client.transaction().await.expect("a transaction"),
            &kept,
        );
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
                let prepared = tx
                    .transaction()
                    .prepare(&statement.sql)
                    .await
                    .expect("a statement");
                let bound: Vec<&(dyn ToSql + Sync)> = cells
                    .iter()
                    .map(|cell| *cell as &(dyn ToSql + Sync))
                    .collect();
                if let Err(error) = tx.transaction().execute(&prepared, &bound).await {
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
        let kept = Statements::default();
        let tx = Tx::new(
            self.client.transaction().await.expect("a transaction"),
            &kept,
        );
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
        let kept = Statements::default();
        let tx = Tx::new(
            self.client.transaction().await.expect("a transaction"),
            &kept,
        );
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
        let kept = Statements::default();
        let tx = Tx::new(
            self.client.transaction().await.expect("a transaction"),
            &kept,
        );
        let statement = Statement {
            sql: sql.to_owned(),
            params: Vec::new(),
        };
        shown(&answers(&tx, &statement).await)
    }

    /// The columns of `name`, none where it is missing.
    pub(super) async fn columns_of(&mut self, name: &str) -> Vec<Column> {
        let kept = Statements::default();
        let tx = Tx::new(
            self.client.transaction().await.expect("a transaction"),
            &kept,
        );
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
