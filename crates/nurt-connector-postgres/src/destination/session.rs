//! A Postgres session: its own connection, the epoch it opened at, and the schema changes,
//! discards and commits that run on it, each one transaction at `READ COMMITTED`.
//!
//! The fence row's `FOR UPDATE` orders two sessions: a transaction that reads it waits for the
//! one that holds it, then sees what that one committed. What keeps two transactions from
//! waiting for each other on it is the order of locks [`serialize_pipeline`] documents.

mod commit;
mod identities;
pub(super) mod owners;
mod publications;
#[cfg(test)]
mod tests;
mod writer;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{SqlDialect as _, SqlPlanner, SqlValue, Statement};
use nurt_connector::{
    Epoch, GenerationId, MergeKey, PipelineId, SCHEMA_CONFLICT, SegmentId, SegmentSet, StateRecord,
};
use parking_lot::Mutex;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, IsolationLevel};

use super::database::{Flight, Tx, answered, columns, integer, query, run_all, run_kept, text};
use super::dialect::Postgres;
use crate::connect::{PERMISSION_DENIED, Pool, SCHEMA_MISSING, Statements, failed};
use commit::{Applied, apply, fence, fence_of};
use owners::{catalog, changed, created, discard, distinct};
use publications::{Unidentified, pending, replicable, unidentified};
pub use writer::PostgresWriter;

/// What the text a schema's lock is taken on starts with, so it is no other program's lock.
const LOCK_NAMESPACE: &str = "sh.nurt.postgres/";

/// What the text a pipeline's lock is taken on starts with: no schema's lock text starts so, and
/// a pipeline id holds no `/`, so each text names one pipeline and one schema.
const PIPELINE_LOCK_NAMESPACE: &str = "sh.nurt.postgres:pipeline/";

/// The statement that has a commit's transaction answered only once Postgres says it is durable,
/// as `synchronous_commit` `on` has it, where the server's own setting waits for less; one that
/// waits for more, until a standby applies the commit, is kept.
const DURABLE: &str = "SELECT pg_catalog.set_config('synchronous_commit', 'on', true) \
                       WHERE pg_catalog.current_setting('synchronous_commit') \
                       IN ('off', 'local', 'remote_write')";

/// A [`PostgresDestination`](super::PostgresDestination) session, on a connection of its own.
///
/// The connection is dialed when the session opens and kept for its life. Where it is lost every
/// later call fails as `Transient`, and the engine's next attempt opens a new session.
#[derive(Debug)]
pub struct PostgresSession {
    client: Client,
    /// The statements the session's connection keeps prepared.
    kept: Statements,
    staging: Pool,
    planner: Arc<SqlPlanner<Postgres>>,
    schema: String,
    pipeline: PipelineId,
    epoch: Epoch,
    written: Written,
    /// The tables whose indexes the session's table writers created, which a later table writer
    /// of one creates none of.
    ///
    /// Creating them again would wait: in Postgres, `CREATE INDEX IF NOT EXISTS` takes a `SHARE`
    /// lock on its table, which waits for every flush of it in flight, even where the index
    /// exists. A schema change forgets none, since an index covers a merge key and the staging
    /// columns, which an added column leaves alone and a widen rebuilds the index over; a commit
    /// that drops a table, or swaps a generation in as it, forgets the table, whose indexes went
    /// with it. Like the connection, it is changed only under the session's `&mut`, so two table
    /// writers of one table opened at once create the indexes once.
    indexed: HashSet<Indexed>,
}

/// What indexing a table reads of it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Indexed {
    /// The table's name.
    name: Arc<str>,
    /// The generation of it a table writer fills.
    generation: Option<GenerationId>,
    /// How it merges.
    merge: Option<MergeKey>,
}

/// The columns the session's table writers staged rows with, by segment, then by table and the
/// generation of it the rows fill.
///
/// A commit publishes only what its own session staged, and the catalog records no columns of
/// it.
#[derive(Clone, Debug, Default)]
pub(super) struct Written(Arc<Mutex<BTreeMap<SegmentId, Columns>>>);

/// The columns rows of each table, and of each generation of it, were staged with.
pub(super) type Columns = BTreeMap<(String, Option<GenerationId>), BTreeSet<String>>;

impl Written {
    /// Notes that rows of `table` were staged in `segment` with `columns`.
    pub(super) fn note(
        &self,
        table: &TableRef,
        segment: SegmentId,
        columns: impl IntoIterator<Item = String>,
    ) {
        let staging = (table.name.to_string(), table.generation);
        let mut noted = self.0.lock();
        let noted = noted
            .entry(segment)
            .or_default()
            .entry(staging)
            .or_default();
        noted.extend(columns);
    }

    /// The columns noted of each table and generation in `segments`.
    pub(super) fn of(&self, segments: &SegmentSet) -> Columns {
        let mut columns = Columns::new();
        let noted = self.0.lock();
        for (_, of_segment) in noted.iter().filter(|(id, _)| segments.contains(**id)) {
            for (staging, names) in of_segment {
                let held = columns.entry(staging.clone()).or_default();
                held.extend(names.iter().cloned());
            }
        }
        columns
    }

    /// Forgets what was noted in `segments`, which a commit published or abandoned.
    pub(super) fn forget(&self, segments: &SegmentSet) {
        self.0
            .lock()
            .retain(|segment, _| !segments.contains(*segment));
    }
}

/// A transaction on `client` at `READ COMMITTED`, which a server's default does not decide,
/// beside `kept`, the statements the connection keeps prepared.
///
/// A call dropped while it prepared a statement may have left the statement on the server, which
/// nothing records: the connection then lets go of every statement it holds first, so none is
/// left behind for good.
///
/// `DEALLOCATE ALL` also takes tokio-postgres's own lookups of a type that is not built in
/// (`typeinfo`, `typeinfo_enum`, `typeinfo_composite`), which it prepares at the first such type
/// a connection meets and keeps for the client's life: `clear_type_cache` does not reset them,
/// so a later preparation that met such a type would fail with `26000` for as long as the
/// connection lives. No
/// statement the destination prepares meets one: its values are texts, integers and bytes, and
/// its columns those of its catalog and the server's. One that did would need the connection
/// ended here instead.
pub(super) async fn begin<'c>(client: &'c mut Client, kept: &'c Statements) -> Result<Tx<'c>> {
    if kept.unsettled() {
        client
            .batch_execute("DEALLOCATE ALL")
            .await
            .map_err(failed("letting go of prepared statements"))?;
        kept.deallocated();
    }
    let transaction = client
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await
        .map_err(failed("starting a transaction"))?;
    Ok(Tx::new(transaction, kept))
}

/// Takes the lock of `pipeline`'s sessions in `schema`, which the transaction's end releases, so
/// two sessions of one pipeline run their transactions one after the other.
///
/// Every transaction that takes this lock takes it first. The schema's lock ([`serialize`]),
/// where the transaction takes it, comes next, and no transaction locks a pipeline's fence row
/// without holding that pipeline's lock first, so the sessions of one pipeline reach its fence row
/// one at a time.
///
/// `open`, `apply_schema`, `writer`, `discard_staged` and every commit take this lock, and a
/// commit takes the schema's only where it drops a table or swaps a generation in. `check`, which
/// serves no pipeline, takes the schema's alone; a flush takes neither, since it changes no
/// schema and reads no fence row.
pub(super) async fn serialize_pipeline(
    tx: &Tx<'_>,
    schema: &str,
    pipeline: &PipelineId,
) -> Result<()> {
    run_kept(tx, &pipeline_lock(schema, pipeline))
        .await
        .map(drop)
}

/// The statement [`serialize_pipeline`] takes `pipeline`'s lock in `schema` with.
fn pipeline_lock(schema: &str, pipeline: &PipelineId) -> Statement {
    advisory(format!("{PIPELINE_LOCK_NAMESPACE}{pipeline}/{schema}"))
}

/// Takes the lock every transaction that changes a table's or the catalog's schema in `schema`
/// takes, after its pipeline's lock where it takes one, which the transaction's end releases: two
/// such transactions run one after the other, so neither meets a table or a type the other is
/// creating.
pub(super) async fn serialize(tx: &Tx<'_>, schema: &str) -> Result<()> {
    run_kept(tx, &schema_lock(schema)).await.map(drop)
}

/// The statement [`serialize`] takes the lock of `schema` with.
fn schema_lock(schema: &str) -> Statement {
    advisory(format!("{LOCK_NAMESPACE}{schema}"))
}

/// The statement taking the transaction's advisory lock of the text `key`, which is bound, never
/// written into the statement.
fn advisory(key: String) -> Statement {
    Statement {
        sql: "SELECT pg_catalog.pg_advisory_xact_lock(\
              pg_catalog.hashtextextended($1::pg_catalog.text, 0))"
            .to_owned(),
        params: vec![SqlValue::Text(key)],
    }
}

/// Takes the schema's lock, then refuses a `schema` that is missing, or that the role may not use
/// or create in, and a database that takes the name of a catalog table for another table; then
/// creates the catalog's tables where they are missing, and refuses a schema where a publication
/// publishes deletes from a table of the destination's own whose replica identity a user took;
/// returns the tables of the schema without an identity that a publication of deletes takes.
///
/// `check` and `open` both start here, so they refuse alike.
pub(super) async fn prepared(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    schema: &str,
) -> Result<Vec<Unidentified>> {
    serialize(tx, schema).await?;
    granted(tx, planner.dialect(), schema).await?;
    let standing = catalog(tx, planner).await?;
    run_all(tx, &planner.bootstrap(&standing)).await?;
    let unidentified = unidentified(tx).await?;
    replicable(*planner.dialect(), schema, &unidentified)?;
    Ok(unidentified)
}

/// Refuses `schema` where it is missing, or where the role lacks `USAGE` or `CREATE` on it, as a
/// `Config` error that names the schema and the grant, the schema quoted as `dialect` quotes it.
async fn granted(tx: &Tx<'_>, dialect: &Postgres, schema: &str) -> Result<()> {
    let privilege = |privilege: &str| {
        format!(
            "CASE WHEN pg_catalog.has_schema_privilege(current_user, _nurt_n.oid, '{privilege}') \
             THEN 1 ELSE 0 END"
        )
    };
    let asked = Statement {
        sql: format!(
            "SELECT {}, {} FROM pg_catalog.pg_namespace _nurt_n \
             WHERE _nurt_n.nspname = $1::pg_catalog.text",
            privilege("USAGE"),
            privilege("CREATE")
        ),
        params: vec![SqlValue::Text(schema.to_owned())],
    };
    let rows = query(tx, &asked).await?;
    let Some(row) = rows.first() else {
        return Err(
            ConnectorError::config(format!("the schema {schema:?} does not exist"))
                .with_code(SCHEMA_MISSING),
        );
    };
    let [usage, create] = &row[..] else {
        return Err(ConnectorError::internal(
            "the answer about a schema's grants is not two values",
        ));
    };
    for (grant, held) in [("USAGE", usage), ("CREATE", create)] {
        if integer(held)? == 0 {
            return Err(ConnectorError::config(format!(
                "the role the connection logs in as lacks {grant} on the schema {schema:?}: \
                 GRANT {grant} ON SCHEMA {} TO it",
                dialect.quote(schema)
            ))
            .with_code(PERMISSION_DENIED));
        }
    }
    Ok(())
}

/// Runs `plan`, the statements of `change`, in `tx`.
///
/// Postgres refuses to widen a column that a view, a rule, a trigger or a policy reads, as
/// `feature_not_supported`: that refusal of a widen is a `Data` error coded `schema_conflict`,
/// which the engine answers by leaving the column as it is.
async fn applied(tx: &Tx<'_>, change: &TableChange, plan: &[Statement]) -> Result<()> {
    let TableChange::Widen { table, column, .. } = change else {
        return run_all(tx, plan).await;
    };
    for statement in plan {
        let conflict = |refused: ConnectorError| {
            ConnectorError::data(format!(
                "table {}: column {column} does not widen in place: {refused}",
                table.name
            ))
            .with_code(SCHEMA_CONFLICT)
        };
        answered(tx, statement, &SqlState::FEATURE_NOT_SUPPORTED, conflict).await?;
    }
    Ok(())
}

impl PostgresSession {
    /// Gives the tables of `pipeline` a database made before an identity where it can, then
    /// creates the catalog where it is missing, increments `pipeline`'s epoch and reads its last
    /// commit that landed, its state and the tables it owns, on `client`, which the session keeps.
    pub(super) async fn open(
        mut client: Client,
        staging: Pool,
        planner: Arc<SqlPlanner<Postgres>>,
        schema: &str,
        pipeline: PipelineId,
    ) -> Result<Opened<Self>> {
        let kept = staging.statements();
        Box::pin(identities::identify(
            &mut client,
            &kept,
            &planner,
            schema,
            &pipeline,
        ))
        .await?;
        let tx = begin(&mut client, &kept).await?;
        serialize_pipeline(&tx, schema, &pipeline).await?;
        let unidentified = prepared(&tx, &planner, schema).await?;
        Box::pin(pending(&tx, &planner, &pipeline, &unidentified)).await?;
        run_all(&tx, &planner.open(&pipeline)).await?;
        let fence = fence(&tx, &planner, &pipeline).await?;
        let state = query(&tx, &planner.state(&pipeline))
            .await?
            .into_iter()
            .map(|row| match &row[..] {
                [key, SqlValue::Blob(value)] => Ok(StateRecord {
                    key: text(key)?,
                    value: value.clone(),
                }),
                _ => Err(ConnectorError::internal("a state record is not bytes")),
            })
            .collect::<Result<Vec<_>>>()?;
        let owned = query(&tx, &planner.owned_by(&pipeline))
            .await?
            .iter()
            .map(|row| match &row[..] {
                [name] => text(name).map(Arc::from),
                _ => Err(ConnectorError::internal(
                    "an owned table's row is not its name",
                )),
            })
            .collect::<Result<Vec<Arc<str>>>>()?;
        tx.commit().await.map_err(failed("opening a session"))?;
        Ok(Opened {
            session: Self {
                client,
                kept,
                staging,
                planner,
                schema: schema.to_owned(),
                pipeline,
                epoch: fence.epoch,
                written: Written::default(),
                indexed: HashSet::new(),
            },
            epoch: fence.epoch,
            landed: fence.landed,
            state,
            owned,
        })
    }
}

impl Session for PostgresSession {
    type Writer = PostgresWriter;

    async fn apply_schema(&mut self, change: &TableChange) -> Result<()> {
        let planner = &*self.planner;
        let tx = begin(&mut self.client, &self.kept).await?;
        serialize_pipeline(&tx, &self.schema, &self.pipeline).await?;
        serialize(&tx, &self.schema).await?;
        let table = change.table();
        let owned = if matches!(change, TableChange::Create { .. }) {
            let created = created(&tx, planner, &self.pipeline, self.epoch, table).await?;
            distinct(&tx, planner, table).await?;
            created
        } else {
            changed(&tx, planner, &self.pipeline, self.epoch, &table.name).await?
        };
        let target = columns(&tx, planner.dialect(), &planner.target(table)).await?;
        let staging = columns(&tx, planner.dialect(), &planner.staging_table(&table.name)).await?;
        let tombstones = columns(
            &tx,
            planner.dialect(),
            &planner.tombstone_table(&table.name),
        )
        .await?;
        let plan = planner.change(&owned, change, [&target, &staging, &tombstones])?;
        applied(&tx, change, &plan).await?;
        tx.commit()
            .await
            .map_err(failed("committing a schema change"))
    }

    async fn writer(&mut self, table: &TableRef) -> Result<PostgresWriter> {
        let tx = begin(&mut self.client, &self.kept).await?;
        serialize_pipeline(&tx, &self.schema, &self.pipeline).await?;
        serialize(&tx, &self.schema).await?;
        let table_owner = writer::ready(
            &tx,
            &self.planner,
            &self.schema,
            &self.pipeline,
            self.epoch,
            table,
        )
        .await?;
        let indexed = Indexed {
            name: Arc::clone(&table.name),
            generation: table.generation,
            merge: table.merge.clone(),
        };
        if !self.indexed.contains(&indexed) {
            writer::index(&tx, &self.planner, &table_owner, table).await?;
        }
        tx.commit()
            .await
            .map_err(failed("readying a table writer"))?;
        self.indexed.insert(indexed);
        Ok(PostgresWriter::new(
            self.staging.clone(),
            Arc::clone(&self.planner),
            self.pipeline.clone(),
            self.epoch,
            table.clone(),
            self.written.clone(),
        ))
    }

    async fn discard_staged(&mut self) -> Result<()> {
        let tx = begin(&mut self.client, &self.kept).await?;
        serialize_pipeline(&tx, &self.schema, &self.pipeline).await?;
        serialize(&tx, &self.schema).await?;
        discard(&tx, &self.planner, &self.pipeline, self.epoch).await?;
        tx.commit().await.map_err(failed("discarding staging"))
    }

    async fn commit(&mut self, meta: &CommitMeta) -> Result<Receipt> {
        let (planner, pipeline, epoch) = (&*self.planner, &self.pipeline, self.epoch);
        let noted = self.written.of(&meta.segments);
        let tx = begin(&mut self.client, &self.kept).await?;
        // A commit that drops or swaps tables changes the schema, so it takes the schema's lock
        // too, as every change of the schema does.
        let changes_schema = !meta.drop_tables.is_empty() || !meta.finish_generations.is_empty();
        // The commit made durable, its locks taken, and its fence row and what it staged read, at
        // once, in that order.
        let mut opening = Flight::default();
        opening.simple(DURABLE.to_owned(), "making a commit durable");
        opening.run_kept(pipeline_lock(&self.schema, pipeline));
        if changes_schema {
            opening.run_kept(schema_lock(&self.schema));
        }
        let fenced = opening.query(planner.fence(pipeline));
        // More segments than one statement names are refused as the commit publishes them.
        let staged = planner.staged(pipeline, epoch, &meta.segments);
        let staged_at = staged
            .as_ref()
            .ok()
            .map(|staged| opening.query(staged.clone()));
        let mut opened = opening.send(&tx).await?;
        let decided = fence_of(pipeline, &opened.rows(fenced))?.decide(meta)?;
        let (receipt, changed) = if let Some(landed) = decided {
            (landed, None)
        } else {
            if meta.key.epoch != epoch {
                return Err(ConnectorError::fenced(format!(
                    "a session of epoch {epoch} cannot apply {}",
                    meta.key
                )));
            }
            let staged = match staged_at {
                Some(place) => opened.rows(place),
                None => query(&tx, &staged?).await?,
            };
            let Applied { receipt, changed } =
                apply(&tx, planner, (pipeline, epoch), (meta, &noted), &staged).await?;
            (receipt, Some(changed))
        };
        tx.commit().await.map_err(failed("committing"))?;
        // A commit answered as landed publishes nothing, so its segments' columns stay noted.
        if let Some(changed) = changed {
            for segments in [&meta.segments, &meta.abandoned] {
                self.written.forget(segments);
            }
            self.indexed
                .retain(|indexed| !changed.iter().any(|gone| **gone == *indexed.name));
        }
        Ok(receipt)
    }

    async fn close(self) -> Result<()> {
        Ok(())
    }
}
