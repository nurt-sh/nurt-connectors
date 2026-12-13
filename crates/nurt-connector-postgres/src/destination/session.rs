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
mod retired;
#[cfg(test)]
mod tests;
mod writer;
mod written;

use std::collections::HashSet;
use std::sync::Arc;

use nurt_connector::codes::{PERMISSION_DENIED, SCHEMA_CONFLICT, SCHEMA_MISSING};
use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{SqlDialect as _, SqlPlanner, SqlValue, Statement};
use nurt_connector::{Epoch, GenerationId, MergeKey, PipelineId, StateRecord};
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, IsolationLevel};

use super::database::{Tx, answered, columns, integer, query, run_all, run_kept, text};
use super::dialect::Postgres;
use crate::connect::{Pool, Statements, destination_failed};
use commit::{committed, fence};
use owners::{catalog, changed, created, discard, distinct};
#[cfg(test)]
pub(super) use publications::{Change, Changed, changed_by};
use publications::{Exposed, classified, exposed, pending, replicable};
pub use writer::PostgresWriter;
use written::{Columns, Written};

/// What the text a schema's lock is taken on starts with, so it is no other program's lock.
const LOCK_NAMESPACE: &str = "sh.nurt.postgres/";

/// What the text a pipeline's lock is taken on starts with: no schema's lock text starts so, and
/// a pipeline id holds no `/`, so each text names one pipeline and one schema.
const PIPELINE_LOCK_NAMESPACE: &str = "sh.nurt.postgres:pipeline/";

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
            .map_err(destination_failed("letting go of prepared statements"))?;
        kept.deallocated();
    }
    let transaction = client
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await
        .map_err(destination_failed("starting a transaction"))?;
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

/// The text that runs `statement`, a change of the table `table`, in the savepoint `savepoint`
/// after `lock`, the table's lock that fails rather than waits, and then releases the savepoint:
/// one simple query, whose refused lock the caller rolls back to the savepoint, `doing` what the
/// statement does.
///
/// # Errors
///
/// `Internal`, where the dialect plans no lock, or where either statement binds a value, which a
/// simple query cannot carry.
fn savepointed(
    savepoint: &str,
    (table, doing): (&str, &str),
    lock: Option<&Statement>,
    statement: &Statement,
) -> Result<String> {
    let Some(lock) = lock else {
        return Err(ConnectorError::internal(format!(
            "the dialect plans no lock to take before {doing}"
        ))
        .with_subject(format_args!("table {table}")));
    };
    if [lock, statement].iter().any(|sent| !sent.params.is_empty()) {
        return Err(
            ConnectorError::internal(format!("the statements {doing} bind values"))
                .with_subject(format_args!("table {table}")),
        );
    }
    Ok(format!(
        "SAVEPOINT {savepoint}; {}; {}; RELEASE SAVEPOINT {savepoint}",
        lock.sql, statement.sql
    ))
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
/// or create in, a database that takes the name of a catalog table or its index for another
/// relation, and a catalog table that stands the role may not read and write; then creates what
/// of the catalog is missing, its tables and their index, and nothing of what stands, which it so
/// takes no lock on, and refuses a schema where a publication takes what the destination changes
/// in a table of its own whose replica identity a user took; returns the tables of the schema
/// without an identity that such a publication takes.
///
/// `check` and `open` both start here, so they refuse alike.
pub(super) async fn prepared(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    schema: &str,
) -> Result<Vec<Exposed>> {
    serialize(tx, schema).await?;
    granted(tx, planner.dialect(), schema).await?;
    let standing = catalog(tx, planner, schema).await?;
    run_all(tx, &planner.bootstrap(&standing)).await?;
    let exposed = exposed(tx).await?;
    replicable(*planner.dialect(), schema, &exposed)?;
    Ok(exposed)
}

/// Refuses `schema` where it is missing, as a `Config` error, or where the role lacks `USAGE` or
/// `CREATE` on it, as an `Auth` error: each names the schema, and the latter's hint the grant, the
/// schema quoted as `dialect` quotes it.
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
    let named = in_quotes(schema);
    let Some(row) = rows.first() else {
        return Err(
            ConnectorError::config(format!("the schema {named} does not exist"))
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
            return Err(ConnectorError::auth(format!(
                "the role the connection logs in as lacks {grant} on the schema {named}"
            ))
            .with_code(PERMISSION_DENIED)
            .with_hint(format!(
                "GRANT {grant} ON SCHEMA {} TO <role>",
                dialect.quote(schema)
            )));
        }
    }
    Ok(())
}

/// The text of the statement the server refused `tx`'s with `55000`, which ended `tx`, which is
/// let go of here.
fn refused_by(tx: Tx<'_>) -> Option<String> {
    let refused = tx.refused_with(&SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE);
    drop(tx);
    refused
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
            refused
                .context(format_args!("column {column} does not widen in place"))
                .with_subject(format_args!("table {}", table.name))
                .with_kind(ConnectorErrorKind::Data)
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
        let exposed = prepared(&tx, &planner, schema).await?;
        Box::pin(pending(&tx, &planner, (schema, &pipeline), &exposed)).await?;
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
        tx.commit()
            .await
            .map_err(destination_failed("opening a session"))?;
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

impl PostgresSession {
    /// `failed`, the error a transaction of the session ended with, told as the refusal of a
    /// table without a replica identity it is where `refused` is the text of the statement the
    /// server refused with `55000`.
    async fn told(&mut self, refused: Option<String>, failed: ConnectorError) -> ConnectorError {
        let Some(refused) = refused else {
            return failed;
        };
        let session = (self.schema.as_str(), &self.pipeline);
        Box::pin(classified(
            &mut self.client,
            &self.kept,
            &self.planner,
            session,
            &refused,
            failed,
        ))
        .await
    }
}

impl Session for PostgresSession {
    type Writer = PostgresWriter;

    async fn apply_schema(&mut self, change: &TableChange) -> Result<()> {
        let planner = &*self.planner;
        let tx = begin(&mut self.client, &self.kept).await?;
        let applying = async {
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
            let dialect = planner.dialect();
            let target = columns(&tx, dialect, &planner.target(table)).await?;
            let staging = columns(&tx, dialect, &planner.staging_table(&table.name)).await?;
            let tombstones = columns(&tx, dialect, &planner.tombstone_table(&table.name)).await?;
            let plan = planner.change(&owned, change, [&target, &staging, &tombstones])?;
            applied(&tx, change, &plan).await
        };
        if let Err(error) = applying.await {
            let refused = refused_by(tx);
            return Err(self.told(refused, error).await);
        }
        tx.commit()
            .await
            .map_err(destination_failed("committing a schema change"))
    }

    async fn writer(&mut self, table: &TableRef) -> Result<PostgresWriter> {
        let tx = begin(&mut self.client, &self.kept).await?;
        let indexed = Indexed {
            name: Arc::clone(&table.name),
            generation: table.generation,
            merge: table.merge.clone(),
        };
        let readying = async {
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
            if self.indexed.contains(&indexed) {
                return Ok(());
            }
            writer::index(&tx, &self.planner, &table_owner, table).await
        };
        if let Err(error) = readying.await {
            let refused = refused_by(tx);
            return Err(self.told(refused, error).await);
        }
        tx.commit()
            .await
            .map_err(destination_failed("readying a table writer"))?;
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
        let discarded = async {
            serialize_pipeline(&tx, &self.schema, &self.pipeline).await?;
            serialize(&tx, &self.schema).await?;
            discard(&tx, &self.planner, &self.pipeline, self.epoch).await
        };
        if let Err(error) = discarded.await {
            let refused = refused_by(tx);
            return Err(self.told(refused, error).await);
        }
        tx.commit()
            .await
            .map_err(destination_failed("discarding staging"))
    }

    async fn commit(&mut self, meta: &CommitMeta) -> Result<Receipt> {
        let (planner, pipeline, epoch) = (&*self.planner, &self.pipeline, self.epoch);
        let noted = self.written.of(&meta.segments);
        let tx = begin(&mut self.client, &self.kept).await?;
        let applied = committed(
            &tx,
            planner,
            (&self.schema, pipeline, epoch),
            (meta, &noted),
        );
        let (receipt, changed) = match applied.await {
            Ok(applied) => applied,
            Err(error) => {
                let refused = refused_by(tx);
                return Err(self.told(refused, error).await);
            }
        };
        tx.commit()
            .await
            .map_err(destination_failed("committing"))?;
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
