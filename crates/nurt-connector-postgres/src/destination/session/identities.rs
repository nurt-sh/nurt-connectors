//! Giving the tables a database made before an identity: a table the destination created before
//! its dialect gave each one all its columns as its replica identity keeps the default, which is
//! none for a table with no key, until a pipeline that keeps it opens.
//!
//! An open gives one to each table of its pipeline that lacks it, in a transaction of its own that
//! runs before the open's and does nothing else: `_nurt_segments`, then each table the pipeline
//! owns, whatever its write mode, with its staging, its tombstones and its generation tables, as
//! the engine's planner derives them. A table a user made under the name of one the pipeline owns
//! is owned, and is given one too. A table a user gave a key, or an identity other than the
//! default, keeps it.
//!
//! Changing a table's identity takes a lock that waits for every reader of the table, as a
//! report's query is, and for every flush, which `_nurt_segments` takes from every pipeline of the
//! schema: an open that waited for it would hold up every session queued behind its own lock. So
//! each table is locked without waiting, in a savepoint, and one another session holds is left to
//! a later open. A lock a savepoint took is held until its transaction ends, so this is never the
//! open's transaction, whose discard deletes from `_nurt_segments`.

use nurt_connector::PipelineId;
use nurt_connector::prelude::*;
use nurt_connector::sqlgen::{Identity, SqlDialect as _, SqlPlanner, SqlValue, Statement};
use tokio_postgres::Client;

use super::super::database::{Flight, Tx, query, run, simple, text};
use super::super::dialect::Postgres;
use super::owners::{catalog, owned};
use super::{begin, pipeline_lock, schema_lock};
use crate::connect::{LOCK_TIMEOUT, Statements, failed};

/// The savepoint each table's identity is given in.
const SAVEPOINT: &str = "_nurt_identity";

/// Gives each table `pipeline` keeps in `schema` that a database made before holds without the
/// identity the destination gives every table it creates that identity, on `client`, beside
/// `kept`, in a transaction of its own; a table another session holds a lock on is left to a later
/// open.
///
/// It takes the pipeline's lock, then the schema's, as every transaction of the session does,
/// and reads the tables of the schema without an identity at once. Where there is none, as at
/// every open but the first after the destination gave its tables one, that read is all it does.
pub(super) async fn identify(
    client: &mut Client,
    kept: &Statements,
    planner: &SqlPlanner<Postgres>,
    schema: &str,
    pipeline: &PipelineId,
) -> Result<()> {
    let Some(unidentified) = planner.unidentified() else {
        return Ok(());
    };
    let tx = begin(client, kept).await?;
    let mut reading = Flight::default();
    reading.run_kept(pipeline_lock(schema, pipeline));
    reading.run_kept(schema_lock(schema));
    let lacking = reading.query(unidentified);
    let lacking = reading.send(&tx).await?.rows(lacking);
    if !lacking.is_empty() {
        give(&tx, planner, pipeline, &lacking).await?;
    }
    tx.commit()
        .await
        .map_err(failed("giving tables an identity"))
}

/// The identities the planner gives the tables `pipeline` keeps that `lacking`, rows of a table's
/// name each, names, read in `tx`, whose catalog stands: `_nurt_segments`, then each table the
/// pipeline owns with its staging, its tombstones and its generation tables.
pub(super) async fn planned(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    lacking: &[Vec<SqlValue>],
) -> Result<Vec<Identity>> {
    let mut tables = Vec::new();
    for row in query(tx, &planner.owned_by(pipeline)).await? {
        let [name] = &row[..] else {
            return Err(ConnectorError::internal(
                "an owned table's row is not its name",
            ));
        };
        tables.push(owned(tx, planner, pipeline, &text(name)?).await?);
    }
    let generations = query(tx, &planner.generation_tables()).await?;
    planner.identities(&tables, &generations, lacking)
}

/// Gives each table `pipeline` keeps that `lacking`, the rows of the dialect's query of the tables
/// without an identity, names that identity in `tx`, each in a savepoint, where it can lock the
/// table at once; nothing where the catalog does not stand whole, as before a pipeline's first
/// open, which creates each table with its identity.
async fn give(
    tx: &Tx<'_>,
    planner: &SqlPlanner<Postgres>,
    pipeline: &PipelineId,
    lacking: &[Vec<SqlValue>],
) -> Result<()> {
    if catalog(tx, planner).await?.len() < planner.catalog().len() {
        return Ok(());
    }
    let dialect = planner.dialect();
    for identity in planned(tx, planner, pipeline, lacking).await? {
        simple(
            tx,
            &format!("SAVEPOINT {SAVEPOINT}"),
            "giving a table an identity",
        )
        .await?;
        let lock = Statement {
            sql: format!(
                "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE NOWAIT",
                dialect.quote(&identity.table)
            ),
            params: Vec::new(),
        };
        match run(tx, &lock).await {
            Ok(_) => run(tx, &identity.statement).await.map(drop)?,
            Err(error) if error.code() == Some(LOCK_TIMEOUT) => {
                let back = format!("ROLLBACK TO SAVEPOINT {SAVEPOINT}");
                simple(tx, &back, "leaving a table in use to a later open").await?;
                tracing::debug!(
                    table = identity.table.as_str(),
                    "a table of the destination's is in use, so a later open gives it its replica \
                     identity"
                );
            }
            Err(error) => return Err(error),
        }
        let release = format!("RELEASE SAVEPOINT {SAVEPOINT}");
        simple(tx, &release, "giving a table an identity").await?;
    }
    Ok(())
}
