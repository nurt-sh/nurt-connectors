#![forbid(unsafe_code)]
//! The reference generator's rows loaded into Postgres once in each write mode, and what each
//! table holds after.

use std::error::Error;

use nurt::{Access, Host, Pipeline};
use nurt_connector_postgres::PostgresDestination;
use nurt_connector_reference::GeneratorSource;
use tokio_postgres::NoTls;

/// The variable holding the connection string, which the program counts rows through and the
/// destination's `${env:POSTGRES_LOAD_DSN}` resolves from.
const DSN: &str = "POSTGRES_LOAD_DSN";

/// The pipeline, as `nurt run` reads it from the file beside this program.
const DOCUMENT: &str = include_str!("../nurt.yaml");

/// The tables the streams append to, replace and merge into by key, in the document's order; the
/// fourth, `versioned`, keeps every version of each key.
const TABLES: [&str; 3] = ["appended", "replaced", "merged"];

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let dsn = std::env::var(DSN).map_err(|_| format!("{DSN} names no connection string"))?;
    // Compiled in and trusted: both connectors run in this process, and the host resolves the
    // destination's connection string from the only variable it allows.
    let host = Host::new()
        .source::<GeneratorSource>()
        .destination::<PostgresDestination>()
        .allow_env([DSN]);
    let mut document = Pipeline::from_text(DOCUMENT, "nurt.yaml")?
        .document()
        .clone();
    // In this process the destination has the program's own access: the network the document
    // asks for is a sandbox's grant, which `nurt run` gives a spawned binary.
    document.destination.access = Access::new();
    let pipeline = Pipeline::from_document(document).build(&host).await?;
    let outcome = pipeline.start().await;
    if let Some(error) = outcome.error {
        return Err(error.into());
    }
    println!(
        "{:?}: committed {} rows",
        outcome.report.status, outcome.report.rows
    );
    let (client, connection) = tokio_postgres::connect(&dsn, NoTls).await?;
    let connection = tokio::spawn(connection);
    for table in TABLES {
        let counted = format!("SELECT count(*) FROM {table}");
        let rows: i64 = client.query_one(&counted, &[]).await?.try_get(0)?;
        println!("{table}: {rows} rows");
    }
    // Each key's versions but the last are closed, where the next one begins.
    let versions = "SELECT count(*), count(*) FILTER (WHERE _nurt_is_current) FROM versioned";
    let versions = client.query_one(versions, &[]).await?;
    let (rows, current): (i64, i64) = (versions.try_get(0)?, versions.try_get(1)?);
    println!("versioned: {rows} rows, {current} current");
    drop(client);
    connection.await??;
    Ok(())
}
