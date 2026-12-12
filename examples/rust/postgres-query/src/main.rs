#![forbid(unsafe_code)]
//! A Postgres table read into SQLite: in full, replacing SQLite's table; then, once rows of it are
//! added and changed, incrementally by its cursor column, merged by its key, twice; and what
//! SQLite holds after each read.

use std::error::Error;
use std::io;

use nurt::{Access, Document, Host, Pipeline, ReadMode, WriteMode};
use nurt_connector_postgres::PostgresSource;
use nurt_connector_reference::SqliteDestination;
use rusqlite::{Connection, OpenFlags};
use tokio_postgres::NoTls;

/// The variable holding the connection string, which the program makes and changes the table
/// through and the source's `${env:POSTGRES_QUERY_DSN}` resolves from.
const DSN: &str = "POSTGRES_QUERY_DSN";

/// The pipeline, as `nurt run` reads it from the file beside this program.
const DOCUMENT: &str = include_str!("../nurt.yaml");

/// Drops the example's own table, and makes it again: 1,000 orders placed a day ago, each changed
/// a second after the order before it, with the index a read by `updated_at` wants.
///
/// `updated_at` takes the time of an insert by default; an update sets it itself.
const TABLE: &str = "\
    DROP TABLE IF EXISTS public.nurt_example_orders; \
    CREATE TABLE public.nurt_example_orders ( \
        id bigint PRIMARY KEY, \
        customer text NOT NULL, \
        status text NOT NULL DEFAULT 'placed', \
        total numeric(10, 2) NOT NULL, \
        updated_at timestamptz NOT NULL DEFAULT now()); \
    CREATE INDEX nurt_example_orders_updated_at \
        ON public.nurt_example_orders (updated_at, id); \
    INSERT INTO public.nurt_example_orders (id, customer, total, updated_at) \
        SELECT i, 'customer ' || i % 100, i * 1.25, \
            now() - interval '1 day' + i * interval '1 second' \
        FROM generate_series(1, 1000) AS i";

/// Ten orders placed after the full read, in one statement, so all ten take its time as their
/// `updated_at`.
const PLACED: &str = "\
    INSERT INTO public.nurt_example_orders (id, customer, total) \
        SELECT i, 'customer ' || i % 100, i * 1.25 FROM generate_series(1001, 1010) AS i";

/// Five orders shipped after the full read, in one statement, which sets their `updated_at` to its
/// time: an update that left it alone would never be read.
const SHIPPED: &str = "\
    UPDATE public.nurt_example_orders SET status = 'shipped', updated_at = now() WHERE id <= 5";

/// Counts the orders SQLite holds, and those of them shipped, in the table the SQLite destination
/// lands the stream `public.nurt_example_orders` in: its schema and its name joined by `__`.
const HELD: &str = "SELECT count(*), count(*) FILTER (WHERE status = 'shipped') \
    FROM public__nurt_example_orders";

/// `error`, of the program's own connection to Postgres while it did `what`, as a message that
/// holds no part of the connection string: the server's words may name the role or the database
/// a login was refused for, so a refusal is told by its `SQLSTATE` alone, and a connection that
/// failed by the driver's own line and the kind of its I/O failure, as `connection refused`.
fn said(what: &'static str) -> impl Fn(tokio_postgres::Error) -> String {
    move |error| {
        if let Some(refused) = error.as_db_error() {
            return format!(
                "{what}: the server refused it, SQLSTATE {}",
                refused.code().code()
            );
        }
        let failed = error
            .source()
            .and_then(|cause| cause.downcast_ref::<io::Error>());
        match failed.map(io::Error::kind) {
            Some(kind) if kind != io::ErrorKind::Other => format!("{what}: {error}: {kind}"),
            _ => format!("{what}: {error}"),
        }
    }
}

/// The orders the SQLite database at `path` holds, and how many of them are shipped.
fn held(path: &str) -> rusqlite::Result<(i64, i64)> {
    let database = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    database.query_row(HELD, [], |row| Ok((row.get(0)?, row.get(1)?)))
}

/// Runs the pipeline `document` names on `host`, says how the read `told` went, and what SQLite
/// holds after it.
async fn read(host: &Host, document: Document, told: &str) -> Result<(), Box<dyn Error>> {
    let path = document.destination.config["path"]
        .as_str()
        .ok_or("the destination names its database by a path")?
        .to_owned();
    let pipeline = Pipeline::from_document(document).build(host).await?;
    let outcome = pipeline.start().await;
    if let Some(error) = outcome.error {
        return Err(error.into());
    }
    let report = &outcome.report;
    match report.rows {
        0 => println!(
            "{told}: {:?}, nothing new since the last read",
            report.status
        ),
        rows => println!("{told}: {:?}, committed {rows} rows", report.status),
    }
    let (orders, shipped) = held(&path)?;
    println!("SQLite holds {orders} orders, {shipped} shipped");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let dsn = std::env::var(DSN).map_err(|_| format!("{DSN} names no connection string"))?;
    // The program's own connection, which makes and changes the table, is to the server compose
    // starts, on this machine's loopback, so it uses no TLS. The source's connection is the
    // document's, whose `tls` is what a deployment sets.
    let (client, connection) = tokio_postgres::connect(&dsn, NoTls)
        .await
        .map_err(said("connecting to Postgres"))?;
    let connection = tokio::spawn(connection);
    client
        .batch_execute(TABLE)
        .await
        .map_err(said("making the table"))?;
    // Compiled in and trusted: both connectors run in this process, and the host resolves the
    // source's connection string from the only variable it allows.
    let host = Host::new()
        .source::<PostgresSource>()
        .destination::<SqliteDestination>()
        .allow_env([DSN]);
    let mut document = Document::from_text(DOCUMENT, "nurt.yaml")?;
    // In this process both connectors have the program's own access: what the document asks for
    // is a sandbox's grant, which `nurt run` gives a spawned binary.
    document.source.access = Access::new();
    document.destination.access = Access::new();
    // The database the document names, or the database the program is given.
    if let Some(path) = std::env::args().nth(1) {
        document.destination.config["path"] = nurt::json!(path);
    }
    // First the whole table, filling a new generation of SQLite's and swapping it in.
    let mut full = document.clone();
    for stream in &mut full.streams {
        stream.read = Some(ReadMode::Full);
        stream.write = Some(WriteMode::Replace);
    }
    read(&host, full, "Full read, replacing").await?;
    let placed = client
        .execute(PLACED, &[])
        .await
        .map_err(said("placing orders"))?;
    let shipped = client
        .execute(SHIPPED, &[])
        .await
        .map_err(said("shipping orders"))?;
    println!("Postgres: {placed} orders placed, {shipped} shipped");
    // Then the document as it stands: the rows changed past the last cursor value read, merged by
    // the table's primary key, twice.
    for _ in 0..2 {
        read(&host, document.clone(), "Incremental read, merging").await?;
    }
    drop(client);
    connection.await?.map_err(said("closing the connection"))?;
    Ok(())
}
