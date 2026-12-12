//! The table every case reads: the ten mixed columns, keyed by `id`, made once a process and
//! settled, and the source's configuration that reaches it.

use std::pin::pin;

use connectors_testkit::{Database, Postgres};
use futures_util::SinkExt as _;
use nurt_connector::LogicalType;
use nurt_connector::arrow_array::RecordBatch;
use serde_json::{Value, json};
use tokio_postgres::{Client, NoTls};

use crate::mixed::{MIXED, mixed, mixed_type};

/// The table every case reads.
pub(crate) const TABLE: &str = "events";

/// The rows of the table, timed: enough that the default range size splits it in eight ranges, so
/// eight readers each read one, and that each range size the rules weigh splits it in a multiple of
/// the readers it is read at, each count some 2 % or more from where it would change.
pub(crate) const ROWS: i64 = 2_200_000;

/// What the table's rows and the ranged cases' range sizes are divided by as a test: the table
/// holds a twentieth of the rows, and each case plans the ranges it plans when timed.
pub(crate) const SCALE: u64 = 20;

/// The rows built at once, a batch.
const BATCH: usize = 10_000;

/// The batches each `COPY` that fills the table sends.
const COPIED: usize = 10;

/// The most bytes one message of `COPY` data carries, as the destination sends them.
const CHUNK: usize = 1 << 20;

/// The type the table declares a mixed column of `logical` as, as `format_type` prints it.
fn declared(logical: &LogicalType) -> &'static str {
    match logical {
        LogicalType::Bool => "boolean",
        LogicalType::Int32 => "integer",
        LogicalType::Int64 => "bigint",
        LogicalType::Float64 => "double precision",
        LogicalType::Utf8 => "text",
        LogicalType::Timestamp(_, Some(_)) => "timestamp with time zone",
        other => panic!("the mixed columns hold no {other}"),
    }
}

/// A client of `database` as its role, in the clear, as the source reaches it here, setting
/// nothing of its session.
pub(crate) async fn client(database: &Database) -> Client {
    let (client, connection) = tokio_postgres::Config::new()
        .host(&database.host)
        .port(database.port)
        .dbname(&database.name)
        .user(&database.user)
        .password(&database.password)
        .connect(NoTls)
        .await
        .unwrap_or_else(|error| panic!("the role connects: {}", database.said(&error)));
    tokio::spawn(connection);
    client
}

/// The source's configuration that reaches `database` in the clear as its role, reading `public`
/// alone, with `readers` connections and batches of `batch_rows` rows at most.
pub(crate) fn config(database: &Database, readers: u16, batch_rows: u32) -> Value {
    json!({
        "host": database.host,
        "port": database.port,
        "database": database.name,
        "user": database.user,
        "password": database.password,
        "tls": { "mode": "disable" },
        "allow_plaintext": true,
        "schemas": ["public"],
        "readers": readers,
        "batch_rows": batch_rows,
    })
}

/// Makes [`TABLE`] in `database`, its `rows` rows of the mixed columns from `id` 0, each value as
/// the engine's fixtures make it, copied in as its role by binary `COPY`s in the destination's
/// encoding, in the key's order; then keys it by `id`, and settles it as the server's superuser:
/// every row frozen, its hint bits set and its statistics taken, and nothing left to write back.
pub(crate) async fn make(postgres: &Postgres, database: &Database, rows: i64) {
    let columns: Vec<(&str, &str)> = MIXED
        .iter()
        .enumerate()
        .map(|(kind, name)| (*name, declared(&mixed_type(kind))))
        .collect();
    let listed: Vec<String> = columns
        .iter()
        .map(|(name, declared)| format!("\"{name}\" {declared}"))
        .collect();
    let named: Vec<String> = columns
        .iter()
        .map(|(name, _)| format!("\"{name}\""))
        .collect();
    let types: Vec<&str> = columns.iter().map(|(_, declared)| *declared).collect();
    let client = client(database).await;
    let create = format!("CREATE TABLE \"{TABLE}\" ({})", listed.join(", "));
    client
        .batch_execute(&create)
        .await
        .expect("the table is made");
    let copy = format!(
        "COPY \"{TABLE}\" ({}) FROM STDIN (FORMAT binary)",
        named.join(", ")
    );
    fill(&client, &copy, &types, rows).await;
    let keyed = format!("ALTER TABLE \"{TABLE}\" ADD PRIMARY KEY (\"id\")");
    client
        .batch_execute(&keyed)
        .await
        .expect("the table is keyed");
    drop(client);
    let admin = database.admin().await;
    let settle = format!("VACUUM (FREEZE, ANALYZE) \"{TABLE}\"");
    admin
        .batch_execute(&settle)
        .await
        .expect("the table settles");
    drop(admin);
    postgres.checkpoint().await;
}

/// Copies `rows` rows of the mixed columns, from `id` 0, through `client` by `copy`, a binary
/// `COPY` into columns declared `types`, in `COPY`s of [`COPIED`] batches of [`BATCH`] rows each.
async fn fill(client: &Client, copy: &str, types: &[&str], rows: i64) {
    let ids: Vec<i64> = (0..rows).collect();
    for copied in ids.chunks(BATCH * COPIED) {
        let batches: Vec<RecordBatch> = copied
            .chunks(BATCH)
            .map(|ids| {
                let columns = mixed(ids, &vec![Some(0); ids.len()]);
                RecordBatch::try_from_iter(columns).expect("a batch")
            })
            .collect();
        let data = nurt_connector_postgres::bench::copy(&batches, types)
            .expect("the destination stores the rows");
        let sink = client.copy_in(copy).await.expect("the copy starts");
        let mut sink = pin!(sink);
        for start in (0..data.len()).step_by(CHUNK) {
            let end = data.len().min(start + CHUNK);
            sink.send(data.slice(start..end))
                .await
                .expect("the copy takes the rows");
        }
        sink.finish().await.expect("the copy ends");
    }
}

/// What the table is, as the server counts it: its bytes, as `pg_table_size` counts them, which a
/// split divides by its range size, and those of its main fork; its key's index's bytes; and the
/// bounds of the histogram of `id` a split takes its points from.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Facts {
    pub(crate) bytes: i64,
    pub(crate) main: i64,
    pub(crate) index: i64,
    pub(crate) bounds: i32,
}

/// What [`TABLE`] of `database` is.
pub(crate) async fn facts(database: &Database) -> Facts {
    let admin = database.admin().await;
    let sql = format!(
        "SELECT pg_table_size('\"{TABLE}\"'), pg_relation_size('\"{TABLE}\"', 'main'), \
         pg_indexes_size('\"{TABLE}\"'), \
         (SELECT coalesce(array_length(histogram_bounds::text::text[], 1), 0) FROM pg_stats \
          WHERE schemaname = 'public' AND tablename = '{TABLE}' AND attname = 'id')"
    );
    let row = admin.query_one(&sql, &[]).await.expect("the table's facts");
    Facts {
        bytes: row.get(0),
        main: row.get(1),
        index: row.get(2),
        bounds: row.get(3),
    }
}
