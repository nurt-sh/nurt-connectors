//! The transaction a read and a plan read a table in, against a server, the testkit's, which these
//! skip where none can run: the base a read populates its bounds over, as its table stands.

use connectors_testkit::Postgres;
use nurt_connector::limits::MAX_CATALOG_STREAMS;
use serde_json::json;
use tokio_postgres::Client;

use super::taken;
use crate::connect::Dialer;
use crate::source::catalog::tests::server::config;
use crate::source::catalog::{Table, discover, snapshot};
use crate::source::purpose;
use crate::source::query::Base;

/// The base a read of `table` in `client` populates its bounds over, as the transaction it reads
/// in finds the table.
async fn based(client: &mut Client, table: &Table) -> Base {
    let taken = taken(client, table, &table.name)
        .await
        .expect("the read's transaction");
    taken.base
}

/// A read populates its bounds over a null of a table none of whose columns is of a domain, and
/// over a row of one that holds such a column, as each stands under the read's lock, not as the
/// source found it: a column of a domain added since moves its base to a row, and one retyped
/// from a domain to the type it is over moves it to a null.
#[tokio::test]
async fn a_read_s_base_follows_its_table_as_it_stands() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let database = postgres.database().await;
    database
        .execute(
            "CREATE DOMAIN tag AS text; \
             CREATE TABLE plain (k bigint PRIMARY KEY); \
             CREATE TABLE tagged (k bigint PRIMARY KEY, t tag)",
        )
        .await;
    database
        .execute(&format!(
            "GRANT SELECT ON plain, tagged TO \"{}\"",
            database.user
        ))
        .await;
    let config = config(&database, json!({"schemas": ["public"]}));
    let mut client = Dialer::new(&config.connection)
        .expect("a dialer")
        .dial(&purpose())
        .await
        .expect("a session");
    let tx = snapshot(&mut client).await.expect("a snapshot");
    let found = discover(&tx, &config, MAX_CATALOG_STREAMS)
        .await
        .expect("discovery");
    drop(tx);
    let [plain, tagged] = ["plain", "tagged"].map(|name| {
        found
            .iter()
            .find(|table| table.name == name)
            .unwrap_or_else(|| panic!("{name} is found"))
    });
    assert_eq!(based(&mut client, plain).await, Base::Null);
    assert_eq!(based(&mut client, tagged).await, Base::Row);
    database
        .execute("ALTER TABLE plain ADD COLUMN t tag; ALTER TABLE tagged ALTER COLUMN t TYPE text")
        .await;
    assert_eq!(based(&mut client, plain).await, Base::Row, "a domain added");
    assert_eq!(
        based(&mut client, tagged).await,
        Base::Null,
        "a domain gone"
    );
}
