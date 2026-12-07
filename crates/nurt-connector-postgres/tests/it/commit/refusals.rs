//! What Postgres refuses of a load that the connector does not check before it asks: a key past
//! what an index holds, a table that a reader's view depends on, and a state record's key that
//! holds what text cannot, each told by its kind and code.

use std::sync::Arc;

use connectors_testkit::Postgres;
use nurt_connector::arrow_array::{BinaryArray, StringArray};
use nurt_connector::{ConnectorErrorKind, GenerationId, LogicalType, SegmentId, TableRef};

use super::{Committing, NAMED, batch, keyed, named, put, seq, table};

/// `length` characters of printable ASCII drawn from `seed`, which no compression shortens.
fn incompressible(length: usize, mut seed: u64) -> String {
    let mut text = String::with_capacity(length);
    for _ in 0..length {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let printable = u8::try_from(seed % 95).expect("a remainder of 95 fits a byte");
        text.push(char::from(b' ' + printable));
    }
    text
}

#[tokio::test]
async fn a_key_longer_than_its_index_holds_is_a_refused_value() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = keyed("t");
    let columns = [("id", LogicalType::Utf8), ("seq", LogicalType::Binary)];
    committing.create(&t, &columns).await;
    // A btree row holds at most 2,704 bytes, and a key that does not compress stays its length.
    let key = incompressible(3_000, 0x9e37_79b9_7f4a_7c15);
    let rows = batch(vec![
        ("id", Arc::new(StringArray::from(vec![key.as_str()]))),
        ("seq", Arc::new(BinaryArray::from_iter_values([seq(1)]))),
    ]);
    let mut writer = committing
        .opened
        .session
        .writer(&t)
        .await
        .expect("a table writer");
    writer
        .write(SegmentId(1), rows)
        .await
        .expect("the batch is taken");
    let error = writer
        .flush()
        .await
        .expect_err("a key past what the staging's key index holds");
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some("value_refused"), "{error}");
    let said = error.to_string();
    assert!(said.contains("54000: index row size"), "{said}");
    assert!(
        !said.contains(&key[..32]),
        "the error quotes the key: {said}"
    );
}

#[tokio::test]
async fn a_view_on_a_replaced_table_stops_its_swap() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1, 2])).await;
    committing.publish(&[1]).await;
    committing
        .database
        .execute("CREATE VIEW v AS SELECT id FROM t")
        .await;
    let generation = TableRef {
        generation: Some(GenerationId(7)),
        ..t.clone()
    };
    committing.stage(&generation, 2, named(&[10])).await;
    let mut meta = committing.meta(&[2]);
    meta.finish_generations = vec![(t.path.clone(), GenerationId(7))];
    let error = committing
        .commit(&meta)
        .await
        .expect_err("a view depends on the table the swap drops");
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some("table_has_dependents"), "{error}");
    assert!(
        error.to_string().contains("2BP01: cannot drop table"),
        "{error}"
    );
    // The commit's transaction rolled back: the table and the view over it are as they were.
    assert_eq!(
        committing.rows("SELECT id::text FROM v ORDER BY id").await,
        ["1", "2"]
    );
}

/// A state record is the source's, so a key the server refuses is refused as data at once, on a
/// session whose connection ran a commit's statements before as on one whose connection did not.
#[tokio::test]
async fn a_state_key_the_server_refuses_is_refused_as_data() {
    let Some(postgres) = Postgres::shared().await else {
        return;
    };
    let mut committing = Committing::new(postgres).await;
    let t = table("t");
    committing.create(&t, &NAMED).await;
    committing.stage(&t, 1, named(&[1])).await;
    let mut meta = committing.meta(&[1]);
    meta.state_delta = vec![put("cursor", "1")];
    committing.commit(&meta).await.expect("the commit lands");
    committing.stage(&t, 2, named(&[2])).await;
    let mut meta = committing.meta(&[2]);
    meta.state_delta = vec![put("a\u{0}b", "2")];
    let error = committing
        .commit(&meta)
        .await
        .expect_err("Postgres holds no NUL in text");
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some("value_refused"), "{error}");
}
