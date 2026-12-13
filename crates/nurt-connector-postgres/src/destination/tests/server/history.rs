//! A history table's versions, opened and closed by the changes it merges.

use connectors_testkit::Database;
use nurt_connector::{ChangeColumns, Deletion, HistoryColumns, LogicalType, TableRef};

use super::cell::{Cell, Op};
use super::fixtures::{database, key, seconds, table, timestamp};
use super::session::Session;

/// How a history table's deletes are written.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    /// Upserts alone, as a table of no change stream's.
    Plain,
    Hard,
    Soft,
}

/// A written row: its op, key, name, sequence and when it takes effect.
struct Event {
    op: Op,
    id: Option<i64>,
    name: Option<&'static str>,
    seq: u8,
    at: i64,
}

fn upsert(id: i64, name: &'static str, seq: u8, at: i64) -> Event {
    Event {
        op: Op::Update,
        id: Some(id),
        name: Some(name),
        seq,
        at,
    }
}

fn delete(id: i64, seq: u8, at: i64) -> Event {
    Event {
        op: Op::Delete,
        id: Some(id),
        name: None,
        seq,
        at,
    }
}

/// A truncate, which names no key.
fn truncate(seq: u8, at: i64) -> Event {
    Event {
        op: Op::Truncate,
        id: None,
        name: None,
        seq,
        at,
    }
}

/// The hash a table writer gives `name`: its bytes, zero-padded to 16.
fn hash(name: &str) -> Cell {
    let mut hash = vec![0_u8; 16];
    for (byte, source) in hash.iter_mut().zip(name.bytes()) {
        *byte = source;
    }
    Cell::Bytes(hash)
}

/// A history table `orders` of `kind`, and the session that stages it.
struct History {
    session: Session,
    orders: TableRef,
    kind: Kind,
    segment: u64,
}

impl History {
    async fn open(database: &Database, kind: Kind) -> Self {
        let mut session = Session::open(database, "mine").await;
        let deletion = match kind {
            Kind::Plain => None,
            Kind::Hard => Some(Deletion::Hard),
            Kind::Soft => Some(Deletion::Soft {
                at: "deleted_at".into(),
            }),
        };
        let mut merge = key(&["id"]);
        merge.changes = deletion.map(|deletion| ChangeColumns {
            op: "op".into(),
            unchanged: None,
            deletion,
        });
        merge.history = Some(HistoryColumns {
            valid_from: "valid_from".into(),
            valid_to: "valid_to".into(),
            is_current: "is_current".into(),
            row_hash: "row_hash".into(),
        });
        let orders = table("orders", Some(merge));
        let mut fields = vec![
            ("id", LogicalType::Int64, false),
            ("name", LogicalType::Utf8, true),
            ("seq", LogicalType::Binary, false),
        ];
        if kind == Kind::Soft {
            fields.push(("deleted_at", timestamp(), true));
        }
        fields.extend([
            ("valid_from", timestamp(), false),
            ("valid_to", timestamp(), true),
            ("is_current", LogicalType::Bool, false),
            ("row_hash", LogicalType::Binary, true),
        ]);
        session.create(&orders, &fields).await;
        session.ready(&orders).await;
        Self {
            session,
            orders,
            kind,
            segment: 0,
        }
    }

    /// The cells of `event` as a table writer stages them.
    fn cells(&self, event: &Event) -> Vec<Cell> {
        let mut cells = vec![
            Cell::number(event.id),
            Cell::name(event.name),
            Cell::seq(event.seq),
        ];
        if self.kind == Kind::Soft {
            let removes = !matches!(event.op, Op::Update);
            cells.push(if removes {
                Cell::At(event.at)
            } else {
                Cell::Null
            });
        }
        cells.extend([
            Cell::At(event.at),
            Cell::Null,
            Cell::Bool(true),
            event.name.map_or(Cell::Null, hash),
        ]);
        if self.kind != Kind::Plain {
            cells.push(event.op.cell());
        }
        cells
    }

    /// Stages `events` in a segment of their own and commits it; returns the versions then held.
    async fn commit(&mut self, events: Vec<Event>) -> Vec<String> {
        self.segment += 1;
        let mut names = vec!["id", "name", "seq"];
        if self.kind == Kind::Soft {
            names.push("deleted_at");
        }
        names.extend(["valid_from", "valid_to", "is_current", "row_hash"]);
        if self.kind != Kind::Plain {
            names.push("op");
        }
        let rows = events.iter().map(|event| self.cells(event)).collect();
        self.session
            .stage(&self.orders, self.segment, &names, rows)
            .await;
        self.session.publish(&[self.segment]).await;
        self.versions().await
    }

    /// The versions as lines of key, name, deletion time, sequence, validity and whether current.
    async fn versions(&mut self) -> Vec<String> {
        let deleted = if self.kind == Kind::Soft {
            seconds("deleted_at")
        } else {
            "NULL".to_owned()
        };
        let sql = format!(
            "SELECT id, name, {deleted}, get_byte(seq, 15), {}, {}, \
             CASE WHEN is_current THEN 1 ELSE 0 END FROM orders \
             ORDER BY id, valid_from, is_current",
            seconds("valid_from"),
            seconds("valid_to"),
        );
        self.session.select(&sql).await
    }

    async fn buried(&mut self) -> Vec<String> {
        let tombstones = self.session.tombstones("orders");
        let sql = format!("SELECT id, get_byte(seq, 15) FROM {tombstones} ORDER BY id");
        self.session.select(&sql).await
    }
}

/// Two keys opened, and the first closed by a changed upsert where the second's equal upsert
/// changes nothing.
async fn opened_and_closed(history: &mut History) {
    let opened = history
        .commit(vec![upsert(1, "a", 1, 10), upsert(2, "b", 2, 10)])
        .await;
    assert_eq!(
        opened,
        [
            "1, 'a', NULL, 1, 10, NULL, 1",
            "2, 'b', NULL, 2, 10, NULL, 1"
        ]
    );
    let closed = history
        .commit(vec![upsert(1, "a2", 3, 20), upsert(2, "b", 4, 20)])
        .await;
    let expected = [
        "1, 'a', NULL, 1, 10, 20, 0",
        "1, 'a2', NULL, 3, 20, NULL, 1",
        "2, 'b', NULL, 2, 10, NULL, 1",
    ];
    assert_eq!(closed, expected, "{:?}", history.kind);
}

/// Versions of one key in one commit chain in sequence order.
async fn plain(history: &mut History) {
    let chained = history
        .commit(vec![upsert(1, "a4", 6, 40), upsert(1, "a3", 5, 30)])
        .await;
    let expected = [
        "1, 'a', NULL, 1, 10, 20, 0",
        "1, 'a2', NULL, 3, 20, 30, 0",
        "1, 'a3', NULL, 5, 30, 40, 0",
        "1, 'a4', NULL, 6, 40, NULL, 1",
        "2, 'b', NULL, 2, 10, NULL, 1",
    ];
    assert_eq!(chained, expected);
}

/// A hard delete closes the version and buries the key until an upsert past it opens another.
async fn hard(history: &mut History) {
    let deleted = history.commit(vec![delete(1, 5, 30)]).await;
    let expected = [
        "1, 'a', NULL, 1, 10, 20, 0",
        "1, 'a2', NULL, 3, 20, 30, 0",
        "2, 'b', NULL, 2, 10, NULL, 1",
    ];
    assert_eq!(deleted, expected);
    assert_eq!(history.buried().await, ["1, 5"]);
    // The change sent again from before its tombstone changes nothing.
    let replayed = history.commit(vec![upsert(1, "old", 4, 35)]).await;
    assert_eq!(replayed, deleted);
    // The key reopened past its tombstone needs it no longer.
    let reopened = history.commit(vec![upsert(1, "a3", 7, 40)]).await;
    let expected = [
        "1, 'a', NULL, 1, 10, 20, 0",
        "1, 'a2', NULL, 3, 20, 30, 0",
        "1, 'a3', NULL, 7, 40, NULL, 1",
        "2, 'b', NULL, 2, 10, NULL, 1",
    ];
    assert_eq!(reopened, expected);
    assert!(history.buried().await.is_empty());
}

/// A soft delete closes the version and opens a deleted one that keeps its data, which an equal
/// upsert closes.
async fn soft(history: &mut History) {
    let deleted = history.commit(vec![delete(1, 5, 30)]).await;
    let expected = [
        "1, 'a', NULL, 1, 10, 20, 0",
        "1, 'a2', NULL, 3, 20, 30, 0",
        "1, 'a2', 30, 5, 30, NULL, 1",
        "2, 'b', NULL, 2, 10, NULL, 1",
    ];
    assert_eq!(deleted, expected);
    let reopened = history.commit(vec![upsert(1, "a2", 7, 40)]).await;
    let expected = [
        "1, 'a', NULL, 1, 10, 20, 0",
        "1, 'a2', NULL, 3, 20, 30, 0",
        "1, 'a2', 30, 5, 30, 40, 0",
        "1, 'a2', NULL, 7, 40, NULL, 1",
        "2, 'b', NULL, 2, 10, NULL, 1",
    ];
    assert_eq!(reopened, expected);
}

#[tokio::test]
async fn a_history_table_opens_and_closes_versions() {
    for kind in [Kind::Plain, Kind::Hard, Kind::Soft] {
        let Some(database) = database().await else {
            return;
        };
        let mut history = History::open(&database, kind).await;
        opened_and_closed(&mut history).await;
        match kind {
            Kind::Plain => plain(&mut history).await,
            Kind::Hard => hard(&mut history).await,
            Kind::Soft => soft(&mut history).await,
        }
    }
}

/// A truncate closes every version sequenced before it, raises the bound that keeps older changes
/// out, and a change sent again changes nothing.
async fn hard_truncate(history: &mut History) {
    let seeded = history
        .commit(vec![
            upsert(1, "a", 1, 10),
            upsert(2, "b", 20, 20),
            delete(3, 2, 20),
        ])
        .await;
    assert_eq!(
        seeded,
        [
            "1, 'a', NULL, 1, 10, NULL, 1",
            "2, 'b', NULL, 20, 20, NULL, 1"
        ]
    );
    assert_eq!(history.buried().await, ["3, 2"]);
    let truncated = history
        .commit(vec![
            upsert(4, "d", 3, 30),
            truncate(5, 50),
            upsert(5, "e", 6, 60),
            upsert(1, "a", 7, 70),
        ])
        .await;
    let expected = [
        "1, 'a', NULL, 1, 10, 50, 0",
        "1, 'a', NULL, 7, 70, NULL, 1",
        "2, 'b', NULL, 20, 20, NULL, 1",
        "4, 'd', NULL, 3, 30, 50, 0",
        "5, 'e', NULL, 6, 60, NULL, 1",
    ];
    assert_eq!(truncated, expected);
    assert_eq!(history.buried().await, ["NULL, 5"]);
    let replayed = history
        .commit(vec![truncate(5, 80), upsert(4, "d", 4, 80)])
        .await;
    assert_eq!(replayed, expected);
    assert_eq!(history.buried().await, ["NULL, 5"]);
}

/// A soft truncate marks every version sequenced before it deleted, and sent again finds none.
async fn soft_truncate(history: &mut History) {
    history
        .commit(vec![
            upsert(1, "a", 1, 10),
            upsert(2, "b", 2, 10),
            delete(2, 3, 30),
            upsert(3, "c", 20, 20),
        ])
        .await;
    let truncated = history
        .commit(vec![
            upsert(4, "d", 4, 40),
            truncate(5, 50),
            upsert(5, "e", 6, 60),
        ])
        .await;
    let expected = [
        "1, 'a', NULL, 1, 10, 50, 0",
        "1, 'a', 50, 5, 50, NULL, 1",
        "2, 'b', NULL, 2, 10, 30, 0",
        "2, 'b', 30, 3, 30, NULL, 1",
        "3, 'c', NULL, 20, 20, NULL, 1",
        "4, 'd', NULL, 4, 40, 50, 0",
        "4, 'd', 50, 5, 50, NULL, 1",
        "5, 'e', NULL, 6, 60, NULL, 1",
    ];
    assert_eq!(truncated, expected);
    assert!(history.buried().await.is_empty());
    assert_eq!(history.commit(vec![truncate(5, 90)]).await, expected);
}

#[tokio::test]
async fn a_history_table_is_closed_by_a_truncate() {
    for kind in [Kind::Hard, Kind::Soft] {
        let Some(database) = database().await else {
            return;
        };
        let mut history = History::open(&database, kind).await;
        if kind == Kind::Hard {
            hard_truncate(&mut history).await;
        } else {
            soft_truncate(&mut history).await;
        }
    }
}
