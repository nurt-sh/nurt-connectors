//! A change stream's rows applied to a table: inserts, updates, partial updates, deletes and
//! truncates, deleting rows outright or marking them.

use connectors_testkit::Database;
use nurt_connector::{ChangeColumns, Deletion, LogicalType, TableRef};

use super::session::{Cell, Op, Session, database, key, seconds, table, timestamp};

/// A change of `orders`: its key, name and quantity, sequence, deletion time, op, and the columns
/// it flags unchanged, as bytes over the table's columns.
struct Change {
    id: Option<i64>,
    name: Option<&'static str>,
    qty: Option<i64>,
    seq: u8,
    at: Option<i64>,
    op: Op,
    unchanged: Option<Vec<u8>>,
}

fn change(id: i64, name: &'static str, qty: i64, seq: u8, op: Op) -> Change {
    Change {
        id: Some(id),
        name: Some(name),
        qty: Some(qty),
        seq,
        at: None,
        op,
        unchanged: None,
    }
}

/// A delete or a truncate, which carries no values but the time it deletes at.
fn removal(id: Option<i64>, seq: u8, op: Op, at: i64) -> Change {
    Change {
        id,
        name: None,
        qty: None,
        seq,
        at: Some(at),
        op,
        unchanged: None,
    }
}

/// A table `orders` that merges a change stream, and the session that stages it.
struct Stream {
    session: Session,
    orders: TableRef,
    soft: bool,
}

impl Stream {
    async fn open(database: &Database, deletion: Deletion) -> Self {
        let soft = matches!(deletion, Deletion::Soft { .. });
        let mut session = Session::open(database, "mine").await;
        let mut merge = key(&["id"]);
        merge.changes = Some(ChangeColumns {
            op: "op".into(),
            unchanged: Some("unchanged".into()),
            deletion,
        });
        let orders = table("orders", Some(merge));
        let mut fields = vec![
            ("id", LogicalType::Int64, false),
            ("name", LogicalType::Utf8, true),
            ("qty", LogicalType::Int64, true),
            ("seq", LogicalType::Binary, false),
        ];
        if soft {
            fields.push(("deleted_at", timestamp(), true));
        }
        session.create(&orders, &fields).await;
        session.ready(&orders).await;
        Self {
            session,
            orders,
            soft,
        }
    }

    /// A row of the table as `read` shows it; a soft table's has its deletion time too.
    fn row(&self, plain: &str, deleted: &str) -> String {
        if self.soft {
            format!("{plain}, {deleted}")
        } else {
            plain.to_owned()
        }
    }

    /// A row that is not deleted.
    fn live(&self, id: i64, name: &str, qty: i64, seq: i64) -> String {
        self.row(&format!("{id}, '{name}', {qty}, {seq}"), "NULL")
    }

    /// Stages `changes` in `segment`, commits it, and returns the table's rows and its tombstones.
    async fn apply(&mut self, segment: u64, changes: &[Change]) -> (Vec<String>, Vec<String>) {
        let mut names = vec!["id", "name", "qty", "seq"];
        if self.soft {
            names.push("deleted_at");
        }
        names.extend(["op", "unchanged"]);
        let rows = changes
            .iter()
            .map(|change| {
                let mut cells = vec![
                    Cell::number(change.id),
                    Cell::name(change.name),
                    Cell::number(change.qty),
                    Cell::seq(change.seq),
                ];
                if self.soft {
                    cells.push(change.at.map_or(Cell::Null, Cell::At));
                }
                cells.push(change.op.cell());
                cells.push(change.unchanged.clone().map_or(Cell::Null, Cell::Bytes));
                cells
            })
            .collect();
        self.session
            .stage(&self.orders, segment, &names, rows)
            .await;
        self.session.publish(&[segment]).await;
        (self.rows().await, self.buried().await)
    }

    async fn rows(&mut self) -> Vec<String> {
        let at = if self.soft {
            format!(", {}", seconds("deleted_at"))
        } else {
            String::new()
        };
        let sql = format!("SELECT id, name, qty, get_byte(seq, 15){at} FROM orders ORDER BY id");
        self.session.select(&sql).await
    }

    /// The keys a hard delete removed and the bound a truncate raised, each with its sequence.
    async fn buried(&mut self) -> Vec<String> {
        let tombstones = self.session.tombstones("orders");
        let sql = format!("SELECT id, get_byte(seq, 15) FROM {tombstones} ORDER BY id, 2");
        self.session.select(&sql).await
    }
}

const FIRST: [(i64, &str, i64); 5] = [
    (1, "a", 10),
    (2, "b", 20),
    (3, "c", 30),
    (4, "d", 40),
    (5, "e", 50),
];

async fn inserted(stream: &mut Stream) {
    let inserts: Vec<Change> = FIRST
        .into_iter()
        .map(|(id, name, qty)| change(id, name, qty, u8::try_from(id).unwrap(), Op::Insert))
        .collect();
    let (rows, buried) = stream.apply(1, &inserts).await;
    let expected: Vec<String> = FIRST
        .into_iter()
        .map(|(id, name, qty)| stream.live(id, name, qty, id))
        .collect();
    assert_eq!(rows, expected);
    assert!(buried.is_empty());
}

/// An update, a partial update that keeps the name, a delete, a change older than its row, and a
/// delete of a key no row has.
async fn edited(stream: &mut Stream) {
    let partial = Change {
        id: Some(2),
        name: None,
        qty: Some(21),
        seq: 11,
        at: None,
        op: Op::Update,
        unchanged: Some(vec![0, 1]),
    };
    let changes = [
        change(1, "a2", 11, 10, Op::Update),
        partial,
        removal(Some(3), 12, Op::Delete, 100),
        change(4, "stale", 99, 3, Op::Update),
        removal(Some(99), 13, Op::Delete, 100),
    ];
    let (rows, buried) = stream.apply(2, &changes).await;
    if stream.soft {
        let expected = [
            stream.live(1, "a2", 11, 10),
            stream.live(2, "b", 21, 11),
            "3, 'c', 30, 12, 100".to_owned(),
            stream.live(4, "d", 40, 4),
            stream.live(5, "e", 50, 5),
        ];
        assert_eq!(rows, expected);
        assert!(buried.is_empty(), "soft deletes bury nothing: {buried:?}");
    } else {
        let expected = [
            "1, 'a2', 11, 10",
            "2, 'b', 21, 11",
            "4, 'd', 40, 4",
            "5, 'e', 50, 5",
        ];
        assert_eq!(rows, expected);
        assert_eq!(buried, ["3, 12", "99, 13"]);
    }
}

/// A change sent again past a delete never brings the row back; a truncate takes every row
/// sequenced before it, and the changes after it apply.
async fn truncated(stream: &mut Stream) {
    let changes = [
        change(3, "zombie", 1, 7, Op::Insert),
        change(6, "f", 60, 30, Op::Insert),
        removal(None, 20, Op::Truncate, 200),
        change(7, "g", 70, 21, Op::Insert),
    ];
    let (rows, buried) = stream.apply(3, &changes).await;
    if stream.soft {
        // A truncate marks a row it takes at its own time and sequence, and a row already
        // deleted at the time it had.
        let expected = [
            "1, 'a2', 11, 20, 200",
            "2, 'b', 21, 20, 200",
            "3, 'c', 30, 20, 100",
            "4, 'd', 40, 20, 200",
            "5, 'e', 50, 20, 200",
            "6, 'f', 60, 30, NULL",
            "7, 'g', 70, 21, NULL",
        ];
        assert_eq!(rows, expected);
        assert!(buried.is_empty(), "{buried:?}");
    } else {
        assert_eq!(rows, ["6, 'f', 60, 30", "7, 'g', 70, 21"]);
        assert_eq!(
            buried,
            ["NULL, 20"],
            "the bound alone stays, the keys below it go"
        );
    }
}

/// Changes sequenced before what the table holds, or before the bound, change nothing; one past
/// the row applies.
async fn replayed(stream: &mut Stream) {
    let changes = [
        change(1, "old", 1, 9, Op::Update),
        change(6, "older", 1, 29, Op::Update),
        change(6, "f2", 61, 31, Op::Update),
    ];
    let (rows, _) = stream.apply(4, &changes).await;
    let last = &rows[rows.len() - 2..];
    assert_eq!(
        last,
        [stream.live(6, "f2", 61, 31), stream.live(7, "g", 70, 21)]
    );
    assert!(
        !rows.iter().any(|row| row.contains("'old'")),
        "a change behind the bound is not applied: {rows:?}"
    );
}

async fn stream(deletion: Deletion) {
    let Some(database) = database().await else {
        return;
    };
    let mut stream = Stream::open(&database, deletion).await;
    inserted(&mut stream).await;
    edited(&mut stream).await;
    truncated(&mut stream).await;
    replayed(&mut stream).await;
}

#[tokio::test]
async fn a_change_merge_applies_updates_partial_updates_deletes_and_a_truncate() {
    stream(Deletion::Hard).await;
    stream(Deletion::Soft {
        at: "deleted_at".into(),
    })
    .await;
}
