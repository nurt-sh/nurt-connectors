//! What a partition reads, apart from a server: the part its id names, and the ids of ranges,
//! which carry their bounds.

use nurt_connector::{ConnectorErrorKind, Partition, PartitionId, StreamName};

use super::{BOUND_BYTES, CURSOR, ID_BYTES, PARTITION_INVALID, Part, Range, cursor};
use crate::source::catalog::ordering::Ordering;
use crate::source::catalog::{CursorColumn, Table, TableKind};
use crate::types::{CatalogColumn, Tree, reading};

fn range(low: Option<&str>, high: Option<&str>) -> Range {
    Range {
        low: low.map(ToOwned::to_owned),
        high: high.map(ToOwned::to_owned),
    }
}

fn id(text: &str) -> PartitionId {
    PartitionId::parse(text).expect("a partition id")
}

/// A table `t` of `public` of the `integer` columns `k`, `v` and `at`, keyed by `key`, read by the
/// cursor column `cursor` where it names one.
fn table(key: Vec<usize>, cursor: Option<usize>) -> Table {
    let columns = ["k", "v", "at"]
        .into_iter()
        .map(|name| {
            let column = CatalogColumn {
                name: name.to_owned(),
                declared: "integer".to_owned(),
                typtype: b'b',
                array: false,
                tree: Tree::default(),
                not_null: true,
                domain: false,
                collation: None,
            };
            let read = reading(&column, false);
            (column, read)
        })
        .collect();
    Table {
        schema: "public".to_owned(),
        name: "t".to_owned(),
        oid: 1,
        stream: StreamName::with_namespace("public", "t").unwrap(),
        kind: TableKind::Table,
        compared: key.iter().map(|_| Ordering::of("pg_catalog")).collect(),
        columns,
        key,
        cursor: cursor.map(|column| CursorColumn {
            column,
            ordering: Ordering::of("pg_catalog"),
        }),
    }
}

/// The id of a range names its bounds, each escaped to printable ASCII but for `%` and `:`, an
/// open end as nothing, and parses back to the range.
#[test]
fn a_range_id_round_trips_and_escapes_its_bounds() {
    for (range, text) in [
        (range(Some("10"), Some("20")), "r:10:20"),
        (range(None, Some("20")), "r::20"),
        (range(Some("10"), None), "r:10:"),
        (range(None, None), "r::"),
        (
            range(Some("2026-12-08 10:00:00+00"), Some("a:b%c")),
            "r:2026-12-08%2010%3A00%3A00+00:a%3Ab%25c",
        ),
        (
            range(Some("ä\t\"x\""), Some("🙂")),
            "r:%C3%A4%09\"x\":%F0%9F%99%82",
        ),
    ] {
        let made = range.id().expect("an id that fits");
        assert_eq!(made.as_str(), text);
        assert_eq!(Range::parse(&made), Some(range));
    }
}

/// An id holds at most the engine's 256 bytes, so a range whose escaped bounds pass them has none;
/// and an empty bound, which its id could not tell from an open end, has none either.
#[test]
fn bounds_too_long_for_an_id_answer_none() {
    // "r:" and ":" take three bytes, and each bound up to half the rest fits beside any other.
    assert_eq!(BOUND_BYTES, (ID_BYTES - 3) / 2);
    let most = "x".repeat(ID_BYTES - 3);
    let fits = range(Some(&most[..most.len() - 1]), Some("y"));
    assert_eq!(fits.id().map(|id| id.as_str().len()), Some(ID_BYTES));
    assert_eq!(range(Some(&most), Some("y")).id(), None);
    // Escaped, a byte takes three.
    assert_eq!(range(Some(&"é".repeat(43)), None).id(), None);
    assert!(range(Some(&"é".repeat(42)), None).id().is_some());
    assert_eq!(range(Some(""), Some("x")).id(), None);
    assert_eq!(range(None, Some("")).id(), None);
}

/// The engine holds a partition id to 256 bytes: the copy here is the engine's.
#[test]
fn an_id_holds_the_engine_s_bytes() {
    assert!(PartitionId::parse("x".repeat(ID_BYTES)).is_ok());
    assert!(PartitionId::parse("x".repeat(ID_BYTES + 1)).is_err());
}

/// An id that is not one a range makes is no range: `whole`, another kind, a third part, an
/// escape that is not two upper-case hex digits or that a range would not write, a byte a range
/// escapes left bare, or bytes that are not UTF-8.
#[test]
fn an_id_of_another_shape_parses_to_none() {
    for text in [
        "whole",
        "cursor",
        "r",
        "r:",
        "r:1",
        "r:1:2:3",
        "x:1:2",
        "R:1:2",
        "r:%4:2",
        "r:%4g:2",
        "r:%c3%a4:",
        "r:%31:2",
        "r:a b:",
        "r:%FF:",
    ] {
        assert_eq!(Range::parse(&id(text)), None, "{text}");
    }
}

/// A partition's id decides what it reads: `whole`, or, of a table read by its key, a range of
/// its key, by the bounds its id carries; any other id is no partition of the table.
#[test]
fn a_partition_s_id_alone_decides_its_part() {
    let whole = Partition::new(PartitionId::whole());
    let keyed = table(vec![0], None);
    assert_eq!(Part::of(&keyed, &whole).unwrap(), Part::Whole);
    assert_eq!(
        Part::of(&keyed, &Partition::single()).unwrap(),
        Part::Whole,
        "the id decides, not whether it ends"
    );
    let ranged = Partition::new(PartitionId::parse("r:1:20").unwrap());
    assert_eq!(
        Part::of(&keyed, &ranged).unwrap(),
        Part::Range(range(Some("1"), Some("20")))
    );
    let other = Partition::new(PartitionId::parse("r:1:2:3").unwrap());
    let error = Part::of(&keyed, &other).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
    assert_eq!(error.code(), Some(PARTITION_INVALID), "{error}");
    assert_eq!(
        error.to_string(),
        "the table \"public\".\"t\" has no partition \"r:1:2:3\": it is read whole, as the \
         partition \"whole\", or by ranges of its key"
    );
    // A table with no key, keyed by an array, or keyed by a column whose operators cannot be
    // named, is read whole alone, and has no partition of a cursor.
    let keyless = table(Vec::new(), None);
    let mut arrayed = table(vec![0], None);
    arrayed.columns[0].0.array = true;
    let mut unnamed = table(vec![0], None);
    unnamed.compared.clear();
    let cursor = Partition::new(PartitionId::parse(format!("{CURSOR}at")).unwrap());
    for table in [keyless, arrayed, unnamed] {
        for partition in [&ranged, &cursor] {
            let error = Part::of(&table, partition).unwrap_err();
            assert_eq!(error.code(), Some(PARTITION_INVALID), "{error}");
            assert!(
                error
                    .to_string()
                    .ends_with("it is read whole, as the partition \"whole\""),
                "{error}"
            );
        }
    }
}

/// A table read by a cursor column, keyed or not, is read as one partition, which names the
/// column, alone: `whole`, a range and the partition of another column are no partitions of it.
#[test]
fn a_table_read_by_a_cursor_column_is_the_partition_of_its_cursor_alone() {
    let mut quoted = table(Vec::new(), Some(2));
    quoted.columns[2].0.name = "a:b c".to_owned();
    assert_eq!(cursor(&quoted).unwrap().as_str(), "cursor:a%3Ab%20c");
    assert_eq!(cursor(&table(Vec::new(), None)), None);
    for table in [table(vec![0], Some(2)), table(Vec::new(), Some(2))] {
        let cursor = Partition::new(cursor(&table).unwrap());
        assert_eq!(cursor.id().as_str(), "cursor:at");
        assert_eq!(Part::of(&table, &cursor).unwrap(), Part::Cursor);
        let others = [
            PartitionId::whole(),
            PartitionId::parse("r:1:20").unwrap(),
            PartitionId::parse("cursor:v").unwrap(),
        ];
        for other in others {
            let error = Part::of(&table, &Partition::new(other.clone())).unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
            assert_eq!(error.code(), Some(PARTITION_INVALID), "{error}");
            assert_eq!(
                error.to_string(),
                format!(
                    "the table \"public\".\"t\" has no partition \"{other}\": it is read by its \
                     cursor column, as the partition \"cursor:at\""
                )
            );
        }
    }
}
