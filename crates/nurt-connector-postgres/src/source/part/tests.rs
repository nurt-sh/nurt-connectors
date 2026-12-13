//! What a partition reads, apart from a server: the part its id names, the ids of ranges, which
//! carry their bounds, and the tag of the ordering every id of a part bounded by one carries; and
//! the escaping of a bound and the parse of a range's id, by properties of drawn texts and ids.

use nurt_connector::codes::PARTITION_ID_INVALID;
use nurt_connector::limits::MAX_PARTITION_ID_BYTES;
use nurt_connector::{
    ConnectorErrorKind, IdError, LimitExceeded, Partition, PartitionId, StreamName,
};
use proptest::prelude::*;

use super::whole as whole_of;
use super::{
    BOUND_BYTES, CURSOR, PARTITION_INVALID, Part, Range, TAG_BYTES, cursor, escaped, named,
    reordered, tag, unescaped,
};
use crate::source::catalog::ordering::Ordering;
use crate::source::catalog::{CursorColumn, Table, TableKind};
use crate::tests::properties;
use crate::types::{CatalogColumn, Collation, Order, Tree, Typed, reading};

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
                tree: Tree {
                    order: Order::Held,
                    ..Tree::default()
                },
                not_null: true,
                domain: false,
                collation: None,
                typed: Typed {
                    schema: "pg_catalog".to_owned(),
                    name: "int4".to_owned(),
                    typmod: -1,
                },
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

/// The tag of the key `k`, an `integer`, of [`table`] keyed by its first column.
const K: &str = "0b951a851022f304";

/// The tag of the cursor column `at`, an `integer`, of [`table`] read by its third column.
const AT: &str = "6fc2ce9d34b2c0b2";

/// The id of a range names its tag and its bounds, each escaped to printable ASCII but for `%`
/// and `:`, an open end as nothing, and parses back to the range under that tag alone.
#[test]
fn a_range_id_round_trips_and_escapes_its_bounds() {
    for (range, text) in [
        (range(Some("10"), Some("20")), format!("r:{K}:10:20")),
        (range(None, Some("20")), format!("r:{K}::20")),
        (range(Some("10"), None), format!("r:{K}:10:")),
        (range(None, None), format!("r:{K}::")),
        (
            range(Some("2026-12-08 10:00:00+00"), Some("a:b%c")),
            format!("r:{K}:2026-12-08%2010%3A00%3A00+00:a%3Ab%25c"),
        ),
        (
            range(Some("ä\t\"x\""), Some("🙂")),
            format!("r:{K}:%C3%A4%09\"x\":%F0%9F%99%82"),
        ),
    ] {
        let made = range.id(K).expect("an id that fits");
        assert_eq!(made.as_str(), text);
        assert_eq!(Range::parse(&made, K), Some(range));
        assert_eq!(Range::parse(&made, AT), None, "another ordering's");
    }
}

/// An id holds at most the SDK's 256 bytes, so a range whose escaped bounds pass them beside its
/// tag has none; and an empty bound, which its id could not tell from an open end, has none
/// either.
#[test]
fn bounds_too_long_for_an_id_answer_none() {
    // "r:", the tag and two ":" take 20 bytes, and each bound up to half the rest fits beside any
    // other: 118 bytes.
    assert_eq!(BOUND_BYTES, (MAX_PARTITION_ID_BYTES - 4 - TAG_BYTES) / 2);
    assert_eq!(BOUND_BYTES, 118);
    let most = "x".repeat(MAX_PARTITION_ID_BYTES - 4 - TAG_BYTES);
    let fits = range(Some(&most[..most.len() - 1]), Some("y"));
    assert_eq!(
        fits.id(K).map(|id| id.as_str().len()),
        Some(MAX_PARTITION_ID_BYTES)
    );
    assert_eq!(range(Some(&most), Some("y")).id(K), None);
    let bound = "x".repeat(BOUND_BYTES);
    assert!(Range::fits(&bound));
    assert!(!Range::fits(&format!("{bound}x")));
    assert!(range(Some(&bound), Some(&bound)).id(K).is_some());
    // Escaped, a byte takes three: 39 two-byte characters take 234 bytes, 40 take 240.
    assert!(range(Some(&"é".repeat(39)), None).id(K).is_some());
    assert_eq!(range(Some(&"é".repeat(40)), None).id(K), None);
    assert!(Range::fits(&"é".repeat(19)));
    assert!(!Range::fits(&"é".repeat(20)));
    assert_eq!(range(Some(""), Some("x")).id(K), None);
    assert_eq!(range(None, Some("")).id(K), None);
    assert!(!Range::fits(""));
}

/// An id that is not one a range makes under the tag is no range: `whole`, another kind, an id of
/// no tag or another, a fourth part, an escape that is not two upper-case hex digits or that a
/// range would not write, a byte a range escapes left bare, or bytes that are not UTF-8.
#[test]
fn an_id_of_another_shape_parses_to_none() {
    for text in [
        "whole".to_owned(),
        format!("whole:{K}"),
        "cursor".to_owned(),
        "r".to_owned(),
        "r:".to_owned(),
        "r:1:2".to_owned(),
        format!("r:{K}"),
        format!("r:{K}:"),
        format!("r:{K}:1"),
        format!("r:{AT}:1:2"),
        format!("r:{K}:1:2:3"),
        format!("x:{K}:1:2"),
        format!("R:{K}:1:2"),
        format!("r:{K}:%4:2"),
        format!("r:{K}:%4g:2"),
        format!("r:{K}:%c3%a4:"),
        format!("r:{K}:%31:2"),
        format!("r:{K}:a b:"),
        format!("r:{K}:%FF:"),
    ] {
        assert_eq!(Range::parse(&id(&text), K), None, "{text}");
    }
}

/// A partition's id decides what it reads: the whole of a table read by its key, `whole:<tag>`,
/// or a range of its key, by the bounds its id carries beside the key's tag; any other id is no
/// partition of the table.
#[test]
fn a_partition_s_id_alone_decides_its_part() {
    let keyed = table(vec![0], None);
    let whole = Partition::new(id(&format!("whole:{K}")));
    assert_eq!(whole_of(&keyed).unwrap(), *whole.id());
    assert_eq!(Part::of(&keyed, &whole).unwrap(), Part::Whole);
    let ranged = Partition::new(id(&format!("r:{K}:1:20")));
    assert_eq!(
        Part::of(&keyed, &ranged).unwrap(),
        Part::Range(range(Some("1"), Some("20")))
    );
    // A range's id carries key values, which a refusal never quotes.
    for (other, named) in [
        (format!("r:{K}:1:2:3"), "of a range of its key"),
        ("whole".to_owned(), "\"whole\""),
        ("r:1:20".to_owned(), "of a range of its key"),
    ] {
        let error = Part::of(&keyed, &Partition::new(id(&other))).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
        assert_eq!(error.code(), Some(PARTITION_INVALID), "{error}");
        assert_eq!(
            error.to_string(),
            format!(
                "the table \"public\".\"t\" has no partition {named}: it is read whole, as the \
                 partition \"whole:{K}\", or by ranges of its key"
            )
        );
    }
    // A table with no key, keyed by an array, keyed by a column whose operators cannot be named,
    // or keyed by a column the source does not order, is read whole by no ordering
    // alone, as `whole`, and has no partition of a cursor.
    let keyless = table(Vec::new(), None);
    let mut arrayed = table(vec![0], None);
    arrayed.columns[0].0.array = true;
    let mut unnamed = table(vec![0], None);
    unnamed.compared.clear();
    let mut collated = table(vec![0, 1], None);
    collated.columns[1].0.tree.order = Order::CollationInside;
    let plain = Partition::new(PartitionId::whole());
    let cursor = Partition::new(id(&format!("{CURSOR}:{AT}:at")));
    for table in [keyless, arrayed, unnamed, collated] {
        assert_eq!(whole_of(&table).unwrap(), PartitionId::whole());
        assert_eq!(Part::of(&table, &plain).unwrap(), Part::Whole);
        for partition in [&ranged, &cursor, &whole] {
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
/// column's tag and the column, alone: `whole`, a range and the partition of another column, of
/// whatever tag, are no partitions of it, and each is refused, named by its kind, naming the
/// partition it is read in.
#[test]
fn a_table_read_by_a_cursor_column_is_the_partition_of_its_cursor_alone() {
    let mut quoted = table(Vec::new(), Some(2));
    quoted.columns[2].0.name = "a:b c".to_owned();
    assert_eq!(
        cursor(&quoted).unwrap().unwrap().as_str(),
        "cursor:bb4fabe13f2ed1bb:a%3Ab%20c"
    );
    assert_eq!(cursor(&table(Vec::new(), None)).unwrap(), None);
    for table in [table(vec![0], Some(2)), table(Vec::new(), Some(2))] {
        let cursor = Partition::new(cursor(&table).unwrap().unwrap());
        assert_eq!(cursor.id().as_str(), format!("cursor:{AT}:at"));
        assert_eq!(Part::of(&table, &cursor).unwrap(), Part::Cursor);
        let others = [
            (PartitionId::whole(), "\"whole\""),
            (id(&format!("whole:{K}")), "of the whole of its key"),
            (id(&format!("r:{K}:1:20")), "of a range of its key"),
            (id(&format!("cursor:{K}:v")), "of a cursor column"),
            (id("cursor:at"), "of a cursor column"),
        ];
        for (other, named) in others {
            let error = Part::of(&table, &Partition::new(other)).unwrap_err();
            assert_eq!(error.kind(), ConnectorErrorKind::Data, "{error}");
            assert_eq!(error.code(), Some(PARTITION_INVALID), "{error}");
            assert_eq!(
                error.to_string(),
                format!(
                    "the table \"public\".\"t\" has no partition {named}: it is read by its \
                     cursor column, as the partition \"cursor:{AT}:at\""
                )
            );
        }
    }
}

/// A refused partition is named by its kind, never by its id, which a stream's state holds: an
/// id of each kind, and of none the source writes, that carries a value is refused by a table of
/// each way of reading, quoting none of it; `whole`, which carries nothing, is named itself.
#[test]
fn a_refused_partition_is_named_by_its_kind_quoting_none_of_its_id() {
    let held = "secret-7f";
    let stale = "0123456789abcdef";
    let ids = [
        (format!("r:{stale}:{held}:"), "of a range of its key"),
        (format!("whole:{held}"), "of the whole of its key"),
        (format!("cursor:{stale}:{held}"), "of a cursor column"),
        (format!("x:{held}"), "of an id the source does not write"),
        (held.to_owned(), "of an id the source does not write"),
    ];
    let tables = [
        table(vec![0], None),
        table(Vec::new(), None),
        table(vec![0], Some(2)),
    ];
    for table in &tables {
        for (text, kind) in &ids {
            let refused = id(text);
            assert_eq!(named(&refused), *kind, "{text}");
            let error = Part::of(table, &Partition::new(refused)).unwrap_err();
            assert_eq!(error.code(), Some(PARTITION_INVALID), "{error}");
            let message = error.to_string();
            let said = format!("has no partition {kind}: ");
            assert!(message.contains(&said), "{said} in {message}");
            assert!(!message.contains(held), "{message}");
        }
    }
    assert_eq!(named(&PartitionId::whole()), "\"whole\"");
}

/// Why a range of [`table`] keyed by `k` and `v` written under another ordering is none of its.
const KEY_REORDERED: &str = "it was written under another ordering of the columns of its key \
    than they stand in now: a column of it was renamed, or its type or collation is not what it \
    was, as where it was retyped or given another collation since, or the key is of other \
    columns, or of its columns in another order; they stand now as \"k\" integer, \"v\" \
    integer";

/// An id of a kind the table's partitions take, carrying the tag of another ordering than its
/// columns stand in, is refused as written under another ordering, naming the columns as they
/// stand, their types and collations, its hint how to start over.
#[test]
fn an_id_of_another_ordering_is_refused_naming_its_columns() {
    let keyed = table(vec![0, 1], None);
    let mut collated = table(Vec::new(), Some(1));
    collated.columns[1].0.declared = "text".to_owned();
    collated.columns[1].0.typed.name = "text".to_owned();
    collated.columns[1].0.collation = Some(Collation {
        name: "pg_catalog.\"C\"".to_owned(),
        provider: "c".to_owned(),
        deterministic: true,
        collate: "C".to_owned(),
        ctype: "C".to_owned(),
        locale: String::new(),
        rules: String::new(),
    });
    let stale = "0123456789abcdef";
    for (table, other, said) in [
        (&keyed, format!("r:{stale}:1:"), "the columns of its key"),
        (&keyed, format!("whole:{stale}"), "the columns of its key"),
        (&collated, format!("cursor:{stale}:v"), "its cursor column"),
    ] {
        let why = reordered(table, &id(&other)).expect("another ordering");
        assert!(why.contains(said), "{why}");
        let error = Part::of(table, &Partition::new(id(&other))).unwrap_err();
        assert_eq!(error.code(), Some(PARTITION_INVALID), "{error}");
        assert!(error.to_string().ends_with(&why), "{error}");
        assert_eq!(
            error.hint(),
            Some("reset the stream, so a new full read plans it again"),
            "{error}"
        );
    }
    assert_eq!(
        reordered(&keyed, &id(&format!("r:{stale}:1:"))).unwrap(),
        KEY_REORDERED
    );
    assert_eq!(
        reordered(&collated, &id(&format!("cursor:{stale}:v"))).unwrap(),
        "it was written under another ordering of its cursor column than it stands in now: the \
         column's type or collation is not what it was, as where it was retyped or given another \
         collation since; it stands now as \"v\" text COLLATE pg_catalog.\"C\""
    );
    // Another cursor column's partition, of whatever tag, is none of the cursor's own, whose
    // refusal names the partition the table is read in.
    for other in [format!("cursor:{stale}:k"), format!("cursor:{stale}:v%20")] {
        assert_eq!(reordered(&collated, &id(&other)), None, "{other}");
    }
}

/// An id of no tag, or of another kind, is of no other ordering, as the table's own ids are not,
/// and is refused as no partition of the table, with no hint.
#[test]
fn an_id_of_no_tag_or_of_another_kind_is_refused_with_no_hint() {
    let keyed = table(vec![0, 1], None);
    let stale = "0123456789abcdef";
    // The table's own ids, ids of no tag, a tag that is no tag, and another kind's, are none; each
    // but the table's own is refused as no partition of the table, with no hint.
    let own = tag(&keyed).unwrap();
    let owned = [format!("r:{own}:1:"), format!("whole:{own}")];
    let others = [
        "whole".to_owned(),
        "r:1:".to_owned(),
        format!("cursor:{stale}:v"),
        "r:0123456789ABCDEF:1:".to_owned(),
        "r:0123456789abcde:1:".to_owned(),
        "r:0123456789abcdefg:".to_owned(),
    ];
    for text in owned.iter().chain(&others) {
        assert_eq!(reordered(&keyed, &id(text)), None, "{text}");
    }
    for text in &others {
        let error = Part::of(&keyed, &Partition::new(id(text))).unwrap_err();
        assert_eq!(error.code(), Some(PARTITION_INVALID), "{error}");
        assert_eq!(error.hint(), None, "{error}");
    }
    assert_eq!(
        reordered(&table(Vec::new(), None), &id(&format!("r:{stale}::"))),
        None
    );
}

/// A refusal of a state written under another ordering names a column's collation by its name,
/// and the database's `default`, whose name tells nothing of what orders it, by its provider and
/// its locale beside it: of libc its `LC_COLLATE`, and its `LC_CTYPE` where that differs, and of
/// ICU and the builtin provider their locale.
#[test]
fn a_refusal_names_the_default_collation_by_its_provider_and_locale() {
    let default = "pg_catalog.\"default\"";
    for (name, [provider, collate, ctype, locale], named) in [
        (
            default,
            ["c", "en_US.utf8", "en_US.utf8", ""],
            "pg_catalog.\"default\" (libc \"en_US.utf8\")",
        ),
        (
            default,
            ["c", "en_US.utf8", "C", ""],
            "pg_catalog.\"default\" (libc \"en_US.utf8\", LC_CTYPE \"C\")",
        ),
        (
            default,
            ["i", "", "", "en"],
            "pg_catalog.\"default\" (icu \"en\")",
        ),
        (
            default,
            ["b", "", "", "C.UTF-8"],
            "pg_catalog.\"default\" (builtin \"C.UTF-8\")",
        ),
        (
            default,
            ["x", "", "", "y"],
            "pg_catalog.\"default\" (x \"y\")",
        ),
        (
            "pg_catalog.\"C\"",
            ["c", "C", "en_US.utf8", ""],
            "pg_catalog.\"C\"",
        ),
    ] {
        let mut moved = table(Vec::new(), Some(1));
        moved.columns[1].0.declared = "text".to_owned();
        moved.columns[1].0.collation = Some(Collation {
            name: name.to_owned(),
            provider: provider.to_owned(),
            deterministic: true,
            collate: collate.to_owned(),
            ctype: ctype.to_owned(),
            locale: locale.to_owned(),
            rules: String::new(),
        });
        let why = reordered(&moved, &id("cursor:0123456789abcdef:v")).expect("another ordering");
        let stands = format!("it stands now as \"v\" text COLLATE {named}");
        assert!(why.ends_with(&stands), "{stands} in {why}");
    }
}

/// A cursor column whose name, escaped, takes its id past 256 bytes is refused as the SDK refuses
/// a partition no `PartitionId` takes, `Config` coded `partition_id_invalid`, naming the table and
/// the column, the id's refusal its cause, the SDK's limit its limit and a shorter name its hint,
/// where a name of 63 bytes, all escaped, fits: 7 bytes of `cursor:`, the tag and a `:`, and three
/// for each byte of the name, 213 bytes in all.
#[test]
fn a_cursor_column_whose_name_takes_no_id_is_refused() {
    let mut longest = table(Vec::new(), Some(2));
    longest.columns[2].0.name = "\u{2603}".repeat(21);
    assert_eq!(longest.columns[2].0.name.len(), 63);
    let made = cursor(&longest).unwrap().unwrap();
    assert_eq!(
        made.as_str().len(),
        "cursor:".len() + TAG_BYTES + 1 + 3 * 63
    );
    assert_eq!(made.as_str().len(), 213);
    let mut past = table(Vec::new(), Some(2));
    past.columns[2].0.name = "\u{2603}".repeat(27);
    let error = cursor(&past).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
    assert_eq!(error.code(), Some(PARTITION_ID_INVALID), "{error}");
    assert_eq!(
        error.hint(),
        Some("name a cursor column of a shorter name"),
        "{error}"
    );
    let limit = LimitExceeded::new(
        "partition id bytes",
        MAX_PARTITION_ID_BYTES,
        7_usize + 16 + 1 + 3 * 81,
    );
    assert_eq!(error.limit(), Some(limit), "{error}");
    let refused =
        std::error::Error::source(&error).and_then(|cause| cause.downcast_ref::<IdError>());
    assert_eq!(refused.and_then(IdError::limit), Some(limit), "{error}");
    assert_eq!(
        error.to_string(),
        format!(
            "the table \"public\".\"t\": the cursor column \"{}\": no partition takes its name: \
             partition id is 267 bytes; the limit is 256",
            "\u{2603}".repeat(27)
        )
    );
    let error = Part::of(&past, &Partition::new(PartitionId::whole())).unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Config, "{error}");
}

/// A character of a bound, drawn most often from what escaping turns on: `%`, `:`, hex digits of
/// either case, a space, a tab, a quote, a control and a character past ASCII.
fn bound_character() -> impl Strategy<Value = char> {
    let turning = vec![
        '%', ':', ' ', '\t', '"', 'a', 'F', '0', '9', '~', '\u{7f}', '\u{e9}',
    ];
    prop_oneof![
        3 => prop::sample::select(turning),
        2 => prop::char::range('!', '~'),
        1 => any::<char>(),
    ]
}

/// A text of as many characters as `size` says: a bound of a range, or any text an id holds
/// escaped.
fn bound(size: impl Into<prop::collection::SizeRange>) -> impl Strategy<Value = String> {
    prop::collection::vec(bound_character(), size)
        .prop_map(|characters| characters.into_iter().collect())
}

/// What [`escaped`] never writes in a bound: an escape of a byte it leaves bare, or in lower case,
/// an escape cut short or not of hex, a bare `%` or `:`, a character past ASCII, and a byte that is
/// not UTF-8 alone.
const NEVER_WRITTEN: [&str; 11] = [
    "%41", "%31", "%22", "%3a", "%c3%a4", "%", ":", "%4", "%4g", "\u{e9}", "%FF",
];

/// The places in `written`, a bound as [`escaped`] writes it, between a byte or an escape and the
/// next, its start and its end among them.
fn places(written: &str) -> Vec<usize> {
    let mut places = vec![0];
    let mut at = 0;
    while at < written.len() {
        at += if written.as_bytes()[at] == b'%' { 3 } else { 1 };
        places.push(at);
    }
    places
}

proptest! {
    #![proptest_config(properties(256))]

    /// Any text escapes to printable ASCII that holds no `:`, which parts an id, and reads back
    /// as itself.
    #[test]
    fn a_bound_escapes_to_printable_ascii_with_no_colon_and_reads_back(text in bound(0..=24)) {
        let written = escaped(&text);
        prop_assert!(
            written.bytes().all(|byte| byte.is_ascii_graphic() && byte != b':'),
            "{:?} escapes to {:?}",
            text,
            written
        );
        prop_assert_eq!(unescaped(&written), Some(text));
    }

    /// A range whose id fits parses back from it under its tag, and under no other tag; a range
    /// with no id has an empty bound, or bounds that take its id past the SDK's limit.
    #[test]
    fn a_range_parses_back_from_its_id_under_its_tag_alone(
        low in prop::option::of(bound(0..=10)),
        high in prop::option::of(bound(0..=10)),
        tag in "[0-9a-f]{16}",
        other in "[0-9a-f]{16}",
    ) {
        let range = Range { low, high };
        let Some(id) = range.id(&tag) else {
            let bounds = [&range.low, &range.high].map(Option::as_deref);
            let empty = bounds.contains(&Some(""));
            let written: usize = bounds.iter().flatten().map(|bound| escaped(bound).len()).sum();
            let length = "r:".len() + TAG_BYTES + "::".len() + written;
            prop_assert!(empty || length > MAX_PARTITION_ID_BYTES, "{:?} has no id", range);
            return Ok(());
        };
        prop_assert_eq!(Range::parse(&id, &tag), Some(range));
        if other != tag {
            prop_assert_eq!(Range::parse(&id, &other), None);
        }
    }

    /// Any printable id parses under a tag to none, or to a range whose id is the id it parsed,
    /// and never panics: in each case the id a range writes, which parses; that id with each of
    /// [`NEVER_WRITTEN`] put in its low bound, at a place between a byte or an escape and the
    /// next; and any printable text.
    #[test]
    fn any_printable_id_parses_to_none_or_to_a_range_that_writes_it_back(
        low in prop::option::of(bound(1..=6)),
        high in prop::option::of(bound(1..=6)),
        tag in prop::sample::select(vec![K, AT]),
        place in any::<prop::sample::Index>(),
        text in "\\PC{1,40}",
    ) {
        let range = Range { low, high };
        let Some(written) = range.id(tag) else {
            return Err(TestCaseError::fail(format!("{range:?} has no id")));
        };
        prop_assert_eq!(Range::parse(&written, tag), Some(range.clone()));
        let low = escaped(range.low.as_deref().unwrap_or_default());
        let high = escaped(range.high.as_deref().unwrap_or_default());
        let places = places(&low);
        let (before, after) = low.split_at(places[place.index(places.len())]);
        let mut ids = vec![written];
        for never in NEVER_WRITTEN {
            let edited = format!("r:{tag}:{before}{never}{after}:{high}");
            ids.push(PartitionId::parse(edited).expect("a printable id within the limit"));
        }
        ids.extend(PartitionId::parse(text).ok());
        for id in &ids {
            for tag in [K, AT] {
                if let Some(parsed) = Range::parse(id, tag) {
                    prop_assert_eq!(parsed.id(tag), Some(id.clone()), "under {}", tag);
                }
            }
        }
    }
}
