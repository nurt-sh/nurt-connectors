//! Key ranges apart from a server: their ids, the points a split takes from a histogram, how many
//! ranges a table's size asks for, and how a plan from state covers what its ranges leave out.

mod server;

use nurt_connector::PartitionId;

use super::{
    BOUND_BYTES, ID_BYTES, MAX_RANGES, RANGE_BYTES, Range, count, covered, parted, points, splits,
};

fn range(low: Option<&str>, high: Option<&str>) -> Range {
    Range {
        low: low.map(ToOwned::to_owned),
        high: high.map(ToOwned::to_owned),
    }
}

fn id(text: &str) -> PartitionId {
    PartitionId::parse(text).expect("a partition id")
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

/// A table is read in one range a `RANGE_BYTES` of its size, at least one and at most
/// `MAX_RANGES`.
#[test]
fn a_table_s_size_asks_for_a_range_a_range_s_bytes() {
    assert_eq!(count(0), 1);
    assert_eq!(count(1), 1);
    assert_eq!(count(RANGE_BYTES), 1);
    assert_eq!(count(RANGE_BYTES + 1), 2);
    assert_eq!(count(3 * RANGE_BYTES), 3);
    let most = u64::try_from(MAX_RANGES).unwrap();
    assert_eq!(count(most * RANGE_BYTES), MAX_RANGES);
    assert_eq!(count(u64::MAX), MAX_RANGES);
}

fn texts(bounds: &[&str]) -> Vec<String> {
    bounds.iter().map(|bound| (*bound).to_owned()).collect()
}

/// A split takes as points the histogram's bounds that part it into as many ranges as it asks
/// for, of about as many rows each, never its first or last, which hold its least and its most;
/// fewer where the histogram holds fewer, and none it could not name in an id.
#[test]
fn a_split_takes_its_points_from_the_histogram_evenly() {
    let histogram = texts(&["0", "10", "20", "30", "40", "50", "60", "70", "80"]);
    assert_eq!(points(&histogram, 1), Vec::<String>::new());
    assert_eq!(points(&histogram, 2), texts(&["40"]));
    assert_eq!(points(&histogram, 4), texts(&["20", "40", "60"]));
    assert_eq!(points(&histogram, 3), texts(&["20", "50"]));
    assert_eq!(points(&histogram, 8), histogram[1..8].to_vec());
    assert_eq!(points(&histogram, 64), histogram[1..8].to_vec());
    // Two bounds part nothing between them, and one or none, less.
    assert_eq!(points(&texts(&["0", "1"]), 4), Vec::<String>::new());
    assert_eq!(points(&texts(&["0"]), 4), Vec::<String>::new());
    assert_eq!(points(&[], 4), Vec::<String>::new());
    // A point too long for an id, or empty, is left out, and its neighbours take its rows.
    let long = "x".repeat(BOUND_BYTES + 1);
    let histogram = texts(&["0", "1", &long, "", "4", "5"]);
    assert_eq!(points(&histogram, 5), texts(&["1", "4"]));
    let fit = "x".repeat(BOUND_BYTES);
    assert_eq!(points(&texts(&["0", &fit, "9"]), 2), texts(&[&fit]));
}

/// A split asks Postgres to order a histogram's bounds only where it can part the table: into two
/// ranges at least, by three bounds at least, of which it takes neither the first nor the last.
#[test]
fn a_split_parts_a_table_only_into_two_ranges_by_three_bounds() {
    assert!(splits(2, 3));
    assert!(splits(32, 101));
    assert!(!splits(1, 101));
    assert!(!splits(2, 2));
    assert!(!splits(0, 0));
}

/// Points part the key into one range more than they are, from the start of the key to its end,
/// each range from a point to the next; none part it into none.
#[test]
fn points_part_the_key_from_its_start_to_its_end() {
    assert_eq!(parted(Vec::new()), Vec::<Range>::new());
    assert_eq!(
        parted(texts(&["10"])),
        vec![range(None, Some("10")), range(Some("10"), None)]
    );
    assert_eq!(
        parted(texts(&["10", "20"])),
        vec![
            range(None, Some("10")),
            range(Some("10"), Some("20")),
            range(Some("20"), None),
        ]
    );
}

/// Each text as the integer it holds, as Postgres would order bigints.
fn integer(text: &str) -> i64 {
    text.parse().expect("an integer")
}

/// A plan from state names the ranges its ids carry, and a range of its own for each stretch of
/// the key they leave out: before the first, between two that do not meet, and after the last.
#[test]
fn a_plan_from_state_covers_every_stretch_its_ranges_leave_out() {
    let named = vec![
        range(Some("50"), Some("70")),
        range(Some("10"), Some("20")),
        range(Some("20"), Some("30")),
    ];
    assert_eq!(
        covered(named, &integer),
        Some(vec![
            range(None, Some("10")),
            range(Some("10"), Some("20")),
            range(Some("20"), Some("30")),
            range(Some("30"), Some("50")),
            range(Some("50"), Some("70")),
            range(Some("70"), None),
        ])
    );
    // Open ends cover the key's ends, and a gap between two takes a bound from each.
    let named = vec![range(Some("70"), None), range(None, Some("10"))];
    assert_eq!(
        covered(named, &integer),
        Some(vec![
            range(None, Some("10")),
            range(Some("10"), Some("70")),
            range(Some("70"), None),
        ])
    );
    assert_eq!(
        covered(vec![range(None, None)], &integer),
        Some(vec![range(None, None)])
    );
    // Bounds that print apart and compare equal meet, by the column's order.
    let named = vec![range(None, Some("10")), range(Some("010"), None)];
    assert_eq!(covered(named.clone(), &integer), Some(named));
}

/// Ranges that overlap, or a range that holds no key, are no plan's: a plan from state answers
/// none.
#[test]
fn ranges_that_overlap_make_no_plan() {
    for named in [
        vec![range(None, Some("20")), range(Some("10"), None)],
        vec![range(None, Some("20")), range(None, Some("30"))],
        vec![range(Some("10"), None), range(Some("20"), Some("30"))],
        vec![range(Some("10"), Some("20")), range(Some("10"), Some("30"))],
        vec![range(None, None), range(Some("10"), Some("20"))],
        vec![range(Some("20"), Some("10"))],
        vec![range(Some("10"), Some("010"))],
    ] {
        assert_eq!(covered(named.clone(), &integer), None, "{named:?}");
    }
}
