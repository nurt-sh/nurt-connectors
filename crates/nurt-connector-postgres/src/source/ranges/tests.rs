//! Key ranges apart from a server, by examples and by properties over drawn keys: the points a
//! split takes from a histogram, how many ranges a table's size asks for, and how a plan from state
//! covers what its ranges leave out.

pub(crate) mod server;

use std::num::NonZeroU64;

use nurt_connector::codes::VALUE_REFUSED;
use nurt_connector::{ConnectorError, ConnectorErrorKind};
use proptest::prelude::*;

use super::{
    Histogram, MAX_RANGES, RANGE_BYTES, count, covered, parted, placed, points, ranked, splits,
    weighed,
};
use crate::source::part::{BOUND_BYTES, Range};

fn range(low: Option<&str>, high: Option<&str>) -> Range {
    Range {
        low: low.map(ToOwned::to_owned),
        high: high.map(ToOwned::to_owned),
    }
}

/// A table is read in one range a range's bytes of its size, `RANGE_BYTES` or any other a bench
/// gives the source, at least one and at most `MAX_RANGES`.
#[test]
fn a_table_s_size_asks_for_a_range_a_range_s_bytes() {
    let sixteen = NonZeroU64::new(16 << 20).unwrap();
    for range_bytes in [RANGE_BYTES, sixteen, NonZeroU64::MIN] {
        let bytes = range_bytes.get();
        assert_eq!(count(0, range_bytes), 1);
        assert_eq!(count(1, range_bytes), 1);
        assert_eq!(count(bytes, range_bytes), 1);
        assert_eq!(count(bytes + 1, range_bytes), 2);
        assert_eq!(count(3 * bytes, range_bytes), 3);
        let most = u64::try_from(MAX_RANGES).unwrap();
        assert_eq!(count(most * bytes, range_bytes), MAX_RANGES);
        assert_eq!(count(u64::MAX, range_bytes), MAX_RANGES);
    }
    // A size a range of the default reads whole is two ranges of half its bytes.
    assert_eq!(count(RANGE_BYTES.get(), sixteen), 2);
    assert_eq!(count(RANGE_BYTES.get(), NonZeroU64::MAX), 1);
}

fn texts(bounds: &[&str]) -> Vec<String> {
    bounds.iter().map(|bound| (*bound).to_owned()).collect()
}

/// `bounds`, distinct in the column's order, as one histogram's: each bucket weighs alike, and its
/// first bound ends none.
fn evenly(bounds: &[String]) -> Vec<(String, u128)> {
    bounds
        .iter()
        .enumerate()
        .map(|(place, bound)| (bound.clone(), u128::from(place > 0)))
        .collect()
}

/// A split takes as points the histogram's bounds that part it into as many ranges as it asks
/// for, of about as many rows each, never its first or last, which hold its least and its most;
/// fewer where the histogram holds fewer, and none it could not name in an id.
#[test]
fn a_split_takes_its_points_from_the_histogram_evenly() {
    let histogram = texts(&["0", "10", "20", "30", "40", "50", "60", "70", "80"]);
    let even = evenly(&histogram);
    assert_eq!(points(&even, 1), Vec::<String>::new());
    assert_eq!(points(&even, 2), texts(&["40"]));
    assert_eq!(points(&even, 4), texts(&["20", "40", "60"]));
    assert_eq!(points(&even, 3), texts(&["20", "50"]));
    assert_eq!(points(&even, 8), histogram[1..8].to_vec());
    assert_eq!(points(&even, 64), histogram[1..8].to_vec());
    // Two bounds part nothing between them, and one or none, less.
    assert_eq!(
        points(&evenly(&texts(&["0", "1"])), 4),
        Vec::<String>::new()
    );
    assert_eq!(points(&evenly(&texts(&["0"])), 4), Vec::<String>::new());
    assert_eq!(points(&[], 4), Vec::<String>::new());
    // A point too long for an id, or empty, is left out, and its neighbours take its rows.
    let long = "x".repeat(BOUND_BYTES + 1);
    let histogram = evenly(&texts(&["0", "1", &long, "", "4", "5"]));
    assert_eq!(points(&histogram, 5), texts(&["1", "4"]));
    let fit = "x".repeat(BOUND_BYTES);
    let histogram = evenly(&texts(&["0", &fit, "9"]));
    assert_eq!(points(&histogram, 2), texts(&[&fit]));
}

/// What a bucket of a histogram of `bytes` bytes and `buckets` buckets weighs.
fn bucket(bytes: u64, buckets: u64) -> u128 {
    (u128::from(bytes) << 32) / u128::from(buckets)
}

/// Histograms of a partitioned table's leaves weigh each bucket by its leaf's bytes, shared among
/// the leaf's buckets, at the bound that ends it; bounds equal by the column's order, from leaves
/// whose keys overlap, are one, the first's text kept, which the weights of the buckets each ends
/// add to; and a histogram's first bound ends none.
#[test]
fn leaves_weigh_each_bucket_by_their_bytes() {
    let small = Histogram {
        bounds: texts(&["0", "10", "20"]),
        bytes: 1,
    };
    let large = Histogram {
        bounds: texts(&["100", "110", "120", "130", "140"]),
        bytes: 9,
    };
    let (s, l) = (bucket(1, 2), bucket(9, 4));
    let weighed_out = weighed(&[small, large], &[1, 2, 3, 4, 5, 6, 7, 8]);
    let expected: Vec<(String, u128)> = [
        ("0", 0),
        ("10", s),
        ("20", s),
        ("100", 0),
        ("110", l),
        ("120", l),
        ("130", l),
        ("140", l),
    ]
    .into_iter()
    .map(|(bound, weight)| (bound.to_owned(), weight))
    .collect();
    assert_eq!(weighed_out, expected);
    let overlapping = [
        Histogram {
            bounds: texts(&["0", "50", "100"]),
            bytes: 1,
        },
        Histogram {
            bounds: texts(&["0", "50.0", "100"]),
            bytes: 3,
        },
        Histogram {
            bounds: texts(&["70"]),
            bytes: 5,
        },
    ];
    let both = bucket(1, 2) + bucket(3, 2);
    assert_eq!(
        weighed(&overlapping, &[1, 2, 4, 1, 2, 4, 3]),
        vec![
            ("0".to_owned(), 0),
            ("50".to_owned(), both),
            ("70".to_owned(), 0),
            ("100".to_owned(), both),
        ]
    );
}

/// A split by weighed bounds takes as points the last bounds whose weight below them does not pass
/// each of as many equal shares of the whole as it asks ranges for, so a larger leaf takes more
/// of the ranges.
#[test]
fn a_split_takes_its_points_at_equal_shares_of_the_weight() {
    let small = Histogram {
        bounds: texts(&["0", "10", "20"]),
        bytes: 1,
    };
    let large = Histogram {
        bounds: texts(&["100", "110", "120", "130", "140"]),
        bytes: 9,
    };
    let weighed_out = weighed(&[small, large], &[1, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(points(&weighed_out, 2), texts(&["110"]));
    assert_eq!(
        points(&weighed_out, 5),
        texts(&["100", "110", "120", "130"])
    );
    // Bounds that weigh nothing, as of leaves of no bytes, part nothing: no share of no weight
    // passes the first, and none takes the last.
    let weightless: Vec<(String, u128)> = texts(&["0", "10", "20", "30"])
        .into_iter()
        .map(|bound| (bound, 0))
        .collect();
    assert_eq!(points(&weightless, 4), Vec::<String>::new());
    // Weighed alike, the same bounds part it elsewhere.
    let bounds: Vec<String> = weighed_out.into_iter().map(|(bound, _)| bound).collect();
    assert_eq!(
        points(&evenly(&bounds), 5),
        texts(&["10", "20", "110", "120"])
    );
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

/// Each bound takes the rank Postgres gives its place, from 1; a place Postgres ranks no bound
/// at, or a bound it gives no rank, is the source's own failure, never a rank of 0, which would
/// order the bound before every other.
#[test]
fn a_bound_postgres_did_not_rank_is_the_source_s_failure() {
    assert_eq!(placed(3, [(2, 5), (1, 4), (3, 5)]).unwrap(), [4, 5, 5]);
    assert_eq!(placed(0, []).unwrap(), Vec::<i64>::new());
    for ranked in [
        vec![(1, 4), (3, 5)],
        vec![(1, 4), (2, 4), (3, 5), (4, 6)],
        vec![(0, 1), (1, 1), (2, 2), (3, 3)],
    ] {
        let error = placed(3, ranked.clone()).unwrap_err();
        assert_eq!(
            error.kind(),
            ConnectorErrorKind::Internal,
            "{ranked:?}: {error}"
        );
    }
}

/// A split takes Postgres's ranks of its bounds, and leaves the table unsplit where Postgres
/// refused a bound as a value its column's type does not read; any other failure is a failure of
/// the plan.
#[test]
fn a_bound_its_type_refuses_leaves_a_table_unsplit() {
    assert_eq!(ranked(Ok(vec![2, 1])).unwrap(), Some(vec![2, 1]));
    let refused = ConnectorError::data("23514").with_code(VALUE_REFUSED);
    assert_eq!(ranked(Err(refused)).unwrap(), None);
    for (kind, code) in [
        (ConnectorErrorKind::Transient, Some("connection_lost")),
        (ConnectorErrorKind::Auth, Some("permission_denied")),
        (ConnectorErrorKind::Internal, None),
    ] {
        let failure = ConnectorError::new(kind, "a failure").with_code(code);
        let failed = ranked(Err(failure)).unwrap_err();
        assert_eq!((failed.kind(), failed.code()), (kind, code));
    }
}

/// The cases each property of the planner draws: `PROPTEST_CASES` where set, as a nightly sets it.
fn config() -> ProptestConfig {
    ProptestConfig {
        cases: nurt_testkit::cases(256),
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

/// `value` as a text of the key, after `zeros` leading zeros: texts that print apart and rank
/// alike, as `10` and `010` do.
fn key_text(value: i64, zeros: usize) -> String {
    let digits = format!("{}{}", "0".repeat(zeros), value.unsigned_abs());
    if value < 0 {
        format!("-{digits}")
    } else {
        digits
    }
}

/// A text of a key of few values, so that drawn ranges meet, overlap and hold none often.
fn key() -> impl Strategy<Value = String> {
    (-12_i64..12, 0_usize..3).prop_map(|(value, zeros)| key_text(value, zeros))
}

/// Ranges as a plan from state names them: some of those that part the key at drawn points, so
/// that they never overlap, or any ranges at all, which overlap or hold no key often; one or more,
/// in any order.
fn named() -> impl Strategy<Value = Vec<Range>> {
    let parts = (
        prop::collection::btree_set(-12_i64..12, 1..6),
        prop::collection::vec(0_usize..3, 7),
        prop::collection::vec(any::<bool>(), 7),
    )
        .prop_map(|(points, zeros, kept)| {
            let texts: Vec<String> = points
                .iter()
                .zip(&zeros)
                .map(|(point, zeros)| key_text(*point, *zeros))
                .collect();
            let mut ranges = parted(texts).into_iter().zip(&kept);
            // The first is kept where no other is, so that one at least is.
            let first = ranges.next().map(|(range, _)| range);
            let rest: Vec<Range> = ranges
                .filter(|(_, kept)| **kept)
                .map(|(range, _)| range)
                .collect();
            first
                .filter(|_| rest.is_empty() || kept[0])
                .into_iter()
                .chain(rest)
                .collect::<Vec<Range>>()
        });
    let drawn = prop::collection::vec(
        (prop::option::of(key()), prop::option::of(key()))
            .prop_map(|(low, high)| Range { low, high }),
        1..5,
    );
    prop_oneof![parts, drawn].prop_shuffle()
}

/// Where `range` starts and ends by the ranks of its bounds, an open end past every key.
fn span(range: &Range) -> (i64, i64) {
    (
        range.low.as_deref().map_or(i64::MIN, integer),
        range.high.as_deref().map_or(i64::MAX, integer),
    )
}

proptest! {
    #![proptest_config(config())]

    /// Points part the key from its open start to its open end, each range meeting the next at
    /// the next point, in the points' order.
    #[test]
    fn points_part_the_key_open_at_both_ends_each_range_meeting_the_next(
        points in prop::collection::btree_set(any::<i64>(), 0..12),
    ) {
        let points: Vec<String> = points.iter().map(ToString::to_string).collect();
        let ranges = parted(points.clone());
        if points.is_empty() {
            prop_assert!(ranges.is_empty(), "{:?}", ranges);
            return Ok(());
        }
        prop_assert_eq!(ranges.len(), points.len() + 1);
        prop_assert_eq!(&ranges[0].low, &None);
        prop_assert_eq!(&ranges[points.len()].high, &None);
        for (pair, point) in ranges.windows(2).zip(&points) {
            prop_assert_eq!(pair[0].high.as_ref(), Some(point));
            prop_assert_eq!(pair[1].low.as_ref(), Some(point));
        }
    }

    /// A plan from state covers the key from its open start to its open end in ranges sorted by
    /// their bounds' ranks, each meeting the next, every range it names among them; and answers
    /// none exactly where two of them overlap or one holds no key.
    #[test]
    fn a_plan_from_state_covers_the_key_or_answers_none_where_ranges_overlap(named in named()) {
        let spans: Vec<(i64, i64)> = named.iter().map(span).collect();
        let empty = spans.iter().any(|(low, high)| low >= high);
        let overlap = spans.iter().enumerate().any(|(at, one)| {
            spans[at + 1..]
                .iter()
                .any(|other| one.0.max(other.0) < one.1.min(other.1))
        });
        let Some(ranges) = covered(named.clone(), &integer) else {
            prop_assert!(empty || overlap, "no plan of {:?}", named);
            return Ok(());
        };
        prop_assert!(!empty && !overlap, "{:?} covers {:?}", ranges, named);
        prop_assert_eq!(&ranges[0].low, &None, "{:?}", ranges);
        prop_assert_eq!(&ranges[ranges.len() - 1].high, &None, "{:?}", ranges);
        for pair in ranges.windows(2) {
            let (this, next) = (span(&pair[0]), span(&pair[1]));
            prop_assert!(this.0 < this.1 && next.0 < next.1, "{:?}", pair);
            prop_assert!(this.0 < next.0, "out of order: {:?}", pair);
            prop_assert!(pair[0].high.is_some() && this.1 == next.0, "apart: {:?}", pair);
        }
        for range in &named {
            prop_assert!(ranges.contains(range), "{:?} leaves out {:?}", ranges, range);
        }
    }

    /// A split takes fewer points than the ranges it asks for, each a bound of the histogram
    /// other than its first and its last, in the column's order, each once.
    #[test]
    fn a_split_takes_fewer_points_than_ranges_rising_and_never_an_end_bound(
        values in prop::collection::btree_set(-1_000_i64..1_000, 0..40),
        weights in prop::collection::vec(
            prop_oneof![Just(0_u64), 0_u64..4, any::<u64>()],
            40,
        ),
        ranges in 1_usize..=40,
    ) {
        let bounds: Vec<(String, u128)> = values
            .iter()
            .zip(&weights)
            .map(|(value, weight)| (value.to_string(), u128::from(*weight)))
            .collect();
        let taken = points(&bounds, ranges);
        prop_assert!(taken.len() < ranges, "{} points for {} ranges", taken.len(), ranges);
        let inner: Vec<&str> = bounds
            .get(1..bounds.len().saturating_sub(1))
            .unwrap_or_default()
            .iter()
            .map(|(bound, _)| bound.as_str())
            .collect();
        for point in &taken {
            prop_assert!(inner.contains(&point.as_str()), "{} of {:?}", point, bounds);
        }
        let ranks: Vec<i64> = taken.iter().map(|point| integer(point)).collect();
        prop_assert!(ranks.windows(2).all(|pair| pair[0] < pair[1]), "{:?}", taken);
    }

    /// Weighing histograms keeps the weight of every bucket, the bytes of each histogram's table
    /// shared among its buckets, and of bounds equal by rank keeps one, in rank order.
    #[test]
    fn weighing_keeps_the_weight_of_every_bucket(
        histograms in prop::collection::vec(
            (prop::collection::vec(key(), 0..10), any::<u64>()),
            0..5,
        ),
    ) {
        let histograms: Vec<Histogram> = histograms
            .into_iter()
            .map(|(bounds, bytes)| Histogram { bounds, bytes })
            .collect();
        let ranks: Vec<i64> = histograms
            .iter()
            .flat_map(|histogram| histogram.bounds.iter().map(|bound| integer(bound)))
            .collect();
        let mut whole = 0_u128;
        for histogram in &histograms {
            let buckets = u64::try_from(histogram.bounds.len().saturating_sub(1)).unwrap();
            if buckets > 0 {
                whole += bucket(histogram.bytes, buckets) * u128::from(buckets);
            }
        }
        let weighed_out = weighed(&histograms, &ranks);
        let kept: u128 = weighed_out.iter().map(|(_, weight)| weight).sum();
        prop_assert_eq!(kept, whole);
        let ranked: Vec<i64> = weighed_out.iter().map(|(bound, _)| integer(bound)).collect();
        prop_assert!(ranked.windows(2).all(|pair| pair[0] < pair[1]), "{:?}", weighed_out);
    }
}
