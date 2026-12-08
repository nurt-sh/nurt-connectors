//! What a read's batches hold, from the source's settings and the limits of whoever takes them.

use std::num::NonZeroU32;

use nurt_connector::Limits;

use super::batch_limits;
use crate::types::BatchLimits;

fn rows(rows: u32) -> NonZeroU32 {
    NonZeroU32::new(rows).expect("rows")
}

/// A batch is ended at half a frame of values, so the SDK takes a full one whole rather than
/// cutting it and copying its pieces; a row may take a frame less what a frame keeps beside its
/// values, so the SDK takes every row the read does.
#[test]
fn a_batch_aims_at_half_a_frame_and_a_row_may_take_a_frame_less_what_it_keeps_beside() {
    let limits = batch_limits(rows(65_536), &Limits::default(), 10);
    assert_eq!(
        limits,
        BatchLimits {
            rows: 65_536,
            aim: 32 << 20,
            row_bytes: (64 << 20) - (64 << 10) - 10 * 128,
        }
    );
    let small = Limits {
        frame_bytes: 4 << 20,
        ..Limits::default()
    };
    let limits = batch_limits(rows(65_536), &small, 3);
    assert_eq!(
        (limits.aim, limits.row_bytes),
        (2 << 20, (4 << 20) - (64 << 10) - 3 * 128)
    );
    // A frame smaller than what it keeps beside a row holds no row.
    let tiny = Limits {
        frame_bytes: 1 << 10,
        ..Limits::default()
    };
    assert_eq!(batch_limits(rows(1), &tiny, 1).row_bytes, 0);
}

/// A batch holds no more rows than the source's `batch_rows`, the rows a batch of whoever takes it
/// holds, or the rows whose values a batch of theirs holds, a value a column; the SDK refuses a
/// batch of more rows, and cuts and copies one of more values.
#[test]
fn a_batch_holds_no_more_rows_than_its_taker_takes_or_its_values_allow() {
    let peer = Limits {
        batch_rows: 1_024,
        ..Limits::default()
    };
    assert_eq!(batch_limits(rows(65_536), &peer, 2).rows, 1_024);
    assert_eq!(batch_limits(rows(1_000), &peer, 2).rows, 1_000);
    let values = Limits {
        batch_values: 1 << 20,
        ..Limits::default()
    };
    assert_eq!(batch_limits(rows(65_536), &values, 100).rows, 10_485);
    assert_eq!(batch_limits(rows(65_536), &values, 16).rows, 65_536);
    // Rows of no column hold no value.
    let few = Limits {
        batch_values: 100,
        ..Limits::default()
    };
    assert_eq!(batch_limits(rows(65_536), &few, 0).rows, 65_536);
    assert_eq!(batch_limits(rows(65_536), &few, 1).rows, 100);
}
