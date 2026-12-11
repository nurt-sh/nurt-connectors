//! The engine's passthrough bench's ten mixed columns, named, typed and valued as the engine's
//! fixtures make them, built through `nurt-testkit`'s value model: what the destination's bench
//! loads and the source's bench reads.

use nurt_connector::arrow_array::ArrayRef;
use nurt_connector::{LogicalType, TimeUnit};
use nurt_testkit::drawn::{Encoding, Scalar, Shape, array};

/// The ten mixed columns' names, in the order the engine's fixtures make them.
pub(crate) const MIXED: [&str; 10] = ["id", "a", "b", "x", "y", "name", "city", "at", "flag", "n"];

/// The logical type of the mixed column of `kind`: three 64-bit integers, two floats, two short
/// strings, a timestamp, a boolean and a 32-bit integer.
pub(crate) fn mixed_type(kind: usize) -> LogicalType {
    match kind {
        0..=2 => LogicalType::Int64,
        3 | 4 => LogicalType::Float64,
        5 | 6 => LogicalType::Utf8,
        7 => utc(),
        8 => LogicalType::Bool,
        _ => LogicalType::Int32,
    }
}

/// A timestamp in microseconds, in UTC.
pub(crate) fn utc() -> LogicalType {
    LogicalType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

/// The value of the mixed column of `kind` in the row `id`, every value but the id shifted by
/// `shift`, as the engine's fixtures make it.
fn mixed_value(kind: usize, shift: u8, id: i64) -> Scalar {
    let round = i64::from(shift);
    let float = |factor: f64| {
        Scalar::Float64(f64::from(u32::try_from(id).unwrap_or(0)) * factor + f64::from(shift))
    };
    let text = |prefix: &str| match shift {
        0 => Scalar::Utf8(format!("{prefix}-{id:08}")),
        _ => Scalar::Utf8(format!("{prefix}{shift}-{id:08}")),
    };
    match kind {
        0 => Scalar::Int(id),
        1 => Scalar::Int(id * 7 + round),
        2 => Scalar::Int(id * 13 + round),
        3 => float(0.5),
        4 => float(1.25),
        5 => text("user"),
        6 => text("city"),
        7 => Scalar::Temporal(1_790_000_000_000_000 + id + round),
        8 => Scalar::Bool((id + round) % 3 == 0),
        _ => Scalar::Int((id + round) % 1000),
    }
}

/// The mixed columns of the rows `ids`, each shifted by `shift`; a row whose shift is `None` holds
/// its id alone.
pub(crate) fn mixed(ids: &[i64], shifts: &[Option<u8>]) -> Vec<(String, ArrayRef)> {
    let mut columns = Vec::with_capacity(MIXED.len());
    for (kind, name) in MIXED.iter().enumerate() {
        let shape = Shape {
            logical: mixed_type(kind),
            encoding: Encoding::Plain,
            children: Vec::new(),
        };
        let values: Vec<Scalar> = ids
            .iter()
            .zip(shifts)
            .map(|(id, shift)| match (kind, shift) {
                (0, _) => Scalar::Int(*id),
                (_, Some(shift)) => mixed_value(kind, *shift, *id),
                (_, None) => Scalar::Null,
            })
            .collect();
        let values: Vec<&Scalar> = values.iter().collect();
        columns.push(((*name).to_owned(), array(&shape, &values)));
    }
    columns
}
