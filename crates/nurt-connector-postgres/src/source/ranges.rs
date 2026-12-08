//! Key ranges: the partitions a table read by its key is read in, each a stretch of its key's
//! leading column whose bounds its id carries, so that a partition's rows are a function of its
//! id alone.
//!
//! A plan from empty state splits the table afresh, from `pg_stats`' histogram of the leading
//! column, one range a [`RANGE_BYTES`] of the table's size. State is empty exactly where no
//! position of the stream's full read has landed. A plan from state that is not empty names the
//! ranges its ids carry, and covers each stretch of the key they leave out with a range of its
//! own: it never splits again from statistics, which may have moved since. Postgres orders every
//! bound, by the column's own type. A table whose split is one range is one partition, `whole`.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::fmt::Write as _;

use nurt_connector::limits::QUOTED_BYTES;
use nurt_connector::{ConnectorError, Partition, PartitionId, Result, StreamState, text};
use tokio_postgres::Transaction;

use super::PostgresSource;
use super::catalog::{Table, TableKind, named};
use super::query::{PARTITION_INVALID, Text, array, typed};
use super::read::{begin, checked, locked};
use crate::connect::{VALUE_REFUSED, commit, failed_on};

/// The bytes of a table a range reads, about: a split reads a table in one range a `RANGE_BYTES`
/// of its size, as `pg_table_size` counts it.
pub(crate) const RANGE_BYTES: u64 = 32 << 20;

/// The most ranges a split reads a table in.
///
/// The engine holds the partitions an attempt's streams read at once to
/// [`MAX_PLAN_PARTITIONS`](nurt_connector::limits::MAX_PLAN_PARTITIONS), so a table takes few.
pub(crate) const MAX_RANGES: usize = 32;

/// The most bytes a partition id holds: the engine's limit, which `PartitionId::parse` holds an
/// id to and no constant names.
const ID_BYTES: usize = 256;

/// The most bytes one bound takes in an id, escaped: any two such bounds make an id.
const BOUND_BYTES: usize = (ID_BYTES - "r::".len()) / 2;

/// A range of the leading column of a table's key: from `low` (inclusive) to `high` (exclusive),
/// each the column's exact text, its type's output, and absent for an open end.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Range {
    /// Where the range starts: its least key, or none for the start of the key.
    pub low: Option<String>,
    /// Where the range ends, past its keys: or none for the end of the key.
    pub high: Option<String>,
}

impl Range {
    /// The partition id that names this range, `r:<low>:<high>`, each bound escaped to printable
    /// ASCII and an open end left empty; none where it would pass 256 bytes, or where a bound is
    /// empty, which its id could not tell from an open end.
    pub(crate) fn id(&self) -> Option<PartitionId> {
        let [low, high] = [&self.low, &self.high].map(|bound| match bound.as_deref() {
            Some("") => None,
            Some(bound) => Some(escaped(bound)),
            None => Some(String::new()),
        });
        let id = format!("r:{}:{}", low?, high?);
        if id.len() > ID_BYTES {
            return None;
        }
        PartitionId::parse(id).ok()
    }

    /// The range `id` names, as [`id`](Self::id) writes it; none for an id of another shape, or
    /// one no range writes.
    pub(crate) fn parse(id: &PartitionId) -> Option<Self> {
        let (low, high) = id.as_str().strip_prefix("r:")?.split_once(':')?;
        // An empty bound is an open end.
        let open = |bound: String| (!bound.is_empty()).then_some(bound);
        let range = Self {
            low: open(unescaped(low)?),
            high: open(unescaped(high)?),
        };
        (range.id().as_ref() == Some(id)).then_some(range)
    }
}

/// `bound` as an id holds it: each byte of printable ASCII as itself, but `%` and `:`, and every
/// other as `%` and its two upper-case hex digits.
fn escaped(bound: &str) -> String {
    let mut escaped = String::with_capacity(bound.len());
    for byte in bound.bytes() {
        if matches!(byte, b'!'..=b'~') && byte != b'%' && byte != b':' {
            escaped.push(char::from(byte));
        } else {
            write!(escaped, "%{byte:02X}").expect("writing to a string");
        }
    }
    escaped
}

/// The text `part` of an id holds, as [`escaped`] writes it: none where it holds an escape that
/// is not one, or bytes that are not UTF-8.
fn unescaped(part: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(part.len());
    let mut rest = part.as_bytes();
    while let Some((&byte, after)) = rest.split_first() {
        if byte == b'%' {
            let hex = std::str::from_utf8(after.get(..2)?).ok()?;
            bytes.push(u8::from_str_radix(hex, 16).ok()?);
            rest = &after[2..];
        } else {
            bytes.push(byte);
            rest = after;
        }
    }
    String::from_utf8(bytes).ok()
}

/// How many ranges a split reads a table of `size` bytes in: one a [`RANGE_BYTES`], at least one
/// and at most [`MAX_RANGES`].
fn count(size: u64) -> usize {
    let ranges = usize::try_from(size.div_ceil(RANGE_BYTES)).unwrap_or(usize::MAX);
    ranges.clamp(1, MAX_RANGES)
}

/// The points that part `histogram`, its distinct bounds in the column's order, into `ranges`
/// ranges of about as many of its rows each: at most `ranges - 1`, and as many as the histogram's
/// buckets part it into, less one, where those are fewer.
///
/// None is its first or last bound, which hold the least and the most of the rows it was drawn
/// from, and none is a bound an id cannot hold beside any other, or an empty one: a point left out
/// leaves its rows to its neighbours.
fn points(histogram: &[String], ranges: usize) -> Vec<String> {
    let buckets = histogram.len().saturating_sub(1);
    let ranges = ranges.min(buckets);
    let mut points = Vec::with_capacity(ranges);
    for place in 1..ranges {
        let point = &histogram[place * buckets / ranges];
        if !point.is_empty() && escaped(point).len() <= BOUND_BYTES {
            points.push(point.clone());
        }
    }
    points
}

/// Whether a split of a table into `ranges` ranges, by a histogram of `bounds` bounds, can part it
/// at all, so that Postgres is asked to order the bounds: two ranges at least, and three bounds,
/// since a split takes neither the first nor the last.
fn splits(ranges: usize, bounds: usize) -> bool {
    ranges >= 2 && bounds >= 3
}

/// The ranges `points`, in the column's order, part the key into: none where they are none.
fn parted(points: Vec<String>) -> Vec<Range> {
    if points.is_empty() {
        return Vec::new();
    }
    let mut ranges = Vec::with_capacity(points.len() + 1);
    let mut low: Option<String> = None;
    for point in points {
        ranges.push(Range {
            low: low.take(),
            high: Some(point.clone()),
        });
        low = Some(point);
    }
    ranges.push(Range { low, high: None });
    ranges
}

/// Where the ranges a plan from state names, taken in order, end so far.
enum Reached {
    /// They are none yet: at the start of the key.
    Start,
    /// Past the keys before this bound, which the next range starts at, or after.
    At(String),
    /// At the end of the key.
    End,
}

/// `named`, the ranges a plan from state names, in the column's order, `rank` placing each bound
/// in it, with a range of its own for each stretch of the key they leave out: before the first,
/// between two that do not meet, and after the last; none where two overlap, or one holds no key.
fn covered(mut named: Vec<Range>, rank: &impl Fn(&str) -> i64) -> Option<Vec<Range>> {
    let place = |bound: &Option<String>| bound.as_deref().map(rank);
    named.sort_by_key(|range| place(&range.low));
    let mut ranges = Vec::with_capacity(2 * named.len() + 1);
    let mut reached = Reached::Start;
    for range in named {
        if let (Some(low), Some(high)) = (place(&range.low), place(&range.high))
            && low >= high
        {
            return None;
        }
        let gap = match (&reached, &range.low) {
            (Reached::Start, None) => None,
            (Reached::Start, Some(_)) => Some(None),
            (Reached::At(at), Some(low)) if rank(at) < rank(low) => Some(Some(at.clone())),
            (Reached::At(at), Some(low)) if rank(at) == rank(low) => None,
            _ => return None,
        };
        if let Some(low) = gap {
            ranges.push(Range {
                low,
                high: range.low.clone(),
            });
        }
        reached = match &range.high {
            Some(high) => Reached::At(high.clone()),
            None => Reached::End,
        };
        ranges.push(range);
    }
    if let Reached::At(at) = reached {
        ranges.push(Range {
            low: Some(at),
            high: None,
        });
    }
    Some(ranges)
}

/// The partitions a plan of `table` from `state` reads, each one that ends.
///
/// A table not read by its key is one partition, `whole`, and so is one whose state names
/// `whole`. Otherwise a plan from empty state names the ranges [`split`] answers, or `whole` where
/// it answers fewer than two, and a plan from state the ranges [`replanned`] answers. A partition
/// `state` names that no plan of the table names is refused as `Data`, coded
/// `partition_invalid`, before anything is asked of the server.
///
/// The plan reads the server in a transaction of one snapshot that locks the table and refuses
/// it where `check` would, as a read does.
pub(crate) async fn planned(
    source: &PostgresSource,
    table: &Table,
    state: &StreamState,
) -> Result<Vec<Partition>> {
    let whole = PartitionId::whole();
    let ids: Vec<&PartitionId> = state.partitions.keys().collect();
    if !table.ranged() || ids.contains(&&whole) {
        return match ids.iter().find(|id| ***id != whole) {
            Some(id) => Err(unplanned(table, id)),
            None => Ok(vec![Partition::new(whole)]),
        };
    }
    let mut carried = Vec::with_capacity(ids.len());
    for id in &ids {
        match Range::parse(id) {
            Some(range) => carried.push(range),
            None => return Err(unplanned(table, id)),
        }
    }
    let subject = format!("table {}", named(&table.schema, &table.name));
    let mut pooled = source
        .readers
        .get()
        .await
        .map_err(|error| error.context(&subject))?;
    let ticket = pooled.ticket();
    let tx = begin(&mut pooled, &subject).await?;
    locked(&tx, table, &subject).await?;
    checked(&tx, table, &subject).await?;
    let fresh = carried.is_empty();
    let ranges = if fresh {
        split(&tx, table, &subject).await?
    } else {
        replanned(&tx, table, carried, &subject).await?
    };
    let committed = commit(tx, ticket)
        .await
        .map_err(failed_on(&subject, "ending the plan"))?;
    pooled.release(committed);
    if fresh && ranges.len() < 2 {
        return Ok(vec![Partition::new(whole)]);
    }
    let mut partitions = Vec::with_capacity(ranges.len());
    for range in &ranges {
        let Some(id) = range.id() else {
            return Err(ConnectorError::data(format!(
                "the state of the table {} names ranges of its key that leave out a stretch no \
                 id can name: reset the stream, so a new full read plans it again",
                named(&table.schema, &table.name)
            ))
            .with_code(PARTITION_INVALID));
        };
        partitions.push(Partition::new(id));
    }
    Ok(partitions)
}

/// The refusal of `id`, a partition the state of `table`'s stream names that no plan of it names.
fn unplanned(table: &Table, id: &PartitionId) -> ConnectorError {
    ConnectorError::data(format!(
        "the state of the table {} names the partition {}, which no plan of it names: reset the \
         stream, so a new full read plans it again",
        named(&table.schema, &table.name),
        text::quoted(id, QUOTED_BYTES),
    ))
    .with_code(PARTITION_INVALID)
}

/// What `pg_stats` holds of the column `$3` of the table `$1`.`$2`, the leading column of its key,
/// and how large the table is: the bounds of the column's histogram, each its text, in the
/// column's order; and the bytes of the table `$5`, as `pg_table_size` counts them, or of its
/// partitions, where `$4` says it is partitioned and its statistics are of their rows.
const STATISTICS: &str = "\
    SELECT (SELECT s.histogram_bounds::pg_catalog.text::pg_catalog.text[] \
            FROM pg_catalog.pg_stats AS s \
            WHERE s.schemaname = $1 AND s.tablename = $2 AND s.attname = $3 \
                AND s.inherited = $4), \
        COALESCE(CASE WHEN $4 \
            THEN (SELECT pg_catalog.sum(pg_catalog.pg_table_size(p.relid)) \
                FROM pg_catalog.pg_partition_tree($5::pg_catalog.oid::pg_catalog.regclass) AS p \
                WHERE p.isleaf) \
            ELSE pg_catalog.pg_table_size($5::pg_catalog.oid::pg_catalog.regclass) END, 0) \
            ::pg_catalog.int8";

/// The ranges a plan of `table` from empty state reads, in `tx`: from `pg_stats`' histogram of
/// the leading column of its key, one range a [`RANGE_BYTES`] of its size, at most
/// [`MAX_RANGES`]; none where the split is one range, as of a table never analysed, or whose
/// histogram parts nothing.
///
/// Postgres places the histogram's bounds in the column's order, and of bounds equal by it a split
/// takes one. A failure is named by `subject`.
pub(crate) async fn split(
    tx: &Transaction<'_>,
    table: &Table,
    subject: &str,
) -> Result<Vec<Range>> {
    let lead = &table.columns[table.key[0]].0.name;
    let inherited = table.kind == TableKind::Partitioned;
    let row = tx
        .query_one(
            STATISTICS,
            &[&table.schema, &table.name, lead, &inherited, &table.oid],
        )
        .await
        .map_err(failed_on(subject, "reading the table's statistics"))?;
    let (histogram, size): (Option<Vec<String>>, i64) = (row.get(0), row.get(1));
    let histogram = histogram.unwrap_or_default();
    let ranges = count(u64::try_from(size).unwrap_or_default());
    if !splits(ranges, histogram.len()) {
        return Ok(Vec::new());
    }
    let ranks = rank(tx, table, &histogram, subject).await?;
    let mut distinct: BTreeMap<i64, String> = BTreeMap::new();
    for (bound, rank) in histogram.into_iter().zip(ranks) {
        distinct.entry(rank).or_insert(bound);
    }
    let sorted: Vec<String> = distinct.into_values().collect();
    Ok(parted(points(&sorted, ranges)))
}

/// The ranges a plan of `table` from state reads, in `tx`: `named`, the ranges its ids carry, and
/// one for each stretch of the key they leave out, in the column's order.
///
/// Ranges that overlap, or bounds the column's type does not read, are no plan's, and are refused
/// as `Data`, coded `partition_invalid`. A failure is named by `subject`.
pub(crate) async fn replanned(
    tx: &Transaction<'_>,
    table: &Table,
    carried: Vec<Range>,
    subject: &str,
) -> Result<Vec<Range>> {
    let mut bounds: Vec<String> = Vec::with_capacity(2 * carried.len());
    for range in &carried {
        bounds.extend(range.low.iter().chain(&range.high).cloned());
    }
    let refused = || {
        ConnectorError::data(format!(
            "the state of the table {} names ranges of its key no plan of it names: reset the \
             stream, so a new full read plans it again",
            named(&table.schema, &table.name)
        ))
        .with_code(PARTITION_INVALID)
    };
    let ranks = match rank(tx, table, &bounds, subject).await {
        Ok(ranks) => ranks,
        Err(error) if error.code() == Some(VALUE_REFUSED) => return Err(refused()),
        Err(error) => return Err(error),
    };
    let places: BTreeMap<String, i64> = bounds.into_iter().zip(ranks).collect();
    let rank = |bound: &str| places.get(bound).copied().unwrap_or_default();
    covered(carried, &rank).ok_or_else(refused)
}

/// The place of each of `bounds`, texts of the leading column of `table`'s key, in the column's
/// order, as Postgres orders its type: its dense rank, equal for bounds equal by it.
///
/// The bounds are bound as one array, in text, which Postgres reads as an array of the column's
/// type, each taken by its subscript: `unnest` in a `FROM` would spread a composite's fields. A
/// bound the type does not read is refused, a `Data` error coded `value_refused`; any failure is
/// named by `subject`.
async fn rank(
    tx: &Transaction<'_>,
    table: &Table,
    bounds: &[String],
    subject: &str,
) -> Result<Vec<i64>> {
    let statement = format!(
        "SELECT s.place, pg_catalog.dense_rank() OVER (ORDER BY (b.bounds)[s.place]) \
         FROM (SELECT {} AS bounds) AS b, \
             pg_catalog.generate_subscripts(b.bounds, 1) AS s(place)",
        typed(table, table.key[0], 1)
    );
    let texts: Vec<&str> = bounds.iter().map(String::as_str).collect();
    let array = array(&texts);
    let rows = tx
        .query(&statement, &[&Text(&array)])
        .await
        .map_err(failed_on(subject, "ordering the bounds of its ranges"))?;
    let mut ranks = vec![0; bounds.len()];
    for row in rows {
        let (place, rank): (i32, i64) = (row.get(0), row.get(1));
        if let Some(slot) = usize::try_from(place - 1)
            .ok()
            .and_then(|place| ranks.get_mut(place))
        {
            *slot = rank;
        }
    }
    Ok(ranks)
}
