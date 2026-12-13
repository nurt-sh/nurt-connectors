//! Key ranges: the partitions a table read by its key is read in, each a stretch of its key's
//! leading column whose bounds its id carries, so that a partition's rows are a function of its
//! id alone.
//!
//! A plan from empty state splits the table afresh, from `pg_stats`' histogram of the leading
//! column, or of a partitioned table's leaves where it keeps none of the table's own, one range a
//! [`RANGE_BYTES`] of the table's size, or a range of the size a bench gives the source. State is
//! empty exactly where no position of the stream's full read has landed. A plan from state that
//! is not empty names the ranges its ids carry, and covers each stretch of the key they leave out
//! with a range of its own: it never splits again from statistics, which may have moved since.
//! Postgres orders every bound, by the column's own type. A table whose split is one range is one
//! partition, `whole`.

#[cfg(test)]
pub(crate) mod tests;

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use nurt_connector::codes::VALUE_REFUSED;
use nurt_connector::{
    ConnectorError, ContextExt as _, Partition, PartitionId, Result, StreamState, Unsigned as _,
    in_quotes,
};
use tokio_postgres::Transaction;

use super::PostgresSource;
use super::catalog::{self, Table, TableKind};
use super::part::{self, PARTITION_INVALID, Range};
use super::query::{self, Text};
use super::snapshot;
use crate::connect::{commit, source_failed};

/// The bytes of a table a range reads, about: a split reads a table in one range a `RANGE_BYTES`
/// of its size, as `pg_table_size` counts it, where no bench gives the source another size.
pub(crate) const RANGE_BYTES: NonZeroU64 = NonZeroU64::new(32 << 20).expect("32 MiB is not zero");

/// The most ranges a split reads a table in.
///
/// The engine holds the partitions an attempt's streams read at once to
/// [`MAX_PLAN_PARTITIONS`](nurt_connector::limits::MAX_PLAN_PARTITIONS), so a table takes few.
const MAX_RANGES: usize = 32;

/// How many ranges a split reads a table of `size` bytes in: one a `range_bytes`, at least one and
/// at most [`MAX_RANGES`].
fn count(size: u64, range_bytes: NonZeroU64) -> usize {
    let ranges: usize = size.div_ceil(range_bytes.get()).saturating_into();
    ranges.clamp(1, MAX_RANGES)
}

/// A histogram of the leading column of a table's key, as `pg_stats` keeps it: its bounds, each
/// its text, in the column's order, and the bytes of the table whose rows it was drawn from.
#[derive(Debug)]
struct Histogram {
    /// The histogram's bounds, which part the rows it was drawn from into buckets of about as
    /// many rows each.
    bounds: Vec<String>,
    /// The bytes of its table, or of its leaf, as `pg_table_size` counts them.
    bytes: u64,
}

/// What a bucket of each of `histograms` weighs beside another's, by the bytes of its histogram's
/// table, scaled up, so that the buckets of one histogram weigh exactly alike.
const SCALE: u32 = 32;

/// The distinct bounds of `histograms`, in the column's order, each with what the buckets that
/// end at it weigh: `ranks` places each histogram's bounds in turn in the column's order, and of
/// bounds equal by it the first is kept.
///
/// Each bucket of a histogram weighs alike, its bytes shared among its buckets, so a histogram of
/// a larger table weighs more; its first bound ends none.
fn weighed(histograms: &[Histogram], ranks: &[i64]) -> Vec<(String, u128)> {
    let mut ranked: BTreeMap<i64, (String, u128)> = BTreeMap::new();
    let mut ranks = ranks.iter();
    for histogram in histograms {
        let buckets: u64 = histogram.bounds.len().saturating_sub(1).saturating_into();
        let weight = (u128::from(histogram.bytes) << SCALE)
            .checked_div(u128::from(buckets))
            .unwrap_or_default();
        for (place, (bound, &rank)) in histogram.bounds.iter().zip(&mut ranks).enumerate() {
            let entry = ranked.entry(rank).or_insert_with(|| (bound.clone(), 0));
            if place > 0 {
                entry.1 = entry.1.saturating_add(weight);
            }
        }
    }
    ranked.into_values().collect()
}

/// The points that part `bounds`, distinct bounds in the column's order each with what the rows
/// between it and the bound before it weigh, into `ranges` ranges of about as much weight each:
/// for each of the first `ranges - 1` of as many equal shares of the whole weight, the last bound
/// the weight up to which does not pass that many shares, once.
///
/// None is the first or last bound, which hold the least and the most of the rows the bounds
/// were drawn from, and none is a bound an id cannot hold beside any other, or an empty one: a
/// point left out leaves its rows to its neighbours.
fn points(bounds: &[(String, u128)], ranges: usize) -> Vec<String> {
    let Some((first, _)) = bounds.split_first() else {
        return Vec::new();
    };
    let shares: u128 = ranges.saturating_into();
    let whole = bounds
        .iter()
        .fold(0, |whole: u128, (_, weight)| whole.saturating_add(*weight));
    let mut points = Vec::with_capacity(ranges);
    let (mut at, mut reached) = (0, first.1);
    let mut taken = None;
    for share in 1..shares {
        let within = whole.saturating_mul(share);
        while let Some((_, weight)) = bounds.get(at + 1)
            && reached.saturating_add(*weight).saturating_mul(shares) <= within
        {
            at += 1;
            reached = reached.saturating_add(*weight);
        }
        if at == 0 || at + 1 == bounds.len() || taken == Some(at) {
            continue;
        }
        taken = Some(at);
        let point = &bounds[at].0;
        if Range::fits(point) {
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
/// A table with a cursor column is one partition, `cursor:<tag>:<column>`, from empty state and
/// from state alike, which the engine reads from where state leaves it. Any other table not read
/// by its key is one partition, `whole`, and one read by its key whose state names its whole,
/// `whole:<tag>`, is that one. Each id of a table read by an ordering carries its [`part::tag`], so
/// state written under another ordering names partitions no plan of the table names. Otherwise a plan
/// from empty state names the ranges [`split`] answers, or `whole` where it answers fewer than
/// two, and a plan from state the ranges [`replanned`] answers. A partition `state` names that no
/// plan of the table names, as a range a read left before the configuration named a cursor
/// column, is refused as `Data`, coded `partition_invalid`, before anything is asked of the
/// server: the engine plans every read but a new full one from the state it holds, and reading
/// around such a state could land rows twice.
///
/// The plan of a table read by its key reads the server in a transaction of one snapshot that
/// locks the table and refuses it where `check` would, as a read does.
pub(crate) async fn planned(
    source: &PostgresSource,
    table: &Table,
    state: &StreamState,
) -> Result<Vec<Partition>> {
    let ids: Vec<&PartitionId> = state.partitions.keys().collect();
    if let Some(cursor) = part::cursor(table)? {
        return match ids.iter().find(|id| ***id != cursor) {
            Some(id) => Err(unplanned(table, id)),
            None => Ok(vec![Partition::new(cursor)]),
        };
    }
    let whole = part::whole(table)?;
    if !table.ranged() || ids.contains(&&whole) {
        return match ids.iter().find(|id| ***id != whole) {
            Some(id) => Err(unplanned(table, id)),
            None => Ok(vec![Partition::new(whole)]),
        };
    }
    let tag = part::tag(table).unwrap_or_default();
    let mut carried = Vec::with_capacity(ids.len());
    for id in &ids {
        match Range::parse(id, &tag) {
            Some(range) => carried.push(range),
            None => return Err(unplanned(table, id)),
        }
    }
    let subject = format!("table {}", catalog::named(&table.schema, &table.name));
    let mut pooled = source.readers.get().await.about(&subject)?;
    let ticket = pooled.ticket();
    let snapshot::Taken { tx, .. } = snapshot::taken(&mut pooled, table, &subject).await?;
    let fresh = carried.is_empty();
    let ranges = if fresh {
        split(&tx, table, source.range_bytes, &subject).await?
    } else {
        replanned(&tx, table, carried, &subject).await?
    };
    // A ranking `split` saw refused, as `ranked` takes it, leaves the transaction aborted, and
    // its commit ends it as a rollback: nothing may run in it between the split and the commit.
    let committed = commit(tx, ticket)
        .await
        .map_err(source_failed("ending the plan"))
        .about(&subject)?;
    pooled.release(committed);
    if fresh && ranges.len() < 2 {
        return Ok(vec![Partition::new(whole)]);
    }
    let mut partitions = Vec::with_capacity(ranges.len());
    for range in &ranges {
        let Some(id) = range.id(&tag) else {
            return Err(ConnectorError::data(format!(
                "the state of the table {} names ranges of its key that leave out a stretch no \
                 id can name",
                catalog::named(&table.schema, &table.name)
            ))
            .with_code(PARTITION_INVALID)
            .with_hint(part::RESET));
        };
        partitions.push(Partition::new(id));
    }
    Ok(partitions)
}

/// The refusal of `id`, a partition the state of `table`'s stream names that no plan of it names,
/// as one a read by another cursor column left, which the message says the table is read by now,
/// or one written under another ordering of the columns its part is bounded or positioned by, as
/// [`part::reordered`] says.
fn unplanned(table: &Table, id: &PartitionId) -> ConnectorError {
    if let Some(why) = part::reordered(table, id) {
        return ConnectorError::data(format!(
            "the state of the table {} names the partition {}: {why}",
            catalog::named(&table.schema, &table.name),
            part::named(id),
        ))
        .with_code(PARTITION_INVALID)
        .with_hint(part::RESET);
    }
    let read = match part::cursor(table).ok().flatten() {
        Some(cursor) => format!(
            ": it is read by its cursor column, as the partition {}",
            in_quotes(&cursor)
        ),
        None => String::new(),
    };
    ConnectorError::data(format!(
        "the state of the table {} names the partition {}, which no plan of it names{read}",
        catalog::named(&table.schema, &table.name),
        part::named(id),
    ))
    .with_code(PARTITION_INVALID)
    .with_hint(part::RESET)
}

/// What `pg_stats` holds of the column `$3` of the table `$1`.`$2`, the leading column of its key,
/// and how large the table is: the bounds of the column's histogram, each its text, in the
/// column's order; and the bytes of the table `$5`, as `pg_table_size` counts them, or of its
/// partitions, where `$4` says it is partitioned and its statistics are of their rows, which only
/// an `ANALYZE` of the partitioned table itself keeps.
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

/// What `pg_stats` holds of the column `$2` of each leaf partition of the partitioned table `$1`,
/// the leading column of its key, that it keeps a histogram of, by the leaf's oid: the bounds of
/// the histogram, each its text, in the column's order, and the bytes of the leaf, as
/// `pg_table_size` counts them.
///
/// `pg_stats` shows the statistics of a leaf the role may select from alone.
const LEAVES: &str = "\
    SELECT s.histogram_bounds::pg_catalog.text::pg_catalog.text[], \
        pg_catalog.pg_table_size(p.relid) \
    FROM pg_catalog.pg_partition_tree($1::pg_catalog.oid::pg_catalog.regclass) AS p \
    JOIN pg_catalog.pg_class AS c ON c.oid = p.relid \
    JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace \
    JOIN pg_catalog.pg_stats AS s ON s.schemaname = n.nspname AND s.tablename = c.relname \
    WHERE p.isleaf AND s.attname = $2 AND NOT s.inherited AND s.histogram_bounds IS NOT NULL \
    ORDER BY p.relid";

/// The ranges a plan of `table` from empty state reads, in `tx`: from `pg_stats`' histogram of
/// the leading column of its key, one range a `range_bytes` of its size, at most
/// [`MAX_RANGES`]; none where the split is one range, as of a table never analysed, or whose
/// histogram parts nothing.
///
/// A partitioned table whose own statistics hold no histogram, as none do until it is itself
/// analysed, is split by the histograms of its leaves, each of its buckets weighing as much as
/// its leaf's bytes give it, and a leaf with none left out: the points only balance the ranges,
/// and the ranges cover the key whatever their points. Postgres places every bound in the
/// column's order, and of bounds equal by it a split takes one; a bound the column's type now
/// refuses leaves the table unsplit, as [`ranked`] says. A failure is about `subject`.
async fn split(
    tx: &Transaction<'_>,
    table: &Table,
    range_bytes: NonZeroU64,
    subject: &str,
) -> Result<Vec<Range>> {
    let lead = &table.columns[table.key[0]].0.name;
    let inherited = table.kind == TableKind::Partitioned;
    let reading = source_failed("reading the table's statistics");
    let row = tx
        .query_one(
            STATISTICS,
            &[&table.schema, &table.name, lead, &inherited, &table.oid],
        )
        .await
        .map_err(&reading)
        .about(subject)?;
    let histogram: Option<Vec<String>> = row.try_get(0).map_err(&reading).about(subject)?;
    let size: i64 = row.try_get(1).map_err(&reading).about(subject)?;
    let bytes = u64::try_from(size).unwrap_or_default();
    // A table too small for two ranges is read whole, whatever its leaves hold.
    let ranges = count(bytes, range_bytes);
    if ranges < 2 {
        return Ok(Vec::new());
    }
    let histograms = match histogram {
        Some(bounds) => vec![Histogram { bounds, bytes }],
        None => leaves(tx, table, subject).await?,
    };
    let bounds: Vec<&str> = histograms
        .iter()
        .flat_map(|histogram| histogram.bounds.iter().map(String::as_str))
        .collect();
    if !splits(ranges, bounds.len()) {
        return Ok(Vec::new());
    }
    let Some(ranks) = ranked(rank(tx, table, &bounds, subject).await)? else {
        return Ok(Vec::new());
    };
    Ok(parted(points(&weighed(&histograms, &ranks), ranges)))
}

/// `ranks`, Postgres's ranking of the bounds of a table's histograms, as a split takes it: none
/// where Postgres refused a bound as a value its column's type does not read, `value_refused`,
/// which leaves the table unsplit, one partition, `whole`; any other failure as it is.
///
/// `ANALYZE` reads the values the table holds, which a type can refuse later, as a domain's
/// constraint added `NOT VALID` refuses the rows that break it, and a split only balances the
/// ranges. The refusal leaves the transaction it ran in aborted, so the transaction runs nothing
/// more before it ends: its commit ends it as a rollback.
fn ranked(ranks: Result<Vec<i64>>) -> Result<Option<Vec<i64>>> {
    match ranks {
        Ok(ranks) => Ok(Some(ranks)),
        Err(error) if error.code() == Some(VALUE_REFUSED) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The histograms `pg_stats` keeps of the leading column of the key of `table` in its leaf
/// partitions, each with its leaf's bytes, read in `tx`; a failure is about `subject`.
///
/// A table that is not partitioned has none, as `pg_partition_tree` gives it no leaf.
async fn leaves(tx: &Transaction<'_>, table: &Table, subject: &str) -> Result<Vec<Histogram>> {
    let lead = &table.columns[table.key[0]].0.name;
    let reading = source_failed("reading its partitions' statistics");
    let rows = tx
        .query(LEAVES, &[&table.oid, lead])
        .await
        .map_err(&reading)
        .about(subject)?;
    let mut histograms = Vec::with_capacity(rows.len());
    for row in rows {
        let bounds: Vec<String> = row.try_get(0).map_err(&reading).about(subject)?;
        let size: i64 = row.try_get(1).map_err(&reading).about(subject)?;
        let bytes = u64::try_from(size).unwrap_or_default();
        histograms.push(Histogram { bounds, bytes });
    }
    Ok(histograms)
}

/// The ranges a plan of `table` from state reads, in `tx`: `named`, the ranges its ids carry, and
/// one for each stretch of the key they leave out, in the column's order.
///
/// Ranges that overlap, or bounds the column's type does not read, are no plan's, and are refused
/// as `Data`, coded `partition_invalid`. A failure is about `subject`.
async fn replanned(
    tx: &Transaction<'_>,
    table: &Table,
    carried: Vec<Range>,
    subject: &str,
) -> Result<Vec<Range>> {
    let mut bounds: Vec<&str> = Vec::with_capacity(2 * carried.len());
    for range in &carried {
        bounds.extend(range.low.iter().chain(&range.high).map(String::as_str));
    }
    let refused = || {
        ConnectorError::data(format!(
            "the state of the table {} names ranges of its key no plan of it names",
            catalog::named(&table.schema, &table.name)
        ))
        .with_code(PARTITION_INVALID)
        .with_hint(part::RESET)
    };
    let ranks = rank(tx, table, &bounds, subject)
        .await
        .map_err(|error| query::refusing_values(error, refused))?;
    let places: BTreeMap<String, i64> = bounds
        .into_iter()
        .map(ToOwned::to_owned)
        .zip(ranks)
        .collect();
    // `covered` asks the rank of a carried range's bound alone, and each of those is ranked.
    let rank = |bound: &str| places[bound];
    covered(carried, &rank).ok_or_else(refused)
}

/// The place of each of `bounds`, texts of the leading column of `table`'s key, in the column's
/// order, as Postgres orders its type: its dense rank, equal for bounds equal by it.
///
/// The bounds are bound as one array, in text, which Postgres reads as an array of the column's
/// type, each taken by its subscript: `unnest` in a `FROM` would spread a composite's fields. A
/// bound the type does not read is refused, a `Data` error coded `value_refused`; any failure is
/// about `subject`.
async fn rank(
    tx: &Transaction<'_>,
    table: &Table,
    bounds: &[&str],
    subject: &str,
) -> Result<Vec<i64>> {
    let statement = format!(
        "SELECT s.place, pg_catalog.dense_rank() OVER (ORDER BY (b.bounds)[s.place]) \
         FROM (SELECT {} AS bounds) AS b, \
             pg_catalog.generate_subscripts(b.bounds, 1) AS s(place)",
        query::typed(table, table.key[0], 1)
    );
    let array = query::array(bounds);
    let ordering = source_failed("ordering the bounds of its ranges");
    let rows = tx
        .query(&statement, &[&Text(&array)])
        .await
        .map_err(&ordering)
        .about(subject)?;
    let mut ranked: Vec<(i32, i64)> = Vec::with_capacity(rows.len());
    for row in rows {
        ranked.push((
            row.try_get(0).map_err(&ordering).about(subject)?,
            row.try_get(1).map_err(&ordering).about(subject)?,
        ));
    }
    placed(bounds.len(), ranked).about(subject)
}

/// The rank of each of `count` bounds, from `ranked`, Postgres's rank of the bound at each place,
/// from 1: refused as `Internal`, the source's own failure, where it ranks a place no bound is
/// at, or leaves a bound unranked, which no rank stands for.
fn placed(count: usize, ranked: impl IntoIterator<Item = (i32, i64)>) -> Result<Vec<i64>> {
    let mut ranks: Vec<Option<i64>> = vec![None; count];
    for (place, rank) in ranked {
        let slot = usize::try_from(place)
            .ok()
            .and_then(|place| place.checked_sub(1))
            .and_then(|index| ranks.get_mut(index));
        let Some(slot) = slot else {
            return Err(ConnectorError::internal(format!(
                "ordering the bounds of its ranges: Postgres ranked the place {place} of {count}"
            )));
        };
        *slot = Some(rank);
    }
    let ranks: Option<Vec<i64>> = ranks.into_iter().collect();
    ranks.ok_or_else(|| {
        ConnectorError::internal(format!(
            "ordering the bounds of its ranges: Postgres left a bound of {count} unranked"
        ))
    })
}
