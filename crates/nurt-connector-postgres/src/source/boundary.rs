//! Checkpoints of a read by a cursor column: only between rows of different values, by the
//! equality of the column's own type, so that rows sharing a value are never split across a
//! resume, read twice or passed over.

#[cfg(test)]
mod tests;

use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::types::Int64Type;
use nurt_connector::arrow_array::{Array as _, RecordBatch};
use nurt_connector::{ConnectorError, Result};

use super::cursor::Position;
use super::query::ByCursor;

/// What a read by a cursor column pushes of each batch it decodes, and where it stands after.
///
/// Each row holds the rank of its value among the values the read reads, which rows of one value,
/// by the type's own equality, share in whatever order they come: a run of equal values ends
/// where the next row's rank differs, or the read ends. A batch's rows up to the last row that
/// ends a run within it are pushed, and the read checkpoints at that row's value after them; the
/// rows after it are held, as the next batch says whether they end their run, and pushed before
/// its rows. A batch that ends no run has the rows held before it pushed, with no checkpoint after
/// them, and is held in turn: rows are held a batch at most, so a run of equal values longer than
/// a batch is pushed in pieces, and checkpointed once it ends. The read's end ends the run of its
/// last rows, which [`end`](Self::end) pushes with a checkpoint after them, so a read that reads
/// rows ends at a checkpoint, and one that reads none sends nothing.
#[derive(Debug)]
pub(crate) struct Boundaries {
    /// Where each batch holds a row's value and its rank.
    by: ByCursor,
    /// The rows after the last row known to end a run, to push before the next batch's.
    held: Option<RecordBatch>,
}

/// What a read pushes of a batch, and where it stands after.
#[derive(Debug, Default)]
pub(crate) struct Taken {
    /// The batches to push, in order.
    pub pushed: Vec<RecordBatch>,
    /// The value of the last row pushed, where it ends its run, which the read checkpoints at
    /// after the batches; none where the read may not checkpoint after them.
    pub reached: Option<Position>,
}

impl Boundaries {
    /// The checkpoints of a read whose batches hold what `by` says where.
    pub(crate) fn new(by: ByCursor) -> Self {
        Self { by, held: None }
    }

    /// What the read pushes of `batch`, the next it decodes, and where it stands after; refused as
    /// `Internal` where `batch` does not hold its rows' values and ranks as `by` says.
    pub(crate) fn take(&mut self, batch: RecordBatch) -> Result<Taken> {
        if batch.num_rows() == 0 {
            return Ok(Taken::default());
        }
        let ranks = self.ranks(&batch)?;
        let held = self.held.take();
        let before = match &held {
            Some(held) => Some(self.ranks(held)?[held.num_rows() - 1]),
            None => None,
        };
        let mut pushed: Vec<RecordBatch> = held.into_iter().collect();
        // The last row of the batch that the next row's rank shows ends its run.
        let ends = (0..ranks.len() - 1)
            .rev()
            .find(|&row| ranks[row] != ranks[row + 1]);
        let Some(row) = ends else {
            // No run ends within the batch: the rows held end theirs where its first rank differs.
            let reached = match (pushed.last(), before) {
                (Some(held), Some(rank)) if rank != ranks[0] => {
                    Some(self.value(held, held.num_rows() - 1)?)
                }
                _ => None,
            };
            self.held = Some(batch);
            return Ok(Taken { pushed, reached });
        };
        let reached = Position::Value(self.text(&batch, row)?);
        let after = row + 1;
        pushed.push(batch.slice(0, after));
        self.held = Some(batch.slice(after, batch.num_rows() - after));
        Ok(Taken {
            pushed,
            reached: Some(reached),
        })
    }

    /// What the read pushes as it ends, and where it stands after: the rows held, whose run the
    /// read's end ends, with a checkpoint at their value; nothing where it holds none.
    pub(crate) fn end(&mut self) -> Result<Taken> {
        let Some(held) = self.held.take() else {
            return Ok(Taken::default());
        };
        let reached = self.value(&held, held.num_rows() - 1)?;
        Ok(Taken {
            pushed: vec![held],
            reached: Some(reached),
        })
    }

    /// The rank of each row of `batch`'s value.
    fn ranks<'a>(&self, batch: &'a RecordBatch) -> Result<&'a [i64]> {
        let ranks = batch
            .column(self.by.rank)
            .as_primitive_opt::<Int64Type>()
            .filter(|ranks| ranks.null_count() == 0)
            .ok_or_else(|| ConnectorError::internal("the rank of a row's value was not read"))?;
        Ok(ranks.values())
    }

    /// The value of `batch`'s row `row`, as a checkpoint names it.
    fn value(&self, batch: &RecordBatch, row: usize) -> Result<Position> {
        Ok(Position::Value(self.text(batch, row)?))
    }

    /// The value of `batch`'s row `row`, as its text.
    fn text(&self, batch: &RecordBatch, row: usize) -> Result<String> {
        let texts = batch
            .column(self.by.text)
            .as_string_opt::<i32>()
            .filter(|texts| texts.is_valid(row))
            .ok_or_else(|| {
                ConnectorError::internal("a cursor value's text was not read as text")
            })?;
        Ok(texts.value(row).to_owned())
    }
}
