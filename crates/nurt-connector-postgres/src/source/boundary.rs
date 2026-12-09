//! Checkpoints of a read by a cursor column: only between rows of different values, by the
//! equality of the column's own type, so that rows sharing a value are never split across a
//! resume, read twice or passed over.

#[cfg(test)]
mod tests;

use nurt_connector::arrow_array::cast::AsArray as _;
use nurt_connector::arrow_array::{Array as _, RecordBatch};
use nurt_connector::{ConnectorError, Result};

use super::cursor::Position;
use super::query::ByCursor;

/// What a read by a cursor column pushes of each batch it decodes, and where it stands after.
///
/// Each row says whether it is the last of its value: whether the next row's value differs from
/// it, by the type's own equality, or no row follows. A batch's rows up to the last such row are
/// pushed, and the read checkpoints at that row's value after them; the rows after it are held,
/// and pushed before the next batch's. A batch that holds no such row has the rows held before it
/// pushed, with no checkpoint after them, and is held in turn: rows are held a batch at most, so
/// a run of equal values longer than a batch is pushed in pieces, and checkpointed once it ends.
/// The last row a read reads is the last of its value, so a read that reads rows ends at a
/// checkpoint, and one that reads none sends nothing.
#[derive(Debug)]
pub(crate) struct Boundaries {
    /// Where each batch holds a row's value and whether the row is the last of it.
    by: ByCursor,
    /// The rows after the last row of a value read so far, to push before the next batch's.
    held: Option<RecordBatch>,
}

/// What a read pushes of a batch, and where it stands after.
#[derive(Debug, Default)]
pub(crate) struct Taken {
    /// The batches to push, in order.
    pub pushed: Vec<RecordBatch>,
    /// The value of the last row pushed, where it is the last of its value, which the read
    /// checkpoints at after the batches; none where the read may not checkpoint after them.
    pub reached: Option<Position>,
}

impl Boundaries {
    /// The checkpoints of a read whose batches hold what `by` says where.
    pub(crate) fn new(by: ByCursor) -> Self {
        Self { by, held: None }
    }

    /// What the read pushes of `batch`, the next it decodes, and where it stands after; refused as
    /// `Internal` where `batch` does not hold its rows' values and whether each is the last of its
    /// value as `by` says.
    pub(crate) fn take(&mut self, batch: RecordBatch) -> Result<Taken> {
        if batch.num_rows() == 0 {
            return Ok(Taken::default());
        }
        let last = self.last(&batch)?;
        let mut pushed: Vec<RecordBatch> = self.held.take().into_iter().collect();
        let Some(row) = last else {
            self.held = Some(batch);
            return Ok(Taken {
                pushed,
                reached: None,
            });
        };
        let reached = Position::Value(self.text(&batch, row)?);
        let after = row + 1;
        pushed.push(batch.slice(0, after));
        if after < batch.num_rows() {
            self.held = Some(batch.slice(after, batch.num_rows() - after));
        }
        Ok(Taken {
            pushed,
            reached: Some(reached),
        })
    }

    /// Refuses as `Internal` the end of a read that holds rows still: the last row a read reads
    /// is the last of its value, so its rows are pushed, and one pushed with no checkpoint after
    /// it would finish the partition, which would never be read again.
    pub(crate) fn finished(&self) -> Result<()> {
        match &self.held {
            Some(held) => Err(ConnectorError::internal(format!(
                "a read by its cursor column ended holding {} rows after the last of a value",
                held.num_rows()
            ))),
            None => Ok(()),
        }
    }

    /// The last row of `batch` that is the last of its value, where one is.
    fn last(&self, batch: &RecordBatch) -> Result<Option<usize>> {
        let flags = batch
            .column(self.by.last)
            .as_boolean_opt()
            .filter(|flags| flags.null_count() == 0)
            .ok_or_else(|| {
                ConnectorError::internal("whether a row is the last of its value was not read")
            })?;
        Ok((0..flags.len()).rev().find(|&row| flags.value(row)))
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
