//! Pull-based, bounded admission without an executor task or background buffer.
use crate::{EnqueueRequest, Job, JobLoom, Result, invalid};

/// A stream of strict atomic batches. Each call to [Self::next] consumes
/// at most one chunk and awaits its acknowledgement. Drop it to stop intake.
#[must_use = "no input is consumed until next() is awaited"]
pub struct EnqueueChunks<'a, F> {
    loom: &'a JobLoom,
    size: usize,
    source: F,
    closed: bool,
}

impl JobLoom {
    /// Read asynchronous standalone inputs in chunks of 1–1024 Jobs.
    /// `Ok(None)` ends the source; input errors discard the incomplete chunk.
    /// Consume or persist each confirmed batch before requesting another.
    ///
    /// ```
    /// # async fn import(loom: &jobloom::JobLoom) -> jobloom::Result<()> {
    /// let mut inputs = 0..500;
    /// let mut chunks = loom.enqueue_chunks(64, async || {
    ///     inputs.next().map(|i| loom.enqueue("fetch", i)?.build()).transpose()
    /// })?;
    /// while let Some(batch) = chunks.next().await {
    ///     let confirmed = batch?;
    ///     // Persist or deliver the confirmed prefix before polling again.
    ///     assert!(!confirmed.is_empty());
    /// }
    /// # Ok(()) }
    /// ```
    pub fn enqueue_chunks<F>(&self, size: usize, source: F) -> Result<EnqueueChunks<'_, F>>
    where
        F: AsyncFnMut() -> Result<Option<EnqueueRequest>>,
    {
        if !(1..=1024).contains(&size) {
            return Err(invalid("chunk size must be 1..1024"));
        }
        Ok(EnqueueChunks {
            loom: self,
            size,
            source,
            closed: false,
        })
    }
}

impl<F: AsyncFnMut() -> Result<Option<EnqueueRequest>>> EnqueueChunks<'_, F> {
    /// Return a confirmed chunk, the first error, or None at end-of-stream.
    /// Dropping an in-flight future closes the stream. If a write could
    /// have been sent, reconcile its submission IDs at the original store.
    pub async fn next(&mut self) -> Option<Result<Vec<Job>>> {
        if std::mem::replace(&mut self.closed, true) {
            return None;
        }
        let mut items = Vec::with_capacity(self.size);
        while items.len() < self.size {
            match (self.source)().await {
                Ok(Some(item)) => match item.normalized() {
                    Ok(item) => items.push(item),
                    Err(err) => return Some(Err(err)),
                },
                Ok(None) => break,
                Err(err) => return Some(Err(err)),
            }
        }
        if items.is_empty() {
            return None;
        }
        let full = items.len() == self.size;
        let result = self.loom.enqueue_batch(items).await;
        self.closed = !full || result.is_err();
        Some(result)
    }
}
