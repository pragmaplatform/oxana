use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::{EnqueueOutcome, Job, OxanaError, Queue, Storage};

/// Submit typed jobs from application code using [`Storage`] or an
/// [`EnqueueRecorder`](crate::testing::EnqueueRecorder).
///
/// Use `&impl Enqueue` or a generic `E: Enqueue` for static dispatch. The
/// generic methods cannot be called through `dyn Enqueue`. Applications
/// can implement this trait for their own producers.
pub trait Enqueue: Send + Sync {
    /// Submit a job immediately.
    fn enqueue<T: Job + 'static>(
        &self,
        queue: impl Queue,
        job: T,
    ) -> impl Future<Output = Result<EnqueueOutcome, OxanaError>> + Send {
        self.enqueue_in(queue, job, Duration::ZERO)
    }

    /// Schedule a job to become available after a delay. Zero means immediately.
    fn enqueue_in<T: Job + 'static>(
        &self,
        queue: impl Queue,
        job: T,
        delay: Duration,
    ) -> impl Future<Output = Result<EnqueueOutcome, OxanaError>> + Send;

    /// Submit a job for a specific UTC time.
    fn enqueue_at<T: Job + 'static>(
        &self,
        queue: impl Queue,
        job: T,
        time: DateTime<Utc>,
    ) -> impl Future<Output = Result<EnqueueOutcome, OxanaError>> + Send;

    /// Submit jobs immediately and return one outcome per input, in order.
    /// The input must be `Send` so the returned future can move between threads.
    fn enqueue_list<T, Jobs>(
        &self,
        queue: impl Queue,
        jobs: Jobs,
    ) -> impl Future<Output = Result<Vec<EnqueueOutcome>, OxanaError>> + Send
    where
        T: Job + 'static,
        Jobs: IntoIterator<Item = T> + Send;
}

impl Enqueue for Storage {
    fn enqueue_in<T: Job + 'static>(
        &self,
        queue: impl Queue,
        job: T,
        delay: Duration,
    ) -> impl Future<Output = Result<EnqueueOutcome, OxanaError>> + Send {
        Storage::enqueue_in(self, queue, job, delay)
    }

    fn enqueue_at<T: Job + 'static>(
        &self,
        queue: impl Queue,
        job: T,
        time: DateTime<Utc>,
    ) -> impl Future<Output = Result<EnqueueOutcome, OxanaError>> + Send {
        Storage::enqueue_at(self, queue, job, time)
    }

    fn enqueue_list<T, Jobs>(
        &self,
        queue: impl Queue,
        jobs: Jobs,
    ) -> impl Future<Output = Result<Vec<EnqueueOutcome>, OxanaError>> + Send
    where
        T: Job + 'static,
        Jobs: IntoIterator<Item = T> + Send,
    {
        Storage::enqueue_list(self, queue, jobs)
    }
}
