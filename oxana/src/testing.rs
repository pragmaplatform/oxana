//! Test application code that submits jobs without connecting to Redis.

use std::{
    any::TypeId,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;

use crate::{Enqueue, EnqueueOutcome, Job, JobEnvelope, OxanaError, Queue};

/// An in-memory [`Enqueue`] implementation that records successful submissions.
///
/// Clones share a log. Each default instance starts empty. Queue keys, payloads,
/// IDs and timestamps use the same conversion as [`Storage`](crate::Storage).
/// Every submission returns [`EnqueueOutcome::Enqueued`], even for repeated
/// unique IDs. Scheduled jobs appear immediately with their scheduled time.
/// The recorder never runs jobs or resolves conflicts.
#[derive(Clone, Default)]
pub struct EnqueueRecorder {
    log: Arc<Mutex<Vec<(TypeId, JobEnvelope)>>>,
}

impl EnqueueRecorder {
    /// Count submissions of this exact Rust job type across all queues.
    pub fn count<T: Job + 'static>(&self) -> usize {
        self.entries()
            .iter()
            .filter(|(ty, _)| *ty == TypeId::of::<T>())
            .count()
    }

    /// Deserialize a snapshot of this Rust job type in submission order.
    /// Returns an error if a recorded payload cannot round-trip through JSON.
    pub fn jobs<T: Job + DeserializeOwned + 'static>(&self) -> Result<Vec<T>, OxanaError> {
        // Release the lock before invoking user-defined deserializers.
        let args: Vec<_> = self
            .entries()
            .iter()
            .filter(|(ty, _)| *ty == TypeId::of::<T>())
            .map(|(_, envelope)| envelope.job.args.clone())
            .collect();
        Ok(args
            .into_iter()
            .map(serde_json::from_value)
            .collect::<Result<_, _>>()?)
    }

    /// Snapshot all submissions in order, including queue keys and scheduling metadata.
    pub fn envelopes(&self) -> Vec<JobEnvelope> {
        self.entries()
            .iter()
            .map(|(_, envelope)| envelope.clone())
            .collect()
    }

    fn entries(&self) -> MutexGuard<'_, Vec<(TypeId, JobEnvelope)>> {
        self.log.lock().expect("enqueue recorder lock poisoned")
    }

    fn record<T: Job + 'static>(&self, envelope: JobEnvelope) -> EnqueueOutcome {
        let outcome = EnqueueOutcome::Enqueued(envelope.id.clone());
        self.entries().push((TypeId::of::<T>(), envelope));
        outcome
    }
}

impl Enqueue for EnqueueRecorder {
    async fn enqueue_in<T: Job + 'static>(
        &self,
        queue: impl Queue,
        job: T,
        delay: Duration,
    ) -> Result<EnqueueOutcome, OxanaError> {
        let mut envelope = JobEnvelope::new(queue.key()?, job)?;
        if !delay.is_zero() {
            envelope = envelope.with_delay(delay)?;
        }
        Ok(self.record::<T>(envelope))
    }

    async fn enqueue_at<T: Job + 'static>(
        &self,
        queue: impl Queue,
        job: T,
        time: DateTime<Utc>,
    ) -> Result<EnqueueOutcome, OxanaError> {
        Ok(self.record::<T>(JobEnvelope::new_scheduled(queue.key()?, job, time)?))
    }

    async fn enqueue_list<T, Jobs>(
        &self,
        queue: impl Queue,
        jobs: Jobs,
    ) -> Result<Vec<EnqueueOutcome>, OxanaError>
    where
        T: Job + 'static,
        Jobs: IntoIterator<Item = T> + Send,
    {
        let key = queue.key()?;
        let envelopes = jobs
            .into_iter()
            .map(|job| JobEnvelope::new(key.clone(), job))
            .collect::<Result<Vec<_>, _>>()?;
        let outcomes = envelopes
            .iter()
            .map(|e| EnqueueOutcome::Enqueued(e.id.clone()))
            .collect();
        self.entries()
            .extend(envelopes.into_iter().map(|e| (TypeId::of::<T>(), e)));
        Ok(outcomes)
    }
}
