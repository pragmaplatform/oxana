use crate::{job_envelope::JobMeta, job_state::JobState};

#[derive(Clone)]
pub struct JobContext {
    pub meta: JobMeta,
    pub state: JobState,
}

impl JobContext {
    /// Whether a heartbeat has observed a cancellation request for this job.
    pub fn is_cancelled(&self) -> bool {
        self.state.cancellation.is_cancelled()
    }

    /// Waits for [`Storage::cancel_job`](crate::Storage::cancel_job) to request
    /// cancellation. The worker decides when it is safe to stop.
    pub async fn cancelled(&self) {
        self.state.cancellation.cancelled().await;
    }
}

#[derive(Debug, Clone)]
pub struct ContextValue<T: Clone + Send + Sync>(pub(crate) T);

impl<T: Clone + Send + Sync> ContextValue<T> {
    pub fn new(v: T) -> Self {
        Self(v)
    }
}
