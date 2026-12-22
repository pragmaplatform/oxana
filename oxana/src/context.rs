use std::{any::Any, fmt, marker::PhantomData, ops::Deref, sync::Arc};

use crate::{job_envelope::JobMeta, job_state::JobState};

#[derive(Clone)]
#[non_exhaustive]
pub struct JobContext {
    pub meta: JobMeta,
    pub state: JobState,
}

impl JobContext {
    /// Builds an isolated attempt for testing a handler without Redis.
    /// Seed `meta.state` before construction to simulate a resumed job.
    /// Clones share local updates and keep the same initial snapshot.
    pub fn for_test(meta: JobMeta) -> Self {
        Self {
            state: JobState::for_test(&meta),
            meta,
        }
    }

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

/// Shared application state. Cloning the handle never clones the application.
pub struct Ctx<T> {
    inner: Arc<dyn Any + Send + Sync>,
    // Keep T invariant for downcasting without inheriting its auto traits.
    marker: PhantomData<fn(T) -> T>,
}

impl<T: Send + Sync + 'static> Ctx<T> {
    pub fn new(value: T) -> Self {
        Self::from_arc(Arc::new(value))
    }

    /// Shares an existing allocation without wrapping it in another `Arc`.
    pub fn from_arc(arc: Arc<T>) -> Self {
        Self {
            inner: arc,
            marker: PhantomData,
        }
    }
}

impl<T> fmt::Debug for Ctx<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ctx").finish_non_exhaustive()
    }
}

impl<T> Clone for Ctx<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            marker: PhantomData,
        }
    }
}

impl<T: 'static> Deref for Ctx<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.inner.downcast_ref().expect("Ctx stores a T")
    }
}

#[cfg(test)]
mod tests {
    use super::Ctx;

    #[test]
    fn handles_share_non_clone_state() {
        struct State(u32);

        // These bounds must hold without examining the application's fields.
        fn clone_handle<T>(ctx: &Ctx<T>) -> impl Send + Sync + std::ops::Deref<Target = T>
        where
            T: 'static,
        {
            ctx.clone()
        }

        let ctx = Ctx::new(State(42));
        let other = clone_handle(&ctx);
        assert!(std::ptr::eq(&*ctx, &*other));
        assert_eq!(other.0, 42);
    }
}
