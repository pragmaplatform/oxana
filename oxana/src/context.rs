use std::{any::Any, marker::PhantomData, ops::Deref, sync::Arc};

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

/// Shared application state. Cloning the handle never clones the application.
pub struct Context<T> {
    inner: Arc<dyn Any + Send + Sync>,
    // Keep T invariant for downcasting without inheriting its auto traits.
    marker: PhantomData<fn(T) -> T>,
}

impl<T: Send + Sync + 'static> Context<T> {
    pub fn new(value: T) -> Self {
        Self {
            inner: Arc::new(value),
            marker: PhantomData,
        }
    }
}

impl<T> Clone for Context<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            marker: PhantomData,
        }
    }
}

impl<T: 'static> Deref for Context<T> {
    type Target = T;

    fn deref(&self) -> &T {
        self.inner.downcast_ref().expect("Context::new stores a T")
    }
}

#[cfg(test)]
mod tests {
    use super::Context;

    #[test]
    fn handles_share_non_clone_state() {
        struct State(u32);

        // These bounds must hold without examining the application's fields.
        fn clone_handle<T>(ctx: &Context<T>) -> impl Send + Sync + std::ops::Deref<Target = T>
        where
            T: 'static,
        {
            ctx.clone()
        }

        let ctx = Context::new(State(42));
        let other = clone_handle(&ctx);
        assert!(std::ptr::eq(&*ctx, &*other));
        assert_eq!(other.0, 42);
    }
}
