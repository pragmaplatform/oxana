use crate::{Queue, QueueConfig, context::JobContext, job_envelope::JobConflictStrategy};
use std::time::Duration;

/// A cron schedule and the static queue that receives its jobs.
/// Registration validates the schedule, queue, and job payload.
#[derive(Debug, Clone)]
pub struct CronConfig {
    pub schedule: String,
    pub queue: QueueConfig,
}

impl CronConfig {
    /// Uses the configuration of `Q` with a cron expression including seconds.
    pub fn new<Q: Queue>(schedule: impl Into<String>) -> Self {
        Self {
            schedule: schedule.into(),
            queue: Q::to_config(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct WorkerBatchConfig {
    size: usize,
    timeout: std::time::Duration,
}

impl WorkerBatchConfig {
    pub fn new(size: usize, timeout: std::time::Duration) -> Self {
        assert!(size > 0, "batch size must be greater than zero");
        Self { size, timeout }
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn timeout(&self) -> std::time::Duration {
        self.timeout
    }
}

pub trait Job: Send + serde::Serialize {
    #[doc(hidden)]
    const REPLACES_ON_CONFLICT: bool = false;

    fn name() -> &'static str
    where
        Self: Sized + 'static,
    {
        std::any::type_name::<Self>()
    }

    /// Previous names accepted for worker lookup and unique job conflicts.
    /// New jobs use [`Job::name`]. Automatic job and worker type names only
    /// affect lookup unless also listed here.
    ///
    /// Only list names that belong to this job. Producers check these names
    /// independently of worker registration. A replacement can remove a pending
    /// job under an alias even if the registry rejects that alias for lookup.
    /// If unique keys can contain `/`, avoid overlapping names such as `a` and
    /// `a/b`. Keys `b/c` and `c` then produce the same ID under those names.
    fn aliases() -> &'static [&'static str]
    where
        Self: Sized,
    {
        &[]
    }

    fn unique_id(&self) -> Option<String> {
        None
    }

    fn on_conflict(&self) -> JobConflictStrategy {
        JobConflictStrategy::Skip
    }

    fn should_resurrect() -> bool
    where
        Self: Sized,
    {
        true
    }

    fn should_resume() -> bool
    where
        Self: Sized,
    {
        true
    }

    /// Latest start relative to initial enqueue, including queue and scheduling delays.
    /// Mutually exclusive with [`Job::deadline`].
    fn expires_after(&self) -> Option<Duration> {
        None
    }

    /// Absolute latest start (exclusive), evaluated once at enqueue.
    fn deadline(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        None
    }

    fn throttle_cost(&self) -> Option<u64> {
        None
    }

    fn on_demand_args_template() -> Option<serde_json::Value>
    where
        Self: Sized,
    {
        None
    }
}

#[derive(Clone)]
pub struct BatchItem<Args> {
    pub job: Args,
    pub ctx: JobContext,
}

// A function signature gives Rust a receiver lifetime for return types
// with elided lifetime arguments, including borrowed result aliases.
#[doc(hidden)]
pub trait HandlerSignature {
    type Output;
}

impl<A, O> HandlerSignature for fn(A) -> O {
    type Output = O;
}

// Resolve aliases through Rust's type system while keeping the inherent
// handler's original return type available to direct callers.
#[doc(hidden)]
pub trait HandlerOutput {
    type Error;
    fn discard_ok(self) -> Result<(), Self::Error>;
}

impl<T, E> HandlerOutput for Result<T, E> {
    type Error = E;

    fn discard_ok(self) -> Result<(), E> {
        self.map(|_| ())
    }
}

#[doc(hidden)]
pub fn discard_ok<E: 'static, O: HandlerOutput<Error: Into<E> + 'static>>(
    future: impl Future<Output = O>,
) -> impl Future<Output = Result<(), E>> {
    futures::FutureExt::map(future, |output| output.discard_ok().map_err(convert_error))
}

/// Executes a job or a batch. Use `#[oxana::worker]` on an inherent impl
/// to generate this trait and [`FromContext`] from an async handler.
/// Manual implementations can use native async methods with `Send` futures.
pub trait Worker: Send + Sync {
    /// The payload handled by this worker. Runtime registration also requires
    /// [`crate::Job`] and [`serde::de::DeserializeOwned`].
    type Job: Send + 'static;
    type Error: Into<BoxError> + Send + Sync + 'static;

    /// Handles one job. Batch workers receive it as a one-item batch by default.
    fn process<'a>(
        &'a self,
        job: Self::Job,
        ctx: &'a JobContext,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        self.process_batch(vec![BatchItem {
            job,
            ctx: ctx.clone(),
        }])
    }

    /// Handles a batch. Implement this when [`Self::batch_config`] returns `Some`.
    /// Return [`crate::BatchResults`] as an error for ordered per-job outcomes.
    fn process_batch(
        &self,
        _jobs: Vec<BatchItem<Self::Job>>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async move {
            panic!(
                "Worker::process_batch is not implemented for worker `{}` and job `{}`; \
                 implement `process` for single-job workers or `process_batch` for batch workers",
                std::any::type_name::<Self>(),
                std::any::type_name::<Self::Job>()
            );
        }
    }

    /// Time limit for one attempt, shared by all jobs in a batch.
    /// Batch collection time is excluded. Both `None` (the default) and
    /// `Some(Duration::ZERO)` disable the timeout.
    fn timeout(&self) -> Option<std::time::Duration> {
        None
    }

    fn max_retries(&self, _job: &Self::Job) -> u32 {
        2
    }

    /// Delay before retrying a failed attempt. The default starts at 25 seconds
    /// and increases fivefold with each retry.
    fn retry_delay(&self, _job: &Self::Job, retries: u32) -> Duration {
        Duration::from_secs(5_u64.saturating_pow(retries.saturating_add(2)))
    }

    /// Optionally schedule this worker on a static queue.
    fn cron() -> Option<CronConfig>
    where
        Self: Sized,
    {
        None
    }

    fn batch_config() -> Option<WorkerBatchConfig>
    where
        Self: Sized,
    {
        None
    }
}

/// Constructs a worker from the runtime's shared application state.
pub trait FromContext<T> {
    fn from_context(ctx: &crate::Ctx<T>) -> Self;
}

#[async_trait::async_trait]
pub trait Processable: Send {
    async fn process(self: Box<Self>, contexts: Vec<JobContext>) -> Result<(), BoxError>;
    fn len(&self) -> usize;
    // A single item is either dispatched intact or skipped entirely.
    fn retain_jobs(&mut self, _keep: &[bool]) {}
    fn job_name(&self) -> &'static str;
    fn worker_name(&self) -> &'static str;
    fn timeout(&self) -> Option<std::time::Duration>;
    fn max_retries(&self, index: usize) -> u32;
    fn retry_delay(&self, index: usize, retries: u32) -> Duration;
    fn should_resume(&self) -> bool {
        true
    }
}

pub type BoxedProcessable = Box<dyn Processable>;

/// Type-erased error for workers that can return multiple error types.
///
/// Enable the `anyhow` feature to preserve downcasts when Oxana converts
/// an `anyhow::Error` to this type. This drops the backtrace captured by anyhow.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

// Both the macro's explicit error conversion and the runtime's final erasure
// can be the point where an anyhow::Error becomes a BoxError.
pub(crate) fn convert_error<E: Into<T> + 'static, T: 'static>(error: E) -> T {
    #[cfg(feature = "anyhow")]
    {
        use std::any::Any;

        // The standard anyhow conversion hides top-level control errors behind
        // anyhow's vtable. Use Option slots to move between the concrete types
        // without unsafe casts or an extra heap allocation.
        let mut input = Some(error);
        let mut output = None::<T>;
        if let Some(target) = (&mut output as &mut dyn Any).downcast_mut::<Option<BoxError>>()
            && let Some(source) =
                (&mut input as &mut dyn Any).downcast_mut::<Option<anyhow::Error>>()
        {
            *target = source
                .take()
                .map(anyhow::Error::reallocate_into_boxed_dyn_error_without_backtrace);
            return output.expect("converted anyhow error");
        }
        input.expect("input error was not converted").into()
    }
    #[cfg(not(feature = "anyhow"))]
    error.into()
}

pub(crate) struct BoundJob<W: Worker> {
    pub worker: W,
    pub job: W::Job,
}

pub(crate) struct BoundBatchJob<W: Worker> {
    pub worker: W,
    pub jobs: Vec<W::Job>,
}

#[async_trait::async_trait]
impl<W> Processable for BoundJob<W>
where
    W: Worker + 'static,
    W::Job: Job,
{
    async fn process(self: Box<Self>, contexts: Vec<JobContext>) -> Result<(), BoxError> {
        assert_eq!(contexts.len(), 1, "single job must have one context");
        let ctx = contexts
            .into_iter()
            .next()
            .expect("single job context exists after length check");
        self.worker
            .process(self.job, &ctx)
            .await
            .map_err(convert_error)
    }

    fn len(&self) -> usize {
        1
    }

    fn job_name(&self) -> &'static str {
        W::Job::name()
    }

    fn worker_name(&self) -> &'static str {
        std::any::type_name::<W>()
    }

    fn timeout(&self) -> Option<std::time::Duration> {
        self.worker.timeout()
    }

    fn max_retries(&self, index: usize) -> u32 {
        assert_eq!(index, 0, "single job index must be zero");
        self.worker.max_retries(&self.job)
    }

    fn retry_delay(&self, index: usize, retries: u32) -> Duration {
        assert_eq!(index, 0, "single job index must be zero");
        self.worker.retry_delay(&self.job, retries)
    }

    fn should_resume(&self) -> bool {
        W::Job::should_resume()
    }
}

#[async_trait::async_trait]
impl<W> Processable for BoundBatchJob<W>
where
    W: Worker + 'static,
    W::Job: Job,
{
    async fn process(self: Box<Self>, contexts: Vec<JobContext>) -> Result<(), BoxError> {
        assert_eq!(
            self.jobs.len(),
            contexts.len(),
            "batch jobs and contexts must have the same length"
        );
        let items = self
            .jobs
            .into_iter()
            .zip(contexts)
            .map(|(job, ctx)| BatchItem { job, ctx })
            .collect();
        self.worker
            .process_batch(items)
            .await
            .map_err(convert_error)
    }

    fn retain_jobs(&mut self, keep: &[bool]) {
        let mut keep = keep.iter();
        self.jobs
            .retain(|_| *keep.next().expect("one decision per job"));
    }

    fn len(&self) -> usize {
        self.jobs.len()
    }

    fn job_name(&self) -> &'static str {
        W::Job::name()
    }

    fn worker_name(&self) -> &'static str {
        std::any::type_name::<W>()
    }

    fn timeout(&self) -> Option<std::time::Duration> {
        self.worker.timeout()
    }

    fn max_retries(&self, index: usize) -> u32 {
        let job = self.jobs.get(index).expect("batch job index out of bounds");
        self.worker.max_retries(job)
    }

    fn retry_delay(&self, index: usize, retries: u32) -> Duration {
        let job = self.jobs.get(index).expect("batch job index out of bounds");
        self.worker.retry_delay(job, retries)
    }

    fn should_resume(&self) -> bool {
        W::Job::should_resume()
    }
}

#[cfg(test)]
mod processable_tests {
    use super::*;
    use serde::Serialize;

    #[derive(Serialize)]
    struct LogJob;

    impl Job for LogJob {}

    struct LogWorker;

    impl Worker for LogWorker {
        type Job = LogJob;
        type Error = BoxError;

        async fn process(&self, _job: LogJob, _ctx: &JobContext) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    #[test]
    fn default_execution_has_no_timeout() {
        assert_eq!(LogWorker.timeout(), None);
    }

    #[test]
    fn default_retry_delay_saturates_instead_of_wrapping() {
        assert_eq!(LogWorker.retry_delay(&LogJob, 0), Duration::from_secs(25));
        assert_eq!(
            LogWorker.retry_delay(&LogJob, 26),
            Duration::from_secs(u64::MAX)
        );
        assert_eq!(
            LogWorker.retry_delay(&LogJob, u32::MAX),
            Duration::from_secs(u64::MAX)
        );
    }

    #[test]
    fn bound_job_exposes_job_and_worker_names() {
        let processable = BoundJob {
            worker: LogWorker,
            job: LogJob,
        };

        assert_eq!(processable.job_name(), std::any::type_name::<LogJob>());
        assert_eq!(
            processable.worker_name(),
            std::any::type_name::<LogWorker>()
        );
    }
}

#[cfg(feature = "macros")]
#[cfg(test)]
mod tests {
    use super::{Duration, Job, JobConflictStrategy};
    use crate::{self as oxana, JobEnvelope};
    use serde::{Deserialize, Serialize};
    use std::io::Error as WorkerError;

    #[derive(Clone, Default)]
    struct WorkerContext {}

    #[derive(oxana::Registry)]
    #[allow(dead_code)]
    struct ComponentRegistry(oxana::ComponentRegistry<WorkerContext>);

    #[derive(oxana::Registry)]
    #[allow(dead_code)]
    struct ComponentRegistryFmt(oxana::ComponentRegistry<WorkerContext>);

    #[test]
    fn derived_job_name_preserves_the_literal() {
        #[derive(Serialize, oxana::Job)]
        #[oxana(name = " send.email ")]
        struct SendEmail;

        assert_eq!(SendEmail::name(), " send.email ");
    }

    #[test]
    fn derived_job_name_works_with_other_attributes() {
        #[derive(Serialize, oxana::Job)]
        #[oxana(
            name = "send.email",
            unique_id = "user_{id}",
            on_conflict = Replace,
            resurrect = false,
            resume = false,
            throttle_cost = 2,
            on_demand
        )]
        struct SendEmail {
            id: u64,
        }

        let job = SendEmail { id: 7 };
        assert_eq!(job.unique_id().as_deref(), Some("user_7"));
        assert!(!SendEmail::should_resume());
        assert_eq!(
            SendEmail::on_demand_args_template(),
            Some(serde_json::json!({"id": 0}))
        );

        let envelope = JobEnvelope::new("default".to_owned(), job).unwrap();
        assert_eq!(envelope.job.name, "send.email");
        assert_eq!(envelope.id, "send.email/user_7");
        assert_eq!(
            envelope.meta.on_conflict,
            Some(JobConflictStrategy::Replace)
        );
        assert!(!envelope.meta.resurrect);
        assert_eq!(envelope.meta.throttle_cost, Some(2));
    }

    #[tokio::test]
    async fn test_define_worker_with_macro() {
        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        struct TestJob {}

        struct TestWorker;

        #[oxana::worker]
        impl TestWorker {
            async fn process(
                &self,
                _job: TestJob,
                _ctx: &oxana::JobContext,
            ) -> Result<(), WorkerError> {
                Ok(())
            }
        }

        assert_eq!(oxana::Worker::max_retries(&TestWorker, &TestJob {}), 2);
        assert_eq!(TestJob::name(), std::any::type_name::<TestJob>());

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        #[oxana(on_conflict = Replace)]
        struct TestWorkerCustomErrorJob {}

        struct TestWorkerCustomError;

        #[oxana::worker(
            registry = ComponentRegistryFmt,
            error = std::fmt::Error,
            max_retries = 3,
            retry_delay_secs = 10,
            timeout = Self::timeout,
        )]
        impl TestWorkerCustomError {
            fn timeout(&self) -> Option<std::time::Duration> {
                Some(std::time::Duration::from_secs(2))
            }

            async fn process(
                &self,
                _job: TestWorkerCustomErrorJob,
                _ctx: &oxana::JobContext,
            ) -> Result<(), std::fmt::Error> {
                use std::fmt::Write;
                let mut s = String::new();
                write!(&mut s, "hi")
            }
        }

        assert_eq!(
            oxana::Worker::timeout(&TestWorkerCustomError),
            Some(std::time::Duration::from_secs(2))
        );
        assert_eq!(
            oxana::Worker::max_retries(&TestWorkerCustomError, &TestWorkerCustomErrorJob {}),
            3
        );
        assert_eq!(
            oxana::Worker::retry_delay(&TestWorkerCustomError, &TestWorkerCustomErrorJob {}, 1),
            Duration::from_secs(10)
        );
        assert_eq!(
            TestWorkerCustomErrorJob {}.on_conflict(),
            JobConflictStrategy::Replace
        );

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        #[oxana(unique_id = "test_worker_{id}")]
        struct TestWorkerUniqueIdJob {
            id: i32,
            _1: i32,
        }

        struct TestWorkerUniqueId;

        #[oxana::worker]
        impl TestWorkerUniqueId {
            async fn process(
                &self,
                _job: TestWorkerUniqueIdJob,
                _ctx: &oxana::JobContext,
            ) -> Result<(), WorkerError> {
                Ok(())
            }
        }

        assert_eq!(
            oxana::Worker::max_retries(
                &TestWorkerUniqueId,
                &TestWorkerUniqueIdJob { id: 0, _1: 0 }
            ),
            2
        );
        assert_eq!(
            oxana::Job::unique_id(&TestWorkerUniqueIdJob { id: 1, _1: 0 }),
            Some("test_worker_1".to_string())
        );
        assert_eq!(
            oxana::Job::unique_id(&TestWorkerUniqueIdJob { id: 12, _1: 0 }),
            Some("test_worker_12".to_string())
        );

        #[derive(Debug, Serialize, Deserialize, Default)]
        struct NestedTask {
            name: String,
        }

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        #[oxana(unique_id(fmt = "test_worker_{id}_{task}", id = self.id, task = self.task.name))]
        struct TestWorkerNestedUniqueIdJob {
            id: i32,
            task: NestedTask,
        }

        struct TestWorkerNestedUniqueId;

        #[oxana::worker]
        impl TestWorkerNestedUniqueId {
            async fn process(
                &self,
                _job: TestWorkerNestedUniqueIdJob,
                _ctx: &oxana::JobContext,
            ) -> Result<(), WorkerError> {
                Ok(())
            }
        }

        assert_eq!(
            oxana::Job::unique_id(&TestWorkerNestedUniqueIdJob {
                id: 1,
                task: NestedTask {
                    name: "task1".to_owned(),
                }
            }),
            Some("test_worker_1_task1".to_string())
        );
        assert_eq!(
            oxana::Job::unique_id(&TestWorkerNestedUniqueIdJob {
                id: 2,
                task: NestedTask {
                    name: "task2".to_owned(),
                }
            }),
            Some("test_worker_2_task2".to_string())
        );

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        #[oxana(unique_id = Self::unique_id)]
        #[oxana(throttle_cost = Self::throttle_cost)]
        struct TestWorkerCustomUniqueIdJob {
            id: i32,
            task: NestedTask,
            cost: u64,
        }

        impl TestWorkerCustomUniqueIdJob {
            fn unique_id(&self) -> Option<String> {
                Some(format!("worker_id_{}_task_{}", self.id, self.task.name))
            }

            fn throttle_cost(&self) -> Option<u64> {
                Some(self.cost)
            }
        }

        struct TestWorkerCustomUniqueId;

        #[oxana::worker(retry_delay = Self::retry_delay, max_retries = Self::max_retries)]
        impl TestWorkerCustomUniqueId {
            async fn process(
                &self,
                _job: TestWorkerCustomUniqueIdJob,
                _ctx: &oxana::JobContext,
            ) -> Result<(), WorkerError> {
                Ok(())
            }

            fn retry_delay(&self, _job: &TestWorkerCustomUniqueIdJob, retries: u32) -> Duration {
                Duration::from_secs(u64::from(retries) * 2)
            }

            fn max_retries(&self, _job: &TestWorkerCustomUniqueIdJob) -> u32 {
                9
            }
        }

        assert_eq!(
            oxana::Job::unique_id(&TestWorkerCustomUniqueIdJob {
                id: 1,
                task: NestedTask {
                    name: "11".to_owned(),
                },
                cost: 3,
            }),
            Some("worker_id_1_task_11".to_string())
        );
        let job2 = TestWorkerCustomUniqueIdJob {
            id: 2,
            task: NestedTask {
                name: "22".to_owned(),
            },
            cost: 5,
        };
        assert_eq!(
            oxana::Job::unique_id(&job2),
            Some("worker_id_2_task_22".to_string())
        );
        assert_eq!(oxana::Job::throttle_cost(&job2), Some(5));
        let worker = TestWorkerCustomUniqueId;
        assert_eq!(
            oxana::Worker::retry_delay(&worker, &job2, 1),
            Duration::from_secs(2)
        );
        assert_eq!(
            oxana::Worker::retry_delay(&worker, &job2, 2),
            Duration::from_secs(4)
        );
        assert_eq!(oxana::Worker::max_retries(&worker, &job2), 9);
        let envelope = JobEnvelope::new(
            "default".to_owned(),
            TestWorkerCustomUniqueIdJob {
                id: 3,
                task: NestedTask {
                    name: "33".to_owned(),
                },
                cost: 7,
            },
        )
        .expect("job-owned throttle_cost should populate the envelope");
        assert_eq!(envelope.meta.throttle_cost, Some(7));

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        #[oxana(unique_id = TestWorkerExplicitJobHooksJob::unique_id)]
        #[oxana(throttle_cost = TestWorkerExplicitJobHooksJob::throttle_cost)]
        struct TestWorkerExplicitJobHooksJob {
            id: i32,
            cost: u64,
        }

        impl TestWorkerExplicitJobHooksJob {
            fn unique_id(&self) -> Option<String> {
                Some(format!("explicit_job_{}", self.id))
            }

            fn throttle_cost(&self) -> Option<u64> {
                Some(self.cost)
            }
        }

        struct TestWorkerExplicitJobHooks;

        #[oxana::worker]
        impl TestWorkerExplicitJobHooks {
            async fn process(
                &self,
                _job: TestWorkerExplicitJobHooksJob,
                _ctx: &oxana::JobContext,
            ) -> Result<(), WorkerError> {
                Ok(())
            }
        }

        let explicit_job = TestWorkerExplicitJobHooksJob { id: 4, cost: 9 };
        assert_eq!(
            oxana::Job::unique_id(&explicit_job),
            Some("explicit_job_4".to_string())
        );
        assert_eq!(oxana::Job::throttle_cost(&explicit_job), Some(9));
        let explicit_envelope = JobEnvelope::new(
            "default".to_owned(),
            TestWorkerExplicitJobHooksJob { id: 5, cost: 11 },
        )
        .expect("explicit job hook paths should still populate the envelope");
        assert_eq!(explicit_envelope.meta.throttle_cost, Some(11));

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        struct TestWorkerBatchJob {
            value: u32,
        }

        struct TestWorkerBatch;

        #[oxana::worker(batch_size = 25, batch_timeout_ms = 150, timeout_ms = 5000)]
        impl TestWorkerBatch {
            async fn process_batch(
                &self,
                _jobs: Vec<oxana::BatchItem<TestWorkerBatchJob>>,
            ) -> Result<(), WorkerError> {
                Ok(())
            }
        }

        let batch_config = <TestWorkerBatch as oxana::Worker>::batch_config()
            .expect("batch attributes should generate worker batch config");
        assert_eq!(batch_config.size(), 25);
        assert_eq!(
            batch_config.timeout(),
            std::time::Duration::from_millis(150)
        );
        assert_eq!(
            oxana::Worker::timeout(&TestWorkerBatch),
            Some(std::time::Duration::from_secs(5))
        );
    }

    fn job_context(job: impl Job + 'static) -> oxana::JobContext {
        let envelope =
            JobEnvelope::new("default".to_owned(), job).expect("test job should serialize");
        oxana::JobContext::for_test(envelope.meta)
    }

    #[derive(Serialize, oxana::Job)]
    struct MacroJob;

    #[tokio::test]
    async fn boxed_errors_propagate_without_an_extra_box() {
        struct Boxed;

        #[oxana::worker(registry = None, retry_delay_ms = 125)]
        impl Boxed {
            async fn process(&self, _: MacroJob) -> Result<(), oxana::BoxError> {
                let failed: Result<(), Box<dyn std::error::Error + Send + Sync>> =
                    Err(oxana::Terminal("stop".into()).into());
                failed?;
                Ok(())
            }
        }

        assert_eq!(
            oxana::Worker::retry_delay(&Boxed, &MacroJob, 0),
            Duration::from_millis(125)
        );
        let error = Boxed.process(MacroJob).await.unwrap_err();
        assert!(error.is::<oxana::Terminal>());
    }

    #[cfg(feature = "anyhow")]
    #[tokio::test]
    async fn anyhow_preserves_single_and_batch_job_controls() {
        use super::{BoundBatchJob, BoundJob, Processable};
        use crate::job_control::{JobControl, job_control};

        struct Stop;
        #[oxana::worker(registry = None)]
        impl Stop {
            async fn process(&self, _: MacroJob) -> anyhow::Result<()> {
                Err(oxana::Terminal("stop".into()).into())
            }
        }
        struct Later;
        #[oxana::worker(registry = None, error = oxana::BoxError, batch_size = 2, batch_timeout_ms = 50)]
        impl Later {
            async fn process_batch(
                &self,
                _: Vec<oxana::BatchItem<MacroJob>>,
            ) -> anyhow::Result<()> {
                Err(oxana::Snooze(Duration::from_millis(75)).into())
            }
        }

        let single = Box::new(BoundJob {
            worker: Stop,
            job: MacroJob,
        });
        let error = single
            .process(vec![job_context(MacroJob)])
            .await
            .unwrap_err();
        assert_eq!(job_control(error.as_ref()), Some(JobControl::Terminal));
        let batch = Box::new(BoundBatchJob {
            worker: Later,
            jobs: vec![MacroJob],
        });
        let error = batch
            .process(vec![job_context(MacroJob)])
            .await
            .unwrap_err();
        assert_eq!(
            job_control(error.as_ref()),
            Some(JobControl::Snooze(Duration::from_millis(75)))
        );
    }

    #[tokio::test]
    async fn braced_worker_accepts_result_alias_without_job_context() {
        use oxana::FromContext;

        struct Empty {}

        #[oxana::worker(registry = None)]
        impl Empty {
            #[deny(unused_braces)]
            #[rustfmt::skip]
            async fn process(&self, _: MacroJob) -> std::io::Result<()> { Ok(()) }
        }

        let worker = Empty::from_context(&oxana::Ctx::new(()));
        let result: std::io::Result<()> =
            oxana::Worker::process(&worker, MacroJob, &job_context(MacroJob)).await;
        result.unwrap();
    }

    #[tokio::test]
    async fn explicit_worker_error_converts_handler_errors() {
        struct ConvertingWorker;

        #[oxana::worker(registry = None, error = oxana::BoxError)]
        impl ConvertingWorker {
            async fn process(&self, _: MacroJob) -> std::io::Result<()> {
                Err(WorkerError::other("converted"))
            }
        }

        let error: oxana::BoxError =
            oxana::Worker::process(&ConvertingWorker, MacroJob, &job_context(MacroJob))
                .await
                .unwrap_err();
        assert_eq!(error.to_string(), "converted");
    }

    #[tokio::test]
    async fn named_context_field_shares_existing_arc_without_debug_bound() {
        use oxana::FromContext;
        use std::sync::Arc;

        struct State(u32);

        #[derive(Debug)]
        struct Counter {
            state: oxana::Ctx<State>,
        }

        #[oxana::worker(context = State, ctx = state, registry = None)]
        impl Counter {
            async fn process(&self, _: MacroJob) -> Result<u32, WorkerError> {
                let read: for<'worker> fn(&'worker State) -> u32 = |state| state.0;
                Ok(read(&self.state))
            }
        }

        let state = Arc::new(State(42));
        let worker = Counter::from_context(&oxana::Ctx::from_arc(Arc::clone(&state)));
        assert!(std::ptr::eq(&*worker.state, &*state));
        assert_eq!(format!("{worker:?}"), "Counter { state: Ctx { .. } }");
        assert_eq!(worker.process(MacroJob).await.unwrap(), 42);
        oxana::Worker::process(&worker, MacroJob, &job_context(MacroJob))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn custom_constructor_and_batch_handler_preserve_errors() {
        use oxana::FromContext;

        struct Batch {
            limit: usize,
        }

        impl FromContext<usize> for Batch {
            fn from_context(ctx: &oxana::Ctx<usize>) -> Self {
                Self { limit: **ctx }
            }
        }

        #[oxana::worker(
            from_context = false, registry = None, batch_size = 2, batch_timeout_ms = 50,
            error = oxana::BoxError,
        )]
        impl Batch {
            async fn process_batch(
                &self,
                jobs: Vec<oxana::BatchItem<MacroJob>>,
            ) -> std::io::Result<usize> {
                if jobs.len() > self.limit {
                    return Err(WorkerError::other("too many jobs"));
                }
                Ok(jobs.len())
            }
        }

        let worker = Batch::from_context(&oxana::Ctx::new(1));
        let item = || oxana::BatchItem {
            job: MacroJob,
            ctx: job_context(MacroJob),
        };
        assert_eq!(worker.process_batch(vec![item()]).await.unwrap(), 1);
        oxana::Worker::process_batch(&worker, vec![]).await.unwrap();
        oxana::Worker::process_batch(&worker, vec![item()])
            .await
            .unwrap();
        let err = oxana::Worker::process_batch(&worker, vec![item(), item()])
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "too many jobs");
    }

    #[tokio::test]
    async fn boxed_handler_keeps_unused_fields_until_future_drop() {
        use tokio_util::sync::{CancellationToken, DropGuard};

        #[derive(Serialize, oxana::Job)]
        struct CaptureJob {
            value: u32,
            #[serde(skip)]
            _guard: DropGuard,
        }

        struct CaptureWorker;

        #[oxana::worker(registry = None)]
        impl CaptureWorker {
            #[tracing::instrument(skip_all, fields(value = job.value), err)]
            async fn process(
                &self,
                mut job: CaptureJob,
                _ctx: &oxana::JobContext,
            ) -> Result<(), oxana::BoxError> {
                job.value += 1;
                assert_eq!(job.value, 2);
                std::future::pending().await
            }
        }

        let make_job = |token: CancellationToken| CaptureJob {
            value: 1,
            _guard: token.drop_guard(),
        };
        let ctx = job_context(make_job(CancellationToken::new()));
        for poll in [false, true] {
            let dropped = CancellationToken::new();
            let mut future: std::pin::Pin<
                Box<dyn Future<Output = Result<(), oxana::BoxError>> + Send + '_>,
            > = CaptureWorker.process(make_job(dropped.clone()), &ctx);
            if poll {
                assert!(futures::poll!(&mut future).is_pending());
            }
            assert!(!dropped.is_cancelled());
            drop(future);
            assert!(dropped.is_cancelled());
        }
    }

    #[tokio::test]
    async fn default_worker_process_batch_panics_instead_of_recursing() {
        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        struct MissingWorkerHookJob;

        struct MissingWorkerHook;

        impl oxana::FromContext<()> for MissingWorkerHook {
            fn from_context(_ctx: &crate::Ctx<()>) -> Self {
                Self
            }
        }

        impl oxana::Worker for MissingWorkerHook {
            type Job = MissingWorkerHookJob;
            type Error = WorkerError;
        }

        let ctx = job_context(MissingWorkerHookJob);

        let join = tokio::spawn(async move {
            <MissingWorkerHook as oxana::Worker>::process(
                &MissingWorkerHook,
                MissingWorkerHookJob,
                &ctx,
            )
            .await
        })
        .await;

        let panic = join.expect_err("missing worker hook should panic");
        let message = panic
            .try_into_panic()
            .expect("join error should contain panic payload")
            .downcast::<String>()
            .expect("panic payload should be a string");
        assert!(message.contains("Worker::process_batch is not implemented"));
        assert!(message.contains("MissingWorkerHook"));
        assert!(message.contains("MissingWorkerHookJob"));
    }

    #[derive(Serialize, Deserialize, oxana::Job)]
    struct Tick {}

    #[test]
    #[should_panic(expected = "Cron workers must use static queues")]
    fn cron_rejects_dynamic_queue() {
        #[derive(Serialize, oxana::Queue)]
        #[oxana(registry = None, prefix = "tenant")]
        struct Tenant(u64);

        struct Ticker;
        #[oxana::worker(registry = None, cron(schedule = "*/5 * * * * *", queue = Tenant))]
        impl Ticker {
            async fn process(&self, _: Tick) -> std::io::Result<()> {
                Ok(())
            }
        }

        oxana::WorkerConfig::<()>::new::<Ticker>();
    }

    #[test]
    #[should_panic(expected = "Invalid cron schedule")]
    fn cron_rejects_invalid_schedule() {
        #[derive(oxana::Queue)]
        #[oxana(registry = None)]
        struct Queue;

        struct Ticker;
        #[oxana::worker(registry = None, cron(schedule = "invalid", queue = Queue))]
        impl Ticker {
            async fn process(&self, _: Tick) -> std::io::Result<()> {
                Ok(())
            }
        }

        oxana::WorkerConfig::<()>::new::<Ticker>();
    }

    #[tokio::test]
    async fn test_define_cron_worker_with_macro() {
        use crate as oxana;
        use crate::Queue;
        use std::io::Error as WorkerError;

        #[derive(Serialize, oxana::Queue)]
        struct DefaultQueue;

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        #[oxana(unique_id = "test_cron", on_conflict = Skip)]
        struct TestCronJob {}

        struct TestCronWorker;

        #[oxana::worker(cron(schedule = "*/1 * * * * *", queue = DefaultQueue))]
        impl TestCronWorker {
            async fn process(
                &self,
                _job: TestCronJob,
                _ctx: &oxana::JobContext,
            ) -> Result<(), WorkerError> {
                Ok(())
            }
        }

        let cron = <TestCronWorker as oxana::Worker>::cron().unwrap();
        assert_eq!(cron.schedule, "*/1 * * * * *");
        assert_eq!(cron.queue, DefaultQueue::to_config());
        assert!(<TestCronJob as oxana::Job>::should_resurrect());
    }

    #[tokio::test]
    async fn test_define_worker_with_resurrect_false() {
        use crate as oxana;
        use std::io::Error as WorkerError;

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        #[oxana(resurrect = false)]
        struct NoResurrectJob {}

        struct NoResurrectWorker;

        #[oxana::worker]
        impl NoResurrectWorker {
            async fn process(
                &self,
                _job: NoResurrectJob,
                _ctx: &oxana::JobContext,
            ) -> Result<(), WorkerError> {
                Ok(())
            }
        }

        assert!(!<NoResurrectJob as oxana::Job>::should_resurrect());

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        struct DefaultResurrectJob {}

        struct DefaultResurrectWorker;

        #[oxana::worker]
        impl DefaultResurrectWorker {
            async fn process(
                &self,
                _job: DefaultResurrectJob,
                _ctx: &oxana::JobContext,
            ) -> Result<(), WorkerError> {
                Ok(())
            }
        }

        assert!(<DefaultResurrectJob as oxana::Job>::should_resurrect());
    }

    #[test]
    fn test_define_job_with_resume_false() {
        use crate as oxana;

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        #[oxana(resume = false)]
        struct NoResumeJob {}

        assert!(!<NoResumeJob as oxana::Job>::should_resume());

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        struct DefaultResumeJob {}

        assert!(<DefaultResumeJob as oxana::Job>::should_resume());
    }

    #[test]
    fn test_on_demand_args_template_macro() {
        use crate as oxana;
        use serde_json::json;
        use std::collections::HashMap;

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        struct DefaultOffJob {
            value: String,
        }

        assert_eq!(DefaultOffJob::on_demand_args_template(), None);

        #[derive(Debug, Serialize, Deserialize)]
        struct NestedTask {
            name: String,
        }

        #[repr(transparent)]
        #[derive(Debug, Serialize, Deserialize)]
        struct CustomerId(i32);

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        #[oxana(on_demand)]
        #[serde(rename_all = "camelCase")]
        struct NamedOnDemandJob {
            name: String,
            count: u32,
            enabled: bool,
            ratio: f64,
            optional: Option<String>,
            tags: Vec<String>,
            labels: HashMap<String, String>,
            nested: NestedTask,
            customer_id: CustomerId,
            #[serde(rename = "custom_id")]
            renamed_id: u64,
            #[serde(skip)]
            #[allow(dead_code)]
            skipped: String,
        }

        assert_eq!(
            NamedOnDemandJob::on_demand_args_template(),
            Some(json!({
                "name": "",
                "count": 0,
                "enabled": false,
                "ratio": 0.0,
                "optional": null,
                "tags": [],
                "labels": {},
                "nested": {},
                "customerId": 0,
                "custom_id": 0,
            }))
        );

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        #[oxana(on_demand)]
        struct TupleOnDemandJob(String, u64, Option<bool>, Vec<String>);

        assert_eq!(
            TupleOnDemandJob::on_demand_args_template(),
            Some(json!(["", 0, null, []]))
        );

        #[derive(Debug, Serialize, Deserialize, oxana::Job)]
        #[oxana(on_demand)]
        struct UnitOnDemandJob;

        assert_eq!(
            UnitOnDemandJob::on_demand_args_template(),
            Some(serde_json::Value::Null)
        );
    }
}
