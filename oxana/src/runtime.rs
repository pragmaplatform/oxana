mod selection;

use selection::Selection;
use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::{Config, ErrorFormatterFn, RetryDelayOverrideFn, RuntimeSettings};
use crate::context::Ctx;
use crate::drainer::{self, DrainStats};
use crate::error::OxanaError;
use crate::failure::{FailureReporterFn, WorkerFailureReport};
use crate::queue::{
    Group, Queue, QueueConcurrency, QueueConfig, QueueGroup, require_non_zero_duration,
};
use crate::result_collector::Stats as RunStats;
use crate::storage::Storage;
use crate::storage_types::Catalog;
use crate::worker::{FromContext, Job, Worker};

#[cfg(feature = "registry")]
use crate::registry::RegisterComponents;

pub(crate) const MAX_PREFETCH: usize = 32;

pub struct RuntimeBuilder<DT>
where
    DT: 'static,
{
    storage: Storage,
    config: Config<DT>,
    settings: RuntimeSettings,
    inclusions: Selection,
    exclusions: Selection,
    apply_monitoring_threshold: bool,
    ctx: Ctx<DT>,
}

impl<DT> RuntimeBuilder<DT>
where
    DT: 'static,
{
    pub(crate) fn new(storage: Storage, ctx: Ctx<DT>) -> Self {
        Self {
            storage,
            config: Config::new(),
            settings: RuntimeSettings::new(),
            inclusions: Selection::default(),
            exclusions: Selection::default(),
            apply_monitoring_threshold: false,
            ctx,
        }
    }

    /// Applies `OXANA_RUNTIME_*` environment settings at this point in the builder.
    pub fn with_env(self) -> Result<Self, OxanaError> {
        self.with_config(crate::RuntimeConfig::from_env()?)
    }

    /// Like [`Self::with_env`] with a prefix such as `BILLING_` replacing `OXANA_`.
    pub fn with_env_prefix(self, prefix: &str) -> Result<Self, OxanaError> {
        self.with_config(crate::RuntimeConfig::from_env_prefix(prefix)?)
    }

    /// Applies supplied settings. Each layer specifying any `only_*` or `except_*`
    /// field replaces all earlier inclusions or exclusions, respectively.
    /// Later typed selectors add to those sets. Names resolve in [`Self::run`].
    pub fn with_config(mut self, config: crate::RuntimeConfig) -> Result<Self, OxanaError> {
        config.validate()?;
        self.inclusions.replace(
            &mut self.settings.queue_allowlist,
            config.only_groups,
            config.only_queues,
        );
        self.exclusions.replace(
            &mut self.settings.queue_denylist,
            config.except_groups,
            config.except_queues,
        );

        if let Some(timeout) = config.shutdown_timeout {
            self.settings.shutdown_timeout = timeout.into_option();
        }
        // Publish to shared Storage only after final validation in run().
        if let Some(threshold) = config.dead_process_threshold {
            self.settings.dead_process_threshold = threshold;
            self.apply_monitoring_threshold = true;
        }
        if let Some(value) = config.prefetch_limit {
            self = self.prefetch_limit(value);
        }
        if let Some(value) = config.redis_failure_tolerance {
            self = self.redis_failure_tolerance(value);
        }
        if let Some(value) = config.idle_poll_interval {
            self = self.idle_poll_interval(value);
        }
        if let Some(value) = config.dynamic_queue_idle_grace {
            self = self.dynamic_queue_idle_grace(value);
        }
        if let Some(value) = config.throttled_queue_fallback_wait {
            self = self.throttled_queue_fallback_wait(value);
        }
        if let Some(value) = config.retry_poll_interval {
            self = self.retry_poll_interval(value);
        }
        if let Some(value) = config.schedule_poll_interval {
            self = self.schedule_poll_interval(value);
        }
        if let Some(value) = config.heartbeat_interval {
            self = self.heartbeat_interval(value);
        }
        if let Some(value) = config.resurrect_scan_interval {
            self = self.resurrect_scan_interval(value);
        }
        if let Some(value) = config.redis_error_backoff {
            self = self.redis_error_backoff(value);
        }
        if let Some(value) = config.cron_initial_offset {
            self = self.cron_initial_offset(value);
        }
        if let Some(value) = config.cron_lookahead {
            self = self.cron_lookahead(value);
        }
        if let Some(value) = config.cron_tick_interval {
            self = self.cron_tick_interval(value);
        }
        Ok(self)
    }

    /// Returns the storage handle used by this runtime.
    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// Registers all components from a derived component registry.
    #[cfg(feature = "registry")]
    pub fn register<R>(self) -> Self
    where
        R: RegisterComponents<Context = DT>,
    {
        R::register_components(self)
    }

    /// Registers a queue from a [`crate::QueueConfig`].
    pub fn queue_with(mut self, config: crate::QueueConfig) -> Self {
        self.config.register_queue_with(config);
        self
    }

    /// Registers a queue by type.
    pub fn queue<Q>(self) -> Self
    where
        Q: Queue,
    {
        self.queue_with(Q::to_config())
    }

    /// Registers a queue by type with a custom fixed concurrency limit.
    ///
    /// # Panics
    ///
    /// Panics if the concurrency is zero, since a zero-permit queue would
    /// silently never process jobs.
    pub fn queue_with_concurrency<Q>(self, concurrency: usize) -> Self
    where
        Q: Queue,
    {
        assert!(concurrency > 0, "concurrency must be greater than zero");
        let mut config = Q::to_config();
        config.concurrency = QueueConcurrency::Fixed(concurrency);
        self.queue_with(config)
    }

    /// Restricts this runtime to processing the specified queue.
    ///
    /// Combines with other `only_queue` and [`Self::only_group`] calls. Without
    /// either selector, all non-excluded queues run. Selecting a dynamic queue
    /// includes all of its discovered subqueues.
    ///
    /// The selected queue must also be registered before [`Self::run`] is
    /// called, either explicitly or through a component registry or cron
    /// worker.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_ONLY_QUEUES`.
    pub fn only_queue<Q>(mut self) -> Self
    where
        Q: Queue,
    {
        self.settings.queue_allowlist.insert(Q::to_config());
        self
    }

    /// Excludes the specified queue from this runtime.
    ///
    /// This method can be called multiple times to exclude multiple queues.
    /// Excluding a dynamic queue includes all of its discovered subqueues. Cron
    /// jobs targeting excluded queues are not scheduled.
    ///
    /// The excluded queue must also be registered before [`Self::run`] is
    /// called, either explicitly or through a component registry or cron
    /// worker.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_EXCEPT_QUEUES`.
    pub fn except_queue<Q>(mut self) -> Self
    where
        Q: Queue,
    {
        self.settings.queue_denylist.insert(Q::to_config());
        self
    }

    /// Adds all registered queues in `G` to the selection, including dynamic
    /// subqueues. Combines with other `only_group` and [`Self::only_queue`] calls.
    /// Exclusions take precedence. [`Self::run`] fails if no queue belongs to `G`.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_ONLY_GROUPS`.
    pub fn only_group<G: QueueGroup>(mut self) -> Self {
        self.inclusions.typed_groups.push(Group::of::<G>());
        self
    }

    /// Excludes all queues in `G`, including dynamic subqueues and cron jobs
    /// targeting those queues. [`Self::run`] fails if no queue belongs to `G`.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_EXCEPT_GROUPS`.
    pub fn except_group<G: QueueGroup>(mut self) -> Self {
        self.exclusions.typed_groups.push(Group::of::<G>());
        self
    }

    /// Registers a worker for its associated [`Worker::Job`].
    pub fn worker<W>(mut self) -> Self
    where
        W: Worker + FromContext<DT> + 'static,
        W::Job: Job + serde::de::DeserializeOwned,
    {
        self.config = self.config.register_worker::<W>();
        self
    }

    /// Registers a worker from a [`crate::WorkerConfig`].
    pub fn worker_with(mut self, worker: crate::WorkerConfig<DT>) -> Self {
        self.config.register_worker_with(worker);
        self
    }

    /// Stops processing after the given number of jobs have been processed. Useful for tests.
    pub fn exit_when_processed(mut self, processed: u64) -> Self {
        self.settings.exit_when_processed = Some(processed);
        self
    }

    /// Sets a future that triggers graceful shutdown when it completes.
    ///
    /// Defaults to listening for SIGTERM/SIGINT on Unix and Ctrl+C on Windows.
    pub fn shutdown_on(
        mut self,
        fut: impl Future<Output = Result<(), std::io::Error>> + Send + Sync + 'static,
    ) -> Self {
        self.settings.replace_shutdown_signal(fut);
        self
    }

    /// Sets one deadline for draining workers, joining background tasks, and
    /// removing the process registration during shutdown, shared by all queues.
    ///
    /// Defaults to 180 seconds. Calling this after
    /// [`Self::disable_shutdown_timeout`] enables the timeout again. A duration
    /// that overflows the shutdown deadline is treated as no deadline.
    ///
    /// At the deadline, remaining owned asynchronous tasks are cancelled and
    /// joined. Interrupted jobs remain available to the resurrection mechanism.
    /// [`Self::run`] returns [`OxanaError::ShutdownTimeout`] after an ordinary
    /// shutdown signal, or the initiating error if a task failure caused shutdown.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_SHUTDOWN_TIMEOUT`.
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.settings.shutdown_timeout = Some(timeout);
        self
    }

    /// Disables the shutdown deadline, waiting indefinitely for workers and
    /// background tasks to finish before removing the process registration.
    ///
    /// Shutdown still stops new work, and heartbeats continue while workers
    /// drain. If a worker never finishes, shutdown keeps waiting.
    ///
    /// Overrides any earlier [`Self::shutdown_timeout`] call. Calling
    /// `shutdown_timeout` afterward enables the timeout again.
    pub fn disable_shutdown_timeout(mut self) -> Self {
        self.settings.shutdown_timeout = None;
        self
    }

    /// Sets a global callback to override the retry delay when a job fails.
    /// The callback receives the error, retry count, and worker's delay.
    /// Return `None` to keep that delay or `Some(Duration::ZERO)` to retry immediately.
    ///
    /// The `'static` bound on the error trait object is what allows
    /// `error.downcast_ref::<ConcreteError>()` inside the callback.
    pub fn retry_delay_override(
        mut self,
        f: impl Fn(&(dyn std::error::Error + Send + Sync + 'static), u32, Duration) -> Option<Duration>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.settings.retry_delay_override = Some(Arc::new(f) as Arc<RetryDelayOverrideFn>);
        self
    }

    /// Sets a global formatter for worker errors before they are stored on retry or dead jobs.
    ///
    /// By default, errors use their [`std::fmt::Debug`] representation so error types that capture
    /// backtraces can include them. The `'static` bound on
    /// the error trait object allows `error.downcast_ref::<ConcreteError>()` inside the formatter.
    pub fn error_formatter(
        mut self,
        f: impl Fn(&(dyn std::error::Error + Send + Sync + 'static)) -> String + Send + Sync + 'static,
    ) -> Self {
        self.settings.error_formatter = Some(Arc::new(f) as Arc<ErrorFormatterFn>);
        self
    }

    /// Customizes Sentry events for returned worker errors.
    ///
    /// Defaults to [`sentry_core::event_from_error`]. The callback receives the
    /// concrete error for downcasting and returns an event without capturing it.
    /// Oxana retains the worker's execution scope and attaches job and retry
    /// metadata before capturing the event once. Panic reporting is controlled
    /// separately by the opt-in `sentry-panic` feature; this builder never runs
    /// for panics.
    ///
    /// This does not change stored error text; use [`Self::error_formatter`] for
    /// that. A configured [`Self::failure_reporter`] takes precedence over this
    /// callback and replaces all built-in reporting.
    #[cfg(feature = "sentry")]
    pub fn sentry_error_event_builder(
        mut self,
        builder: impl Fn(
            &(dyn std::error::Error + Send + Sync + 'static),
        ) -> sentry_core::protocol::Event<'static>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.settings.sentry_error_event_builder = Some(Arc::new(builder));
        self
    }

    /// Replaces Oxana's built-in worker failure reporting.
    ///
    /// The callback runs once for a whole-batch failure or once per failed
    /// item in [`crate::BatchResults`]. Snoozes are excluded.
    /// Returned errors preserve their concrete type, so
    /// callers can downcast them and use integrations such as `sentry-anyhow`
    /// without Oxana depending on that error library. Panic failures are
    /// represented by [`crate::WorkerFailure::Panic`].
    ///
    /// The supplied metadata includes each job's serialized arguments and
    /// per-job retry state because jobs in one batch can have different retry
    /// limits or attempt counts. Arguments can contain sensitive application
    /// data; use the custom reporter to filter or omit them when necessary.
    ///
    /// When the `sentry` feature is enabled, the callback runs on the worker's
    /// isolated execution hub, retaining breadcrumbs and scope changes made by
    /// the worker. The metadata is passed explicitly instead of being attached
    /// automatically, so the callback controls whether arguments are captured,
    /// redacted, or omitted. Without the feature, the callback remains
    /// available and runs without any Sentry dependency.
    ///
    /// Sentry's panic integration observes a panic before Oxana catches it.
    /// With `sentry`, Oxana suppresses that event on the isolated worker hub.
    /// The opt-in `sentry-panic` feature retains it for built-in reporting after
    /// the catch, preserving its stacktrace. A custom reporter always replaces
    /// built-in reporting and discards any retained event. The callback still
    /// receives panic failures without either feature. Oxana installs no global
    /// panic hook, and feature selection does not affect panic recovery or retries.
    pub fn failure_reporter(
        mut self,
        reporter: impl for<'a> Fn(WorkerFailureReport<'a>) + Send + Sync + 'static,
    ) -> Self {
        self.settings.failure_reporter = Some(Arc::new(reporter) as Arc<FailureReporterFn>);
        self
    }

    /// Sets how often this process records a liveness heartbeat. Defaults to 500ms.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_HEARTBEAT_INTERVAL`.
    ///
    /// # Panics
    ///
    /// Panics if the interval is zero.
    pub fn heartbeat_interval(mut self, interval: Duration) -> Self {
        self.settings.heartbeat_interval =
            require_non_zero_duration("heartbeat_interval", interval);
        self
    }

    /// Sets how long a process can miss heartbeats before it is considered dead
    /// and its in-flight jobs become eligible for resurrection. Defaults to 5s.
    ///
    /// [`Self::run`] rejects values at or below [`Self::heartbeat_interval`].
    /// Choose a comfortably larger threshold, otherwise
    /// live processes are treated as dead and their in-flight jobs are
    /// re-enqueued while still running.
    ///
    /// Note that this also updates the monitoring settings of the underlying
    /// [`Storage`] handle (and all of its clones), so `Storage::stats()` and
    /// `Storage::processes()` use the same liveness window.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_DEAD_PROCESS_THRESHOLD`.
    ///
    /// # Panics
    ///
    /// Panics if the threshold is zero.
    pub fn dead_process_threshold(mut self, threshold: Duration) -> Self {
        let threshold = require_non_zero_duration("dead_process_threshold", threshold);
        self.settings.dead_process_threshold = threshold;
        self.storage.set_dead_process_threshold(threshold);
        self
    }

    /// Sets how often to scan for dead processes and resurrect their jobs.
    /// Defaults to 2s.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_RESURRECT_SCAN_INTERVAL`.
    ///
    /// # Panics
    ///
    /// Panics if the interval is zero.
    pub fn resurrect_scan_interval(mut self, interval: Duration) -> Self {
        self.settings.resurrect_scan_interval =
            require_non_zero_duration("resurrect_scan_interval", interval);
        self
    }

    /// Sets how many consecutive Redis failures the background loops tolerate
    /// before shutting the runtime down. Defaults to 30.
    ///
    /// After a transient payload-read failure, preparation retries for up to
    /// five seconds with backoff and jitter, retaining the claim and concurrency
    /// permit. Connection acquisition for job start, acknowledgment, retry and
    /// dead-letter transitions defaults to a total budget of two seconds or
    /// twice the longest configured pool timeout, whichever is greater, including
    /// the first attempt. Unset timeouts do not extend this budget. Override or
    /// disable this policy with [`crate::StorageBuilder::claimed_connection_retries`].
    /// Transition commands that may have been sent are not replayed.
    /// Other preparation failures, exhausted retries, and uncertain
    /// claims initiate shutdown regardless of this threshold. Redis may already
    /// hold the claim, and a live runtime's heartbeat prevents its recovery.
    /// Shutdown drains active handlers before stopping heartbeats; a peer or
    /// replacement process can then resurrect eligible jobs. Applications must
    /// handle [`Self::run`] returning an error and arrange a replacement when needed.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_REDIS_FAILURE_TOLERANCE`.
    pub fn redis_failure_tolerance(mut self, tolerance: u32) -> Self {
        self.settings.redis_failure_tolerance = tolerance;
        self
    }

    /// Sets how often to poll for due retries. Defaults to 300ms.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_RETRY_POLL_INTERVAL`.
    ///
    /// # Panics
    ///
    /// Panics if the interval is zero.
    pub fn retry_poll_interval(mut self, interval: Duration) -> Self {
        self.settings.retry_poll_interval =
            require_non_zero_duration("retry_poll_interval", interval);
        self
    }

    /// Sets how often to poll for due scheduled jobs. Defaults to 300ms.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_SCHEDULE_POLL_INTERVAL`.
    ///
    /// # Panics
    ///
    /// Panics if the interval is zero.
    pub fn schedule_poll_interval(mut self, interval: Duration) -> Self {
        self.settings.schedule_poll_interval =
            require_non_zero_duration("schedule_poll_interval", interval);
        self
    }

    /// Sets how long to wait after startup before scheduling cron jobs.
    /// Defaults to 3s.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_CRON_INITIAL_OFFSET`.
    pub fn cron_initial_offset(mut self, offset: Duration) -> Self {
        self.settings.cron_initial_offset = offset;
        self
    }

    /// Sets how far ahead cron occurrences are scheduled. Defaults to 30 seconds.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_CRON_LOOKAHEAD`.
    pub fn cron_lookahead(mut self, lookahead: Duration) -> Self {
        self.settings.cron_lookahead = lookahead;
        self
    }

    /// Sets how often the cron loop checks for occurrences to schedule.
    /// Defaults to 1s.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_CRON_TICK_INTERVAL`.
    ///
    /// # Panics
    ///
    /// Panics if the interval is zero.
    pub fn cron_tick_interval(mut self, interval: Duration) -> Self {
        self.settings.cron_tick_interval =
            require_non_zero_duration("cron_tick_interval", interval);
        self
    }

    /// Tunes busy, unthrottled queues for short jobs. Sets the empty poll delay
    /// to 100 ms and the prefetch limit to 32. Override either afterwards with
    /// [`Self::idle_poll_interval`] or [`Self::prefetch_limit`].
    ///
    /// - Each unthrottled dispatcher polling an empty queue goes from 1 to 10
    ///   polls/s per process. With the default pool's UNWATCH and PING plus
    ///   LMOVE, that is about 30 Redis commands/s, up from 3.
    /// - Dynamic queues keep polling during [idle grace](Self::dynamic_queue_idle_grace)
    ///   (default 30 seconds). This preset leaves grace and
    ///   [discovery](QueueConfig::discovery_interval) unchanged. See
    ///   [idle pickup](Self::idle_poll_interval) when setting job deadlines.
    /// - One process can claim more of a burst. Buffered payloads use memory
    ///   up to the queue's concurrency, across potentially several fetches.
    /// - Shutdown drains running handlers, but unstarted claims can wait for
    ///   recovery. A crash also requires heartbeat expiry. Recovered jobs can
    ///   repeat side effects if the process died before acknowledgment.
    /// - With `resurrect = false`, even unstarted claims can be discarded after
    ///   a crash or graceful shutdown. Prefer single claims for these jobs.
    pub fn high_throughput(self) -> Self {
        self.idle_poll_interval(Duration::from_millis(100))
            .prefetch_limit(MAX_PREFETCH)
    }

    /// Sets the maximum number of claims per unthrottled fetch (default 1).
    /// Fetches grow gradually with demand, never wait to fill a batch and
    /// use only available concurrency. Throttled queues always claim singly.
    /// See [`Self::high_throughput`] for the risks of buffering claims.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_PREFETCH_LIMIT`.
    ///
    /// # Panics
    ///
    /// Panics if the limit is outside `1..=32`.
    pub fn prefetch_limit(mut self, limit: usize) -> Self {
        assert!(
            (1..=MAX_PREFETCH).contains(&limit),
            "prefetch_limit must be in 1..={MAX_PREFETCH}"
        );
        self.settings.prefetch_limit = limit;
        self
    }

    /// Sets how long a dispatcher sleeps after polling an empty unthrottled
    /// queue. Defaults to 1 second. Shorter delays reduce idle pickup
    /// latency at the cost of more Redis traffic.
    ///
    /// Dynamic queues use this polling interval during [idle grace](Self::dynamic_queue_idle_grace).
    /// New and retired dynamic queues wait for discovery, including when
    /// retries and scheduled jobs become ready. Allow for
    /// [`QueueConfig::discovery_interval`] (500 ms by default) plus Redis scan
    /// and queue setup time when choosing latest-start deadlines. Neither this
    /// setting nor [`Self::high_throughput`] changes that interval.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_IDLE_POLL_INTERVAL`.
    ///
    /// # Panics
    ///
    /// Panics if the interval is zero.
    pub fn idle_poll_interval(mut self, interval: Duration) -> Self {
        self.settings.idle_poll_interval =
            require_non_zero_duration("idle_poll_interval", interval);
        self
    }

    /// Keeps all drained dynamic queues in this runtime polling for a grace
    /// period (default 30 seconds). Static queues remain resident.
    ///
    /// The first successful discovery pass with no ready list or outstanding
    /// local work starts the clock. A ready list or a local claim resets it,
    /// even if the job finishes between scans. Use [`Duration::ZERO`] to
    /// retire on the first eligible pass.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_DYNAMIC_QUEUE_IDLE_GRACE`.
    pub fn dynamic_queue_idle_grace(mut self, grace: Duration) -> Self {
        self.settings.dynamic_queue_idle_grace = grace;
        self
    }

    /// Sets how long a dispatcher backs off after a tolerated Redis failure
    /// before polling again. Defaults to 1s.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_REDIS_ERROR_BACKOFF`.
    ///
    /// # Panics
    ///
    /// Panics if the backoff is zero.
    pub fn redis_error_backoff(mut self, backoff: Duration) -> Self {
        self.settings.redis_error_backoff =
            require_non_zero_duration("redis_error_backoff", backoff);
        self
    }

    /// Sets how long a throttled queue waits before re-checking its throttle
    /// window when no explicit throttle delay is available. Defaults to 100ms.
    ///
    /// [`Self::with_env`] reads `OXANA_RUNTIME_THROTTLED_QUEUE_FALLBACK_WAIT`.
    ///
    /// # Panics
    ///
    /// Panics if the wait is zero.
    pub fn throttled_queue_fallback_wait(mut self, wait: Duration) -> Self {
        self.settings.throttled_queue_fallback_wait =
            require_non_zero_duration("throttled_queue_fallback_wait", wait);
        self
    }

    /// Returns a catalog of all registered workers and queues.
    pub fn catalog(&self) -> Catalog {
        self.config.catalog_with_queues(&Default::default())
    }

    // Resolve against final registrations, including implicit cron queues.
    fn resolve_selections(&mut self) -> Result<(), OxanaError> {
        self.inclusions.resolve(
            &self.config.queues,
            &mut self.settings.queue_allowlist,
            "ONLY",
        )?;
        self.exclusions.resolve(
            &self.config.queues,
            &mut self.settings.queue_denylist,
            "EXCEPT",
        )
    }

    /// Runs the Oxana worker system.
    pub async fn run(mut self) -> Result<RunStats, OxanaError> {
        self.resolve_selections()?;
        let mut missing_queues: Vec<String> = self
            .settings
            .queue_allowlist
            .difference(&self.config.queues)
            .map(QueueConfig::key_or_prefix)
            .collect();
        if !missing_queues.is_empty() {
            missing_queues.sort();
            return Err(OxanaError::ConfigError(format!(
                "Selected queues are not registered: {}",
                missing_queues.join(", ")
            )));
        }

        let mut missing_queues: Vec<String> = self
            .settings
            .queue_denylist
            .difference(&self.config.queues)
            .map(QueueConfig::key_or_prefix)
            .collect();
        if !missing_queues.is_empty() {
            missing_queues.sort();
            return Err(OxanaError::ConfigError(format!(
                "Excluded queues are not registered: {}",
                missing_queues.join(", ")
            )));
        }

        if self.settings.dead_process_threshold <= self.settings.heartbeat_interval {
            return Err(OxanaError::ConfigError(
                "DEAD_PROCESS_THRESHOLD must be greater than HEARTBEAT_INTERVAL".into(),
            ));
        }
        if self.apply_monitoring_threshold {
            self.storage
                .set_dead_process_threshold(self.settings.dead_process_threshold);
        }
        let mut queues: Vec<_> = self
            .config
            .queues
            .iter()
            .filter(|q| self.settings.runs_queue(q))
            .map(QueueConfig::registered_name)
            .collect();
        queues.sort_unstable();
        tracing::info!(?queues, "Selected runtime queues");
        crate::launcher::run(self.storage, self.config, self.settings, self.ctx).await
    }

    /// Drains a queue of jobs using this runtime's registrations.
    pub async fn drain(&self, queue: impl Queue) -> Result<DrainStats, OxanaError> {
        drainer::drain(
            &self.storage,
            &self.config,
            &self.settings,
            self.ctx.clone(),
            queue,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) fn settings(&self) -> RuntimeSettings {
        self.settings.clone()
    }
}

pub(crate) struct Runtime<DT> {
    pub(crate) config: Config<DT>,
    pub(crate) settings: RuntimeSettings,
    pub(crate) storage: Storage,
    pub(crate) cancel_token: CancellationToken,
    /// Tracks descendants as well as direct children, so aborting a coordinator
    /// cannot leave batch workers or dispatchers running after shutdown returns.
    pub(crate) tasks: TaskTracker,
    pub(crate) force_cancel_token: CancellationToken,
    shutdown_error: std::sync::Mutex<Option<OxanaError>>,
    /// Whether the first ping landed, so that every task needing this process
    /// to be registered waits on one registration instead of racing its own.
    /// `false` once cancelled before it did.
    pub(crate) registered: tokio::sync::OnceCell<bool>,
}

impl<DT> Runtime<DT> {
    pub(crate) fn new(storage: Storage, config: Config<DT>, settings: RuntimeSettings) -> Self {
        Self {
            config,
            settings,
            storage,
            cancel_token: CancellationToken::new(),
            tasks: TaskTracker::new(),
            force_cancel_token: CancellationToken::new(),
            shutdown_error: std::sync::Mutex::new(None),
            registered: tokio::sync::OnceCell::new(),
        }
    }

    /// Record the first failure before notifying the launcher to start draining.
    pub(crate) fn fail(&self, error: OxanaError) {
        tracing::error!(error = %error, "Runtime task failed");
        self.shutdown_error
            .lock()
            .expect("shutdown error mutex poisoned")
            .get_or_insert(error);
        self.cancel_token.cancel();
    }

    pub(crate) fn take_shutdown_error(&self) -> Option<OxanaError> {
        self.shutdown_error
            .lock()
            .expect("shutdown error mutex poisoned")
            .take()
    }

    pub(crate) fn spawn(self: &Arc<Self>, future: impl Future<Output = ()> + Send + 'static)
    where
        DT: 'static,
    {
        use futures::FutureExt;
        // TaskTracker waits for completion but does not propagate panics.
        let runtime = Arc::clone(self);
        self.tasks.spawn(async move {
            let task = runtime.force_cancel_token.run_until_cancelled(future);
            if std::panic::AssertUnwindSafe(task)
                .catch_unwind()
                .await
                .is_err()
            {
                runtime.fail(OxanaError::GenericError(
                    "Background worker task panicked".into(),
                ));
            }
        });
    }
}

impl<DT> Deref for Runtime<DT> {
    type Target = Config<DT>;

    fn deref(&self) -> &Self::Target {
        &self.config
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QueueKind;

    struct QueueOne;

    impl Queue for QueueOne {
        fn to_config() -> QueueConfig {
            QueueConfig::as_static("one")
        }
    }

    struct QueueTwo;

    impl Queue for QueueTwo {
        fn to_config() -> QueueConfig {
            QueueConfig::as_static("two")
        }
    }

    struct DynamicQueue;

    impl Queue for DynamicQueue {
        fn to_config() -> QueueConfig {
            QueueConfig::as_dynamic("dynamic")
        }
    }

    fn test_storage() -> Storage {
        Storage::builder()
            .build_from_redis_url("redis://127.0.0.1/0")
            .expect("test storage should build")
    }

    #[test]
    fn runtime_shares_an_existing_context_without_extra_bounds() {
        fn assert_runtime_bounds<DT: 'static>(
            storage: &Storage,
            ctx: Ctx<DT>,
        ) -> RuntimeBuilder<DT> {
            fn send_sync<T: Send + Sync>(_: &T) {}
            fn send<T: Send>(_: T) {}
            let runtime = storage.runtime_with_ctx(ctx.clone());
            send_sync(&runtime);
            send(runtime.drain(QueueOne));
            send(storage.runtime_with_ctx(ctx).run());
            runtime
        }

        struct App;
        let app = Arc::new(App);
        let runtime = assert_runtime_bounds(&test_storage(), Ctx::from_arc(Arc::clone(&app)));
        assert!(std::ptr::eq(&*runtime.ctx, &*app));
    }

    #[test]
    fn only_queue_builds_an_allowlist_without_changing_the_catalog() {
        let runtime = test_storage()
            .runtime(())
            .queue::<QueueOne>()
            .queue::<QueueTwo>()
            .queue::<DynamicQueue>()
            .only_queue::<QueueOne>()
            .only_queue::<DynamicQueue>();

        assert!(runtime.settings.runs_queue(&QueueOne::to_config()));
        assert!(!runtime.settings.runs_queue(&QueueTwo::to_config()));
        assert!(runtime.settings.runs_queue(&DynamicQueue::to_config()));
        assert!(runtime.settings.runs_static_queue("one"));
        assert!(!runtime.settings.runs_static_queue("two"));

        let catalog = runtime.catalog();
        assert_eq!(catalog.queues.len(), 3);
        assert!(catalog.queues.iter().any(|queue| queue.key == "one"));
        assert!(catalog.queues.iter().any(|queue| queue.key == "two"));
        assert!(
            catalog
                .queues
                .iter()
                .any(|queue| queue.key == "dynamic" && queue.dynamic)
        );
    }

    #[test]
    fn except_queue_builds_a_denylist_without_changing_the_catalog() {
        let runtime = test_storage()
            .runtime(())
            .queue::<QueueOne>()
            .queue::<QueueTwo>()
            .queue::<DynamicQueue>()
            .except_queue::<QueueTwo>()
            .except_queue::<DynamicQueue>();

        assert!(runtime.settings.runs_queue(&QueueOne::to_config()));
        assert!(!runtime.settings.runs_queue(&QueueTwo::to_config()));
        assert!(!runtime.settings.runs_queue(&DynamicQueue::to_config()));
        assert!(runtime.settings.runs_static_queue("one"));
        assert!(!runtime.settings.runs_static_queue("two"));

        let catalog = runtime.catalog();
        assert_eq!(catalog.queues.len(), 3);
        assert!(catalog.queues.iter().any(|queue| queue.key == "one"));
        assert!(catalog.queues.iter().any(|queue| queue.key == "two"));
        assert!(
            catalog
                .queues
                .iter()
                .any(|queue| queue.key == "dynamic" && queue.dynamic)
        );
    }

    struct Fast;
    impl QueueGroup for Fast {
        const NAME: &'static str = "fast";
    }
    struct Background;
    impl QueueGroup for Background {
        const NAME: &'static str = "background";
    }

    #[test]
    fn dynamic_queue_idle_grace_follows_runtime_setting_precedence() {
        let config = serde_json::from_str(r#"{"dynamic_queue_idle_grace":"0s"}"#).unwrap();
        let runtime = test_storage()
            .runtime(())
            .with_config(config)
            .unwrap()
            .high_throughput();
        assert_eq!(runtime.settings.dynamic_queue_idle_grace, Duration::ZERO);

        let grace = Duration::from_secs(5);
        let runtime = runtime
            .dynamic_queue_idle_grace(grace)
            .with_config(Default::default())
            .unwrap();
        assert_eq!(runtime.settings.dynamic_queue_idle_grace, grace);
    }

    #[test]
    fn overlay_replaces_one_side_and_later_typed_calls_extend_it() {
        let first = serde_json::from_str(
            r#"{"only_groups":["fast"],"except_queues":["two"],"prefetch_limit":3}"#,
        )
        .unwrap();
        let second = serde_json::from_str(
            r#"{"only_queues":["dynamic"],"prefetch_limit":8,"shutdown_timeout":"0s"}"#,
        )
        .unwrap();
        let mut runtime = test_storage()
            .runtime(())
            .only_queue::<QueueOne>()
            .only_group::<Fast>()
            .except_group::<Background>()
            .with_config(first)
            .unwrap()
            .with_config(second)
            .unwrap()
            .prefetch_limit(4)
            .only_group::<Background>()
            .queue_with(QueueOne::to_config().group::<Fast>())
            .queue_with(QueueTwo::to_config().group::<Background>())
            .queue_with(QueueConfig::as_static("three").group::<Background>())
            .queue::<DynamicQueue>();
        runtime.resolve_selections().unwrap();
        assert!(!runtime.settings.runs_static_queue("one"));
        assert!(!runtime.settings.runs_static_queue("two"));
        assert!(runtime.settings.runs_static_queue("three"));
        assert!(runtime.settings.runs_queue(&DynamicQueue::to_config()));
        assert_eq!(runtime.settings.prefetch_limit, 4);
        assert_eq!(runtime.settings.shutdown_timeout, Some(Duration::ZERO));
    }

    #[test]
    fn named_filters_union_and_exclusions_win() {
        let config = serde_json::from_str(r#"{"only_groups":["fast"],"only_queues":["dynamic"],"except_groups":["background"],"shutdown_timeout":"unlimited"}"#).unwrap();
        let mut runtime = test_storage()
            .runtime(())
            .with_config(config)
            .unwrap()
            .queue_with(QueueOne::to_config().group::<Fast>())
            .queue_with(QueueTwo::to_config().group::<Fast>().group::<Background>())
            .queue::<DynamicQueue>();
        runtime.resolve_selections().unwrap();
        assert!(runtime.settings.runs_static_queue("one"));
        assert!(!runtime.settings.runs_static_queue("two"));
        assert!(runtime.settings.runs_queue(&DynamicQueue::to_config()));
        assert_eq!(runtime.settings.shutdown_timeout, None);
    }

    #[tokio::test]
    async fn invalid_overlays_do_not_change_shared_monitoring() {
        let storage = test_storage();
        let before = storage.dead_process_threshold();
        for field in [
            r#""only_groups":[]"#,
            r#""prefetch_limit":40"#,
            r#""idle_poll_interval":"0s""#,
        ] {
            let config =
                serde_json::from_str(&format!(r#"{{"dead_process_threshold":"7s",{field}}}"#))
                    .unwrap();
            assert!(matches!(
                storage.runtime(()).with_config(config),
                Err(OxanaError::ConfigError(_))
            ));
        }
        let config = serde_json::from_str(r#"{"dead_process_threshold":"7s"}"#).unwrap();
        let result = storage
            .runtime(())
            .with_config(config)
            .unwrap()
            .heartbeat_interval(Duration::from_secs(7))
            .run()
            .await;
        assert!(matches!(result, Err(OxanaError::ConfigError(_))));
        assert_eq!(storage.dead_process_threshold(), before);
    }

    #[test]
    fn named_queues_reject_ambiguity_and_child_keys() {
        for name in ["dynamic", "dynamic#42", "missing"] {
            let config = crate::RuntimeConfig {
                only_queues: Some(vec![name.into()]),
                ..Default::default()
            };
            let mut runtime = test_storage()
                .runtime(())
                .with_config(config)
                .unwrap()
                .queue::<DynamicQueue>()
                .queue_with(QueueConfig::as_static("dynamic"));
            assert!(matches!(
                runtime.resolve_selections(),
                Err(OxanaError::ConfigError(_))
            ));
        }
    }

    #[cfg(feature = "macros")]
    #[test]
    fn group_name_collisions_do_not_affect_typed_filters() {
        use crate as oxana;
        #[derive(oxana::QueueGroup)]
        struct FastTasks;
        #[derive(oxana::QueueGroup)]
        #[oxana(name = "fast_tasks")]
        struct Shard<const N: usize>;
        assert_eq!(FastTasks::NAME, "fast_tasks");
        let runtime = || {
            test_storage()
                .runtime(())
                .queue_with(QueueOne::to_config().group::<FastTasks>())
                .queue_with(QueueTwo::to_config().group::<Shard<1>>())
                .queue_with(DynamicQueue::to_config().group::<Shard<2>>())
        };
        let mut typed = runtime().only_group::<Shard<1>>();
        typed.resolve_selections().unwrap();
        assert!(typed.settings.runs_static_queue("two"));
        assert!(!typed.settings.runs_static_queue("one"));
        assert!(!typed.settings.runs_queue(&DynamicQueue::to_config()));
        for key in ["only_groups", "except_groups"] {
            let config =
                serde_json::from_value(serde_json::json!({(key): ["fast_tasks"]})).unwrap();
            let mut named = runtime().with_config(config).unwrap();
            assert!(
                named
                    .resolve_selections()
                    .unwrap_err()
                    .to_string()
                    .contains("ambiguous")
            );
        }
    }

    #[test]
    fn groups_resolve_after_registration_and_combine_with_queue_filters() {
        let mut runtime = test_storage()
            .runtime(())
            .only_group::<Fast>()
            .only_queue::<QueueTwo>()
            .only_group::<Background>()
            .queue_with(QueueOne::to_config().group::<Fast>().group::<Background>())
            .queue::<QueueTwo>()
            .queue_with(DynamicQueue::to_config().group::<Background>())
            .queue_with(QueueConfig::as_static("fast").group::<Fast>())
            .queue_with(QueueConfig::as_static("other"));
        runtime.resolve_selections().unwrap();

        assert_eq!(runtime.catalog().queues.len(), 5);
        assert!(runtime.settings.runs_static_queue("one"));
        assert!(runtime.settings.runs_static_queue("two"));
        assert!(runtime.settings.runs_static_queue("fast"));
        assert!(runtime.settings.runs_queue(&DynamicQueue::to_config()));
        assert!(!runtime.settings.runs_static_queue("other"));
    }

    #[test]
    fn exclusions_override_group_and_queue_selections() {
        let mut runtime = test_storage()
            .runtime(())
            .except_group::<Background>()
            .except_queue::<QueueTwo>()
            .only_queue::<QueueOne>()
            .only_group::<Fast>()
            .queue_with(QueueOne::to_config().group::<Fast>().group::<Background>())
            .queue_with(QueueTwo::to_config().group::<Fast>())
            .queue_with(DynamicQueue::to_config().group::<Fast>());
        runtime.resolve_selections().unwrap();

        assert!(!runtime.settings.runs_static_queue("one"));
        assert!(!runtime.settings.runs_static_queue("two"));
        assert!(runtime.settings.runs_queue(&DynamicQueue::to_config()));
    }

    #[cfg(feature = "macros")]
    #[test]
    fn group_exclusion_applies_to_implicit_cron_queues() {
        use crate as oxana;

        #[derive(oxana::Queue)]
        #[oxana(registry = None, key = "ticks", groups(Background))]
        struct Ticks;

        #[derive(serde::Serialize, serde::Deserialize, oxana::Job)]
        struct Tick {}

        struct Ticker;
        #[oxana::worker(registry = None, cron(schedule = "* * * * * *", queue = Ticks))]
        impl Ticker {
            async fn process(&self, _: Tick) -> std::io::Result<()> {
                Ok(())
            }
        }

        let mut runtime = test_storage()
            .runtime(())
            .except_group::<Background>()
            .worker::<Ticker>()
            .queue::<QueueOne>();
        runtime.resolve_selections().unwrap();
        assert_eq!(runtime.catalog().cron_workers.len(), 1);
        assert!(!runtime.settings.runs_static_queue("ticks"));
        assert!(runtime.settings.runs_static_queue("one"));
    }

    #[tokio::test]
    async fn filters_reject_groups_missing_from_final_registrations() {
        for runtime in [
            test_storage().runtime(()).only_group::<Fast>(),
            test_storage().runtime(()).except_group::<Fast>(),
        ] {
            let result = runtime
                .queue_with(QueueOne::to_config().group::<Fast>())
                .queue::<QueueOne>()
                .run()
                .await;
            assert!(matches!(result, Err(OxanaError::ConfigError(message))
                if message.contains(std::any::type_name::<Fast>())));
        }
    }

    #[test]
    fn runtime_runs_all_queues_without_an_allowlist() {
        let runtime = test_storage()
            .runtime(())
            .queue::<QueueOne>()
            .queue::<DynamicQueue>();

        assert!(runtime.settings.runs_queue(&QueueOne::to_config()));
        assert!(runtime.settings.runs_queue(&DynamicQueue::to_config()));
        assert!(runtime.settings.runs_static_queue("any-static-queue"));
    }

    #[tokio::test]
    async fn run_rejects_an_unregistered_selected_queue() {
        let result = test_storage()
            .runtime(())
            .only_queue::<QueueTwo>()
            .run()
            .await;

        match result {
            Err(OxanaError::ConfigError(message)) => {
                assert_eq!(message, "Selected queues are not registered: two");
            }
            _ => panic!("expected an unregistered queue configuration error"),
        }
    }

    #[tokio::test]
    async fn run_rejects_an_unregistered_excluded_queue() {
        let result = test_storage()
            .runtime(())
            .except_queue::<QueueTwo>()
            .run()
            .await;

        match result {
            Err(OxanaError::ConfigError(message)) => {
                assert_eq!(message, "Excluded queues are not registered: two");
            }
            _ => panic!("expected an unregistered queue configuration error"),
        }
    }

    #[test]
    fn dynamic_queue_selection_matches_the_parent_configuration() {
        let runtime = test_storage()
            .runtime(())
            .queue::<DynamicQueue>()
            .only_queue::<DynamicQueue>();
        let selected = runtime
            .settings
            .queue_allowlist
            .iter()
            .next()
            .expect("dynamic queue should be selected");

        assert!(matches!(selected.kind, QueueKind::Dynamic { .. }));
        assert!(runtime.settings.runs_queue(&DynamicQueue::to_config()));
    }

    #[test]
    fn dynamic_queue_exclusion_matches_the_parent_configuration() {
        let runtime = test_storage()
            .runtime(())
            .queue::<DynamicQueue>()
            .except_queue::<DynamicQueue>();
        let excluded = runtime
            .settings
            .queue_denylist
            .iter()
            .next()
            .expect("dynamic queue should be excluded");

        assert!(matches!(excluded.kind, QueueKind::Dynamic { .. }));
        assert!(!runtime.settings.runs_queue(&DynamicQueue::to_config()));
    }

    #[tokio::test]
    async fn detached_panic_cancels_runtime() {
        let runtime = Arc::new(Runtime::new(
            test_storage(),
            Config::<()>::new(),
            RuntimeSettings::new(),
        ));
        runtime.spawn(async { panic!("policy panic") });
        runtime.tasks.close();
        runtime.tasks.wait().await;
        assert!(runtime.cancel_token.is_cancelled());
        assert!(runtime.take_shutdown_error().is_some());
    }

    #[tokio::test]
    async fn shutdown_listener_failure_is_returned() -> testresult::TestResult {
        let storage = Storage::builder()
            .namespace(crate::test_helper::random_string())
            .build_from_pool(crate::test_helper::redis_pool().await?)?;
        let result = storage
            .runtime(())
            .shutdown_on(async { Err(std::io::Error::other("listener failed")) })
            .run()
            .await;
        assert!(matches!(result, Err(OxanaError::StdIoError(_))));
        Ok(())
    }
}
