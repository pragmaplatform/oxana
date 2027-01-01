use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc};
use tokio::task::JoinSet;
use tokio::time::MissedTickBehavior;

use crate::WorkerBatchConfig;
use crate::context::Ctx;
use crate::error::OxanaError;
use crate::executor::ExecutionOutcome;
use crate::job_envelope::JobEnvelope;
use crate::queue::{QueueConcurrency, QueueConfig, QueueKind, QueueRuntimeConfig};
use crate::result_collector::WorkerResult;
use crate::runtime::Runtime;
use crate::semaphores_map::{QueueControlsMap, QueuePermit};
use crate::storage_internal::is_transient_read_error;
use crate::worker_event::WorkerJob;
use crate::{
    dispatcher, executor,
    result_collector::{self, Stats},
};

#[cfg(test)]
mod connection_tests;

pub async fn run<DT>(
    config: Arc<Runtime<DT>>,
    stats: Arc<Mutex<Stats>>,
    ctx: Ctx<DT>,
    queue_config: QueueConfig,
) -> Result<(), OxanaError>
where
    DT: 'static,
{
    let channel_capacity = queue_config.concurrency.default_concurrency().max(1);
    let (result_tx, result_rx) = mpsc::channel::<WorkerResult>(channel_capacity);
    let (job_tx, mut job_rx) = mpsc::channel::<WorkerJob>(channel_capacity);
    let mut joinset = JoinSet::new();
    let batchers = Arc::new(Batchers::default());

    joinset.spawn(config.tasks.track_future(result_collector::run(
        result_rx,
        Arc::clone(&config),
        Arc::clone(&stats),
    )));
    joinset.spawn(config.tasks.track_future(run_queue_watcher(
        Arc::clone(&config),
        queue_config.clone(),
        job_tx.clone(),
        Arc::clone(&batchers),
    )));

    loop {
        tokio::select! {
            // Reap finished workers before accepting more work from a busy queue.
            biased;
            Some(task_result) = joinset.join_next() => {
                if let Err(error) = task_result.map_err(OxanaError::from).and_then(|result| result) {
                    config.fail(error);
                    break;
                }
            }
            _ = config.cancel_token.cancelled() => {
                break;
            }
            job = job_rx.recv() => {
                if let Some(job) = job
                    && let Err(error) = route_job(
                        Arc::clone(&config),
                        ctx.clone(),
                        result_tx.clone(),
                        job,
                        &queue_config,
                        &batchers,
                        &mut joinset,
                    )
                    .await {
                    config.fail(error);
                    break;
                }
            }
        }
    }

    drop(batchers);
    // Claimed jobs still buffered here have not executed. Leave them in Redis's
    // processing list for resurrection, but release their concurrency permits.
    drop(job_rx);
    drop(job_tx);
    // Every worker and batcher retains a result sender until it finishes. The
    // collector therefore drains results before exiting, without a separate
    // permit-count wait that could hide task errors behind a blocked worker.
    drop(result_tx);

    while let Some(task_result) = joinset.join_next().await {
        if let Err(error) = task_result
            .map_err(OxanaError::from)
            .and_then(|result| result)
        {
            config.fail(error);
        }
    }

    Ok(())
}

type Batchers = Mutex<HashMap<BatchKey, mpsc::Sender<PendingJob>>>;

#[derive(Debug, Clone, Eq, Hash, PartialEq)]
struct BatchKey {
    worker: String,
    queue: String,
}

impl BatchKey {
    fn from_envelope(envelope: &JobEnvelope) -> Self {
        Self {
            worker: envelope.job.name.clone(),
            queue: envelope.queue.clone(),
        }
    }
}

struct PendingJob {
    envelope: JobEnvelope,
    permit: QueuePermit,
}

async fn route_job<DT>(
    config: Arc<Runtime<DT>>,
    ctx: Ctx<DT>,
    result_tx: mpsc::Sender<WorkerResult>,
    job_event: WorkerJob,
    queue_config: &QueueConfig,
    batchers: &Batchers,
    joinset: &mut JoinSet<Result<(), OxanaError>>,
) -> Result<(), OxanaError>
where
    DT: 'static,
{
    let pending = match load_pending_job(Arc::clone(&config), job_event).await? {
        Some(pending) => pending,
        None => return Ok(()),
    };

    if let Some(batch_config) = config.registry.batch_config(&pending.envelope.job.name) {
        send_to_batcher(config, ctx, result_tx, batchers, pending, batch_config).await;
        return Ok(());
    }

    // Fixed concurrency 1 cannot overlap writes; keep the direct single-job path.
    let coalesce_writes = !matches!(queue_config.concurrency, QueueConcurrency::Fixed(1));
    joinset.spawn(config.tasks.track_future(process_pending_job(
        Arc::clone(&config),
        ctx,
        result_tx,
        pending,
        coalesce_writes,
    )));

    Ok(())
}

async fn load_pending_job<DT>(
    config: Arc<Runtime<DT>>,
    job_event: WorkerJob,
) -> Result<Option<PendingJob>, OxanaError>
where
    DT: 'static,
{
    tracing::trace!(job_id = job_event.job_id, "Processing job");

    let result = tokio::select! {
        biased;
        // Cancellation leaves the claim for ordinary shutdown recovery. It
        // must not be treated as a missing payload and delete the job.
        _ = config.cancel_token.cancelled() => return Ok(None),
        result = async {
            // Older producers can replace a unique payload while its ID is buffered.
            // Keep the original read-at-routing behavior for those jobs.
            match job_event.envelope.filter(|envelope| !envelope.meta.unique) {
                Some(envelope) => Ok(Some(envelope)),
                None => config.storage.internal.get_claimed_job(&job_event.job_id).await,
            }
        } => result,
    };
    let envelope: JobEnvelope = match result {
        Ok(Some(envelope)) => envelope,
        Ok(None) => {
            tracing::warn!("Job {} not found", job_event.job_id);
            if let Err(e) = config.storage.internal.delete_job(&job_event.job_id).await {
                #[cfg(feature = "sentry")]
                sentry_core::capture_error(&e);
                tracing::error!("Failed to delete job: {}", e);
                return Err(e);
            }
            return Ok(None);
        }
        Err(e) => {
            #[cfg(feature = "sentry")]
            sentry_core::capture_error(&e);
            tracing::error!("Failed to get job envelope: {}", e);
            // This job is already claimed. Propagate the failure so shutdown
            // makes its processing list eligible for resurrection.
            return Err(e);
        }
    };

    tracing::debug!(
        job_id = envelope.id,
        latency_ms = envelope.meta.latency_millis(),
        envelope = %serde_json::to_value(&envelope)?,
        "Received envelope"
    );

    Ok(Some(PendingJob {
        envelope,
        permit: job_event.permit,
    }))
}

async fn process_pending_job<DT>(
    config: Arc<Runtime<DT>>,
    ctx: Ctx<DT>,
    result_tx: mpsc::Sender<WorkerResult>,
    pending: PendingJob,
    coalesce_writes: bool,
) -> Result<(), OxanaError>
where
    DT: 'static,
{
    let envelope = pending.envelope;
    if executor::expire_due(&config.storage, &result_tx, [&envelope])
        .await?
        .is_some()
    {
        return Ok(());
    }
    let job = match config
        .registry
        .build(&envelope.job.name, envelope.job.args.clone(), &ctx)
    {
        Ok(job) => job,
        Err(e) => {
            let err_msg = format!("Invalid job: {} - {}", envelope.job.name, e);
            tracing::error!("{}", err_msg);
            if let Err(e) = config.storage.internal.kill(&envelope, err_msg).await {
                #[cfg(feature = "sentry")]
                sentry_core::capture_error(&e);
                tracing::error!("Failed to kill job: {}", e);
                return Err(e);
            }
            return Ok(());
        }
    };

    let mut envelopes = vec![envelope];
    let write_batcher = coalesce_writes.then(|| pending.permit.write_batcher().as_ref());
    let result =
        executor::run_batch(config, job, &mut envelopes, &result_tx, write_batcher).await?;
    drop(pending.permit);
    if result.job_count > 0 {
        process_result(result_tx, result, envelopes).await;
    }

    Ok(())
}

async fn send_to_batcher<DT>(
    config: Arc<Runtime<DT>>,
    ctx: Ctx<DT>,
    result_tx: mpsc::Sender<WorkerResult>,
    batchers: &Batchers,
    pending: PendingJob,
    batch_config: WorkerBatchConfig,
) where
    DT: 'static,
{
    let key = BatchKey::from_envelope(&pending.envelope);
    let mut pending = pending;

    loop {
        let tx = batchers
            .lock()
            .await
            .entry(key.clone())
            .or_insert_with(|| {
                spawn_batcher(
                    Arc::clone(&config),
                    ctx.clone(),
                    result_tx.clone(),
                    batch_config.clone(),
                )
            })
            .clone();

        match tx.send(pending).await {
            Ok(()) => break,
            Err(err) => {
                pending = err.0;
                batchers.lock().await.remove(&key);
            }
        }
    }
}

fn spawn_batcher<DT>(
    config: Arc<Runtime<DT>>,
    ctx: Ctx<DT>,
    result_tx: mpsc::Sender<WorkerResult>,
    batch_config: WorkerBatchConfig,
) -> mpsc::Sender<PendingJob>
where
    DT: 'static,
{
    let batch_size = batch_config.size();
    let (tx, rx) = mpsc::channel(batch_size * 2);
    let task_config = Arc::clone(&config);
    config.spawn(async move {
        if let Err(e) =
            run_batcher(Arc::clone(&task_config), ctx, result_tx, batch_config, rx).await
        {
            tracing::error!(error = %e, "Batcher exited with error");
            task_config.fail(e);
        }
    });
    tx
}

async fn run_batcher<DT>(
    config: Arc<Runtime<DT>>,
    ctx: Ctx<DT>,
    result_tx: mpsc::Sender<WorkerResult>,
    batch_config: WorkerBatchConfig,
    mut rx: mpsc::Receiver<PendingJob>,
) -> Result<(), OxanaError>
where
    DT: 'static,
{
    let batch_size = batch_config.size();
    let mut pending = Vec::with_capacity(batch_size);

    loop {
        tokio::select! {
            job = rx.recv(), if pending.is_empty() => {
                match job {
                    Some(job) => pending.push(job),
                    None => return Ok(()),
                }
            }
            _ = config.cancel_token.cancelled(), if pending.is_empty() => {
                flush_batcher(
                    Arc::clone(&config),
                    ctx.clone(),
                    result_tx.clone(),
                    &mut rx,
                    &mut pending,
                    batch_size,
                )
                .await;
                return Ok(());
            }
        }

        if pending.len() >= batch_size || batch_config.timeout().is_zero() {
            spawn_batch(
                Arc::clone(&config),
                ctx.clone(),
                result_tx.clone(),
                &mut pending,
            );
            continue;
        }

        let timeout = tokio::time::sleep(batch_config.timeout());
        tokio::pin!(timeout);

        loop {
            tokio::select! {
                job = rx.recv() => {
                    match job {
                        Some(job) => {
                            pending.push(job);
                            if pending.len() >= batch_size {
                                break;
                            }
                        }
                        None => {
                            spawn_batch(
                                Arc::clone(&config),
                                ctx.clone(),
                                result_tx.clone(),
                                &mut pending,
                            );
                            return Ok(());
                        }
                    }
                }
                _ = &mut timeout => {
                    break;
                }
                _ = config.cancel_token.cancelled() => {
                    flush_batcher(
                        Arc::clone(&config),
                        ctx.clone(),
                        result_tx.clone(),
                        &mut rx,
                        &mut pending,
                        batch_size,
                    )
                    .await;
                    return Ok(());
                }
            }
        }

        spawn_batch(
            Arc::clone(&config),
            ctx.clone(),
            result_tx.clone(),
            &mut pending,
        );
    }
}

async fn flush_batcher<DT>(
    config: Arc<Runtime<DT>>,
    ctx: Ctx<DT>,
    result_tx: mpsc::Sender<WorkerResult>,
    rx: &mut mpsc::Receiver<PendingJob>,
    pending: &mut Vec<PendingJob>,
    batch_size: usize,
) where
    DT: 'static,
{
    rx.close();

    while let Some(job) = rx.recv().await {
        pending.push(job);
        if pending.len() >= batch_size {
            spawn_batch(Arc::clone(&config), ctx.clone(), result_tx.clone(), pending);
        }
    }

    spawn_batch(config, ctx, result_tx, pending);
}

fn spawn_batch<DT>(
    config: Arc<Runtime<DT>>,
    ctx: Ctx<DT>,
    result_tx: mpsc::Sender<WorkerResult>,
    pending: &mut Vec<PendingJob>,
) where
    DT: 'static,
{
    if pending.is_empty() {
        return;
    }

    let batch = std::mem::take(pending);
    let task_config = Arc::clone(&config);
    config.spawn(async move {
        if let Err(e) = process_pending_batch(Arc::clone(&task_config), ctx, result_tx, batch).await
        {
            tracing::error!(error = %e, "Failed to process job batch");
            task_config.fail(e);
        }
    });
}

async fn process_pending_batch<DT>(
    config: Arc<Runtime<DT>>,
    ctx: Ctx<DT>,
    result_tx: mpsc::Sender<WorkerResult>,
    mut pending: Vec<PendingJob>,
) -> Result<(), OxanaError>
where
    DT: 'static,
{
    // Batch collection can outlast the deadline. Filter before deserialization
    // so invalid indexes and typed jobs both refer to the surviving inputs.
    while let Some(now) = executor::expire_due(
        &config.storage,
        &result_tx,
        pending.iter().map(|job| &job.envelope),
    )
    .await?
    {
        pending.retain(|job| !job.envelope.meta.expired_at(now));
    }
    let Some(first_job) = pending.first() else {
        return Ok(());
    };
    let worker_name = first_job.envelope.job.name.clone();
    let args = pending
        .iter()
        .map(|job| job.envelope.job.args.clone())
        .collect();
    let batch = match config.registry.build_batch(&worker_name, args, &ctx) {
        Ok(batch) => batch,
        Err(e) => {
            let err_msg = format!("Invalid job batch: {worker_name} - {e}");
            tracing::error!("{}", err_msg);
            for job in &pending {
                if let Err(e) = config
                    .storage
                    .internal
                    .kill(&job.envelope, err_msg.clone())
                    .await
                {
                    #[cfg(feature = "sentry")]
                    sentry_core::capture_error(&e);
                    tracing::error!("Failed to kill job: {}", e);
                    return Err(e);
                }
            }
            return Ok(());
        }
    };

    let invalid_by_index = invalid_jobs_by_index(batch.invalid, pending.len());
    if !invalid_by_index.is_empty() {
        let mut valid = Vec::with_capacity(pending.len().saturating_sub(invalid_by_index.len()));

        for (index, job) in pending.into_iter().enumerate() {
            if let Some(error) = invalid_by_index.get(&index) {
                let err_msg = format!("Invalid job: {worker_name} - {error}");
                tracing::error!("{}", err_msg);

                if let Err(e) = config.storage.internal.kill(&job.envelope, err_msg).await {
                    #[cfg(feature = "sentry")]
                    sentry_core::capture_error(&e);
                    tracing::error!("Failed to kill job: {}", e);
                    return Err(e);
                }

                drop(job.permit);
            } else {
                valid.push(job);
            }
        }

        pending = valid;
    }

    let Some(job) = batch.job else {
        return Ok(());
    };

    let (mut envelopes, permits): (Vec<_>, Vec<_>) = pending
        .into_iter()
        .map(|job| (job.envelope, job.permit))
        .unzip();
    let outcome = executor::run_batch(config, job, &mut envelopes, &result_tx, None).await?;
    drop(permits);
    if outcome.job_count > 0 {
        process_result(result_tx, outcome, envelopes).await;
    }

    Ok(())
}

fn invalid_jobs_by_index(
    invalid_jobs: Vec<crate::worker_registry::InvalidBatchJob>,
    envelope_count: usize,
) -> HashMap<usize, String> {
    let mut invalid_by_index = HashMap::new();
    for invalid in invalid_jobs {
        if invalid.index < envelope_count {
            invalid_by_index
                .entry(invalid.index)
                .or_insert(invalid.error);
        }
    }
    invalid_by_index
}

async fn process_result(
    result_tx: mpsc::Sender<WorkerResult>,
    outcome: ExecutionOutcome,
    envelopes: Vec<JobEnvelope>,
) {
    let job_count = u64::try_from(outcome.job_count).unwrap_or(u64::MAX);
    let Some(first_envelope) = envelopes.into_iter().next() else {
        tracing::warn!(
            "Worker result with no envelopes, dropping {:?}",
            outcome.kind
        );
        return;
    };

    result_tx
        .send(WorkerResult {
            kind: outcome.kind,
            worker_name: first_envelope.job.name,
            queue: first_envelope.queue,
            execution_ms: outcome.duration_ms,
            job_count,
        })
        .await
        .ok();
}

async fn run_queue_watcher<DT>(
    config: Arc<Runtime<DT>>,
    queue_config: QueueConfig,
    job_tx: mpsc::Sender<WorkerJob>,
    batchers: Arc<Batchers>,
) -> Result<(), OxanaError>
where
    DT: 'static,
{
    let mut controls = QueueControlsMap::new();
    let registration = Arc::new(queue_config);
    loop {
        tokio::select! {
            biased;
            _ = config.cancel_token.cancelled() => return Ok(()),
            result = start_new_queues(&config, &registration, &job_tx, &batchers, &mut controls) => result?,
        }
        let QueueKind::Dynamic {
            discovery_interval, ..
        } = registration.kind
        else {
            return Ok(());
        };
        tokio::select! {
            () = config.cancel_token.cancelled() => return Ok(()),
            () = tokio::time::sleep(discovery_interval) => {}
        }
    }
}

const CONFIG_BATCH_SIZE: usize = 500;

async fn start_new_queues<DT: 'static>(
    config: &Arc<Runtime<DT>>,
    registration: &Arc<QueueConfig>,
    job_tx: &mpsc::Sender<WorkerJob>,
    batchers: &Batchers,
    controls: &mut QueueControlsMap,
) -> Result<(), OxanaError> {
    let storage = &config.storage.internal;
    // Count the whole discovery pass so a successful SCAN cannot mask setup failures.
    let track_pass = |result| {
        if registration.kind.is_static() {
            return result;
        }
        storage.track_redis_result(result, config.settings.redis_failure_tolerance)?;
        Ok(())
    };
    let queues = match &registration.kind {
        QueueKind::Static { key } => vec![key.clone()],
        QueueKind::Dynamic { prefix, .. } => {
            // Only a successful scan can retire children.
            let mut ready = match storage.dynamic_queues(prefix).await {
                Ok(queues) => queues.into_iter().collect(),
                Err(error) => return track_pass(Err(error)),
            };
            let retired = controls.reconcile(&mut ready, config.settings.dynamic_queue_idle_grace);
            if !retired.is_empty() {
                // Buffered and executing batches still hold permits.
                // Dropping the last sender stops only idle batchers.
                batchers
                    .lock()
                    .await
                    .retain(|key, _| !retired.contains(&key.queue));
            }
            // Respect more specific registrations even when excluded.
            ready
                .into_iter()
                .filter(|queue| {
                    !config
                        .queues
                        .iter()
                        .any(|other| other.kind.takes_precedence_over(prefix, queue))
                })
                .collect()
        }
    };

    for chunk in queues.chunks(CONFIG_BATCH_SIZE) {
        // Setup has no last good config. Only transient read errors can wait.
        let configs = match load_queue_configs(storage, registration, chunk).await {
            Ok(configs) => configs,
            Err(error) if is_transient_read_error(&error) => return track_pass(Err(error)),
            Err(error) => return Err(error),
        };
        for queue in chunk {
            if config.cancel_token.is_cancelled() {
                return Ok(());
            }
            tracing::debug!(queue, throttle = ?registration.throttle, "Tracking queue");
            let control = controls.get_or_create(queue.clone(), configs.effective(queue));
            spawn_queue_task(
                Arc::clone(config),
                "queue config watcher",
                run_queue_config_watcher(
                    Arc::clone(config),
                    Arc::clone(registration),
                    queue.clone(),
                    Arc::clone(&control),
                ),
            );
            spawn_queue_task(
                Arc::clone(config),
                "dispatcher",
                dispatcher::run(
                    Arc::clone(config),
                    registration.as_ref().clone(),
                    queue.clone(),
                    job_tx.clone(),
                    control,
                ),
            );
        }
    }
    track_pass(Ok(()))
}

fn spawn_queue_task<DT, F>(config: Arc<Runtime<DT>>, task: &'static str, future: F)
where
    DT: 'static,
    F: Future<Output = Result<(), OxanaError>> + Send + 'static,
{
    let task_config = Arc::clone(&config);
    config.spawn(async move {
        if let Err(error) = future.await {
            tracing::error!(task, error = %error, "Queue task exited with error");
            task_config.fail(error);
        }
    });
}

struct QueueConfigs {
    concurrency: QueueConcurrency,
    base: QueueRuntimeConfig,
    children: HashMap<String, QueueRuntimeConfig>,
}

impl QueueConfigs {
    fn effective(&self, queue: &str) -> QueueRuntimeConfig {
        let config = match self.children.get(queue) {
            Some(child) => child.clone().with_defaults(self.base.clone()),
            None => self.base.clone(),
        };
        self.concurrency.effective_runtime_config(config)
    }
}

async fn load_queue_configs(
    storage: &crate::storage_internal::StorageInternal,
    registration: &QueueConfig,
    queues: &[String],
) -> Result<QueueConfigs, OxanaError> {
    let concurrency = registration.concurrency;
    let (base, children) = match &registration.kind {
        QueueKind::Static { key } => (storage.queue_config(key).await?, HashMap::new()),
        QueueKind::Dynamic { prefix, .. } => {
            // Read the prefix and its children together in one Redis snapshot.
            let keys: Vec<_> = std::iter::once(prefix).chain(queues).collect();
            let mut stored = storage.queue_configs(&keys).await?;
            (stored.remove(prefix), stored)
        }
    };
    Ok(QueueConfigs {
        concurrency,
        base: base.unwrap_or_default(),
        children,
    })
}

async fn run_queue_config_watcher<DT>(
    config: Arc<Runtime<DT>>,
    registration: Arc<QueueConfig>,
    queue: String,
    control: Arc<crate::semaphores_map::QueueControl>,
) -> Result<(), OxanaError>
where
    DT: 'static,
{
    let period = std::time::Duration::from_secs(1);
    let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let result = tokio::select! {
            biased;
            _ = config.cancel_token.cancelled() => return Ok(()),
            _ = control.retired.cancelled() => return Ok(()),
            result = async {
                interval.tick().await;
                load_queue_configs(&config.storage.internal, &registration, std::slice::from_ref(&queue)).await
            } => result,
        };
        // A tolerated refresh failure, including malformed JSON, leaves the
        // last valid pause state and concurrency in force.
        if let Some(configs) = config
            .storage
            .internal
            .track_redis_result(result, config.settings.redis_failure_tolerance)?
        {
            control.apply_config(configs.effective(&queue));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        PendingJob, load_pending_job, process_pending_batch, process_pending_job, spawn_queue_task,
    };
    use crate::QueueRuntimeConfig;
    use crate::config::{Config, RuntimeSettings};
    use crate::context::Ctx;
    use crate::runtime::Runtime;
    use crate::semaphores_map::QueueControlsMap;
    use crate::test_helper::{random_string, redis_pool};
    use crate::worker_registry::{self, BatchBuild, InvalidBatchJob};
    use crate::{Job, JobEnvelope, Storage, Worker, WorkerConfig};
    use deadpool_redis::redis::AsyncCommands;
    use serde::{Deserialize, Serialize};
    use std::{sync::Arc, time::Duration};
    use testresult::TestResult;
    use tokio::sync::{Mutex, mpsc};

    #[derive(Debug, Serialize, Deserialize)]
    struct UnsortedInvalidJob;

    impl Job for UnsortedInvalidJob {}

    struct UnsortedInvalidWorker;

    impl crate::FromContext<()> for UnsortedInvalidWorker {
        fn from_context(_ctx: &crate::Ctx<()>) -> Self {
            Self
        }
    }

    impl Worker for UnsortedInvalidWorker {
        type Job = UnsortedInvalidJob;
        type Error = std::io::Error;

        async fn process_batch(
            &self,
            _jobs: Vec<crate::BatchItem<UnsortedInvalidJob>>,
        ) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    fn unsorted_invalid_batch_factory(
        _values: Vec<serde_json::Value>,
        _ctx: &crate::Ctx<()>,
    ) -> Result<BatchBuild, crate::OxanaError> {
        Ok(BatchBuild {
            job: None,
            invalid: vec![
                InvalidBatchJob {
                    index: 1,
                    error: "second invalid".to_string(),
                },
                InvalidBatchJob {
                    index: 0,
                    error: "first invalid".to_string(),
                },
            ],
        })
    }

    #[tokio::test]
    async fn buffered_unique_claim_reads_the_latest_payload() -> TestResult {
        #[derive(Serialize)]
        struct ReplaceJob(u32);
        impl Job for ReplaceJob {
            fn unique_id(&self) -> Option<String> {
                Some("key".into())
            }
            fn on_conflict(&self) -> crate::JobConflictStrategy {
                crate::JobConflictStrategy::Replace
            }
        }

        let storage = Storage::builder()
            .namespace(random_string())
            .build_from_pool(redis_pool().await?)?;
        let queue = random_string();
        let original = JobEnvelope::new(queue.clone(), ReplaceJob(1))?;
        storage.internal.enqueue(original).await?;
        let (job_id, envelope) = storage
            .internal
            .dequeue_many_w_conn(&mut storage.internal.connection().await?, &queue, 2)
            .await?
            .pop()
            .unwrap();
        assert_eq!(envelope.as_ref().unwrap().job.args, 1);
        let control =
            QueueControlsMap::new().get_or_create(queue.clone(), QueueRuntimeConfig::new(1));
        let event = crate::worker_event::WorkerJob {
            job_id,
            envelope,
            permit: control.acquire().await,
        };
        // Simulate a producer from before claimed replacements were skipped.
        storage
            .internal
            .update_job(&JobEnvelope::new(queue, ReplaceJob(2))?)
            .await?;
        let runtime = Arc::new(Runtime::new(
            storage,
            Config::<()>::new(),
            RuntimeSettings::new(),
        ));
        let pending = load_pending_job(runtime, event).await?.unwrap();
        assert_eq!(pending.envelope.job.args, 2);
        Ok(())
    }

    #[tokio::test]
    async fn bulk_claim_falls_back_per_slot_without_replaying() -> TestResult {
        use crate::test_helper::redis_proxy::RedisProxy;

        let mut redis = redis_pool().await?.get().await?;
        let namespace = random_string();
        let jobs = format!("{namespace}:jobs");
        let queue = random_string();
        let good = JobEnvelope::new(queue.clone(), UnsortedInvalidJob)?;
        let repaired = JobEnvelope::new(queue.clone(), UnsortedInvalidJob)?;
        let proxy = RedisProxy::start(vec!["HGET".into(), jobs, repaired.id.clone()], true).await?;
        let storage = Storage::builder()
            .namespace(namespace)
            .build_from_pool(proxy.pool.clone())?;
        let (processing, ready, jobs, ..) = storage.internal.throttle_return_keys(&queue);
        let _: () = redis
            .lpush(&ready, &["missing", "bad", &repaired.id, &good.id])
            .await?;
        let _: () = redis.hset(jobs, "bad", "{").await?;
        let _: () = redis.hset(jobs, &repaired.id, &[0xff_u8][..]).await?;
        storage.internal.update_job(&good).await?;
        let claims = storage
            .internal
            .dequeue_many_w_conn(&mut redis, &queue, 4)
            .await?;
        let [(_, None), (_, None), (_, None), (_, Some(buffered))] = claims.as_slice() else {
            panic!("only the last payload should decode");
        };
        assert_eq!(buffered.id, good.id);
        // Repair between prefetch and routing, then lose the first HGET reply.
        storage.internal.update_job(&repaired).await?;
        let runtime = Arc::new(Runtime::new(
            storage,
            Config::<()>::new(),
            RuntimeSettings::new(),
        ));
        let control = QueueControlsMap::new().get_or_create(queue, QueueRuntimeConfig::new(1));
        for (job_id, envelope) in claims {
            let event = crate::worker_event::WorkerJob {
                job_id: job_id.clone(),
                envelope,
                permit: control.acquire().await,
            };
            let result = load_pending_job(Arc::clone(&runtime), event).await;
            match job_id.as_str() {
                "missing" => assert!(result?.is_none()),
                "bad" => assert!(matches!(result, Err(crate::OxanaError::JsonError(_)))),
                _ => assert_eq!(result?.unwrap().envelope.id, job_id),
            }
        }
        assert_eq!(proxy.matching_request_count(), 2);
        let ids: Vec<String> = redis.lrange(processing, 0, -1).await?;
        assert_eq!(ids, [good.id, repaired.id, "bad".into()]);
        Ok(())
    }

    #[tokio::test]
    async fn missing_job_cleanup_error_is_propagated() -> TestResult {
        let pool = redis_pool().await?;
        let storage = Storage::builder()
            .namespace(random_string())
            .build_from_pool(pool.clone())?;
        let queue = random_string();
        let envelope = JobEnvelope::new(queue.clone(), UnsortedInvalidJob)?;
        storage.internal.enqueue(envelope.clone()).await?;
        storage.internal.dequeue(&queue).await?;
        let mut redis = pool.get().await?;
        let _: () = redis
            .hdel(format!("{}:jobs", storage.namespace()), &envelope.id)
            .await?;
        // The missing payload is normal; failure to clean up its claim is not.
        let _: () = redis
            .set(format!("{}:schedule", storage.namespace()), "wrong-type")
            .await?;
        let mut controls = QueueControlsMap::new();
        let control = controls.get_or_create(queue, QueueRuntimeConfig::new(1));
        let event = crate::worker_event::WorkerJob {
            job_id: envelope.id,
            envelope: None,
            permit: control.acquire().await,
        };
        let runtime = Arc::new(Runtime::new(
            storage,
            Config::<()>::new(),
            RuntimeSettings::new(),
        ));

        let result = load_pending_job(runtime, event).await;
        let Err(crate::OxanaError::Redis(error)) = result else {
            panic!("expected the cleanup Redis error");
        };
        let error = error
            .downcast::<deadpool_redis::redis::RedisError>()
            .unwrap();
        assert!(
            error
                .into_server_errors()
                .unwrap()
                .iter()
                .any(|(_, error)| error.code() == "WRONGTYPE")
        );
        assert_eq!(controls.busy_count(), 0);
        Ok(())
    }

    enum InvalidDispatch {
        Single,
        BatchFactory,
        BatchItems,
    }

    #[tokio::test]
    async fn invalid_single_job_cleanup_error_is_propagated() -> TestResult {
        invalid_job_cleanup_error(InvalidDispatch::Single).await
    }

    #[tokio::test]
    async fn invalid_batch_factory_cleanup_error_is_propagated() -> TestResult {
        invalid_job_cleanup_error(InvalidDispatch::BatchFactory).await
    }

    #[tokio::test]
    async fn invalid_batch_items_cleanup_error_is_propagated() -> TestResult {
        invalid_job_cleanup_error(InvalidDispatch::BatchItems).await
    }

    async fn invalid_job_cleanup_error(dispatch: InvalidDispatch) -> TestResult {
        let pool = redis_pool().await?;
        let storage = Storage::builder()
            .namespace(random_string())
            .build_from_pool(pool.clone())?;
        let queue = random_string();
        let mut config = Config::<()>::new();
        if matches!(dispatch, InvalidDispatch::BatchItems) {
            config.register_worker_with(
                WorkerConfig::new::<UnsortedInvalidWorker>()
                    .with_test_batch_factory(2, unsorted_invalid_batch_factory),
            );
        }
        let count = if matches!(dispatch, InvalidDispatch::Single) {
            1
        } else {
            2
        };
        let mut controls = QueueControlsMap::new();
        let control = controls.get_or_create(queue.clone(), QueueRuntimeConfig::new(count));
        let mut pending = Vec::new();
        for _ in 0..count {
            let envelope = JobEnvelope::new(queue.clone(), UnsortedInvalidJob)?;
            storage.internal.enqueue(envelope.clone()).await?;
            storage.internal.dequeue(&queue).await?;
            pending.push(PendingJob {
                envelope,
                permit: control.acquire().await,
            });
        }
        let mut redis = pool.get().await?;
        let processing: Vec<String> = redis
            .keys(format!("{}:processing:*", storage.namespace()))
            .await?;
        assert_eq!(processing.len(), 1);
        // Fail before kill can perform any writes. Keep an existing connection
        // to verify the claims survive and all local permits are released.
        pool.close();
        let runtime = Arc::new(Runtime::new(storage, config, RuntimeSettings::new()));
        let (tx, _rx) = mpsc::channel(1);
        let result = match dispatch {
            InvalidDispatch::Single => {
                process_pending_job(runtime, Ctx::new(()), tx, pending.pop().unwrap(), false).await
            }
            InvalidDispatch::BatchFactory | InvalidDispatch::BatchItems => {
                process_pending_batch(runtime, Ctx::new(()), tx, pending).await
            }
        };
        assert!(matches!(result, Err(crate::OxanaError::Pool(_))));
        assert_eq!(controls.busy_count(), 0);
        let retained: usize = redis.llen(processing.first().unwrap()).await?;
        assert_eq!(retained, count);
        Ok(())
    }

    #[tokio::test]
    async fn process_pending_batch_handles_unsorted_invalid_indexes() -> TestResult {
        let pool = redis_pool().await?;
        let storage = Storage::builder()
            .namespace(random_string())
            .build_from_pool(pool)?;
        let queue = random_string();
        let mut config = Config::new();
        config.register_worker_with(
            WorkerConfig::new::<UnsortedInvalidWorker>()
                .with_test_batch_factory(2, unsorted_invalid_batch_factory),
        );

        let envelopes = vec![
            JobEnvelope::new(queue.clone(), UnsortedInvalidJob)?,
            JobEnvelope::new(queue.clone(), UnsortedInvalidJob)?,
        ];
        for envelope in &envelopes {
            storage.internal.enqueue(envelope.clone()).await?;
        }
        for _ in &envelopes {
            storage.internal.dequeue(&queue).await?;
        }

        let mut queue_controls = QueueControlsMap::new();
        let queue_control =
            queue_controls.get_or_create(queue.clone(), QueueRuntimeConfig::new(envelopes.len()));
        let mut pending = Vec::with_capacity(envelopes.len());
        for envelope in envelopes {
            pending.push(PendingJob {
                envelope,
                permit: queue_control.acquire().await,
            });
        }
        let (result_tx, _result_rx) = mpsc::channel(1);

        process_pending_batch(
            Arc::new(Runtime::new(
                storage.clone(),
                config,
                RuntimeSettings::new(),
            )),
            Ctx::new(()),
            result_tx,
            pending,
        )
        .await?;

        assert_eq!(storage.dead_count().await?, 2);
        assert_eq!(storage.jobs_count().await?, 0);
        assert_eq!(queue_controls.busy_count(), 0);

        Ok(())
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct PermitCheckJob {
        value: usize,
    }

    impl Job for PermitCheckJob {}

    #[derive(Clone)]
    struct PermitCheckContext {
        controls: Arc<QueueControlsMap>,
        observed: Arc<Mutex<Vec<(usize, String)>>>,
    }

    struct PermitCheckWorker(Ctx<PermitCheckContext>);

    impl crate::FromContext<PermitCheckContext> for PermitCheckWorker {
        fn from_context(ctx: &crate::Ctx<PermitCheckContext>) -> Self {
            Self(ctx.clone())
        }
    }

    impl Worker for PermitCheckWorker {
        type Job = PermitCheckJob;
        type Error = std::io::Error;

        async fn process_batch(
            &self,
            jobs: Vec<crate::BatchItem<PermitCheckJob>>,
        ) -> Result<(), Self::Error> {
            assert_eq!(self.0.controls.busy_count(), jobs.len());
            *self.0.observed.lock().await = jobs
                .into_iter()
                .map(|item| (item.job.value, item.ctx.meta.id))
                .collect();
            Ok(())
        }
    }

    #[tokio::test]
    async fn mixed_batch_preserves_job_context_order_and_permit_lifetimes() -> TestResult {
        let storage = Storage::builder()
            .namespace(random_string())
            .build_from_pool(redis_pool().await?)?;
        let queue = random_string();
        let mut controls = QueueControlsMap::new();
        let control = controls.get_or_create(queue.clone(), QueueRuntimeConfig::new(4));
        let controls = Arc::new(controls);
        let ctx = PermitCheckContext {
            controls: Arc::clone(&controls),
            observed: Arc::new(Mutex::new(Vec::new())),
        };
        let mut config = Config::new();
        config.register_worker_with(
            WorkerConfig::new::<PermitCheckWorker>().with_test_batch_factory(4, |values, ctx| {
                let mut batch = worker_registry::job_batch_factory::<
                    PermitCheckWorker,
                    PermitCheckContext,
                >(values, ctx)?;
                batch.invalid.reverse();
                batch.invalid.extend([
                    InvalidBatchJob {
                        index: 1,
                        error: "duplicate index".to_string(),
                    },
                    InvalidBatchJob {
                        index: usize::MAX,
                        error: "out-of-range index".to_string(),
                    },
                ]);
                Ok(batch)
            }),
        );

        let mut pending = Vec::new();
        let mut expected = Vec::new();
        for value in 0..4 {
            let mut envelope = JobEnvelope::new(queue.clone(), PermitCheckJob { value })?;
            if value % 2 == 0 {
                expected.push((value, envelope.id.clone()));
            } else {
                envelope.job.args = serde_json::json!({"value": "invalid"});
            }
            storage.internal.enqueue(envelope.clone()).await?;
            storage.internal.dequeue(&queue).await?;
            pending.push(PendingJob {
                envelope,
                permit: control.acquire().await,
            });
        }
        assert_eq!(controls.busy_count(), 4);
        let (result_tx, mut result_rx) = mpsc::channel(1);

        process_pending_batch(
            Arc::new(Runtime::new(
                storage.clone(),
                config,
                RuntimeSettings::new(),
            )),
            Ctx::new(ctx.clone()),
            result_tx,
            pending,
        )
        .await?;

        let result = result_rx.recv().await.expect("valid jobs should run");
        assert!(matches!(
            result.kind,
            crate::result_collector::WorkerResultKind::Success
        ));
        assert_eq!(result.job_count, 2);
        assert_eq!(*ctx.observed.lock().await, expected);
        assert_eq!(controls.busy_count(), 0);
        assert_eq!(storage.dead_count().await?, 2);
        assert_eq!(storage.jobs_count().await?, 0);
        Ok(())
    }

    #[tokio::test]
    async fn queue_task_errors_initiate_shutdown() -> TestResult {
        let storage = Storage::builder()
            .namespace(random_string())
            .build_from_pool(redis_pool().await?)?;
        let runtime = Arc::new(Runtime::new(
            storage,
            Config::<()>::new(),
            RuntimeSettings::new(),
        ));
        spawn_queue_task(Arc::clone(&runtime), "test queue task", async {
            Err(crate::OxanaError::GenericError(
                "dispatcher failed".to_string(),
            ))
        });
        runtime.tasks.close();
        tokio::time::timeout(Duration::from_secs(1), runtime.tasks.wait()).await?;
        assert!(runtime.cancel_token.is_cancelled());
        assert!(matches!(
            runtime.take_shutdown_error(),
            Some(crate::OxanaError::GenericError(message)) if message == "dispatcher failed"
        ));
        Ok(())
    }
}
