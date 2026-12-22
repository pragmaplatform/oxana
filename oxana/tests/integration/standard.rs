use crate::shared::*;
use deadpool_redis::redis::AsyncCommands;
use oxana::Queue as _;
use std::sync::Arc;
use std::time::Duration;
use testresult::TestResult;
use tokio::sync::{Notify, oneshot};

#[derive(serde::Serialize)]
struct QueueTwo;

impl oxana::Queue for QueueTwo {
    fn to_config() -> oxana::QueueConfig {
        oxana::QueueConfig::as_static("two")
    }
}

#[derive(serde::Serialize)]
struct DynamicConcurrencyQueue;

impl oxana::Queue for DynamicConcurrencyQueue {
    fn to_config() -> oxana::QueueConfig {
        oxana::QueueConfig::as_static("dynamic_concurrency").dynamic_concurrency(3)
    }
}

#[derive(serde::Serialize)]
struct DynamicTenantBase;

impl oxana::Queue for DynamicTenantBase {
    fn key(&self) -> Result<String, oxana::OxanaError> {
        Ok("tenant".to_string())
    }

    fn to_config() -> oxana::QueueConfig {
        oxana::QueueConfig::as_dynamic("tenant").dynamic_concurrency(3)
    }
}

#[derive(serde::Serialize)]
struct DynamicTenantQueue {
    tenant: String,
}

impl oxana::Queue for DynamicTenantQueue {
    fn key(&self) -> Result<String, oxana::OxanaError> {
        Ok(format!(
            "tenant#{}",
            oxana::value_to_queue_key(serde_json::to_value(self)?)
        ))
    }

    fn to_config() -> oxana::QueueConfig {
        oxana::QueueConfig::as_dynamic("tenant").dynamic_concurrency(3)
    }
}

#[derive(Clone)]
struct ShutdownDrainState {
    started: Arc<Notify>,
    finished: Arc<Notify>,
    executions: Arc<std::sync::atomic::AtomicUsize>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct ShutdownProgressJob;

impl oxana::Job for ShutdownProgressJob {
    fn should_resurrect() -> bool {
        true
    }
}

struct ShutdownProgressWorker {
    state: oxana::Ctx<ShutdownDrainState>,
}

impl oxana::FromContext<ShutdownDrainState> for ShutdownProgressWorker {
    fn from_context(ctx: &oxana::Ctx<ShutdownDrainState>) -> Self {
        Self { state: ctx.clone() }
    }
}

impl oxana::Worker<ShutdownProgressJob> for ShutdownProgressWorker {
    type Error = oxana::OxanaError;

    async fn run_batch(
        &self,
        jobs: Vec<oxana::BatchItem<ShutdownProgressJob>>,
    ) -> Result<(), oxana::OxanaError> {
        let job = jobs
            .into_iter()
            .next()
            .expect("shutdown progress worker receives one job");
        self.state
            .executions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.state.started.notify_one();
        tokio::time::sleep(Duration::from_millis(8500)).await;
        job.ctx.state.update_progress((1, 1)).await?;
        self.state.finished.notify_one();
        Ok(())
    }

    fn max_retries(&self, _job: &ShutdownProgressJob) -> u32 {
        0
    }
}

#[tokio::test]
pub async fn test_standard() -> TestResult {
    let redis_pool = setup();
    let mut redis_conn = redis_pool.get().await?;

    let ctx = WorkerState {
        redis: redis_pool.clone(),
    };

    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool.clone())?;
    let runtime = storage
        .runtime(ctx)
        .queue::<QueueOne>()
        .worker::<WorkerRedisSet, WorkerRedisSetJob>()
        .exit_when_processed(1);

    let random_key = uuid::Uuid::new_v4().to_string();
    let random_value = uuid::Uuid::new_v4().to_string();

    storage
        .enqueue(
            QueueOne,
            WorkerRedisSetJob {
                key: random_key.clone(),
                value: random_value.clone(),
            },
        )
        .await?;

    assert_eq!(storage.enqueued_count(QueueOne).await?, 1);

    runtime.run().await?;

    let value: Option<String> = redis_conn.get(random_key).await?;

    assert_eq!(value, Some(random_value));
    assert_eq!(storage.enqueued_count(QueueOne).await?, 0);
    assert_eq!(storage.jobs_count().await?, 0);

    Ok(())
}

#[tokio::test]
pub async fn test_runtime_only_processes_selected_queues() -> TestResult {
    let redis_pool = setup();
    let mut redis_conn = redis_pool.get().await?;
    let ctx = WorkerState {
        redis: redis_pool.clone(),
    };
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool.clone())?;
    let runtime = storage
        .runtime(ctx)
        .queue::<QueueOne>()
        .queue::<QueueTwo>()
        .worker::<WorkerRedisSet, WorkerRedisSetJob>()
        .only_queue::<QueueOne>()
        .exit_when_processed(1);
    let selected_key = random_string();
    let excluded_key = random_string();

    storage
        .enqueue(
            QueueOne,
            WorkerRedisSetJob {
                key: selected_key.clone(),
                value: "selected".to_string(),
            },
        )
        .await?;
    storage
        .enqueue(
            QueueTwo,
            WorkerRedisSetJob {
                key: excluded_key.clone(),
                value: "excluded".to_string(),
            },
        )
        .await?;

    runtime.run().await?;

    let selected: Option<String> = redis_conn.get(selected_key).await?;
    let excluded: Option<String> = redis_conn.get(excluded_key).await?;
    assert_eq!(selected.as_deref(), Some("selected"));
    assert_eq!(excluded, None);
    assert_eq!(storage.enqueued_count(QueueOne).await?, 0);
    assert_eq!(storage.enqueued_count(QueueTwo).await?, 1);

    Ok(())
}

#[tokio::test]
pub async fn test_runtime_does_not_process_excluded_queues() -> TestResult {
    let redis_pool = setup();
    let mut redis_conn = redis_pool.get().await?;
    let ctx = WorkerState {
        redis: redis_pool.clone(),
    };
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool.clone())?;
    let runtime = storage
        .runtime(ctx)
        .queue::<QueueOne>()
        .queue::<QueueTwo>()
        .worker::<WorkerRedisSet, WorkerRedisSetJob>()
        .except_queue::<QueueTwo>()
        .exit_when_processed(1);
    let included_key = random_string();
    let excluded_key = random_string();

    storage
        .enqueue(
            QueueOne,
            WorkerRedisSetJob {
                key: included_key.clone(),
                value: "included".to_string(),
            },
        )
        .await?;
    storage
        .enqueue(
            QueueTwo,
            WorkerRedisSetJob {
                key: excluded_key.clone(),
                value: "excluded".to_string(),
            },
        )
        .await?;

    runtime.run().await?;

    let included: Option<String> = redis_conn.get(included_key).await?;
    let excluded: Option<String> = redis_conn.get(excluded_key).await?;
    assert_eq!(included.as_deref(), Some("included"));
    assert_eq!(excluded, None);
    assert_eq!(storage.enqueued_count(QueueOne).await?, 0);
    assert_eq!(storage.enqueued_count(QueueTwo).await?, 1);

    Ok(())
}

#[tokio::test]
pub async fn test_enqueue_list() -> TestResult {
    let redis_pool = setup();
    let mut redis_conn = redis_pool.get().await?;

    let ctx = WorkerState {
        redis: redis_pool.clone(),
    };

    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool.clone())?;
    let runtime = storage
        .runtime(ctx)
        .queue::<QueueOne>()
        .worker::<WorkerRedisSet, WorkerRedisSetJob>()
        .exit_when_processed(3);

    let key1 = random_string();
    let key2 = random_string();
    let key3 = random_string();

    let outcomes = storage
        .enqueue_list(
            QueueOne,
            vec![
                WorkerRedisSetJob {
                    key: key1.clone(),
                    value: "first".to_string(),
                },
                WorkerRedisSetJob {
                    key: key2.clone(),
                    value: "second".to_string(),
                },
                WorkerRedisSetJob {
                    key: key3.clone(),
                    value: "third".to_string(),
                },
            ],
        )
        .await?;

    assert_eq!(outcomes.len(), 3);
    assert_eq!(storage.enqueued_count(QueueOne).await?, 3);

    runtime.run().await?;

    let value1: Option<String> = redis_conn.get(key1).await?;
    let value2: Option<String> = redis_conn.get(key2).await?;
    let value3: Option<String> = redis_conn.get(key3).await?;

    assert_eq!(value1, Some("first".to_string()));
    assert_eq!(value2, Some("second".to_string()));
    assert_eq!(value3, Some("third".to_string()));
    assert_eq!(storage.enqueued_count(QueueOne).await?, 0);
    assert_eq!(storage.jobs_count().await?, 0);

    Ok(())
}

#[tokio::test]
pub async fn test_shutdown_keeps_heartbeat_until_workers_finish() -> TestResult {
    let redis_pool = setup();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool.clone())?;
    let state = ShutdownDrainState {
        started: Arc::new(Notify::new()),
        finished: Arc::new(Notify::new()),
        executions: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    };
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let runtime = storage
        .runtime(state.clone())
        .queue::<QueueOne>()
        .worker::<ShutdownProgressWorker, ShutdownProgressJob>()
        .shutdown_timeout(Duration::from_secs(12))
        .shutdown_on(async move {
            shutdown_rx
                .await
                .map_err(|_| std::io::Error::other("shutdown sender dropped"))
        });
    let job_id = storage
        .enqueue(QueueOne, ShutdownProgressJob)
        .await?
        .into_id();
    let old_worker = tokio::spawn(async move { runtime.run().await });

    state.started.notified().await;
    shutdown_tx
        .send(())
        .expect("old worker shutdown receiver should be alive");

    tokio::time::sleep(Duration::from_secs(6)).await;

    let replacement = oxana::Storage::builder()
        .namespace(storage.namespace().to_string())
        .build_from_pool(redis_pool)?;
    let new_runtime = replacement
        .runtime(state.clone())
        .queue::<QueueOne>()
        .worker::<ShutdownProgressWorker, ShutdownProgressJob>()
        .shutdown_on(async move {
            tokio::time::sleep(Duration::from_secs(3)).await;
            Ok(())
        });
    let new_worker = tokio::spawn(async move { new_runtime.run().await });

    tokio::time::timeout(Duration::from_secs(5), new_worker).await???;
    tokio::time::timeout(Duration::from_secs(5), state.finished.notified()).await?;
    tokio::time::timeout(Duration::from_secs(5), old_worker).await???;

    assert!(storage.get_job(&job_id).await?.is_none());
    assert_eq!(storage.dead_count().await?, 0);
    assert_eq!(
        state.executions.load(std::sync::atomic::Ordering::SeqCst),
        1
    );

    Ok(())
}

#[derive(Clone)]
struct BlockedShutdownState {
    started: tokio::sync::mpsc::UnboundedSender<usize>,
    dropped: tokio::sync::mpsc::UnboundedSender<()>,
    release: Arc<tokio::sync::Mutex<oneshot::Receiver<()>>>,
    lifetime: Arc<()>,
}

struct ShutdownDropGuard(tokio::sync::mpsc::UnboundedSender<()>);

impl Drop for ShutdownDropGuard {
    fn drop(&mut self) {
        self.0.send(()).ok();
    }
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct BlockedShutdownJob;

impl oxana::Job for BlockedShutdownJob {
    fn should_resurrect() -> bool {
        true
    }
}

struct BlockedShutdownWorker<const BATCH: bool>(oxana::Ctx<BlockedShutdownState>);

impl<const BATCH: bool> oxana::FromContext<BlockedShutdownState> for BlockedShutdownWorker<BATCH> {
    fn from_context(ctx: &oxana::Ctx<BlockedShutdownState>) -> Self {
        Self(ctx.clone())
    }
}

impl<const BATCH: bool> oxana::Worker<BlockedShutdownJob> for BlockedShutdownWorker<BATCH> {
    type Error = std::io::Error;

    fn batch_config() -> Option<oxana::WorkerBatchConfig> {
        BATCH.then(|| oxana::WorkerBatchConfig::new(2, Duration::from_secs(30)))
    }

    async fn run_batch(
        &self,
        jobs: Vec<oxana::BatchItem<BlockedShutdownJob>>,
    ) -> Result<(), Self::Error> {
        let _guard = ShutdownDropGuard(self.0.dropped.clone());
        self.0.started.send(jobs.len()).unwrap();
        (&mut *self.0.release.lock().await).await.unwrap();
        Ok(())
    }
}

struct RecoveredShutdownWorker;

impl oxana::FromContext<()> for RecoveredShutdownWorker {
    fn from_context(_: &oxana::Ctx<()>) -> Self {
        Self
    }
}

impl oxana::Worker<BlockedShutdownJob> for RecoveredShutdownWorker {
    type Error = std::io::Error;

    async fn run_batch(
        &self,
        _jobs: Vec<oxana::BatchItem<BlockedShutdownJob>>,
    ) -> Result<(), Self::Error> {
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum ShutdownTrigger {
    Signal,
    CoordinatorFailure,
    BackgroundFailure,
}

async fn bounded_shutdown<const BATCH: bool>(trigger: ShutdownTrigger) -> TestResult {
    let pool = setup();
    let namespace = random_string();
    let storage = oxana::Storage::builder()
        .namespace(namespace.clone())
        .build_from_pool(pool.clone())?;
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let (dropped_tx, mut dropped_rx) = tokio::sync::mpsc::unbounded_channel();
    let (release_tx, release_rx) = oneshot::channel();
    let state = BlockedShutdownState {
        started: started_tx,
        dropped: dropped_tx,
        release: Arc::new(tokio::sync::Mutex::new(release_rx)),
        lifetime: Arc::new(()),
    };
    let lifetime = Arc::downgrade(&state.lifetime);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let deadline = Duration::from_millis(300);
    let runtime = storage
        .runtime(state)
        .queue_with_concurrency::<QueueOne>(2)
        .queue_with_concurrency::<QueueTwo>(2)
        .worker::<BlockedShutdownWorker<BATCH>, BlockedShutdownJob>()
        .heartbeat_interval(Duration::from_millis(25))
        .disable_shutdown_timeout()
        .shutdown_timeout(deadline)
        .redis_failure_tolerance(1)
        .shutdown_on(async move {
            shutdown_rx.await.unwrap();
            Ok(())
        });
    let batch_size = if BATCH { 2 } else { 1 };
    let mut job_ids = Vec::new();
    for _ in 0..batch_size {
        job_ids.push(
            storage
                .enqueue(QueueOne, BlockedShutdownJob)
                .await?
                .into_id(),
        );
        job_ids.push(
            storage
                .enqueue(QueueTwo, BlockedShutdownJob)
                .await?
                .into_id(),
        );
    }
    let mut runner = tokio::spawn(runtime.run());
    for _ in 0..2 {
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), started_rx.recv()).await?,
            Some(batch_size)
        );
    }

    let mut redis = pool.get().await?;
    let processes_key = format!("{namespace}:processes");
    let old_processes: Vec<String> = redis.zrange(&processes_key, 0, -1).await?;
    assert_eq!(old_processes.len(), 1);
    let started = tokio::time::Instant::now();
    match trigger {
        ShutdownTrigger::Signal => shutdown_tx.send(()).unwrap(),
        ShutdownTrigger::CoordinatorFailure => {
            // The queue config watcher deterministically fails parsing this value.
            let _: () = redis
                .hset(format!("{namespace}:queue_configs"), "one", "invalid-json")
                .await?;
        }
        ShutdownTrigger::BackgroundFailure => {
            // The schedule loop must read a sorted set; inject a Redis WRONGTYPE
            // failure without taking down Redis or touching another namespace.
            let _: () = redis
                .set(format!("{namespace}:schedule"), "wrong-type")
                .await?;
        }
    }

    // Borrow the separately owned task: timing out cannot cancel the runtime
    // and manufacture the worker drop that this regression is checking.
    let overhead = if !matches!(trigger, ShutdownTrigger::Signal) {
        Duration::from_millis(1500) // Includes the config watcher's 1s poll.
    } else {
        Duration::from_millis(250)
    };
    let outcome = tokio::time::timeout(deadline + overhead, &mut runner).await;
    let result = match outcome {
        Ok(result) => result?,
        Err(error) => {
            // Failure cleanup only; the test still returns the timeout error.
            runner.abort();
            let _ = runner.await;
            return Err(error.into());
        }
    };
    assert!(
        started.elapsed() >= deadline,
        "workers must get time to drain"
    );
    match trigger {
        ShutdownTrigger::Signal => assert!(
            matches!(result, Err(oxana::OxanaError::ShutdownTimeout)),
            "{result:?}"
        ),
        ShutdownTrigger::CoordinatorFailure => {
            let Err(oxana::OxanaError::JsonError(error)) = result else {
                panic!("expected the initiating queue config error, got {result:?}");
            };
            assert_eq!(error.to_string(), "expected value at line 1 column 1");
        }
        ShutdownTrigger::BackgroundFailure => {
            let Err(oxana::OxanaError::Redis(error)) = result else {
                panic!("expected the initiating Redis error, got {result:?}");
            };
            let error = error
                .downcast::<deadpool_redis::redis::RedisError>()
                .unwrap();
            assert_eq!(error.code(), Some("WRONGTYPE"));
        }
    }
    for _ in 0..2 {
        assert_eq!(
            dropped_rx.try_recv(),
            Ok(()),
            "worker must be dropped before run returns"
        );
    }
    assert!(lifetime.upgrade().is_none(), "runtime context leaked");
    // The channel was never released, including while checking cancellation.
    drop(release_tx);

    for job_id in &job_ids {
        assert!(storage.get_job(job_id).await?.unwrap().meta.resurrect);
    }
    assert_eq!(storage.dead_count().await?, 0);
    let processing_key = format!("{namespace}:processing:{}", old_processes[0]);
    let interrupted: Vec<String> = redis.lrange(&processing_key, 0, -1).await?;
    assert_eq!(interrupted.len(), job_ids.len());
    for job_id in &job_ids {
        assert!(interrupted.contains(job_id));
    }
    let heartbeat: Option<f64> = redis.zscore(&processes_key, &old_processes[0]).await?;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let later: Option<f64> = redis.zscore(&processes_key, &old_processes[0]).await?;
    assert_eq!(
        heartbeat, later,
        "heartbeat must stop after execution stops"
    );

    storage.reset_queue_config(QueueOne).await?;
    if matches!(trigger, ShutdownTrigger::BackgroundFailure) {
        let _: () = redis.del(format!("{namespace}:schedule")).await?;
    }
    // Building a new Storage gives the replacement a distinct process identity.
    let replacement = oxana::Storage::builder()
        .namespace(namespace)
        .build_from_pool(pool)?;
    let runtime = replacement
        .runtime(())
        .queue::<QueueOne>()
        .queue::<QueueTwo>()
        .worker::<RecoveredShutdownWorker, BlockedShutdownJob>()
        .heartbeat_interval(Duration::from_millis(25))
        .dead_process_threshold(Duration::from_millis(200))
        .resurrect_scan_interval(Duration::from_millis(25))
        .idle_poll_interval(Duration::from_millis(25))
        .exit_when_processed(job_ids.len() as u64);
    let mut replacement_runner = tokio::spawn(runtime.run());
    let stats = tokio::time::timeout(Duration::from_secs(5), &mut replacement_runner).await???;
    assert_eq!(stats.processed, job_ids.len() as u64);
    for job_id in &job_ids {
        assert!(replacement.get_job(job_id).await?.is_none());
    }
    assert_eq!(replacement.dead_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn test_shutdown_deadline_cancels_workers_and_recovers_jobs() -> TestResult {
    bounded_shutdown::<false>(ShutdownTrigger::Signal).await
}

#[tokio::test]
async fn test_shutdown_deadline_cancels_batches_and_recovers_jobs() -> TestResult {
    bounded_shutdown::<true>(ShutdownTrigger::Signal).await
}

#[tokio::test]
async fn test_shutdown_deadline_preserves_coordinator_error() -> TestResult {
    bounded_shutdown::<false>(ShutdownTrigger::CoordinatorFailure).await
}

#[tokio::test]
async fn test_shutdown_deadline_preserves_error_with_blocked_batches() -> TestResult {
    bounded_shutdown::<true>(ShutdownTrigger::CoordinatorFailure).await
}

#[tokio::test]
async fn test_shutdown_deadline_preserves_background_redis_error() -> TestResult {
    bounded_shutdown::<true>(ShutdownTrigger::BackgroundFailure).await
}

async fn unbounded_shutdown<const BATCH: bool>(timeout: Option<Duration>) -> TestResult {
    let pool = setup();
    let namespace = random_string();
    let storage = oxana::Storage::builder()
        .namespace(namespace.clone())
        .build_from_pool(pool.clone())?;
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let (dropped_tx, mut dropped_rx) = tokio::sync::mpsc::unbounded_channel();
    let (release_tx, release_rx) = oneshot::channel();
    let state = BlockedShutdownState {
        started: started_tx,
        dropped: dropped_tx,
        release: Arc::new(tokio::sync::Mutex::new(release_rx)),
        lifetime: Arc::new(()),
    };
    let lifetime = Arc::downgrade(&state.lifetime);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let (shutdown_started_tx, shutdown_started_rx) = oneshot::channel();
    let runtime = storage
        .runtime(state)
        .queue_with_concurrency::<QueueOne>(2)
        .worker::<BlockedShutdownWorker<BATCH>, BlockedShutdownJob>()
        .heartbeat_interval(Duration::from_millis(25))
        .shutdown_timeout(Duration::from_millis(25))
        .shutdown_on(async move {
            shutdown_rx.await.unwrap();
            shutdown_started_tx.send(()).unwrap();
            Ok(())
        });
    let runtime = match timeout {
        Some(timeout) => runtime.shutdown_timeout(timeout),
        None => runtime.disable_shutdown_timeout(),
    };
    let batch_size = if BATCH { 2 } else { 1 };
    let mut job_ids = Vec::new();
    for _ in 0..batch_size {
        job_ids.push(
            storage
                .enqueue(QueueOne, BlockedShutdownJob)
                .await?
                .into_id(),
        );
    }
    let mut runner = tokio_util::task::AbortOnDropHandle::new(tokio::spawn(runtime.run()));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), started_rx.recv()).await?,
        Some(batch_size)
    );
    let mut redis = pool.get().await?;
    let processes_key = format!("{namespace}:processes");
    let processes: Vec<(String, f64)> = redis.zrange_withscores(&processes_key, 0, -1).await?;
    assert_eq!(processes.len(), 1);
    let (process_id, heartbeat) = &processes[0];

    shutdown_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), shutdown_started_rx).await??;
    // Wait beyond the timeout that was overridden, without cancelling the
    // runtime future. Only releasing the worker should let shutdown complete.
    let outcome = tokio::time::timeout(Duration::from_millis(200), &mut runner).await;
    assert!(
        outcome.is_err(),
        "shutdown ended before release: {outcome:?}"
    );
    assert_eq!(
        dropped_rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    );
    let later: f64 = redis.zscore(&processes_key, process_id).await?;
    assert!(later > *heartbeat, "heartbeat must continue while draining");
    let processing_key = format!("{namespace}:processing:{process_id}");
    let claimed: Vec<String> = redis.lrange(&processing_key, 0, -1).await?;
    assert_eq!(claimed.len(), job_ids.len());
    for job_id in &job_ids {
        assert!(claimed.contains(job_id));
        assert!(storage.get_job(job_id).await?.is_some());
    }

    release_tx.send(()).unwrap();
    let stats = tokio::time::timeout(Duration::from_secs(5), &mut runner).await???;
    assert_eq!(stats.processed, batch_size as u64);
    assert_eq!(dropped_rx.try_recv(), Ok(()));
    assert!(lifetime.upgrade().is_none(), "runtime context leaked");
    for job_id in &job_ids {
        assert!(storage.get_job(job_id).await?.is_none());
    }
    let remaining_claims: usize = redis.llen(&processing_key).await?;
    assert_eq!(remaining_claims, 0);
    assert!(storage.processes().await?.is_empty());
    assert_eq!(storage.dead_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn test_shutdown_without_timeout_drains_workers() -> TestResult {
    unbounded_shutdown::<false>(None).await
}

#[tokio::test]
async fn test_shutdown_without_timeout_drains_batches() -> TestResult {
    unbounded_shutdown::<true>(None).await
}

#[tokio::test]
async fn test_shutdown_with_max_duration_drains_workers() -> TestResult {
    unbounded_shutdown::<false>(Some(Duration::MAX)).await
}

#[tokio::test]
async fn test_shutdown_with_max_seconds_drains_batches() -> TestResult {
    unbounded_shutdown::<true>(Some(Duration::from_secs(u64::MAX))).await
}

#[tokio::test]
pub async fn test_paused_queue_resumes_after_runtime_config_update() -> TestResult {
    let redis_pool = setup();
    let mut redis_conn = redis_pool.get().await?;

    let ctx = WorkerState {
        redis: redis_pool.clone(),
    };

    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool.clone())?;
    let runtime = storage
        .runtime(ctx)
        .queue::<QueueOne>()
        .worker::<WorkerRedisSet, WorkerRedisSetJob>()
        .exit_when_processed(1);
    storage
        .set_queue_state(QueueOne, oxana::QueueState::Paused)
        .await?;

    let random_key = uuid::Uuid::new_v4().to_string();
    let random_value = uuid::Uuid::new_v4().to_string();

    storage
        .enqueue(
            QueueOne,
            WorkerRedisSetJob {
                key: random_key.clone(),
                value: random_value.clone(),
            },
        )
        .await?;

    let handle = tokio::spawn(async move { runtime.run().await });

    tokio::time::sleep(Duration::from_millis(500)).await;
    let value: Option<String> = redis_conn.get(&random_key).await?;
    assert_eq!(value, None);
    assert_eq!(storage.enqueued_count(QueueOne).await?, 1);

    storage.unpause_queue(QueueOne).await?;

    tokio::time::timeout(Duration::from_secs(5), handle).await???;
    let value: Option<String> = redis_conn.get(random_key).await?;

    assert_eq!(value, Some(random_value));
    assert_eq!(storage.enqueued_count(QueueOne).await?, 0);

    Ok(())
}

#[tokio::test]
pub async fn test_fixed_queue_rejects_runtime_concurrency_override() -> TestResult {
    let redis_pool = setup();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool)?;

    let error = storage
        .set_queue_concurrency(QueueOne, 2)
        .await
        .expect_err("fixed queues should reject runtime concurrency overrides");

    assert!(matches!(error, oxana::OxanaError::ConfigError(_)));

    Ok(())
}

#[tokio::test]
pub async fn test_dynamic_queue_unsets_runtime_concurrency_when_default_is_set() -> TestResult {
    let redis_pool = setup();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool)?;
    let queue_key = "dynamic_concurrency".to_string();

    storage
        .set_queue_concurrency(DynamicConcurrencyQueue, 3)
        .await?;
    let configs = storage
        .queue_configs(std::slice::from_ref(&queue_key))
        .await?;
    assert!(configs.is_empty());

    storage
        .set_queue_concurrency(DynamicConcurrencyQueue, 5)
        .await?;
    let configs = storage
        .queue_configs(std::slice::from_ref(&queue_key))
        .await?;
    assert_eq!(
        configs
            .get(&queue_key)
            .and_then(|config| config.concurrency),
        Some(5)
    );

    storage
        .set_queue_state(DynamicConcurrencyQueue, oxana::QueueState::Paused)
        .await?;
    storage
        .set_queue_concurrency(DynamicConcurrencyQueue, 3)
        .await?;

    let configs = storage
        .queue_configs(std::slice::from_ref(&queue_key))
        .await?;
    let config = configs
        .get(&queue_key)
        .expect("queue state should preserve runtime config");
    assert_eq!(config.concurrency, None);
    assert_eq!(config.state, oxana::QueueState::Paused);

    storage.reset_queue_config(DynamicConcurrencyQueue).await?;
    let configs = storage
        .queue_configs(std::slice::from_ref(&queue_key))
        .await?;
    assert!(configs.is_empty());

    Ok(())
}

#[tokio::test]
pub async fn test_dynamic_child_queue_unsets_runtime_concurrency_when_inherited_default_is_set()
-> TestResult {
    let redis_pool = setup();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool)?;
    let child_queue = DynamicTenantQueue {
        tenant: "acme".to_string(),
    };
    let child_queue_key = child_queue.key()?;

    storage.set_queue_concurrency(DynamicTenantBase, 5).await?;
    storage.set_queue_concurrency(child_queue, 5).await?;

    let configs = storage
        .queue_configs(std::slice::from_ref(&child_queue_key))
        .await?;
    assert!(configs.is_empty());

    let child_queue = DynamicTenantQueue {
        tenant: "acme".to_string(),
    };
    storage.set_queue_concurrency(child_queue, 9).await?;
    let configs = storage
        .queue_configs(std::slice::from_ref(&child_queue_key))
        .await?;
    assert_eq!(
        configs
            .get(&child_queue_key)
            .and_then(|config| config.concurrency),
        Some(9)
    );

    let child_queue = DynamicTenantQueue {
        tenant: "acme".to_string(),
    };
    storage.set_queue_concurrency(child_queue, 5).await?;
    let configs = storage
        .queue_configs(std::slice::from_ref(&child_queue_key))
        .await?;
    let config = configs
        .get(&child_queue_key)
        .expect("child runtime config should remain after clearing override");
    assert_eq!(config.concurrency, None);

    Ok(())
}

fn legacy_worker_named_envelope(queue: &str) -> oxana::JobEnvelope {
    let id = uuid::Uuid::new_v4().to_string();
    let now = chrono::Utc::now().timestamp_micros();

    oxana::JobEnvelope {
        id: id.clone(),
        queue: queue.to_string(),
        job: oxana::JobData {
            // 1.x envelopes carry the worker type name, not the job name.
            name: std::any::type_name::<WorkerNoop>().to_string(),
            args: serde_json::json!({}),
        },
        meta: oxana::JobMeta::new(id, now),
    }
}

#[tokio::test]
pub async fn test_legacy_worker_named_envelope_is_processed() -> TestResult {
    let redis_pool = setup();

    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool.clone())?;
    let runtime = storage
        .runtime(())
        .queue::<QueueOne>()
        .worker::<WorkerNoop, WorkerNoopJob>()
        .idle_poll_interval(Duration::from_millis(50))
        .exit_when_processed(1);

    storage
        .enqueue_envelope(legacy_worker_named_envelope("one"))
        .await?;

    let stats = runtime.run().await?;

    assert_eq!(stats.processed, 1);
    assert_eq!(stats.succeeded, 1);
    assert_eq!(storage.dead_count().await?, 0);
    assert_eq!(storage.enqueued_count(QueueOne).await?, 0);

    Ok(())
}

#[tokio::test]
async fn renamed_jobs_reach_the_shared_app_under_all_previous_names() -> TestResult {
    use oxana::Job;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(serde::Serialize, serde::Deserialize, oxana::Job)]
    #[oxana(
        name = "email.send",
        aliases("old::SendEmail", "mail.send"),
        unique_id = "{id}"
    )]
    struct Email {
        id: u64,
    }

    struct Mailer {
        ctx: oxana::Ctx<AtomicUsize>,
    }

    #[oxana::worker(context = AtomicUsize, registry = None)]
    impl Mailer {
        async fn process(&self, _: Email) -> std::io::Result<()> {
            self.ctx.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(setup())?;
    let count = Arc::new(AtomicUsize::new(0));
    let runtime = storage
        .runtime_with_ctx(oxana::Ctx::from_arc(Arc::clone(&count)))
        .queue::<QueueOne>()
        .worker::<Mailer, Email>();
    let catalog = runtime.catalog();
    assert_eq!(catalog.workers.len(), 1);
    assert_eq!(catalog.workers[0].name, Email::name());

    let id = storage.enqueue(QueueOne, Email { id: 1 }).await?.into_id();
    assert_eq!(id, "email.send/1");
    let canonical = storage.get_job(&id).await?.unwrap();
    assert_eq!(canonical.job.name, "email.send");
    for name in [
        std::any::type_name::<Email>(),
        std::any::type_name::<Mailer>(),
        "old::SendEmail",
        "mail.send",
    ] {
        let mut old = canonical.clone();
        old.job.name = name.to_owned();
        old.id = format!("{name}/1");
        old.meta.id.clone_from(&old.id);
        storage.enqueue_envelope(old).await?;
    }
    let stats = runtime.drain(QueueOne).await?;
    assert_eq!(stats.succeeded, 5);
    assert_eq!(count.load(Ordering::SeqCst), 5);
    Ok(())
}
