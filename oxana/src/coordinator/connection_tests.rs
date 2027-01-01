use super::*;
use crate::config::{Config, RuntimeSettings};
use crate::test_helper::{random_string, redis_proxy::RedisProxy};
use crate::{BatchItem, FromContext, Job, Storage, Worker};
use deadpool_redis::redis::{AsyncCommands, ConnectionAddr};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use testresult::TestResult;
use tokio::net::{TcpListener, TcpStream};

#[derive(Serialize, Deserialize)]
struct ConnectionJob;
impl Job for ConnectionJob {}

struct ConnectionWorker(Arc<AtomicUsize>);

impl FromContext<Arc<AtomicUsize>> for ConnectionWorker {
    fn from_context(ctx: &crate::Ctx<Arc<AtomicUsize>>) -> Self {
        Self(Arc::clone(ctx))
    }
}

impl Worker for ConnectionWorker {
    type Job = ConnectionJob;
    type Error = std::io::Error;

    async fn process_batch(&self, jobs: Vec<BatchItem<ConnectionJob>>) -> Result<(), Self::Error> {
        self.0.fetch_add(jobs.len(), Ordering::SeqCst);
        Ok(())
    }
}

/// Hold new connections before the Redis handshake, producing a create
/// timeout without interfering with already established sockets.
struct ConnectionProxy {
    pool: deadpool_redis::Pool,
    paused: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl ConnectionProxy {
    async fn new() -> TestResult<Self> {
        dotenvy::from_filename(".env.test").ok();
        let client = deadpool_redis::redis::Client::open(std::env::var("REDIS_URL")?)?;
        let info = client.get_connection_info().clone();
        let ConnectionAddr::Tcp(host, port) = info.addr().clone() else {
            return Err("Connection fault tests require a TCP Redis URL".into());
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let mut cfg = deadpool_redis::Config::from_connection_info(info.set_addr(
            ConnectionAddr::Tcp(address.ip().to_string(), address.port()),
        ));
        cfg.pool = Some(deadpool_redis::PoolConfig {
            max_size: 4,
            timeouts: crate::StorageBuilderTimeouts::new(Duration::from_millis(100)).into(),
            queue_mode: Default::default(),
        });
        let pool = cfg.create_pool(Some(deadpool_redis::Runtime::Tokio1))?;
        let paused = Arc::new(AtomicBool::new(false));
        let task_paused = Arc::clone(&paused);
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (mut socket, _) = accepted.unwrap();
                        let paused = Arc::clone(&task_paused);
                        let host = host.clone();
                        connections.spawn(async move {
                            while paused.load(Ordering::SeqCst) {
                                tokio::time::sleep(Duration::from_millis(10)).await;
                            }
                            let mut upstream = TcpStream::connect((host.as_str(), port)).await.unwrap();
                            let _ = tokio::io::copy_bidirectional(&mut socket, &mut upstream).await;
                        });
                    }
                    Some(_) = connections.join_next() => {}
                }
            }
        });
        Ok(Self { pool, paused, task })
    }

    fn pause(&self) {
        self.paused.store(true, Ordering::SeqCst);
        self.pool.retain(|_, _| false);
    }
}

impl Drop for ConnectionProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn claimed_jobs(
    storage: &Storage,
    count: usize,
) -> TestResult<(Vec<PendingJob>, QueueControlsMap)> {
    let mut controls = QueueControlsMap::new();
    let control = controls.get_or_create("connection_test".into(), QueueRuntimeConfig::new(count));
    let mut pending = Vec::new();
    for _ in 0..count {
        let envelope = JobEnvelope::new("connection_test".into(), ConnectionJob)?;
        storage.internal.enqueue(envelope.clone()).await?;
        assert_eq!(
            storage.internal.dequeue(&envelope.queue).await?,
            Some(envelope.id.clone())
        );
        pending.push(PendingJob {
            envelope,
            permit: control.acquire().await,
        });
    }
    Ok((pending, controls))
}

async fn processing_claims(storage: &Storage) -> TestResult<Vec<String>> {
    let mut redis = storage.internal.connection().await?;
    let keys: Vec<String> = redis
        .keys(format!("{}:processing:*", storage.namespace()))
        .await?;
    let mut claims = Vec::new();
    for key in keys {
        let ids: Vec<String> = redis.lrange(key, 0, -1).await?;
        claims.extend(ids);
    }
    Ok(claims)
}

fn start_jobs(
    storage: Storage,
    calls: &Arc<AtomicUsize>,
    mut pending: Vec<PendingJob>,
) -> Arc<Runtime<Arc<AtomicUsize>>> {
    let runtime = Arc::new(Runtime::new(
        storage,
        Config::new().register_worker::<ConnectionWorker>(),
        RuntimeSettings::new(),
    ));
    let (tx, _rx) = mpsc::channel(1);
    if pending.len() == 1 {
        spawn_queue_task(
            Arc::clone(&runtime),
            "single connection test",
            process_pending_job(
                Arc::clone(&runtime),
                Ctx::new(Arc::clone(calls)),
                tx,
                pending.pop().unwrap(),
                true,
            ),
        );
    } else {
        spawn_batch(
            Arc::clone(&runtime),
            Ctx::new(Arc::clone(calls)),
            tx,
            &mut pending,
        );
    }
    runtime.tasks.close();
    runtime
}

#[tokio::test]
async fn brief_create_timeout_does_not_restart_single_or_batch_workers() -> TestResult {
    for count in [1, 18] {
        recover_create_timeout(count, false).await?;
    }
    Ok(())
}

#[tokio::test]
async fn graceful_shutdown_drains_a_batch_waiting_for_a_connection() -> TestResult {
    recover_create_timeout(2, true).await
}

async fn recover_create_timeout(count: usize, graceful_shutdown: bool) -> TestResult {
    let proxy = ConnectionProxy::new().await?;
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(proxy.pool.clone())?;
    let (pending, controls) = claimed_jobs(&storage, count).await?;
    proxy.pause();
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = start_jobs(storage.clone(), &calls, pending);
    // Longer than the configured 100ms create timeout: the runtime must
    // retain the claim and permit instead of exiting after that first error.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!runtime.cancel_token.is_cancelled());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(controls.busy_count(), count);
    if graceful_shutdown {
        runtime.cancel_token.cancel();
    }
    proxy.paused.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(3), runtime.tasks.wait()).await?;
    assert_eq!(runtime.cancel_token.is_cancelled(), graceful_shutdown);
    assert!(runtime.take_shutdown_error().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), count);
    assert_eq!(controls.busy_count(), 0);
    assert!(processing_claims(&storage).await?.is_empty());
    assert_eq!(storage.jobs_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn sustained_create_timeout_preserves_claims_and_stops_runtime() -> TestResult {
    let proxy = ConnectionProxy::new().await?;
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(proxy.pool.clone())?;
    let (pending, controls) = claimed_jobs(&storage, 2).await?;
    let ids: Vec<_> = pending.iter().map(|job| job.envelope.id.clone()).collect();
    proxy.pause();
    let calls = Arc::new(AtomicUsize::new(0));
    let start = tokio::time::Instant::now();
    let runtime = start_jobs(storage.clone(), &calls, pending);
    tokio::time::timeout(Duration::from_secs(4), runtime.tasks.wait()).await?;
    assert!(start.elapsed() >= Duration::from_secs(2));
    assert!(runtime.cancel_token.is_cancelled());
    let Some(OxanaError::Pool(error)) = runtime.take_shutdown_error() else {
        panic!("expected pool error");
    };
    assert!(matches!(
        error.downcast_ref::<deadpool_redis::PoolError>(),
        Some(deadpool_redis::PoolError::Timeout(
            deadpool_redis::TimeoutType::Create
        ))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(controls.busy_count(), 0);
    proxy.paused.store(false, Ordering::SeqCst);
    let claims = processing_claims(&storage).await?;
    assert_eq!(claims.len(), ids.len());
    for id in ids {
        assert!(claims.contains(&id));
        let job = storage.get_job(&id).await?.unwrap();
        assert!(job.meta.started_at.is_none());
        assert_eq!(job.meta.retries, 0);
    }
    Ok(())
}

#[tokio::test]
async fn force_cancel_drops_connection_retry_and_retains_claims() -> TestResult {
    let proxy = ConnectionProxy::new().await?;
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(proxy.pool.clone())?;
    let (pending, controls) = claimed_jobs(&storage, 2).await?;
    proxy.pause();
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = start_jobs(storage.clone(), &calls, pending);
    tokio::time::sleep(Duration::from_millis(300)).await;
    runtime.force_cancel_token.cancel();
    tokio::time::timeout(Duration::from_secs(1), runtime.tasks.wait()).await?;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(controls.busy_count(), 0);
    proxy.paused.store(false, Ordering::SeqCst);
    assert_eq!(processing_claims(&storage).await?.len(), 2);
    assert_eq!(storage.jobs_count().await?, 2);
    Ok(())
}

#[tokio::test]
async fn lost_start_reply_is_not_replayed_and_keeps_claims() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let proxy = RedisProxy::start(vec!["HMSET".into(), format!("{namespace}:jobs")], true).await?;
    let storage = Storage::builder()
        .namespace(namespace)
        .build_from_pool(proxy.pool.clone())?;
    let (pending, controls) = claimed_jobs(&storage, 2).await?;
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = start_jobs(storage.clone(), &calls, pending);
    tokio::time::timeout(Duration::from_secs(1), runtime.tasks.wait()).await?;
    assert!(proxy.injected());
    assert_eq!(proxy.matching_request_count(), 1);
    assert!(runtime.cancel_token.is_cancelled());
    assert!(runtime.take_shutdown_error().is_some());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(controls.busy_count(), 0);
    let claims = processing_claims(&storage).await?;
    assert_eq!(claims.len(), 2);
    for id in claims {
        let job = storage.get_job(&id).await?.unwrap();
        assert!(job.meta.started_at.is_some());
        assert_eq!(job.meta.retries, 0);
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum BatchFailure {
    Error,
    Panic,
    Snooze,
}

#[derive(Clone)]
struct FailingBatchWorker {
    proxy: Arc<ConnectionProxy>,
    terminal: bool,
    failure: BatchFailure,
}

impl FromContext<Self> for FailingBatchWorker {
    fn from_context(ctx: &crate::Ctx<Self>) -> Self {
        (**ctx).clone()
    }
}

impl Worker for FailingBatchWorker {
    type Job = ConnectionJob;
    type Error = crate::BoxError;

    async fn process_batch(&self, _jobs: Vec<BatchItem<ConnectionJob>>) -> Result<(), Self::Error> {
        // Only settlement loses connectivity.
        self.proxy.pause();
        match self.failure {
            BatchFailure::Panic => panic!("injected batch panic"),
            BatchFailure::Error => Err("injected batch failure".into()),
            BatchFailure::Snooze => Err(crate::Snooze(Duration::from_secs(60)).into()),
        }
    }

    fn max_retries(&self, _: &ConnectionJob) -> u32 {
        if self.terminal { 0 } else { 2 }
    }
}

#[tokio::test]
async fn failed_batch_stops_after_first_transition_connection_failure() -> TestResult {
    stops_after_first_transition_connection_failure(BatchFailure::Error).await
}

#[tokio::test]
async fn panicked_batch_stops_after_first_transition_connection_failure() -> TestResult {
    stops_after_first_transition_connection_failure(BatchFailure::Panic).await
}

#[tokio::test]
async fn snoozed_batch_stops_after_first_transition_connection_failure() -> TestResult {
    stops_after_first_transition_connection_failure(BatchFailure::Snooze).await
}

async fn stops_after_first_transition_connection_failure(failure: BatchFailure) -> TestResult {
    for terminal in [false, true] {
        let proxy = Arc::new(ConnectionProxy::new().await?);
        let storage = Storage::builder()
            .namespace(random_string())
            .build_from_pool(proxy.pool.clone())?;
        let (mut pending, controls) = claimed_jobs(&storage, 4).await?;
        let ids: HashSet<_> = pending.iter().map(|job| job.envelope.id.clone()).collect();
        let context = FailingBatchWorker {
            proxy: Arc::clone(&proxy),
            terminal,
            failure,
        };
        let runtime = Arc::new(Runtime::new(
            storage.clone(),
            Config::new().register_worker::<FailingBatchWorker>(),
            RuntimeSettings::new(),
        ));
        let (tx, mut rx) = mpsc::channel(1);
        let start = tokio::time::Instant::now();
        spawn_batch(Arc::clone(&runtime), Ctx::new(context), tx, &mut pending);
        runtime.tasks.close();
        // One 100ms create attempt plus one 2s retry window is allowed.
        // Retrying all four transitions would take over eight seconds.
        tokio::time::timeout(Duration::from_secs(4), runtime.tasks.wait()).await?;
        assert!(start.elapsed() >= Duration::from_secs(2));
        assert!(runtime.cancel_token.is_cancelled());
        let Some(OxanaError::Pool(error)) = runtime.take_shutdown_error() else {
            panic!("expected pool error");
        };
        assert!(matches!(
            error.downcast_ref::<deadpool_redis::PoolError>(),
            Some(deadpool_redis::PoolError::Timeout(
                deadpool_redis::TimeoutType::Create
            ))
        ));
        assert_eq!(controls.busy_count(), 0);

        let counts = rx.recv().await.expect("whole-batch result").counts();
        assert_eq!((counts.processed, counts.succeeded), (4, 0));
        let expected = match failure {
            BatchFailure::Error => (4, 0),
            BatchFailure::Panic => (4, 4),
            BatchFailure::Snooze => (0, 0),
        };
        assert_eq!((counts.failed, counts.panicked), expected);
        proxy.paused.store(false, Ordering::SeqCst);
        let claims: HashSet<_> = processing_claims(&storage).await?.into_iter().collect();
        assert_eq!(claims, ids);
        assert_eq!(storage.retries_count().await?, 0);
        assert_eq!(storage.dead_count().await?, 0);
        for id in ids {
            let job = storage.get_job(&id).await?.unwrap();
            assert!(job.meta.started_at.is_some());
            assert_eq!(job.meta.retries, 0);
        }
    }
    Ok(())
}

struct PartialBatch;

impl FromContext<()> for PartialBatch {
    fn from_context(_: &Ctx<()>) -> Self {
        Self
    }
}

impl Worker for PartialBatch {
    type Job = ConnectionJob;
    type Error = crate::BoxError;

    fn batch_config() -> Option<WorkerBatchConfig> {
        Some(WorkerBatchConfig::new(5, Duration::from_secs(1)))
    }

    async fn process_batch(&self, _: Vec<BatchItem<ConnectionJob>>) -> Result<(), Self::Error> {
        Err(crate::BatchResults::new([
            Ok(()),
            Err(crate::Snooze(Duration::from_secs(60)).into()),
            Err("retry".into()),
            Ok(()),
            Err(crate::Terminal("unsettled".into()).into()),
        ])
        .into())
    }
}

#[tokio::test]
async fn partial_batch_stops_on_redis_error_and_recovers_only_unsettled_claims() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    // Reject the retry. Both successes, including the later one, must already be safe.
    let retry = deadpool_redis::redis::Script::new(include_str!("../retry_failed.lua"));
    let proxy = RedisProxy::reject_once(vec![
        "EVALSHA".into(),
        retry.get_hash().into(),
        "4".into(),
        format!("{namespace}:jobs"),
        format!("{namespace}:retry"),
    ])
    .await?;
    let storage = Storage::builder()
        .namespace(namespace)
        .build_from_pool(proxy.pool.clone())?;
    let (mut pending, controls) = claimed_jobs(&storage, 5).await?;
    let [_, _, retry, _, terminal] = pending.as_slice() else {
        panic!("expected five claimed jobs");
    };
    let remaining = HashSet::from([retry.envelope.id.clone(), terminal.envelope.id.clone()]);
    let runtime = Arc::new(Runtime::new(
        storage.clone(),
        Config::new().register_worker::<PartialBatch>(),
        RuntimeSettings::new(),
    ));
    let (tx, mut rx) = mpsc::channel(1);
    spawn_batch(Arc::clone(&runtime), Ctx::new(()), tx, &mut pending);
    runtime.tasks.close();
    tokio::time::timeout(Duration::from_secs(4), runtime.tasks.wait()).await?;
    assert!(proxy.injected());
    assert!(runtime.cancel_token.is_cancelled());
    assert!(matches!(
        runtime.take_shutdown_error(),
        Some(OxanaError::Redis(_))
    ));
    let result = rx.recv().await.expect("confirmed outcomes");
    assert_eq!(result.job_count, 3);
    let counts = result.counts();
    assert_eq!(
        (
            counts.processed,
            counts.succeeded,
            counts.failed,
            counts.panicked
        ),
        (3, 2, 0, 0)
    );
    assert!(rx.recv().await.is_none());
    assert_eq!(controls.busy_count(), 0);
    assert_eq!(
        processing_claims(&storage)
            .await?
            .into_iter()
            .collect::<HashSet<_>>(),
        remaining
    );
    assert_eq!(storage.retries_count().await?, 0);
    assert_eq!(storage.scheduled_count().await?, 1);
    assert_eq!(storage.dead_count().await?, 0);
    assert_eq!(storage.jobs_count().await?, 3);
    storage.internal.resurrect(Duration::from_secs(5)).await?;
    assert!(processing_claims(&storage).await?.is_empty());
    assert_eq!(storage.internal.enqueued_count("connection_test").await?, 2);
    Ok(())
}

fn start_single_jobs(
    storage: Storage,
    calls: &Arc<AtomicUsize>,
    pending: Vec<PendingJob>,
) -> Arc<Runtime<Arc<AtomicUsize>>> {
    let runtime = Arc::new(Runtime::new(
        storage,
        Config::new().register_worker::<ConnectionWorker>(),
        RuntimeSettings::new(),
    ));
    let (tx, _rx) = mpsc::channel(pending.len().max(1));
    for job in pending {
        spawn_queue_task(
            Arc::clone(&runtime),
            "single connection test",
            process_pending_job(
                Arc::clone(&runtime),
                Ctx::new(Arc::clone(calls)),
                tx.clone(),
                job,
                true,
            ),
        );
    }
    runtime.tasks.close();
    runtime
}

#[derive(Clone)]
struct StartObserverState {
    storage: Storage,
    started_observed: Arc<AtomicUsize>,
    completed: Arc<AtomicUsize>,
    all_entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    target: usize,
}

struct StartObserverWorker(Ctx<StartObserverState>);

impl FromContext<StartObserverState> for StartObserverWorker {
    fn from_context(ctx: &crate::Ctx<StartObserverState>) -> Self {
        Self(ctx.clone())
    }
}

impl Worker for StartObserverWorker {
    type Job = ConnectionJob;
    type Error = std::io::Error;

    async fn process(
        &self,
        _job: ConnectionJob,
        ctx: &crate::JobContext,
    ) -> Result<(), Self::Error> {
        let stored = self
            .0
            .storage
            .get_job(&ctx.meta.id)
            .await
            .map_err(std::io::Error::other)?
            .expect("job must remain stored while handler runs");
        assert!(
            stored.meta.started_at.is_some(),
            "started_at must be durably persisted in Redis before handler runs"
        );
        assert_eq!(stored.meta.started_at, ctx.meta.started_at);
        if self.0.started_observed.fetch_add(1, Ordering::SeqCst) + 1 == self.0.target {
            self.0.all_entered.notify_one();
        }
        self.0.release.notified().await;
        self.0.completed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn batched_single_workers_persist_start_before_handler_and_hold_permit_until_ack()
-> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let finish = deadpool_redis::redis::Script::new(include_str!("../finish_success.lua"));
    let proxy = RedisProxy::pause_once(vec![
        "EVALSHA".into(),
        finish.get_hash().into(),
        "3".into(),
        format!("{namespace}:jobs"),
    ])
    .await?;
    let storage = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(proxy.pool.clone())?;
    let observer_storage = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(crate::test_helper::redis_pool().await?)?;
    finish
        .load_async(&mut *observer_storage.internal.connection().await?)
        .await?;

    let count = 4;
    let (pending, controls) = claimed_jobs(&storage, count).await?;
    let batcher = Arc::clone(pending.first().unwrap().permit.write_batcher());
    let state = StartObserverState {
        storage: observer_storage.clone(),
        started_observed: Arc::new(AtomicUsize::new(0)),
        completed: Arc::new(AtomicUsize::new(0)),
        all_entered: Arc::new(tokio::sync::Notify::new()),
        release: Arc::new(tokio::sync::Notify::new()),
        target: count,
    };
    let runtime = Arc::new(Runtime::new(
        storage.clone(),
        Config::new().register_worker::<StartObserverWorker>(),
        RuntimeSettings::new(),
    ));
    let (tx, _rx) = mpsc::channel(count);
    for job in pending {
        spawn_queue_task(
            Arc::clone(&runtime),
            "batched single invariant test",
            process_pending_job(
                Arc::clone(&runtime),
                Ctx::new(state.clone()),
                tx.clone(),
                job,
                true,
            ),
        );
    }
    runtime.tasks.close();

    // Wait until all 4 handlers have observed started_at in Redis, then hold
    // all pool slots so all 4 coalesce into ONE shared ack EVALSHA.
    tokio::time::timeout(Duration::from_secs(3), state.all_entered.notified()).await?;
    let max_size = proxy.pool.status().max_size;
    let mut held = Vec::with_capacity(max_size);
    for _ in 0..max_size {
        held.push(proxy.pool.get().await?);
    }
    state.release.notify_waiters();
    tokio::time::timeout(Duration::from_secs(3), async {
        while batcher.open_ack_len() < count {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    drop(held);

    // Wait until the shared 4-job ack EVALSHA is paused in RedisProxy.
    tokio::time::timeout(Duration::from_secs(3), proxy.wait_until_paused()).await?;
    // Every handler finished, yet ALL 4 permits remain held until the shared ack returns!
    assert_eq!(state.completed.load(Ordering::SeqCst), count);
    assert_eq!(controls.busy_count(), count);

    proxy.resume();
    tokio::time::timeout(Duration::from_secs(3), runtime.tasks.wait()).await?;
    assert!(runtime.take_shutdown_error().is_none());
    assert_eq!(proxy.matching_request_count(), 1);
    assert_eq!(controls.busy_count(), 0);
    assert!(processing_claims(&observer_storage).await?.is_empty());
    assert_eq!(observer_storage.jobs_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn batched_single_workers_disabled_retries_bypass_batching_for_single_attempt() -> TestResult
{
    dotenvy::from_filename(".env.test").ok();
    let storage = Storage::builder()
        .namespace(random_string())
        .max_pool_size(1)
        .timeouts(crate::StorageBuilderTimeouts::new(Duration::from_millis(
            40,
        )))
        .claimed_connection_retries(None)
        .build_from_redis_url(std::env::var("REDIS_URL")?)?;
    let (mut pending, controls) = claimed_jobs(&storage, 2).await?;
    let second = pending.pop().unwrap();
    let first = pending.pop().unwrap();
    let batcher = Arc::clone(first.permit.write_batcher());

    let runtime = Arc::new(Runtime::new(
        storage.clone(),
        Config::new().register_worker::<ConnectionWorker>(),
        RuntimeSettings::new(),
    ));
    let calls = Arc::new(AtomicUsize::new(0));
    let (tx, _rx) = mpsc::channel(4);

    // Saturate the 1-connection pool: worker 1 bypasses batching and fails its
    // single 40ms checkout attempt without opening a cohort.
    let held = storage.internal.connection().await?;
    spawn_queue_task(
        Arc::clone(&runtime),
        "first disabled-retry worker",
        process_pending_job(
            Arc::clone(&runtime),
            Ctx::new(Arc::clone(&calls)),
            tx.clone(),
            first,
            true,
        ),
    );
    tokio::time::timeout(Duration::from_secs(1), runtime.cancel_token.cancelled()).await?;
    assert_eq!(batcher.open_start_len(), 0);
    drop(held);

    // Late worker 2 arrives after the pool frees and gets its own single attempt.
    spawn_queue_task(
        Arc::clone(&runtime),
        "late disabled-retry worker",
        process_pending_job(
            Arc::clone(&runtime),
            Ctx::new(Arc::clone(&calls)),
            tx,
            second,
            true,
        ),
    );
    runtime.tasks.close();
    tokio::time::timeout(Duration::from_secs(1), runtime.tasks.wait()).await?;

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(controls.busy_count(), 0);
    assert!(matches!(
        runtime.take_shutdown_error(),
        Some(OxanaError::Pool(_))
    ));
    assert_eq!(processing_claims(&storage).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn batched_single_workers_coalesce_start_writes_in_redis() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let proxy = RedisProxy::start(vec!["HMSET".into(), format!("{namespace}:jobs")], false).await?;
    proxy.restore_reads();
    let storage = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(proxy.pool.clone())?;
    let count = 16;
    let (pending, controls) = claimed_jobs(&storage, count).await?;
    let batcher = Arc::clone(pending.first().unwrap().permit.write_batcher());
    // Saturate all pool slots so all 16 workers deterministically join ONE cohort
    // while its flush task awaits checkout (zero sleeps).
    let max_size = proxy.pool.status().max_size;
    let mut held = Vec::with_capacity(max_size);
    for _ in 0..max_size {
        held.push(proxy.pool.get().await?);
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = start_single_jobs(storage.clone(), &calls, pending);

    tokio::time::timeout(Duration::from_secs(3), async {
        while batcher.open_start_len() < count {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(batcher.open_start_len(), count);
    drop(held);

    tokio::time::timeout(Duration::from_secs(3), runtime.tasks.wait()).await?;
    assert!(runtime.take_shutdown_error().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), count);
    assert_eq!(controls.busy_count(), 0);
    assert_eq!(storage.jobs_count().await?, 0);
    assert_eq!(proxy.matching_request_count(), 1);
    Ok(())
}

#[tokio::test]
async fn batched_single_workers_lost_start_reply_is_not_replayed_and_keeps_claims() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let proxy = RedisProxy::start(vec!["HMSET".into(), format!("{namespace}:jobs")], true).await?;
    let storage = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(proxy.pool.clone())?;
    // Pre-enqueue and claim 4 jobs, then saturate all pool slots so all 4 workers
    // deterministically coalesce into ONE HMSET before we release a connection.
    let count = 4;
    let (pending, controls) = claimed_jobs(&storage, count).await?;
    let batcher = Arc::clone(pending.first().unwrap().permit.write_batcher());
    let max_size = proxy.pool.status().max_size;
    let mut held = Vec::with_capacity(max_size);
    for _ in 0..max_size {
        held.push(proxy.pool.get().await?);
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = start_single_jobs(storage.clone(), &calls, pending);

    tokio::time::timeout(Duration::from_secs(3), async {
        while batcher.open_start_len() < count {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    drop(held);

    tokio::time::timeout(Duration::from_secs(3), runtime.tasks.wait()).await?;
    assert!(proxy.injected());
    assert_eq!(proxy.matching_request_count(), 1);
    assert!(runtime.cancel_token.is_cancelled());
    assert!(runtime.take_shutdown_error().is_some());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(controls.busy_count(), 0);
    let claims = processing_claims(&storage).await?;
    assert_eq!(claims.len(), count);
    Ok(())
}

#[tokio::test]
async fn batched_single_workers_lost_ack_reply_is_not_replayed_and_stops_runtime() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let finish = deadpool_redis::redis::Script::new(include_str!("../finish_success.lua"));
    finish
        .load_async(&mut *crate::test_helper::redis_pool().await?.get().await?)
        .await?;
    let proxy = RedisProxy::start(
        vec![
            "EVALSHA".into(),
            finish.get_hash().into(),
            "3".into(),
            format!("{namespace}:jobs"),
        ],
        true,
    )
    .await?;
    let storage = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(proxy.pool.clone())?;

    #[derive(Clone)]
    struct GateState {
        entered: Arc<AtomicUsize>,
        all_entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        target: usize,
    }
    struct GateWorker(Ctx<GateState>);
    impl FromContext<GateState> for GateWorker {
        fn from_context(ctx: &Ctx<GateState>) -> Self {
            Self(ctx.clone())
        }
    }
    impl Worker for GateWorker {
        type Job = ConnectionJob;
        type Error = std::io::Error;
        async fn process(
            &self,
            _: ConnectionJob,
            _: &crate::JobContext,
        ) -> Result<(), Self::Error> {
            if self.0.entered.fetch_add(1, Ordering::SeqCst) + 1 == self.0.target {
                self.0.all_entered.notify_one();
            }
            self.0.release.notified().await;
            Ok(())
        }
    }

    let count = 4;
    let (pending, controls) = claimed_jobs(&storage, count).await?;
    let batcher = Arc::clone(pending.first().unwrap().permit.write_batcher());
    let gate = GateState {
        entered: Arc::new(AtomicUsize::new(0)),
        all_entered: Arc::new(tokio::sync::Notify::new()),
        release: Arc::new(tokio::sync::Notify::new()),
        target: count,
    };
    let runtime = Arc::new(Runtime::new(
        storage.clone(),
        Config::new().register_worker::<GateWorker>(),
        RuntimeSettings::new(),
    ));
    let (tx, _rx) = mpsc::channel(count);
    for job in pending {
        spawn_queue_task(
            Arc::clone(&runtime),
            "lost ack test",
            process_pending_job(
                Arc::clone(&runtime),
                Ctx::new(gate.clone()),
                tx.clone(),
                job,
                true,
            ),
        );
    }
    runtime.tasks.close();

    // Wait until all 4 handlers have started, hold all pool connections so all 4
    // coalesce into ONE ack EVALSHA, then release!
    tokio::time::timeout(Duration::from_secs(3), gate.all_entered.notified()).await?;
    let max_size = proxy.pool.status().max_size;
    let mut held = Vec::with_capacity(max_size);
    for _ in 0..max_size {
        held.push(proxy.pool.get().await?);
    }
    gate.release.notify_waiters();
    tokio::time::timeout(Duration::from_secs(3), async {
        while batcher.open_ack_len() < count {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    drop(held);

    tokio::time::timeout(Duration::from_secs(3), runtime.tasks.wait()).await?;
    assert!(proxy.injected());
    assert_eq!(proxy.matching_request_count(), 1);
    assert!(runtime.cancel_token.is_cancelled());
    assert!(runtime.take_shutdown_error().is_some());
    assert_eq!(controls.busy_count(), 0);
    Ok(())
}

#[tokio::test]
async fn batched_single_workers_sustained_outage_respects_absolute_checkout_deadline() -> TestResult
{
    let proxy = ConnectionProxy::new().await?;
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(proxy.pool.clone())?;
    let count = 4;
    let (pending, controls) = claimed_jobs(&storage, count).await?;
    let ids: Vec<_> = pending.iter().map(|job| job.envelope.id.clone()).collect();
    proxy.pause();
    let calls = Arc::new(AtomicUsize::new(0));
    let start = tokio::time::Instant::now();
    let runtime = start_single_jobs(storage.clone(), &calls, pending);

    // All 4 workers were submitted together with a 2s checkout deadline;
    // preserving absolute deadlines across fallback means all 4 finish in ~2s,
    // NOT 4s or 8s.
    tokio::time::timeout(Duration::from_secs(3), runtime.tasks.wait()).await?;
    assert!(start.elapsed() >= Duration::from_secs(2));
    assert!(runtime.cancel_token.is_cancelled());
    let Some(OxanaError::Pool(error)) = runtime.take_shutdown_error() else {
        panic!("expected concrete Pool error");
    };
    assert!(matches!(
        error.downcast_ref::<deadpool_redis::PoolError>(),
        Some(deadpool_redis::PoolError::Timeout(
            deadpool_redis::TimeoutType::Create
        ))
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(controls.busy_count(), 0);

    proxy.paused.store(false, Ordering::SeqCst);
    let claims = processing_claims(&storage).await?;
    assert_eq!(claims.len(), ids.len());
    for id in ids {
        assert!(claims.contains(&id));
        let job = storage.get_job(&id).await?.unwrap();
        assert!(job.meta.started_at.is_none());
        assert_eq!(job.meta.retries, 0);
    }
    Ok(())
}

#[tokio::test]
async fn batched_single_workers_late_ack_keeps_full_checkout_budget_after_leader_timeout()
-> TestResult {
    #[derive(Serialize, Deserialize)]
    struct DelayedAckJob {
        delay_ms: u64,
    }
    impl Job for DelayedAckJob {}

    #[derive(Clone)]
    struct DelayedAckState {
        proxy: Arc<ConnectionProxy>,
        both_started: Arc<AtomicUsize>,
        ready_to_pause: Arc<tokio::sync::Notify>,
        second_finished: Arc<tokio::sync::Notify>,
    }

    struct DelayedAckWorker(Ctx<DelayedAckState>);
    impl FromContext<DelayedAckState> for DelayedAckWorker {
        fn from_context(ctx: &Ctx<DelayedAckState>) -> Self {
            Self(ctx.clone())
        }
    }
    impl Worker for DelayedAckWorker {
        type Job = DelayedAckJob;
        type Error = std::io::Error;

        async fn process(
            &self,
            job: DelayedAckJob,
            _ctx: &crate::JobContext,
        ) -> Result<(), Self::Error> {
            if self.0.both_started.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                self.0.ready_to_pause.notify_waiters();
            }
            if job.delay_ms == 0 {
                while self.0.both_started.load(Ordering::SeqCst) < 2 {
                    self.0.ready_to_pause.notified().await;
                }
                self.0.proxy.pause();
            } else {
                tokio::time::sleep(Duration::from_millis(job.delay_ms)).await;
                self.0.second_finished.notify_one();
            }
            Ok(())
        }
    }

    let proxy = Arc::new(ConnectionProxy::new().await?);
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(proxy.pool.clone())?;
    let mut controls = QueueControlsMap::new();
    let control = controls.get_or_create("late_ack_queue".into(), QueueRuntimeConfig::new(2));
    let first = JobEnvelope::new("late_ack_queue".into(), DelayedAckJob { delay_ms: 0 })?;
    let second = JobEnvelope::new("late_ack_queue".into(), DelayedAckJob { delay_ms: 1500 })?;
    for job in [&first, &second] {
        storage.internal.enqueue(job.clone()).await?;
        assert_eq!(
            storage.internal.dequeue(&job.queue).await?,
            Some(job.id.clone())
        );
    }

    let state = DelayedAckState {
        proxy: Arc::clone(&proxy),
        both_started: Arc::new(AtomicUsize::new(0)),
        ready_to_pause: Arc::new(tokio::sync::Notify::new()),
        second_finished: Arc::new(tokio::sync::Notify::new()),
    };
    let runtime = Arc::new(Runtime::new(
        storage.clone(),
        Config::new().register_worker::<DelayedAckWorker>(),
        RuntimeSettings::new(),
    ));
    let (tx, _rx) = mpsc::channel(4);
    for envelope in [first.clone(), second.clone()] {
        spawn_queue_task(
            Arc::clone(&runtime),
            "late ack worker",
            process_pending_job(
                Arc::clone(&runtime),
                Ctx::new(state.clone()),
                tx.clone(),
                PendingJob {
                    envelope,
                    permit: control.acquire().await,
                },
                true,
            ),
        );
    }
    runtime.tasks.close();

    // Wait until the late worker finishes its handler (~1.5s, while worker 1 is
    // ~1.5s into its 2s ack checkout window).
    tokio::time::timeout(Duration::from_secs(3), state.second_finished.notified()).await?;
    // Wait until worker 1's 2s checkout deadline expires (signalled via cancel_token!),
    // then restore Redis: worker 2 still has ~1.5s left on its own absolute deadline!
    tokio::time::timeout(Duration::from_secs(2), runtime.cancel_token.cancelled()).await?;
    proxy.paused.store(false, Ordering::SeqCst);

    tokio::time::timeout(Duration::from_secs(3), runtime.tasks.wait()).await?;
    assert!(matches!(
        runtime.take_shutdown_error(),
        Some(OxanaError::Pool(_))
    ));
    assert_eq!(controls.busy_count(), 0);
    assert!(storage.get_job(&second.id).await?.is_none());
    assert!(storage.get_job(&first.id).await?.is_some());
    assert_eq!(processing_claims(&storage).await?, vec![first.id]);
    Ok(())
}

#[tokio::test]
async fn same_queue_stalled_response_does_not_block_other_jobs_on_same_queue() -> TestResult {
    #[derive(Serialize)]
    struct SameQueue;
    impl crate::Queue for SameQueue {
        fn to_config() -> crate::QueueConfig {
            crate::QueueConfig::as_static("same_queue_stall").concurrency(2)
        }
    }

    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let observer = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(crate::test_helper::redis_pool().await?)?;
    let stalled_id = observer.enqueue(SameQueue, ConnectionJob).await?.into_id();
    let proxy = RedisProxy::pause_once(vec![
        "HMSET".into(),
        format!("{namespace}:jobs"),
        stalled_id.clone(),
    ])
    .await?;
    let runtime_storage = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(proxy.pool.clone())?;
    let calls = Arc::new(AtomicUsize::new(0));
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let runtime = runtime_storage
        .runtime(Arc::clone(&calls))
        .queue::<SameQueue>()
        .worker::<ConnectionWorker>()
        .idle_poll_interval(Duration::from_millis(10))
        .shutdown_on(async move {
            let _ = shutdown_rx.await;
            Ok(())
        });
    let runner = tokio::spawn(runtime.run());

    // Wait until job 1's HMSET response is stalled in RedisProxy.
    tokio::time::timeout(Duration::from_secs(3), proxy.wait_until_paused()).await?;

    // Enqueue job 2 on the EXACT SAME queue: because open cohorts detach before
    // sending Redis commands, job 2 must complete while job 1 is still stalled!
    let fast_id = observer.enqueue(SameQueue, ConnectionJob).await?.into_id();
    tokio::time::timeout(Duration::from_secs(3), async {
        while observer.get_job(&fast_id).await.unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    proxy.resume();
    tokio::time::timeout(Duration::from_secs(3), async {
        while observer.get_job(&stalled_id).await.unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let _ = shutdown_tx.send(());
    let stats = tokio::time::timeout(Duration::from_secs(3), runner).await???;
    assert_eq!(stats.processed, 2);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn dynamic_rediscovery_retries_config_before_dispatching_a_paused_child() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let proxy =
        RedisProxy::failing_reads(vec!["HMGET".into(), format!("{namespace}:queue_configs")])
            .await?;
    proxy.restore_reads();
    let storage = Storage::builder()
        .namespace(namespace)
        .build_from_pool(proxy.pool.clone())?;
    let mut settings = RuntimeSettings::new();
    settings.dynamic_queue_idle_grace = Duration::ZERO;
    let runtime = Arc::new(Runtime::new(storage.clone(), Config::<()>::new(), settings));
    let (tx, mut rx) = mpsc::channel(1);
    let queue = "tenant#one";
    let first = JobEnvelope::new(queue.into(), ConnectionJob)?;
    storage.internal.enqueue(first.clone()).await?;
    let watcher = tokio::spawn(run_queue_watcher(
        Arc::clone(&runtime),
        QueueConfig::as_dynamic("tenant").discovery_interval(Duration::from_millis(20)),
        tx,
        Arc::default(),
    ));
    let timeout = Duration::from_secs(5);
    let claim = tokio::time::timeout(timeout, rx.recv()).await?.unwrap();
    assert_eq!(claim.job_id, first.id);
    storage.internal.finish_with_success(&first).await?;
    drop(claim);
    tokio::time::timeout(timeout, async {
        while !runtime.tasks.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    assert_eq!(proxy.matching_request_count(), 1);

    storage
        .internal
        .set_queue_state(queue, crate::QueueState::Paused)
        .await?;
    proxy.fail_reads();
    let second = JobEnvelope::new(queue.into(), ConnectionJob)?;
    storage.internal.enqueue(second.clone()).await?;
    tokio::time::timeout(timeout, async {
        while proxy.fault_count() < 2 {
            assert!(!watcher.is_finished());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    assert!(runtime.tasks.is_empty());
    assert_eq!(storage.enqueued_count(queue).await?, 1);
    proxy.restore_reads();
    // Wait for setup and a full refresh while paused.
    tokio::time::timeout(timeout, async {
        while proxy.matching_request_count() < proxy.fault_count() + 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    assert_eq!(storage.enqueued_count(queue).await?, 1);
    storage.reset_queue_config(queue).await?;
    let claim = tokio::time::timeout(timeout, rx.recv()).await?.unwrap();
    assert_eq!(claim.job_id, second.id);
    storage.internal.finish_with_success(&second).await?;
    drop(claim);
    runtime.cancel_token.cancel();
    watcher.await??;
    runtime.tasks.close();
    tokio::time::timeout(timeout, runtime.tasks.wait()).await?;
    assert!(runtime.take_shutdown_error().is_none());
    Ok(())
}

#[tokio::test]
async fn dynamic_setup_batches_configs_and_preserves_child_overrides() -> TestResult {
    use crate::QueueState;

    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let proxy =
        RedisProxy::failing_reads(vec!["HMGET".into(), format!("{namespace}:queue_configs")])
            .await?;
    proxy.restore_reads();
    let storage = Storage::builder()
        .namespace(namespace)
        .build_from_pool(proxy.pool.clone())?;
    storage
        .internal
        .set_queue_config(
            "bulk",
            &QueueRuntimeConfig {
                concurrency: Some(2),
                state: QueueState::Paused,
            },
        )
        .await?;
    storage
        .internal
        .set_queue_state("bulk#active", QueueState::Active)
        .await?;
    let jobs = (0..CONFIG_BATCH_SIZE)
        .map(|i| format!("bulk#{i}"))
        .chain(std::iter::repeat_n("bulk#active".to_owned(), 3))
        .map(|queue| JobEnvelope::new(queue, ConnectionJob))
        .collect::<Result<Vec<_>, _>>()?;
    storage.internal.enqueue_list(jobs).await?;
    let runtime = Arc::new(Runtime::new(
        storage.clone(),
        Config::<()>::new(),
        RuntimeSettings::new(),
    ));
    let (tx, mut rx) = mpsc::channel(3);
    let registration = Arc::new(QueueConfig::as_dynamic("bulk").dynamic_concurrency(1));
    start_new_queues(
        &runtime,
        &registration,
        &tx,
        &Batchers::default(),
        &mut QueueControlsMap::new(),
    )
    .await?;
    assert_eq!(proxy.matching_request_count(), 2);

    // The active child inherits two slots from its paused parent. Hold
    // both claims so neither a third claim nor a sibling can slip through.
    let mut held = Vec::new();
    for _ in 0..2 {
        held.push(
            tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await?
                .unwrap(),
        );
    }
    assert_eq!(storage.enqueued_count("bulk#active").await?, 1);
    runtime.cancel_token.cancel();
    runtime.tasks.close();
    tokio::time::timeout(Duration::from_secs(3), runtime.tasks.wait()).await?;
    assert!(runtime.take_shutdown_error().is_none());
    assert_eq!(proxy.claim_count(), 2);
    Ok(())
}

#[tokio::test]
async fn permanent_dynamic_setup_error_surfaces_despite_successful_heartbeats() -> TestResult {
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(crate::test_helper::redis_pool().await?)?;
    let queue = "broken#one";
    storage
        .internal
        .enqueue(JobEnvelope::new(queue.into(), ConnectionJob)?)
        .await?;
    let _: () = storage
        .internal
        .connection()
        .await?
        .set(
            format!("{}:queue_configs", storage.namespace()),
            "wrong-type",
        )
        .await?;

    // Successful heartbeats between discovery passes reset the shared counter.
    // A permanent setup error must surface on the first pass regardless.
    let runtime = storage
        .runtime(Arc::new(AtomicUsize::new(0)))
        .queue_with(
            QueueConfig::as_dynamic("broken").discovery_interval(Duration::from_millis(100)),
        )
        .worker::<ConnectionWorker>()
        .heartbeat_interval(Duration::from_millis(10))
        .redis_failure_tolerance(3);
    let result = tokio::time::timeout(Duration::from_secs(3), runtime.run()).await?;
    let Err(OxanaError::Redis(error)) = result else {
        panic!("expected a permanent setup failure, got {result:?}");
    };
    assert_eq!(
        error
            .downcast_ref::<deadpool_redis::redis::RedisError>()
            .unwrap()
            .code(),
        Some("WRONGTYPE")
    );
    assert_eq!(storage.enqueued_count(queue).await?, 1);
    Ok(())
}

#[tokio::test]
async fn malformed_refresh_keeps_last_good_config_until_repaired() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let check = async |registration: QueueConfig, command: &str| -> TestResult {
        let namespace = random_string();
        let key = format!("{namespace}:queue_configs");
        let proxy = RedisProxy::pause_once(vec![command.into(), key.clone()]).await?;
        let storage = Storage::builder()
            .namespace(namespace)
            .build_from_pool(proxy.pool.clone())?;
        let queue = "refresh#one";
        storage
            .internal
            .set_queue_config(
                queue,
                &QueueRuntimeConfig {
                    state: crate::QueueState::Paused,
                    concurrency: None,
                },
            )
            .await?;
        storage
            .internal
            .enqueue(JobEnvelope::new(queue.into(), ConnectionJob)?)
            .await?;
        let runtime = storage
            .runtime(Arc::new(AtomicUsize::new(0)))
            .queue_with(registration)
            .worker::<ConnectionWorker>()
            .heartbeat_interval(Duration::from_millis(50))
            .redis_failure_tolerance(3)
            .exit_when_processed(1);
        let runner = tokio::spawn(runtime.run());
        // Hold the valid setup response while corrupting the next read.
        proxy.wait_until_paused().await;
        let _: () = storage
            .internal
            .connection()
            .await?
            .hset(&key, queue, "{")
            .await?;
        proxy.resume();
        // A second refresh proves the watcher survived the malformed first one.
        while proxy.matching_request_count() < 3 {
            assert!(!runner.is_finished(), "lost the paused config on refresh");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(storage.enqueued_count(queue).await?, 1);
        storage.reset_queue_config(queue).await?;
        assert_eq!(runner.await??.succeeded, 1);
        Ok(())
    };
    tokio::time::timeout(Duration::from_secs(8), async {
        tokio::try_join!(
            check(QueueConfig::as_static("refresh#one"), "HGET"),
            check(QueueConfig::as_dynamic("refresh"), "HMGET"),
        )
    })
    .await??;
    Ok(())
}

#[tokio::test]
async fn dynamic_config_failure_obeys_strict_tolerance() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let proxy = RedisProxy::failing_reads(vec!["HMGET".into()]).await?;
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(proxy.pool.clone())?;
    storage
        .internal
        .enqueue(JobEnvelope::new("strict#one".into(), ConnectionJob)?)
        .await?;
    let mut settings = RuntimeSettings::new();
    settings.redis_failure_tolerance = 1;
    let runtime = Arc::new(Runtime::new(storage.clone(), Config::<()>::new(), settings));
    let (tx, _rx) = mpsc::channel(1);
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        run_queue_watcher(
            runtime,
            QueueConfig::as_dynamic("strict"),
            tx,
            Arc::default(),
        ),
    )
    .await?;
    assert!(matches!(result, Err(OxanaError::Redis(_))));
    assert_eq!(proxy.fault_count(), 1);
    assert_eq!(storage.enqueued_count("strict#one").await?, 1);
    Ok(())
}

#[tokio::test]
async fn queue_watcher_retries_a_rejected_scan_within_tolerance() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    for tolerance in [1, 2] {
        let proxy = RedisProxy::reject_once(vec!["SCAN".into()]).await?;
        let storage = Storage::builder()
            .namespace(random_string())
            .build_from_pool(proxy.pool.clone())?;
        let job = JobEnvelope::new("scan#one".into(), ConnectionJob)?;
        storage.internal.enqueue(job.clone()).await?;
        let mut settings = RuntimeSettings::new();
        settings.redis_failure_tolerance = tolerance;
        let runtime = Arc::new(Runtime::new(storage.clone(), Config::<()>::new(), settings));
        let (tx, mut rx) = mpsc::channel(1);
        let watcher = tokio::spawn(run_queue_watcher(
            Arc::clone(&runtime),
            QueueConfig::as_dynamic("scan").discovery_interval(Duration::from_millis(20)),
            tx,
            Arc::default(),
        ));
        let timeout = Duration::from_secs(3);
        if tolerance == 1 {
            let result = tokio::time::timeout(timeout, watcher).await??;
            assert!(matches!(result, Err(OxanaError::Redis(_))));
            assert_eq!(storage.enqueued_count("scan#one").await?, 1);
        } else {
            let claim = tokio::time::timeout(timeout, rx.recv())
                .await?
                .expect("watcher exited after a single rejected SCAN");
            assert_eq!(claim.job_id, job.id);
            assert!(proxy.matching_request_count() >= 2);
            storage.internal.finish_with_success(&job).await?;
            runtime.cancel_token.cancel();
            watcher.await??;
            runtime.tasks.close();
            tokio::time::timeout(timeout, runtime.tasks.wait()).await?;
        }
        assert_eq!(proxy.fault_count(), 1);
    }
    Ok(())
}

#[tokio::test]
async fn job_claimed_and_finished_between_scans_restarts_idle_grace() -> TestResult {
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(crate::test_helper::redis_pool().await?)?;
    let runtime = Arc::new(Runtime::new(
        storage.clone(),
        Config::<()>::new(),
        RuntimeSettings::new(),
    ));
    let grace = runtime.settings.dynamic_queue_idle_grace;
    let registration = Arc::new(QueueConfig::as_dynamic("warm"));
    let mut controls = QueueControlsMap::new();
    let queue = "warm#one";
    let control = controls.get_or_create(queue.into(), QueueRuntimeConfig::new(1));
    let (tx, mut rx) = mpsc::channel(1);
    start_new_queues(
        &runtime,
        &registration,
        &tx,
        &Batchers::default(),
        &mut controls,
    )
    .await?;
    assert!(!control.retired.is_cancelled());

    // Let the dispatcher handle a job without another discovery pass.
    let job = JobEnvelope::new(queue.into(), ConnectionJob)?;
    storage.internal.enqueue(job.clone()).await?;
    let dispatcher = tokio::spawn(dispatcher::run(
        Arc::clone(&runtime),
        registration.as_ref().clone(),
        queue.into(),
        tx,
        control,
    ));
    let claim = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await?
        .unwrap();
    assert_eq!(claim.job_id, job.id);
    storage.internal.finish_with_success(&job).await?;
    runtime.cancel_token.cancel();
    dispatcher.await??;
    drop(claim);

    tokio::time::pause();
    tokio::time::advance(grace).await;
    let mut ready = HashSet::new();
    assert!(controls.reconcile(&mut ready, grace).is_empty());
    tokio::time::advance(grace).await;
    assert_eq!(
        controls.reconcile(&mut ready, grace),
        HashSet::from([queue.into()])
    );
    Ok(())
}

#[tokio::test]
async fn failed_discovery_scan_retains_existing_controls() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let proxy = RedisProxy::reject_once(vec!["SCAN".into()]).await?;
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(proxy.pool.clone())?;
    let mut settings = RuntimeSettings::new();
    settings.dynamic_queue_idle_grace = Duration::ZERO;
    let runtime = Arc::new(Runtime::new(storage, Config::<()>::new(), settings));
    let mut controls = QueueControlsMap::new();
    let control = controls.get_or_create("scan#one".into(), QueueRuntimeConfig::new(1));
    let registration = Arc::new(QueueConfig::as_dynamic("scan"));
    let (tx, _rx) = mpsc::channel(1);
    let batchers = Batchers::default();
    start_new_queues(&runtime, &registration, &tx, &batchers, &mut controls).await?;
    assert_eq!(proxy.fault_count(), 1);
    assert!(!control.retired.is_cancelled());
    start_new_queues(&runtime, &registration, &tx, &batchers, &mut controls).await?;
    assert!(control.retired.is_cancelled());
    Ok(())
}

#[tokio::test]
async fn retirement_cancels_stalled_config_refresh() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let proxy = RedisProxy::pause_once(vec!["HMGET".into()]).await?;
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(proxy.pool.clone())?;
    let runtime = Arc::new(Runtime::new(
        storage,
        Config::<()>::new(),
        RuntimeSettings::new(),
    ));
    let mut controls = QueueControlsMap::new();
    let queue = "stalled#one".to_owned();
    let control = controls.get_or_create(queue.clone(), QueueRuntimeConfig::new(1));
    let watcher = tokio::spawn(run_queue_config_watcher(
        runtime,
        Arc::new(QueueConfig::as_dynamic("stalled")),
        queue,
        control,
    ));
    tokio::time::timeout(Duration::from_secs(4), proxy.wait_until_paused()).await?;
    controls.reconcile(&mut HashSet::new(), Duration::ZERO);
    tokio::time::timeout(Duration::from_millis(500), watcher).await???;
    proxy.resume();
    Ok(())
}

#[tokio::test]
async fn dynamic_retirement_waits_for_a_committed_claim_before_redispatch() -> TestResult {
    let observer = Storage::builder()
        .namespace(random_string())
        .build_from_pool(crate::test_helper::redis_pool().await?)?;
    let proxy = RedisProxy::pause_once(vec!["LMOVE".into()]).await?;
    let storage = Storage::builder()
        .namespace(observer.namespace())
        .build_from_pool(proxy.pool.clone())?;
    let enqueue = async |queue: &str| {
        let job = JobEnvelope::new(queue.into(), ConnectionJob)?;
        observer.internal.enqueue(job.clone()).await?;
        Ok::<_, OxanaError>(job)
    };
    let first = enqueue("race#one").await?;
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = storage
        .runtime(Arc::clone(&calls))
        .dynamic_queue_idle_grace(Duration::ZERO)
        .queue_with(QueueConfig::as_dynamic("race").discovery_interval(Duration::from_millis(10)))
        .worker::<ConnectionWorker>()
        .exit_when_processed(4);
    let runner = tokio::spawn(runtime.run());
    tokio::time::timeout(Duration::from_secs(5), proxy.wait_until_paused()).await?;

    // Each new sibling proves another discovery pass completed. First the
    // ready list disappears, then it returns while LMOVE's reply is held.
    for sibling in ["race#two", "race#three"] {
        if sibling == "race#three" {
            enqueue("race#one").await?;
        }
        let marker = enqueue(sibling).await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            while observer.get_job(&marker.id).await.unwrap().is_some() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
    }
    assert_eq!(processing_claims(&observer).await?, [first.id]);
    assert_eq!(observer.enqueued_count("race#one").await?, 1);
    proxy.resume();
    let stats = tokio::time::timeout(Duration::from_secs(5), runner).await???;
    assert_eq!(stats.succeeded, 4);
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(observer.jobs_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn dynamic_retirement_releases_dispatchers_watchers_and_batchers() -> TestResult {
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(crate::test_helper::redis_pool().await?)?;
    let mut config = Config::new();
    config.register_worker_with(
        crate::WorkerConfig::new::<ConnectionWorker>().with_test_batch_factory(
            2,
            crate::worker_registry::job_batch_factory::<ConnectionWorker, _>,
        ),
    );
    let settings = storage
        .runtime(())
        .idle_poll_interval(Duration::from_secs(60))
        .dynamic_queue_idle_grace(Duration::from_millis(50))
        .settings();
    let runtime = Arc::new(Runtime::new(storage.clone(), config, settings));
    let stats = Arc::new(Mutex::new(Stats::default()));
    let calls = Arc::new(AtomicUsize::new(0));
    let prefixes = ["batch", "other"];
    let coordinators = prefixes.map(|prefix| {
        tokio::spawn(run(
            Arc::clone(&runtime),
            Arc::clone(&stats),
            Ctx::new(Arc::clone(&calls)),
            QueueConfig::as_dynamic(prefix).discovery_interval(Duration::from_millis(10)),
        ))
    });

    // Wait for retirement under both prefixes before returning work. Only
    // discovery and result collection stay alive for each prefix.
    for wave in 1..=2 {
        for prefix in prefixes {
            for i in 0..8 {
                storage
                    .internal
                    .enqueue(JobEnvelope::new(format!("{prefix}#{i}"), ConnectionJob)?)
                    .await?;
            }
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while stats.lock().await.succeeded != wave * 16
                || runtime.tasks.len() != 2 * prefixes.len()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
    }
    runtime.cancel_token.cancel();
    for coordinator in coordinators {
        tokio::time::timeout(Duration::from_secs(2), coordinator).await???;
    }
    assert!(runtime.tasks.is_empty());
    assert!(runtime.take_shutdown_error().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 32);
    assert_eq!(storage.jobs_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn dynamic_queue_instances_have_isolated_write_batchers() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let observer = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(crate::test_helper::redis_pool().await?)?;
    // Pause recycle PING once so dyn_iso#alpha stays paused DURING checkout
    // (while its open cohort is live!) while dyn_iso#beta uses another connection.
    let proxy = RedisProxy::pause_once(vec!["PING".into()]).await?;
    let storage = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(proxy.pool.clone())?;

    let alpha = JobEnvelope::new("dyn_iso#alpha".into(), ConnectionJob)?;
    let beta = JobEnvelope::new("dyn_iso#beta".into(), ConnectionJob)?;
    for job in [&alpha, &beta] {
        observer.internal.enqueue(job.clone()).await?;
    }
    // Claim alpha on a fresh proxy connection (no recycle PING yet), leaving
    // one idle connection in proxy.pool so alpha's start checkout hits PING.
    assert_eq!(
        storage.internal.dequeue(&alpha.queue).await?,
        Some(alpha.id.clone())
    );

    let mut controls = QueueControlsMap::new();
    let alpha_ctrl = controls.get_or_create("dyn_iso#alpha".into(), QueueRuntimeConfig::new(2));
    let beta_ctrl = controls.get_or_create("dyn_iso#beta".into(), QueueRuntimeConfig::new(2));
    let alpha_permit = alpha_ctrl.acquire().await;
    let beta_permit = beta_ctrl.acquire().await;
    let alpha_batcher = Arc::clone(alpha_permit.write_batcher());
    let beta_batcher = Arc::clone(beta_permit.write_batcher());
    assert!(!Arc::ptr_eq(&alpha_batcher, &beta_batcher));

    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Arc::new(Runtime::new(
        storage.clone(),
        Config::new().register_worker::<ConnectionWorker>(),
        RuntimeSettings::new(),
    ));
    let (tx, _rx) = mpsc::channel(4);

    // Start dyn_iso#alpha: its flush task pauses on recycle PING DURING checkout!
    spawn_queue_task(
        Arc::clone(&runtime),
        "dyn alpha",
        process_pending_job(
            Arc::clone(&runtime),
            Ctx::new(Arc::clone(&calls)),
            tx.clone(),
            PendingJob {
                envelope: alpha.clone(),
                permit: alpha_permit,
            },
            true,
        ),
    );
    tokio::time::timeout(Duration::from_secs(3), proxy.wait_until_paused()).await?;
    assert_eq!(alpha_batcher.open_start_len(), 1);

    // Claim and start dyn_iso#beta WHILE dyn_iso#alpha is stuck in checkout:
    // beta must finish completely without joining alpha's open cohort!
    assert_eq!(
        storage.internal.dequeue(&beta.queue).await?,
        Some(beta.id.clone())
    );
    spawn_queue_task(
        Arc::clone(&runtime),
        "dyn beta",
        process_pending_job(
            Arc::clone(&runtime),
            Ctx::new(Arc::clone(&calls)),
            tx,
            PendingJob {
                envelope: beta.clone(),
                permit: beta_permit,
            },
            true,
        ),
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        while observer.get_job(&beta.id).await.unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(alpha_batcher.open_start_len(), 1);
    assert_eq!(beta_batcher.open_start_len(), 0);

    proxy.resume();
    runtime.tasks.close();
    tokio::time::timeout(Duration::from_secs(3), runtime.tasks.wait()).await?;
    assert!(runtime.take_shutdown_error().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(observer.jobs_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn stalled_queue_connection_does_not_block_other_queues() -> TestResult {
    #[derive(Serialize)]
    struct QueueA;
    impl crate::Queue for QueueA {
        fn to_config() -> crate::QueueConfig {
            crate::QueueConfig::as_static("stall_a").concurrency(2)
        }
    }
    #[derive(Serialize)]
    struct QueueB;
    impl crate::Queue for QueueB {
        fn to_config() -> crate::QueueConfig {
            crate::QueueConfig::as_static("stall_b").concurrency(2)
        }
    }

    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let observer = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(crate::test_helper::redis_pool().await?)?;
    let stalled_id = observer.enqueue(QueueA, ConnectionJob).await?.into_id();
    let proxy = RedisProxy::pause_once(vec![
        "HMSET".into(),
        format!("{namespace}:jobs"),
        stalled_id.clone(),
    ])
    .await?;
    let runtime_storage = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(proxy.pool.clone())?;
    let calls = Arc::new(AtomicUsize::new(0));
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let runtime = runtime_storage
        .runtime(Arc::clone(&calls))
        .queue::<QueueA>()
        .queue::<QueueB>()
        .worker::<ConnectionWorker>()
        .idle_poll_interval(Duration::from_millis(10))
        .shutdown_on(async move {
            let _ = shutdown_rx.await;
            Ok(())
        });
    let runner = tokio::spawn(runtime.run());

    // Wait until QueueA's start HMSET is stalled in the proxy.
    tokio::time::timeout(Duration::from_secs(3), proxy.wait_until_paused()).await?;

    // Now enqueue a job on QueueB: it must start, run, and durably acknowledge
    // while QueueA's connection is still stalled!
    let other_id = observer.enqueue(QueueB, ConnectionJob).await?.into_id();
    tokio::time::timeout(Duration::from_secs(3), async {
        while observer.get_job(&other_id).await.unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Unstall QueueA and shut down cleanly.
    proxy.resume();
    tokio::time::timeout(Duration::from_secs(3), async {
        while observer.get_job(&stalled_id).await.unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let _ = shutdown_tx.send(());
    let stats = tokio::time::timeout(Duration::from_secs(3), runner).await???;
    assert_eq!(stats.processed, 2);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    Ok(())
}

#[tokio::test]
async fn singleton_registered_batch_worker_bypasses_individual_write_batcher() -> TestResult {
    #[derive(Serialize, Deserialize)]
    struct SingletonBatchJob;
    impl Job for SingletonBatchJob {}

    struct SingletonBatchWorker(Arc<AtomicUsize>);
    impl FromContext<Arc<AtomicUsize>> for SingletonBatchWorker {
        fn from_context(ctx: &Ctx<Arc<AtomicUsize>>) -> Self {
            Self(Arc::clone(ctx))
        }
    }
    impl Worker for SingletonBatchWorker {
        type Job = SingletonBatchJob;
        type Error = std::io::Error;

        fn batch_config() -> Option<WorkerBatchConfig> {
            Some(WorkerBatchConfig::new(2, Duration::from_millis(20)))
        }

        async fn process_batch(
            &self,
            jobs: Vec<BatchItem<SingletonBatchJob>>,
        ) -> Result<(), Self::Error> {
            self.0.fetch_add(jobs.len(), Ordering::SeqCst);
            Ok(())
        }
    }

    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let observer = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(crate::test_helper::redis_pool().await?)?;
    // Pause recycle PING once so the individual worker stays stuck DURING
    // checkout with an open cohort on shared_singleton!
    let proxy = RedisProxy::pause_once(vec!["PING".into()]).await?;
    let storage = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(proxy.pool.clone())?;

    let single = JobEnvelope::new("shared_singleton".into(), ConnectionJob)?;
    let batch = JobEnvelope::new("shared_singleton".into(), SingletonBatchJob)?;
    for job in [&single, &batch] {
        observer.internal.enqueue(job.clone()).await?;
    }
    // Claim single on a fresh proxy connection (no recycle PING yet), so
    // single's start checkout hits recycle PING and pauses with an open cohort.
    assert_eq!(
        storage.internal.dequeue(&single.queue).await?,
        Some(single.id.clone())
    );

    let mut controls = QueueControlsMap::new();
    let control = controls.get_or_create("shared_singleton".into(), QueueRuntimeConfig::new(4));
    let single_permit = control.acquire().await;
    let batch_permit = control.acquire().await;
    let batcher = Arc::clone(single_permit.write_batcher());

    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = Arc::new(Runtime::new(
        storage.clone(),
        Config::new()
            .register_worker::<ConnectionWorker>()
            .register_worker::<SingletonBatchWorker>(),
        RuntimeSettings::new(),
    ));
    let (tx, _rx) = mpsc::channel(4);

    // Individual worker opens a start cohort on shared_singleton and pauses in checkout.
    spawn_queue_task(
        Arc::clone(&runtime),
        "single on shared queue",
        process_pending_job(
            Arc::clone(&runtime),
            Ctx::new(Arc::clone(&calls)),
            tx.clone(),
            PendingJob {
                envelope: single.clone(),
                permit: single_permit,
            },
            true,
        ),
    );
    tokio::time::timeout(Duration::from_secs(3), proxy.wait_until_paused()).await?;
    assert_eq!(batcher.open_start_len(), 1);

    // Claim and run a 1-item registered batch on the SAME QueueControl WHILE
    // the individual worker's start cohort is open in checkout: it must NOT
    // join the open cohort and must finish completely!
    assert_eq!(
        storage.internal.dequeue(&batch.queue).await?,
        Some(batch.id.clone())
    );
    let mut singleton_batch = vec![PendingJob {
        envelope: batch.clone(),
        permit: batch_permit,
    }];
    spawn_batch(
        Arc::clone(&runtime),
        Ctx::new(Arc::clone(&calls)),
        tx,
        &mut singleton_batch,
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        while observer.get_job(&batch.id).await.unwrap().is_some() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await?;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(batcher.open_start_len(), 1);

    proxy.resume();
    runtime.tasks.close();
    tokio::time::timeout(Duration::from_secs(3), runtime.tasks.wait()).await?;
    assert!(runtime.take_shutdown_error().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(observer.jobs_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn launcher_force_shutdown_timeout_stops_batched_single_workers_without_handoff() -> TestResult
{
    #[derive(Serialize)]
    struct ForceQueue;
    impl crate::Queue for ForceQueue {
        fn to_config() -> crate::QueueConfig {
            crate::QueueConfig::as_static("force_shutdown").concurrency(4)
        }
    }

    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let observer = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(crate::test_helper::redis_pool().await?)?;
    let count = 4;
    let mut ids = Vec::new();
    for _ in 0..count {
        ids.push(observer.enqueue(ForceQueue, ConnectionJob).await?.into_id());
    }

    // Pause the first HMSET inside its tracked cohort flush task so shutdown
    // must force-cancel the coordinator's JoinSet and tracked flush task.
    let proxy = RedisProxy::pause_once(vec!["HMSET".into(), format!("{namespace}:jobs")]).await?;
    let runtime_storage = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(proxy.pool.clone())?;
    let calls = Arc::new(AtomicUsize::new(0));
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let runtime = runtime_storage
        .runtime(Arc::clone(&calls))
        .high_throughput()
        .queue::<ForceQueue>()
        .worker::<ConnectionWorker>()
        .shutdown_timeout(Duration::from_millis(150))
        .shutdown_on(async move {
            let _ = shutdown_rx.await;
            Ok(())
        });

    let runner = tokio::spawn(runtime.run());
    // Wait deterministically until the first HMSET is paused inside the tracked flush task.
    tokio::time::timeout(Duration::from_secs(3), proxy.wait_until_paused()).await?;

    let shutdown_started = tokio::time::Instant::now();
    let _ = shutdown_tx.send(());
    let result = tokio::time::timeout(Duration::from_secs(2), runner).await??;
    let elapsed = shutdown_started.elapsed();
    proxy.resume();

    assert!(
        matches!(result, Err(OxanaError::ShutdownTimeout)),
        "expected ShutdownTimeout, got {result:?}"
    );
    assert!(
        elapsed >= Duration::from_millis(140) && elapsed < Duration::from_secs(1),
        "shutdown should respect the 150ms deadline without hanging, took {elapsed:?}"
    );
    // At least the paused job's claim remains intact for resurrection, and no
    // task leaked (`launcher::run` asserts `tasks.is_empty()` and `Arc::strong_count == 1`).
    assert!(!processing_claims(&observer).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn batched_single_workers_graceful_shutdown_drains_while_waiting_for_connection() -> TestResult
{
    let proxy = ConnectionProxy::new().await?;
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(proxy.pool.clone())?;
    let count = 4;
    let (pending, controls) = claimed_jobs(&storage, count).await?;
    proxy.pause();
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = start_single_jobs(storage.clone(), &calls, pending);

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!runtime.cancel_token.is_cancelled());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(controls.busy_count(), count);
    runtime.cancel_token.cancel();
    proxy.paused.store(false, Ordering::SeqCst);

    tokio::time::timeout(Duration::from_secs(3), runtime.tasks.wait()).await?;
    assert!(runtime.take_shutdown_error().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), count);
    assert_eq!(controls.busy_count(), 0);
    assert!(processing_claims(&storage).await?.is_empty());
    assert_eq!(storage.jobs_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn batched_single_workers_force_cancel_drops_retry_and_retains_claims() -> TestResult {
    let proxy = ConnectionProxy::new().await?;
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(proxy.pool.clone())?;
    let count = 4;
    let (pending, controls) = claimed_jobs(&storage, count).await?;
    proxy.pause();
    let calls = Arc::new(AtomicUsize::new(0));
    let runtime = start_single_jobs(storage.clone(), &calls, pending);

    tokio::time::sleep(Duration::from_millis(300)).await;
    runtime.force_cancel_token.cancel();
    tokio::time::timeout(Duration::from_secs(1), runtime.tasks.wait()).await?;
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(controls.busy_count(), 0);
    proxy.paused.store(false, Ordering::SeqCst);
    assert_eq!(processing_claims(&storage).await?.len(), count);
    assert_eq!(storage.jobs_count().await?, count);
    Ok(())
}
