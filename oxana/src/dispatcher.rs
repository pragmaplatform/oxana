use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use crate::JobId;
use crate::error::OxanaError;
use crate::queue::{QueueConfig, QueueThrottle};
use crate::runtime::Runtime;
use crate::semaphores_map::{QueueControl, QueuePermit};
use crate::storage_internal::StorageInternal;
use crate::throttler::Throttler;
use crate::worker_event::WorkerJob;

#[derive(Debug)]
enum PopError {
    BeforeClaim(OxanaError),
    // A claim is known to exist, or LMOVE may have committed before failing.
    Claim(OxanaError),
}

pub async fn run<DT>(
    config: Arc<Runtime<DT>>,
    queue_config: QueueConfig,
    queue_key: String,
    job_tx: mpsc::Sender<WorkerJob>,
    queue_control: Arc<QueueControl>,
) -> Result<(), OxanaError>
where
    DT: Send + Sync + Clone + 'static,
{
    let mut limit = 1;
    loop {
        let Some(permit) = acquire_while_running(&config.cancel_token, &queue_control).await else {
            tracing::debug!("Stopping dispatcher for queue {}", queue_key);
            break;
        };
        // Probe idle queues with one LMOVE. Never wait to fill a batch or
        // bypass a paused queue, a reduced concurrency limit or a throttle.
        let mut permits = vec![permit];
        if queue_config.throttle.is_none() {
            while permits.len() < limit {
                let Some(extra) = queue_control.try_acquire() else {
                    break;
                };
                permits.push(extra);
            }
        }
        let result = tokio::select! {
            _ = config.cancel_token.cancelled() => break,
            result = pop_queue_messages(
                &config.storage.internal,
                &queue_config,
                &queue_key,
                config.settings.throttled_queue_fallback_wait,
                permits.len(),
            ) => result,
        };
        let result = match result {
            Ok(jobs) => Ok(jobs),
            Err(PopError::BeforeClaim(error)) => Err(error),
            // Stop heartbeating so all ambiguous claims can be recovered.
            Err(PopError::Claim(error)) => return Err(error),
        };
        let Some(jobs) = config
            .storage
            .internal
            .track_redis_result(result, config.settings.redis_failure_tolerance)?
        else {
            drop(permits);
            sleep(config.settings.dispatcher_idle_sleep).await;
            continue;
        };
        // Grow only on a full fetch. Sparse queues should not issue a large
        // pipeline of empty LMOVEs after every isolated job.
        limit = if jobs.len() == permits.len() {
            (limit * 2).min(config.settings.prefetch_limit)
        } else {
            1
        };
        if jobs.is_empty() && permits.len() == 1 && queue_config.throttle.is_none() {
            drop(permits);
            let delay = config.settings.dequeue_timeout;
            let wait = async {
                if let Some(client) = &config.storage.tracking_client {
                    let key = config.storage.internal.namespace_queue(&queue_key);
                    config.idle.wait(client, key, delay).await;
                } else {
                    sleep(delay).await;
                }
            };
            tokio::select! {
                _ = config.cancel_token.cancelled() => break,
                () = wait => continue,
            }
        }
        for ((job_id, envelope), permit) in jobs.into_iter().zip(permits) {
            let job = WorkerJob {
                job_id,
                envelope,
                permit,
            };
            tokio::select! {
                _ = config.cancel_token.cancelled() => return Ok(()),
                result = job_tx.send(job) => {
                    if result.is_err() && !config.cancel_token.is_cancelled() {
                        return Err(OxanaError::GenericError("Job receiver closed unexpectedly".to_string()));
                    }
                }
            }
        }
    }

    Ok(())
}

async fn acquire_while_running(
    cancel_token: &CancellationToken,
    queue_control: &Arc<QueueControl>,
) -> Option<QueuePermit> {
    tokio::select! {
        biased;
        _ = cancel_token.cancelled() => None,
        permit = queue_control.acquire() => Some(permit),
    }
}

async fn pop_queue_messages(
    storage: &StorageInternal,
    queue_config: &QueueConfig,
    queue_key: &str,
    throttled_queue_fallback_wait: Duration,
    limit: usize,
) -> Result<Vec<(JobId, Option<crate::JobEnvelope>)>, PopError> {
    if let Some(throttle) = &queue_config.throttle {
        let id = pop_queue_message_w_throttle(
            storage,
            queue_key,
            throttle,
            throttled_queue_fallback_wait,
        )
        .await?;
        return Ok(id.into_iter().map(|id| (id, None)).collect());
    }
    if limit > 1 {
        let mut redis = storage.connection().await.map_err(PopError::BeforeClaim)?;
        return storage
            .dequeue_many_w_conn(&mut redis, queue_key, limit)
            .await
            .map_err(PopError::Claim);
    }
    let job_id = claim_job(storage, queue_key).await?;
    Ok(job_id.into_iter().map(|id| (id, None)).collect())
}

async fn pop_queue_message_w_throttle(
    storage: &StorageInternal,
    queue_key: &str,
    throttle: &QueueThrottle,
    fallback_wait: Duration,
) -> Result<Option<JobId>, PopError> {
    let pool = storage.pool();
    let throttler = Throttler::new(pool, queue_key, throttle.limit, throttle.window_ms);

    let state = throttler.state().await.map_err(PopError::BeforeClaim)?;

    if state.is_allowed
        && let Some(job_id) = claim_job(storage, queue_key).await?
    {
        let cost = storage
            .get_claimed_job(&job_id)
            .await
            .map_err(PopError::Claim)?
            .and_then(|envelope| envelope.meta.throttle_cost);
        throttler.consume(cost).await.map_err(PopError::Claim)?;
        return Ok(Some(job_id));
    }

    let wait = state
        .throttled_for
        .and_then(|millis| u64::try_from(millis).ok())
        .map_or(fallback_wait, Duration::from_millis);
    sleep(wait).await;
    Ok(None)
}

async fn claim_job(storage: &StorageInternal, queue_key: &str) -> Result<Option<JobId>, PopError> {
    let mut redis = storage.connection().await.map_err(PopError::BeforeClaim)?;
    storage
        .dequeue_w_conn(&mut redis, queue_key)
        .await
        .map_err(PopError::Claim)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use testresult::TestResult;
    use tokio::sync::mpsc;

    use super::{acquire_while_running, run};
    use crate::config::{Config, RuntimeSettings};
    use crate::runtime::Runtime;
    use crate::semaphores_map::QueueControlsMap;
    use crate::test_helper::random_string;
    use crate::{QueueConfig, QueueRuntimeConfig, Storage, StorageBuilderTimeouts};

    #[tokio::test]
    async fn cancelled_dispatcher_does_not_acquire_available_capacity() {
        let cancel_token = tokio_util::sync::CancellationToken::new();
        cancel_token.cancel();
        let queue_controls = QueueControlsMap::new();
        let queue_control = queue_controls
            .get_or_create("queue".to_string(), QueueRuntimeConfig::new(1))
            .await;

        let permit = acquire_while_running(&cancel_token, &queue_control).await;

        assert!(permit.is_none());
    }

    #[tokio::test]
    async fn dispatcher_retries_connection_failure_before_claiming() -> TestResult {
        #[derive(serde::Serialize)]
        struct TestJob;
        impl crate::Job for TestJob {}

        dotenvy::from_filename(".env.test").ok();
        let queue = random_string();
        let storage = Storage::builder()
            .namespace(random_string())
            .max_pool_size(1)
            .timeouts(StorageBuilderTimeouts {
                wait: Some(Duration::from_millis(20)),
                ..Default::default()
            })
            .build_from_redis_url(std::env::var("REDIS_URL")?)?;
        let envelope = crate::JobEnvelope::new(queue.clone(), TestJob)?;
        storage.internal.enqueue(envelope.clone()).await?;
        let mut settings = RuntimeSettings::new();
        settings.dispatcher_idle_sleep = Duration::from_millis(10);
        let runtime = Arc::new(Runtime::new(storage.clone(), Config::<()>::new(), settings));
        let controls = QueueControlsMap::new();
        let control = controls
            .get_or_create(queue.clone(), QueueRuntimeConfig::new(1))
            .await;
        let (job_tx, mut job_rx) = mpsc::channel(1);
        let held_connection = storage.internal.connection().await?;
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(run(
            Arc::clone(&runtime),
            QueueConfig::as_static(&queue),
            queue,
            job_tx,
            control,
        ));

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            tasks.try_join_next().is_none(),
            "a pool timeout must be tolerated before claiming"
        );
        assert!(job_rx.try_recv().is_err());
        drop(held_connection);
        let job = tokio::time::timeout(Duration::from_secs(2), job_rx.recv())
            .await?
            .unwrap();
        assert_eq!(job.job_id, envelope.id);
        runtime.cancel_token.cancel();
        drop(job);
        tokio::time::timeout(Duration::from_secs(2), tasks.join_next())
            .await?
            .unwrap()??;
        assert_eq!(controls.busy_count().await, 0);
        Ok(())
    }

    #[tokio::test]
    async fn busy_dispatcher_respects_capacity_and_preserves_fifo() -> TestResult {
        use crate::test_helper::{redis_pool, redis_proxy::RedisProxy};
        #[derive(serde::Serialize)]
        struct TestJob;
        impl crate::Job for TestJob {}

        for (limit, read_failure) in [(1, false), (32, false), (32, true)] {
            dotenvy::from_filename(".env.test").ok();
            let namespace = random_string();
            let proxy = if read_failure {
                Some(
                    RedisProxy::reject_once(vec!["HMGET".into(), format!("{namespace}:jobs")])
                        .await?,
                )
            } else {
                None
            };
            let pool = match &proxy {
                Some(proxy) => proxy.pool.clone(),
                None => redis_pool().await?,
            };
            let storage = Storage::builder()
                .namespace(namespace)
                .build_from_pool(pool)?;
            let queue = random_string();
            let mut ids = Vec::new();
            for _ in 0..5 {
                let envelope = crate::JobEnvelope::new(queue.clone(), TestJob)?;
                ids.push(envelope.id.clone());
                storage.internal.enqueue(envelope).await?;
            }
            let mut settings = RuntimeSettings::new();
            settings.prefetch_limit = limit;
            let runtime = Arc::new(Runtime::new(storage.clone(), Config::<()>::new(), settings));
            let controls = QueueControlsMap::new();
            let control = controls
                .get_or_create(queue.clone(), QueueRuntimeConfig::new(4))
                .await;
            let (tx, mut rx) = mpsc::channel(8);
            let task = tokio::spawn(run(
                Arc::clone(&runtime),
                QueueConfig::as_static(&queue),
                queue.clone(),
                tx,
                control,
            ));
            let mut held = Vec::new();
            for (i, id) in ids.iter().take(4).enumerate() {
                let job = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                    .await?
                    .unwrap();
                assert_eq!(&job.job_id, id);
                // With prefetch enabled a full first claim triggers a two-job pipeline.
                if limit == 1 {
                    assert!(job.envelope.is_none());
                } else if (1..=2).contains(&i) {
                    if let Some(proxy) = &proxy {
                        assert!(job.envelope.is_none());
                        assert!(proxy.injected());
                    } else {
                        assert_eq!(&job.envelope.as_ref().unwrap().id, id);
                    }
                }
                held.push(job);
            }
            assert_eq!(storage.internal.enqueued_count(&queue).await?, 1);
            assert_eq!(controls.busy_count().await, 4);
            runtime.cancel_token.cancel();
            task.await??;
            drop(held);
            assert_eq!(controls.busy_count().await, 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn lost_pipeline_reply_is_a_claim_error_and_is_not_replayed() -> TestResult {
        use crate::test_helper::redis_proxy::RedisProxy;
        #[derive(serde::Serialize)]
        struct TestJob;
        impl crate::Job for TestJob {}

        dotenvy::from_filename(".env.test").ok();
        let proxy = RedisProxy::start(vec!["LMOVE".into()], true).await?;
        let storage = Storage::builder()
            .namespace(random_string())
            .build_from_pool(proxy.pool.clone())?;
        let queue = random_string();
        let mut expected = Vec::new();
        for _ in 0..4 {
            let envelope = crate::JobEnvelope::new(queue.clone(), TestJob)?;
            expected.push(envelope.id.clone());
            storage.internal.enqueue(envelope).await?;
        }

        // The proxy disconnects after Redis commits the first move.
        let result = super::pop_queue_messages(
            &storage.internal,
            &QueueConfig::as_static(&queue),
            &queue,
            Duration::from_millis(10),
            3,
        )
        .await;
        assert!(matches!(result, Err(super::PopError::Claim(_))));
        assert_eq!(proxy.claim_count(), 1);
        assert_eq!(proxy.matching_request_count(), 1);
        assert_eq!(storage.internal.enqueued_count(&queue).await?, 3);

        let replacement = storage.internal.for_new_process();
        replacement.resurrect(Duration::from_secs(5)).await?;
        let mut recovered = Vec::new();
        while let Some(id) = replacement.dequeue(&queue).await? {
            recovered.push(id);
        }
        recovered.sort();
        expected.sort();
        assert_eq!(recovered, expected);
        Ok(())
    }

    #[tokio::test]
    async fn idle_dispatchers_share_one_listener_and_leave_the_pool_free() -> TestResult {
        use deadpool_redis::redis::AsyncCommands;
        use tokio::time::timeout;

        dotenvy::from_filename(".env.test").ok();
        let storage = Storage::builder()
            .namespace(random_string())
            .max_pool_size(1)
            .timeouts(StorageBuilderTimeouts::new(Duration::from_millis(500)))
            .build_from_env()?;
        let runtime = Arc::new(Runtime::new(
            storage.clone(),
            Config::<()>::new(),
            RuntimeSettings::new(),
        ));
        let (tx, mut rx) = mpsc::channel(16);
        let controls = QueueControlsMap::new();
        let mut tasks = tokio::task::JoinSet::new();
        let mut queues = Vec::new();
        for _ in 0..16 {
            let queue = random_string();
            let control = controls
                .get_or_create(queue.clone(), QueueRuntimeConfig::new(1))
                .await;
            tasks.spawn(run(
                Arc::clone(&runtime),
                QueueConfig::as_static(&queue),
                queue.clone(),
                tx.clone(),
                Arc::clone(&control),
            ));
            queues.push((storage.internal.namespace_queue(&queue), control));
        }
        let wait = Duration::from_secs(2);
        timeout(wait, async {
            while runtime.idle.watched_queues().await != queues.len() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await?;
        assert_eq!(controls.busy_count().await, 0);

        // A producer can borrow the only pool slot, and needs no wake command.
        // Pausing an already idle dispatcher must prevent the next claim.
        let [(paused, control), (active, _), (later, _), ..] = queues.as_slice() else {
            panic!("expected at least three queues");
        };
        control.apply_config(QueueRuntimeConfig {
            state: crate::QueueState::Paused,
            concurrency: Some(1),
        });
        let mut producer = storage.internal.connection().await?;
        let _: usize = producer.lpush(paused, "paused").await?;
        let _: usize = producer.lpush(active, "active").await?;
        drop(producer);
        let job = timeout(wait, rx.recv()).await?.unwrap();
        assert_eq!(job.job_id, "active");
        drop(job);
        control.apply_config(QueueRuntimeConfig::new(1));
        assert_eq!(timeout(wait, rx.recv()).await?.unwrap().job_id, "paused");

        runtime.cancel_token.cancel();
        timeout(wait, async {
            while let Some(result) = tasks.join_next().await {
                result??;
            }
            TestResult::Ok(())
        })
        .await??;
        assert_eq!(controls.busy_count().await, 0);
        let mut producer = storage.internal.connection().await?;
        let _: usize = producer.lpush(later, "later").await?;
        assert_eq!(producer.llen::<_, usize>(later).await?, 1);
        Ok(())
    }
}
