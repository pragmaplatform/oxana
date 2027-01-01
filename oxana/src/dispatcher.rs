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

#[derive(Debug)]
enum Pop {
    Jobs(Vec<(JobId, Option<crate::JobEnvelope>)>),
    Wait(Duration),
}

pub async fn run<DT>(
    config: Arc<Runtime<DT>>,
    queue_config: QueueConfig,
    queue_key: String,
    job_tx: mpsc::Sender<WorkerJob>,
    queue_control: Arc<QueueControl>,
) -> Result<(), OxanaError>
where
    DT: 'static,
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
                config.settings.idle_poll_interval,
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
        let pop = config
            .storage
            .internal
            .track_redis_result(result, config.settings.redis_failure_tolerance)?
            .unwrap_or(Pop::Wait(config.settings.redis_error_backoff));
        let jobs = match pop {
            Pop::Jobs(jobs) => jobs,
            Pop::Wait(delay) => {
                // Sleeps must not keep an otherwise idle child alive. Never
                // race retirement against an outstanding Redis claim.
                drop(permits);
                limit = 1;
                tokio::select! {
                    _ = config.cancel_token.cancelled() => break,
                    _ = queue_control.retired.cancelled() => break,
                    _ = sleep(delay) => continue,
                }
            }
        };
        // Grow only on a full fetch. Sparse queues should not issue a large
        // pipeline of empty LMOVEs after every isolated job.
        limit = if jobs.len() == permits.len() {
            (limit * 2).min(config.settings.prefetch_limit)
        } else {
            1
        };
        for ((job_id, envelope), mut permit) in jobs.into_iter().zip(permits) {
            permit.claimed = true;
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
        _ = queue_control.retired.cancelled() => None,
        permit = queue_control.acquire() => Some(permit),
    }
}

async fn pop_queue_messages(
    storage: &StorageInternal,
    queue_config: &QueueConfig,
    queue_key: &str,
    idle_poll_interval: Duration,
    throttled_queue_fallback_wait: Duration,
    limit: usize,
) -> Result<Pop, PopError> {
    if let Some(throttle) = &queue_config.throttle {
        return pop_queue_message_w_throttle(
            storage,
            queue_key,
            throttle,
            throttled_queue_fallback_wait,
        )
        .await;
    }
    if limit > 1 {
        let mut redis = storage.connection().await.map_err(PopError::BeforeClaim)?;
        return storage
            .dequeue_many_w_conn(&mut redis, queue_key, limit)
            .await
            .map(Pop::Jobs)
            .map_err(PopError::Claim);
    }
    Ok(match claim_job(storage, queue_key).await? {
        Some(id) => Pop::Jobs(vec![(id, None)]),
        None => Pop::Wait(idle_poll_interval),
    })
}

async fn pop_queue_message_w_throttle(
    storage: &StorageInternal,
    queue_key: &str,
    throttle: &QueueThrottle,
    fallback_wait: Duration,
) -> Result<Pop, PopError> {
    let pool = storage.pool();
    let throttler = Throttler::new(pool, queue_key, throttle.limit, throttle.window_ms());

    let mut state = throttler.state().await.map_err(PopError::BeforeClaim)?;

    if state.is_allowed
        && let Some(job_id) = claim_job(storage, queue_key).await?
    {
        let job = storage
            .get_claimed_job(&job_id)
            .await
            .map_err(PopError::Claim)?;
        // Let the coordinator acknowledge expiry without spending a throttle slot.
        if job.as_ref().is_some_and(|job| job.meta.expired()) {
            return Ok(Pop::Jobs(vec![(job_id, None)]));
        }
        let cost = job.as_ref().and_then(|job| job.meta.throttle_cost);
        let created_at = job.map_or(0, |job| job.meta.created_at);
        // A peer may have reserved capacity since preflight.
        state = throttler
            .reserve(cost, Some((storage, queue_key, &job_id, created_at)))
            .await
            .map_err(PopError::Claim)?;
        if state.is_allowed {
            return Ok(Pop::Jobs(vec![(job_id, None)]));
        }
        tracing::trace!(
            queue_key,
            requests = state.requests,
            "Skipped throttled job"
        );
    }

    let wait = state
        .throttled_for
        .and_then(|ms| u64::try_from(ms).ok())
        .map_or(fallback_wait, Duration::from_millis);
    Ok(Pop::Wait(wait))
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

    use super::{Pop, acquire_while_running, run};
    use crate::config::{Config, RuntimeSettings};
    use crate::runtime::Runtime;
    use crate::semaphores_map::QueueControlsMap;
    use crate::test_helper::random_string;
    use crate::worker_event::WorkerJob;
    use crate::{QueueConfig, QueueRuntimeConfig, Storage, StorageBuilderTimeouts};

    #[tokio::test]
    async fn denied_job_survives_cleanup_when_reclaimed_after_preflight() -> TestResult {
        use crate::test_helper::{redis_pool, redis_proxy::RedisProxy};
        #[derive(serde::Serialize)]
        struct Job;
        impl crate::Job for Job {}

        let queue = random_string();
        let storage = super::StorageInternal::new(redis_pool().await?, Some(random_string()));
        let mut job = crate::JobEnvelope::new(queue.clone(), Job)?;
        job.meta.created_at = 1;
        job.meta.scheduled_at = 1;
        storage.enqueue(job.clone()).await?;
        let proxy = RedisProxy::pause_once(vec!["LMOVE".into()]).await?;
        let other =
            super::StorageInternal::new(proxy.pool.clone(), Some(storage.namespace().into()));
        let throttle = super::QueueThrottle {
            limit: 1,
            window: Duration::from_secs(60),
        };
        let pop =
            super::pop_queue_message_w_throttle(&other, &queue, &throttle, Duration::from_secs(1));
        tokio::pin!(pop);
        tokio::select! {
            result = &mut pop => panic!("unexpected early result {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(5), proxy.wait_until_paused()) => result?,
        }
        // Freeze cleanup's view of processing lists before the job changes hands.
        let scan = RedisProxy::pause_once(vec!["SCAN".into()]).await?;
        let cleaner =
            super::StorageInternal::new(scan.pool.clone(), Some(storage.namespace().into()));
        let cleanup = tokio::spawn(async move { cleaner.cleanup().await });
        tokio::time::timeout(Duration::from_secs(5), scan.wait_until_paused()).await?;

        let peer = super::Throttler::new(storage.pool(), &queue, 1, 60000);
        assert!(peer.consume(None).await?.is_allowed);
        proxy.resume();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), pop)
                .await?
                .unwrap(),
            Pop::Wait(_)
        ));
        assert_eq!(storage.dequeue(&queue).await?, Some(job.id.clone()));
        scan.resume();
        assert_eq!(cleanup.await??, 0);
        assert!(storage.get_job(&job.id).await?.is_some());
        assert_eq!(peer.state().await?.requests, 1);
        Ok(())
    }

    #[tokio::test]
    async fn expired_claim_leaves_throttle_capacity_for_the_next_job() -> TestResult {
        #[derive(serde::Serialize)]
        struct Job;
        impl crate::Job for Job {}

        let queue = random_string();
        let storage = super::StorageInternal::new(
            crate::test_helper::redis_pool().await?,
            Some(random_string()),
        );
        let mut expired = crate::JobEnvelope::new(queue.clone(), Job)?;
        expired.meta.deadline_at = Some(expired.meta.created_at);
        let live = crate::JobEnvelope::new(queue.clone(), Job)?;
        storage.enqueue(expired.clone()).await?;
        storage.enqueue(live.clone()).await?;
        let throttle = super::QueueThrottle {
            limit: 1,
            window: Duration::from_secs(60),
        };
        let pop = async || {
            let Pop::Jobs(jobs) =
                super::pop_queue_message_w_throttle(&storage, &queue, &throttle, Duration::ZERO)
                    .await
                    .unwrap()
            else {
                panic!("expected a claim without waiting for throttle capacity");
            };
            jobs.into_iter().map(|(id, _)| id).collect::<Vec<_>>()
        };
        assert_eq!(pop().await, [expired.id.clone()]);
        assert_eq!(storage.finish_expired(&[&expired]).await?, 1);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), pop()).await?,
            [live.id]
        );
        Ok(())
    }

    #[tokio::test]
    async fn missing_payload_releases_claim_without_charging_throttle() -> TestResult {
        use deadpool_redis::redis::AsyncCommands;

        let queue = random_string();
        let storage = super::StorageInternal::new(
            crate::test_helper::redis_pool().await?,
            Some(random_string()),
        );
        let (processing, ready, ..) = storage.throttle_return_keys(&queue);
        let mut redis = storage.connection().await?;
        let _: () = redis.lpush(&ready, "missing").await?;
        let throttle = super::QueueThrottle {
            limit: 1,
            window: Duration::from_secs(60),
        };
        let job = super::pop_queue_message_w_throttle(&storage, &queue, &throttle, Duration::ZERO)
            .await
            .unwrap();
        assert!(matches!(job, Pop::Wait(_)));
        assert_eq!(redis.llen::<_, usize>(processing).await?, 0);
        assert_eq!(redis.llen::<_, usize>(ready).await?, 0);
        let peer = super::Throttler::new(storage.pool(), &queue, 1, 60000);
        assert!(peer.consume(None).await?.is_allowed);
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_dispatcher_does_not_acquire_available_capacity() {
        let cancel_token = tokio_util::sync::CancellationToken::new();
        cancel_token.cancel();
        let mut queue_controls = QueueControlsMap::new();
        let queue_control =
            queue_controls.get_or_create("queue".to_string(), QueueRuntimeConfig::new(1));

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
        settings.redis_error_backoff = Duration::from_millis(10);
        let runtime = Arc::new(Runtime::new(storage.clone(), Config::<()>::new(), settings));
        let mut controls = QueueControlsMap::new();
        let control = controls.get_or_create(queue.clone(), QueueRuntimeConfig::new(1));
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
        assert_eq!(controls.busy_count(), 0);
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
            let mut controls = QueueControlsMap::new();
            let control = controls.get_or_create(queue.clone(), QueueRuntimeConfig::new(4));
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
            assert_eq!(controls.busy_count(), 4);
            runtime.cancel_token.cancel();
            task.await??;
            drop(held);
            assert_eq!(controls.busy_count(), 0);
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
    async fn idle_dispatcher_does_not_hold_pool_connection() -> TestResult {
        dotenvy::from_filename(".env.test").ok();
        let redis_url = std::env::var("REDIS_URL")?;
        let queue = random_string();
        let storage = Storage::builder()
            .namespace(random_string())
            .max_pool_size(1)
            .timeouts(StorageBuilderTimeouts::new(Duration::from_millis(50)))
            .build_from_redis_url(redis_url)?;
        let runtime = Arc::new(Runtime::new(
            storage.clone(),
            Config::<()>::new(),
            RuntimeSettings::new(),
        ));
        let (job_tx, _job_rx) = mpsc::channel::<WorkerJob>(1);
        let mut queue_controls = QueueControlsMap::new();
        let queue_control = queue_controls.get_or_create(queue.clone(), QueueRuntimeConfig::new(1));

        let handle = tokio::spawn(run(
            Arc::clone(&runtime),
            QueueConfig::as_static(&queue),
            queue.clone(),
            job_tx,
            queue_control,
        ));

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(storage.internal.enqueued_count(&queue).await?, 0);

        runtime.cancel_token.cancel();
        tokio::time::timeout(Duration::from_secs(2), handle).await???;

        Ok(())
    }
}
