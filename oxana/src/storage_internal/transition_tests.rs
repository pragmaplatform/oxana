use super::*;
use crate::test_helper::{random_string, redis_pool, redis_proxy::RedisProxy};
use testresult::TestResult;

#[derive(serde::Serialize)]
struct TransitionJob;
impl crate::Job for TransitionJob {}

async fn fixture() -> TestResult<(StorageInternal, JobEnvelope)> {
    let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
    let envelope = JobEnvelope::new(random_string(), TransitionJob)?;
    storage.enqueue(envelope.clone()).await?;
    Ok((storage, envelope))
}

async fn schedule(
    storage: &StorageInternal,
    envelope: &JobEnvelope,
    retry: bool,
) -> TestResult<String> {
    let key = if retry {
        &storage.keys.retry
    } else {
        &storage.keys.schedule
    };
    let mut redis = storage.connection().await?;
    let _: () = redis::pipe()
        .lrem(storage.namespace_queue(&envelope.queue), 1, &envelope.id)
        .zadd(key, &envelope.id, 1)
        .query_async(&mut redis)
        .await?;
    Ok(key.clone())
}

fn script_prefix(script: &str, storage: &StorageInternal, keys: usize) -> Vec<String> {
    vec![
        "EVALSHA".into(),
        redis::Script::new(script).get_hash().into(),
        keys.to_string(),
        storage.keys.jobs.clone(),
    ]
}

#[tokio::test]
async fn cleanup_preserves_claims_and_legacy_delayed_retries() -> TestResult {
    let (storage, mut job) = fixture().await?;
    job.meta.created_at = 1;
    job.meta.scheduled_at = 1;
    storage.update_job(&job).await?;
    storage.dequeue(&job.queue).await?;
    assert_eq!(storage.cleanup().await?, 0);
    storage
        .retry_in(&job, Duration::from_secs(86400), "retry".into())
        .await?;
    let saved = storage.get_job(&job.id).await?.unwrap();
    let due: i64 = storage
        .connection()
        .await?
        .zscore(&storage.keys.retry, &job.id)
        .await?;
    assert_eq!(saved.meta.scheduled_at, due);
    // Older workers only changed the sorted set score.
    storage.update_job(&job).await?;
    assert_eq!(storage.cleanup().await?, 0);
    assert!(storage.get_job(&job.id).await?.is_some());
    let before = chrono::Utc::now().timestamp_micros();
    assert_eq!(storage.retry_all_now().await?, 1);
    let promoted = storage.get_job(&job.id).await?.unwrap();
    assert!((before..=chrono::Utc::now().timestamp_micros()).contains(&promoted.meta.scheduled_at));
    assert_eq!(storage.cleanup().await?, 0);
    Ok(())
}

#[tokio::test]
async fn cleanup_rechecks_expired_entry_before_deletion() -> TestResult {
    let (storage, job) = fixture().await?;
    let mut expired = job.clone();
    expired.meta.created_at = 1;
    expired.meta.scheduled_at = 1;
    storage.update_job(&expired).await?;
    let proxy = RedisProxy::pause_once(vec!["HSCAN".into(), storage.keys.jobs.clone()]).await?;
    let mut other = storage.clone();
    other.pool = proxy.pool.clone();
    let cleanup = tokio::spawn(async move { other.cleanup().await });
    tokio::time::timeout(Duration::from_secs(5), proxy.wait_until_paused()).await?;
    storage.update_job(&job).await?;
    proxy.resume();
    assert_eq!(cleanup.await??, 0);
    assert!(storage.get_job(&job.id).await?.is_some());
    storage.update_job(&expired).await?;
    assert_eq!(storage.cleanup().await?, 1);
    assert_eq!(storage.enqueued_count(&job.queue).await?, 0);
    Ok(())
}

#[tokio::test]
async fn stale_worker_cannot_finish_another_process_claim() -> TestResult {
    let (storage, job) = fixture().await?;
    storage.dequeue(&job.queue).await?;
    let stale = storage.for_new_process();
    stale
        .retry_in(&job, Duration::from_secs(1), "failed".into())
        .await?;
    stale.kill(&job, "failed".into()).await?;
    stale.finish_with_success(&job).await?;
    assert_eq!(storage.retries_count().await?, 0);
    assert_eq!(storage.dead_count().await?, 0);
    assert!(storage.get_job(&job.id).await?.is_some());
    assert_eq!(storage.currently_processing_job_ids().await?, vec![job.id]);
    Ok(())
}

#[tokio::test]
async fn concurrent_checkpoints_retry_the_stale_write() -> TestResult {
    let (storage, job) = fixture().await?;
    let proxy = RedisProxy::pause_once(vec!["HGET".into(), storage.keys.jobs.clone()]).await?;
    let mut other = storage.clone();
    other.pool = proxy.pool.clone();
    let id = job.id.clone();
    let save = tokio::spawn(async move { other.update_state(&id, 2.into()).await });
    tokio::time::timeout(Duration::from_secs(5), proxy.wait_until_paused()).await?;
    storage.update_state(&job.id, 1.into()).await?;
    proxy.resume();
    save.await??;
    assert_eq!(
        storage.get_job(&job.id).await?.unwrap().meta.state,
        Some(2.into())
    );
    Ok(())
}

#[tokio::test]
async fn failure_rechecks_concurrent_checkpoints_and_deletion() -> TestResult {
    for (terminal, delete) in [(false, true), (true, true), (false, false), (true, false)] {
        let (storage, job) = fixture().await?;
        storage.dequeue(&job.queue).await?;
        let proxy = RedisProxy::pause_once(vec!["HGET".into(), storage.keys.jobs.clone()]).await?;
        let mut other = storage.clone();
        other.pool = proxy.pool.clone();
        let claimed = job.clone();
        let failure = tokio::spawn(async move {
            if terminal {
                other.kill(&claimed, "failed".into()).await
            } else {
                other
                    .retry_in(&claimed, Duration::from_secs(1), "failed".into())
                    .await
                    .map(|_| ())
            }
        });
        tokio::time::timeout(Duration::from_secs(5), proxy.wait_until_paused()).await?;
        let state = serde_json::json!(42);
        if delete {
            storage.for_new_process().delete_job(&job.id).await?;
        } else {
            storage.update_state(&job.id, state.clone()).await?;
        }
        proxy.resume();
        tokio::time::timeout(Duration::from_secs(5), failure).await???;
        assert!(storage.currently_processing_job_ids().await?.is_empty());
        if delete {
            assert_eq!(storage.retries_count().await?, 0);
            assert_eq!(storage.dead_count().await?, 0);
            assert!(storage.get_job(&job.id).await?.is_none());
            continue;
        }
        if terminal {
            assert_eq!(storage.revive_all_dead().await?, 1);
        } else {
            assert_eq!(storage.retries_count().await?, 1);
        }
        assert_eq!(
            storage.get_job(&job.id).await?.unwrap().meta.state,
            Some(state)
        );
    }
    Ok(())
}

#[tokio::test]
async fn cleanup_removes_orphans_but_keeps_another_workers_claim() -> TestResult {
    let (storage, mut job) = fixture().await?;
    job.meta.created_at = 1;
    job.meta.scheduled_at = 1;
    storage.update_job(&job).await?;
    storage.dequeue(&job.queue).await?;
    let mut redis = storage.connection().await?;
    let _: () = redis
        .hset(&storage.keys.jobs, "orphan", serde_json::to_string(&job)?)
        .await?;
    let _: () = redis.hset(&storage.keys.jobs, "broken", "{").await?;
    assert_eq!(storage.for_new_process().cleanup().await?, 2);
    assert_eq!(storage.jobs_count().await?, 1);
    assert!(storage.get_job(&job.id).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn cleanup_keeps_a_job_recovered_and_reclaimed_during_the_scan() -> TestResult {
    let (storage, mut job) = fixture().await?;
    job.meta.created_at = 1;
    job.meta.scheduled_at = 1;
    storage.update_job(&job).await?;
    storage.dequeue(&job.queue).await?;
    let proxy = RedisProxy::pause_once(vec!["SCAN".into()]).await?;
    let mut other = storage.for_new_process();
    other.pool = proxy.pool.clone();
    let cleanup = tokio::spawn(async move { other.cleanup().await });
    tokio::time::timeout(Duration::from_secs(5), proxy.wait_until_paused()).await?;
    let worker = storage.for_new_process();
    worker.resurrect(Duration::from_secs(5)).await?;
    assert_eq!(worker.dequeue(&job.queue).await?, Some(job.id.clone()));
    proxy.resume();
    assert_eq!(cleanup.await??, 0);
    assert!(worker.get_job(&job.id).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn cleanup_treats_namespace_globs_literally() -> TestResult {
    let namespace = format!(r"{}[1]*?\", random_string());
    let storage = StorageInternal::new(redis_pool().await?, Some(namespace));
    let mut job = JobEnvelope::new(random_string(), TransitionJob)?;
    job.meta.created_at = 1;
    job.meta.scheduled_at = 1;
    storage.enqueue(job.clone()).await?;
    storage.dequeue(&job.queue).await?;
    assert_eq!(storage.cleanup().await?, 0);
    assert!(storage.get_job(&job.id).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn cleanup_keeps_a_claim_left_for_recovery_during_the_sweep() -> TestResult {
    let (storage, mut job) = fixture().await?;
    job.meta.created_at = 1;
    job.meta.scheduled_at = 1;
    storage.update_job(&job).await?;
    let first_queue = job.queue.clone();
    job.id = random_string();
    job.meta.id.clone_from(&job.id);
    job.queue = random_string();
    storage.enqueue(job.clone()).await?;
    let script = include_str!("../expire_job.lua");
    redis::Script::new(script)
        .load_async(&mut *storage.connection().await?)
        .await?;
    let proxy = RedisProxy::pause_once(script_prefix(script, &storage, 4)).await?;
    let mut other = storage.for_new_process();
    other.pool = proxy.pool.clone();
    let cleanup = tokio::spawn(async move { other.cleanup().await });
    tokio::time::timeout(Duration::from_secs(5), proxy.wait_until_paused()).await?;
    // The first job expired. Claim the remaining one and stop before starting it.
    storage.ping().await?;
    let claimed = storage
        .dequeue(&job.queue)
        .await?
        .or(storage.dequeue(&first_queue).await?)
        .unwrap();
    storage.self_cleanup().await?;
    proxy.resume();
    assert_eq!(cleanup.await??, 1);
    assert!(storage.get_job(&claimed).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn wipe_removes_only_the_jobs_present_at_commit() -> TestResult {
    let (storage, job) = fixture().await?;
    let script = include_str!("../wipe_queue.lua");
    redis::Script::new(script)
        .load_async(&mut *storage.connection().await?)
        .await?;
    let proxy = RedisProxy::pause_once(script_prefix(script, &storage, 2)).await?;
    let mut other = storage.clone();
    other.pool = proxy.pool.clone();
    let queue = job.queue.clone();
    let wipe = tokio::spawn(async move { other.wipe_queue(&queue).await });
    tokio::time::timeout(Duration::from_secs(5), proxy.wait_until_paused()).await?;
    let next = JobEnvelope::new(job.queue.clone(), TransitionJob)?;
    storage.enqueue(next.clone()).await?;
    proxy.resume();
    wipe.await??;
    assert!(storage.get_job(&job.id).await?.is_none());
    assert_eq!(storage.dequeue(&job.queue).await?, Some(next.id));
    Ok(())
}

#[tokio::test]
async fn revival_preserves_latest_state_and_only_counts_moved_jobs() -> TestResult {
    let (storage, mut job) = fixture().await?;
    job.meta.retries = 3;
    storage.update_job(&job).await?;
    storage.dequeue(&job.queue).await?;
    let state = serde_json::json!({"checkpoint": 42});
    storage.update_state(&job.id, state.clone()).await?;
    storage.kill(&job, "failed".into()).await?;
    let _: () = storage
        .connection()
        .await?
        .lpush(&storage.keys.dead, "invalid")
        .await?;
    storage.enqueue(job.clone()).await?;
    assert_eq!(storage.revive_all_dead().await?, 0);
    assert_eq!(storage.dead_count().await?, 2);
    storage.delete_job(&job.id).await?;
    let selected = Some((job.id.as_str(), job.meta.created_at, job.meta.scheduled_at));
    assert_eq!(storage.revive_dead(selected).await?, 1);
    assert_eq!(storage.revive_dead(selected).await?, 0);
    let revived = storage.get_job(&job.id).await?.unwrap();
    assert_eq!(revived.meta.state, Some(state));
    assert_eq!(revived.meta.retries, 0);
    assert_eq!(storage.dead_count().await?, 1);
    assert_eq!(storage.enqueued_count(&job.queue).await?, 1);
    storage.dequeue(&job.queue).await?;
    storage.kill(&revived, "failed again".into()).await?;
    assert_eq!(storage.revive_dead(selected).await?, 0);
    assert_eq!(storage.dead_count().await?, 2);
    Ok(())
}

#[tokio::test]
async fn revival_leaves_expired_dead_entries_intact() -> TestResult {
    let (storage, mut expired) = fixture().await?;
    expired.meta.deadline_at = Some(expired.meta.created_at);
    storage.update_job(&expired).await?;
    storage.dequeue(&expired.queue).await?;
    storage.kill(&expired, "original failure".into()).await?;
    let selected = Some((
        expired.id.as_str(),
        expired.meta.created_at,
        expired.meta.scheduled_at,
    ));
    assert_eq!(storage.revive_dead(selected).await?, 0);

    let live = JobEnvelope::new(expired.queue.clone(), TransitionJob)?;
    storage.enqueue(live.clone()).await?;
    storage.dequeue(&live.queue).await?;
    storage.kill(&live, "retryable".into()).await?;
    assert_eq!(storage.revive_all_dead().await?, 1);
    assert_eq!(storage.dequeue(&live.queue).await?, Some(live.id));
    assert!(storage.get_job(&expired.id).await?.is_none());
    let dead = storage
        .list_dead(&QueueListOpts {
            offset: 0,
            count: 10,
        })
        .await?;
    assert_eq!(dead.len(), 1);
    let saved = dead.first().unwrap();
    assert_eq!(saved.id, expired.id);
    assert_eq!(saved.meta.error.as_deref(), Some("original failure"));
    assert_eq!(saved.meta.deadline_at, expired.meta.deadline_at);
    Ok(())
}

#[tokio::test]
async fn interrupted_revival_leaves_remaining_jobs_visible() -> TestResult {
    let (storage, first) = fixture().await?;
    let second = JobEnvelope::new(first.queue.clone(), TransitionJob)?;
    storage.enqueue(second.clone()).await?;
    for job in [&first, &second] {
        storage.dequeue(&job.queue).await?;
        storage.kill(job, "failed".into()).await?;
    }
    let proxy = RedisProxy::start(
        script_prefix(include_str!("../revive_dead.lua"), &storage, 3),
        true,
    )
    .await?;
    let mut other = storage.clone();
    other.pool = proxy.pool.clone();
    assert!(other.revive_all_dead().await.is_err());
    assert!(proxy.injected());
    assert_eq!(storage.dead_count().await?, 1);
    assert_eq!(storage.enqueued_count(&first.queue).await?, 1);
    assert_eq!(storage.revive_all_dead().await?, 1);
    assert_eq!(storage.enqueued_count(&first.queue).await?, 2);
    Ok(())
}

#[tokio::test]
async fn regression_retry_missing_payload_releases_only_its_claim() -> TestResult {
    let (storage, envelope) = fixture().await?;
    storage.dequeue(&envelope.queue).await?;
    let mut redis = storage.connection().await?;
    let _: () = redis.hdel(&storage.keys.jobs, &envelope.id).await?;

    storage
        .retry_in(&envelope, Duration::ZERO, "failed".into())
        .await?;

    assert_eq!(
        redis
            .llen::<_, usize>(storage.current_processing_queue())
            .await?,
        0
    );
    assert_eq!(storage.retries_count().await?, 0);
    assert_eq!(storage.jobs_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn regression_missing_payload_claim_cleanup_errors_are_propagated() -> TestResult {
    let (storage, envelope) = fixture().await?;
    storage.dequeue(&envelope.queue).await?;
    let mut redis = storage.connection().await?;
    let _: () = redis.hdel(&storage.keys.jobs, &envelope.id).await?;
    let proxy =
        RedisProxy::reject_once(vec!["LREM".into(), storage.current_processing_queue()]).await?;
    let mut through_proxy = storage.clone();
    through_proxy.pool = proxy.pool.clone();

    assert!(
        through_proxy
            .retry_in(&envelope, Duration::ZERO, "failed".into())
            .await
            .is_err()
    );
    assert!(proxy.injected());
    assert_eq!(
        storage.currently_processing_job_ids().await?,
        vec![envelope.id]
    );
    assert_eq!(storage.retries_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn regression_malformed_scheduled_payload_does_not_block_healthy_jobs() -> TestResult {
    for retry in [false, true] {
        let (storage, malformed) = fixture().await?;
        let source = schedule(&storage, &malformed, retry).await?;
        let healthy = JobEnvelope::new(malformed.queue.clone(), TransitionJob)?;
        storage.enqueue(healthy.clone()).await?;
        schedule(&storage, &healthy, retry).await?;
        let mut redis = storage.connection().await?;
        let _: () = redis::pipe()
            .hset(&storage.keys.jobs, &malformed.id, "{invalid json")
            .zadd(&source, &healthy.id, 2)
            .query_async(&mut redis)
            .await?;

        assert_eq!(storage.enqueue_scheduled(&source).await?, 1);
        assert_eq!(storage.enqueue_scheduled(&source).await?, 0);
        let retained: Vec<String> = redis.zrange(&source, 0, -1).await?;
        assert_eq!(retained, vec![malformed.id.clone()]);
        assert_eq!(
            redis
                .hget::<_, _, String>(&storage.keys.jobs, &malformed.id)
                .await?,
            "{invalid json"
        );
        assert_eq!(storage.enqueued_count(&healthy.queue).await?, 1);

        storage.update_job(&malformed).await?;
        assert_eq!(storage.enqueue_scheduled(&source).await?, 1);
        assert_eq!(redis.zcard::<_, usize>(&source).await?, 0);
        assert_eq!(storage.enqueued_count(&healthy.queue).await?, 2);
    }
    Ok(())
}

#[tokio::test]
async fn regression_malformed_claims_do_not_block_recovery() -> TestResult {
    let (storage, first) = fixture().await?;
    // More than one recovery batch, with malformed claims at both ends and
    // in the middle, exercises scanning past retained entries.
    let mut jobs = vec![first.clone()];
    for _ in 0..24 {
        let job = JobEnvelope::new(first.queue.clone(), TransitionJob)?;
        storage.enqueue(job.clone()).await?;
        jobs.push(job);
    }
    for _ in &jobs {
        storage.dequeue(&first.queue).await?;
    }
    let other = storage.for_new_process();
    let other_job = JobEnvelope::new(first.queue.clone(), TransitionJob)?;
    other.enqueue(other_job.clone()).await?;
    other.dequeue(&first.queue).await?;

    let mut redis = storage.connection().await?;
    let malformed = [
        jobs.first().unwrap(),
        jobs.get(12).unwrap(),
        jobs.last().unwrap(),
    ];
    for job in malformed {
        let _: () = redis
            .hset(&storage.keys.jobs, &job.id, "{invalid json")
            .await?;
    }

    for _ in 0..2 {
        tokio::time::timeout(
            Duration::from_secs(5),
            storage.resurrect(Duration::from_secs(5)),
        )
        .await??;
        assert_eq!(storage.enqueued_count(&first.queue).await?, 23);
        let retained: Vec<String> = redis
            .lrange(storage.current_processing_queue(), 0, -1)
            .await?;
        assert_eq!(retained.len(), malformed.len());
        for job in malformed {
            assert!(retained.contains(&job.id));
            assert_eq!(
                redis
                    .hget::<_, _, String>(&storage.keys.jobs, &job.id)
                    .await?,
                "{invalid json"
            );
        }
        assert_eq!(
            redis
                .llen::<_, usize>(other.current_processing_queue())
                .await?,
            0
        );
    }

    for job in malformed {
        storage.update_job(job).await?;
    }
    storage.resurrect(Duration::from_secs(5)).await?;
    assert_eq!(storage.enqueued_count(&first.queue).await?, 26);
    assert_eq!(
        redis
            .llen::<_, usize>(storage.current_processing_queue())
            .await?,
        0
    );
    Ok(())
}

#[tokio::test]
async fn scheduled_and_retry_transfers_survive_rejected_commands_and_lost_replies() -> TestResult {
    for retry in [false, true] {
        for committed in [false, true] {
            let (storage, envelope) = fixture().await?;
            let source = schedule(&storage, &envelope, retry).await?;
            let prefix = script_prefix(include_str!("../promote_scheduled.lua"), &storage, 3);
            let proxy = if committed {
                RedisProxy::start(prefix, true).await?
            } else {
                RedisProxy::reject_once(prefix).await?
            };
            let through_proxy =
                StorageInternal::new(proxy.pool.clone(), Some(storage.namespace().into()));
            assert!(through_proxy.enqueue_scheduled(&source).await.is_err());
            assert!(proxy.injected());
            let mut redis = storage.connection().await?;
            assert_eq!(
                redis.zcard::<_, usize>(&source).await?,
                usize::from(!committed)
            );
            assert_eq!(
                storage.enqueued_count(&envelope.queue).await?,
                usize::from(committed)
            );
            assert!(storage.get_job(&envelope.id).await?.is_some());
            storage.enqueue_scheduled(&source).await?;
            storage.enqueue_scheduled(&source).await?;
            assert_eq!(redis.zcard::<_, usize>(&source).await?, 0);
            assert_eq!(storage.enqueued_count(&envelope.queue).await?, 1);
        }
    }
    Ok(())
}

#[tokio::test]
async fn scheduled_payload_read_failure_keeps_the_source() -> TestResult {
    let (storage, envelope) = fixture().await?;
    let source = schedule(&storage, &envelope, true).await?;
    let proxy = RedisProxy::reject_once(vec!["HGET".into(), storage.keys.jobs.clone()]).await?;
    let through_proxy = StorageInternal::new(proxy.pool.clone(), Some(storage.namespace().into()));
    assert!(through_proxy.retry_all_now().await.is_err());
    assert!(proxy.injected());
    assert_eq!(storage.retries_count().await?, 1);
    assert_eq!(storage.enqueue_scheduled(&source).await?, 1);
    Ok(())
}

#[tokio::test]
async fn invalid_ready_queue_keeps_scheduled_work_recoverable() -> TestResult {
    let (storage, envelope) = fixture().await?;
    let source = schedule(&storage, &envelope, false).await?;
    let mut redis = storage.connection().await?;
    let ready = storage.namespace_queue(&envelope.queue);
    let _: () = redis.set(&ready, "wrong type").await?;
    assert!(storage.enqueue_scheduled(&source).await.is_err());
    assert_eq!(storage.scheduled_count().await?, 1);
    assert!(storage.get_job(&envelope.id).await?.is_some());
    let _: () = redis.del(&ready).await?;
    assert_eq!(storage.enqueue_scheduled(&source).await?, 1);
    Ok(())
}

#[tokio::test]
async fn competing_schedulers_enqueue_each_job_once() -> TestResult {
    let (storage, envelope) = fixture().await?;
    let source = schedule(&storage, &envelope, true).await?;
    let (a, b) = tokio::join!(
        storage.enqueue_scheduled(&source),
        storage.enqueue_scheduled(&source)
    );
    assert_eq!(a? + b?, 1);
    assert_eq!(storage.enqueued_count(&envelope.queue).await?, 1);
    Ok(())
}

#[tokio::test]
async fn stale_scheduler_does_not_promote_a_new_retry() -> TestResult {
    let (storage, envelope) = fixture().await?;
    let source = schedule(&storage, &envelope, true).await?;
    let mut redis = storage.connection().await?;
    let _: () = redis.zadd(&source, &envelope.id, 2).await?;
    assert_eq!(
        storage
            .promote_scheduled_jobs(&mut redis, &source, vec![(envelope.id.clone(), 1.0)])
            .await?,
        0
    );
    assert_eq!(storage.retries_count().await?, 1);
    assert_eq!(storage.enqueued_count(&envelope.queue).await?, 0);
    Ok(())
}

#[tokio::test]
async fn recovery_survives_rejected_commands_and_lost_replies() -> TestResult {
    for committed in [false, true] {
        let (storage, envelope) = fixture().await?;
        storage.dequeue(&envelope.queue).await?;
        let prefix = script_prefix(include_str!("../resurrect_claim.lua"), &storage, 6);
        let proxy = if committed {
            RedisProxy::start(prefix, true).await?
        } else {
            RedisProxy::reject_once(prefix).await?
        };
        let through_proxy =
            StorageInternal::new(proxy.pool.clone(), Some(storage.namespace().into()));
        assert!(
            through_proxy
                .resurrect(Duration::from_secs(5))
                .await
                .is_err()
        );
        assert!(proxy.injected());
        assert_eq!(
            storage.currently_processing_job_ids().await?.len(),
            usize::from(!committed)
        );
        assert_eq!(
            storage.enqueued_count(&envelope.queue).await?,
            usize::from(committed)
        );
        assert!(storage.get_job(&envelope.id).await?.is_some());
        storage.resurrect(Duration::from_secs(5)).await?;
        storage.resurrect(Duration::from_secs(5)).await?;
        assert!(storage.currently_processing_job_ids().await?.is_empty());
        assert_eq!(storage.enqueued_count(&envelope.queue).await?, 1);
    }
    Ok(())
}

#[tokio::test]
async fn recovery_payload_read_failure_keeps_the_claim() -> TestResult {
    let (storage, envelope) = fixture().await?;
    storage.dequeue(&envelope.queue).await?;
    let proxy = RedisProxy::reject_once(vec!["HGET".into(), storage.keys.jobs.clone()]).await?;
    let through_proxy = StorageInternal::new(proxy.pool.clone(), Some(storage.namespace().into()));
    assert!(
        through_proxy
            .resurrect(Duration::from_secs(5))
            .await
            .is_err()
    );
    assert!(proxy.injected());
    assert_eq!(
        storage.currently_processing_job_ids().await?,
        vec![envelope.id]
    );
    storage.resurrect(Duration::from_secs(5)).await?;
    assert_eq!(storage.enqueued_count(&envelope.queue).await?, 1);
    Ok(())
}

#[tokio::test]
async fn invalid_ready_queue_keeps_recovery_claims() -> TestResult {
    let (storage, envelope) = fixture().await?;
    storage.dequeue(&envelope.queue).await?;
    let mut redis = storage.connection().await?;
    let ready = storage.namespace_queue(&envelope.queue);
    let _: () = redis.set(&ready, "wrong type").await?;
    assert!(storage.resurrect(Duration::from_secs(5)).await.is_err());
    assert_eq!(
        storage.currently_processing_job_ids().await?,
        vec![envelope.id.clone()]
    );
    assert!(storage.get_job(&envelope.id).await?.is_some());
    let _: () = redis.del(&ready).await?;
    storage.resurrect(Duration::from_secs(5)).await?;
    assert_eq!(storage.enqueued_count(&envelope.queue).await?, 1);
    Ok(())
}

#[tokio::test]
async fn competing_recovery_processes_do_not_duplicate_claims() -> TestResult {
    let (storage, envelope) = fixture().await?;
    for _ in 0..12 {
        storage
            .enqueue(JobEnvelope::new(envelope.queue.clone(), TransitionJob)?)
            .await?;
    }
    for _ in 0..13 {
        storage.dequeue(&envelope.queue).await?;
    }
    let (a, b) = tokio::join!(
        storage.resurrect(Duration::from_secs(5)),
        storage.resurrect(Duration::from_secs(5))
    );
    a?;
    b?;
    assert!(storage.currently_processing_job_ids().await?.is_empty());
    assert_eq!(storage.enqueued_count(&envelope.queue).await?, 13);
    Ok(())
}

#[tokio::test]
async fn recovery_snapshot_survives_concurrent_claim_removal() -> TestResult {
    let (storage, envelope) = fixture().await?;
    for _ in 0..12 {
        storage
            .enqueue(JobEnvelope::new(envelope.queue.clone(), TransitionJob)?)
            .await?;
    }
    for _ in 0..13 {
        storage.dequeue(&envelope.queue).await?;
    }
    let processing = storage.current_processing_queue();
    let ready = storage.namespace_queue(&envelope.queue);
    let proxy = RedisProxy::pause_once(vec!["LRANGE".into(), processing.clone()]).await?;
    let through_proxy = StorageInternal::new(proxy.pool.clone(), Some(storage.namespace().into()));
    let mut redis = storage.connection().await?;

    let (recovery, competitor) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(5),
            through_proxy.resurrect(Duration::from_secs(5))
        ),
        async {
            tokio::time::timeout(Duration::from_secs(5), proxy.wait_until_paused()).await?;
            // Another recovery pass completes five claims after our LRANGE
            // snapshot. Their removal must not advance our cursor past the tail.
            for _ in 0..5 {
                let _: String = redis::cmd("LMOVE")
                    .arg(&processing)
                    .arg(&ready)
                    .arg("LEFT")
                    .arg("LEFT")
                    .query_async(&mut redis)
                    .await?;
            }
            proxy.resume();
            TestResult::Ok(())
        }
    );
    competitor?;
    recovery??;
    assert_eq!(redis.llen::<_, usize>(&processing).await?, 0);
    let recovered: Vec<String> = redis.lrange(&ready, 0, -1).await?;
    assert_eq!(recovered.len(), 13);
    assert_eq!(recovered.into_iter().collect::<HashSet<_>>().len(), 13);
    Ok(())
}

#[tokio::test]
async fn recovery_removes_missing_and_non_resurrectable_jobs() -> TestResult {
    for missing in [false, true] {
        let (storage, mut envelope) = fixture().await?;
        storage.dequeue(&envelope.queue).await?;
        if missing {
            let mut redis = storage.connection().await?;
            let _: () = redis.hdel(&storage.keys.jobs, &envelope.id).await?;
        } else {
            envelope.meta.resurrect = false;
            storage.update_job(&envelope).await?;
        }
        storage.resurrect(Duration::from_secs(5)).await?;
        assert!(storage.currently_processing_job_ids().await?.is_empty());
        assert_eq!(storage.jobs_count().await?, 0);
        assert_eq!(storage.enqueued_count(&envelope.queue).await?, 0);
    }
    Ok(())
}

#[tokio::test]
async fn acknowledgments_survive_rejected_commands_and_lost_replies() -> TestResult {
    for committed in [false, true] {
        let (storage, envelope) = fixture().await?;
        storage.dequeue(&envelope.queue).await?;
        let prefix = script_prefix(include_str!("../finish_success.lua"), &storage, 3);
        let proxy = if committed {
            RedisProxy::start(prefix, true).await?
        } else {
            RedisProxy::reject_once(prefix).await?
        };
        // Use the original process identity so the acknowledgment targets its claim.
        let mut through_proxy = storage.clone();
        through_proxy.pool = proxy.pool.clone();
        assert!(through_proxy.finish_with_success(&envelope).await.is_err());
        assert!(proxy.injected());
        assert_eq!(
            storage.currently_processing_job_ids().await?.len(),
            usize::from(!committed)
        );
        assert_eq!(storage.jobs_count().await?, usize::from(!committed));
        storage.finish_with_success(&envelope).await?;
        storage.finish_with_success(&envelope).await?;
        assert!(storage.currently_processing_job_ids().await?.is_empty());
        assert_eq!(storage.jobs_count().await?, 0);
    }
    Ok(())
}

#[tokio::test]
async fn invalid_acknowledgment_key_does_not_delete_payloads() -> TestResult {
    let (storage, envelope) = fixture().await?;
    let mut redis = storage.connection().await?;
    let _: () = redis
        .set(storage.current_processing_queue(), "wrong type")
        .await?;
    assert!(storage.finish_with_success(&envelope).await.is_err());
    assert!(storage.get_job(&envelope.id).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn transfers_ignore_payloads_replaced_after_the_snapshot() -> TestResult {
    for recovery in [false, true] {
        let (storage, envelope) = fixture().await?;
        let source = if recovery {
            storage.dequeue(&envelope.queue).await?;
            storage.current_processing_queue()
        } else {
            schedule(&storage, &envelope, false).await?
        };
        let mut redis = storage.connection().await?;
        let (snapshot, _) = storage
            .transition_snapshot(&mut redis, &envelope.id)
            .await?;
        let mut replacement = envelope.clone();
        replacement.queue = random_string();
        storage.update_job(&replacement).await?;
        let script = redis::Script::new(if recovery {
            include_str!("../resurrect_claim.lua")
        } else {
            include_str!("../promote_scheduled.lua")
        });
        let mut invocation = script.prepare_invoke();
        invocation
            .key(&storage.keys.jobs)
            .key(&source)
            .key(storage.namespace_queue(&envelope.queue))
            .arg(&envelope.id)
            .arg(snapshot.unwrap())
            .arg(1);
        if recovery {
            invocation
                .key(&storage.keys.processes)
                .key(&storage.keys.recovery_epoch)
                .key(&storage.keys.cancellations)
                .arg(storage.current_process().id())
                .arg(unix_timestamp_secs_f64())
                .arg(envelope.meta.created_at);
        }
        let moved: usize = invocation.invoke_async(&mut *redis).await?;
        assert_eq!(moved, 0);
        assert_eq!(storage.enqueued_count(&envelope.queue).await?, 0);
        if recovery {
            assert_eq!(
                storage.currently_processing_job_ids().await?,
                vec![envelope.id.clone()]
            );
            storage.resurrect(Duration::from_secs(5)).await?;
        } else {
            assert_eq!(storage.scheduled_count().await?, 1);
            storage.enqueue_scheduled(&source).await?;
        }
        assert_eq!(storage.enqueued_count(&replacement.queue).await?, 1);
    }
    Ok(())
}

#[tokio::test]
async fn scheduled_missing_payload_is_cleaned_without_an_empty_job() -> TestResult {
    let (storage, envelope) = fixture().await?;
    let source = schedule(&storage, &envelope, true).await?;
    let mut redis = storage.connection().await?;
    let _: () = redis.hdel(&storage.keys.jobs, &envelope.id).await?;
    assert_eq!(storage.enqueue_scheduled(&source).await?, 0);
    assert_eq!(storage.retries_count().await?, 0);
    assert_eq!(storage.enqueued_count(&envelope.queue).await?, 0);
    Ok(())
}

#[tokio::test]
async fn restarted_runtime_on_same_storage_recovers_previous_claims() -> TestResult {
    let (storage, envelope) = fixture().await?;
    let shared = crate::Storage::new(storage);
    let first = shared.runtime(());
    let second = shared.runtime(());
    let first = &first.storage().internal;
    let second = &second.storage().internal;
    first.ping().await?;
    first.dequeue(&envelope.queue).await?;
    second.ping().await?;
    assert_eq!(shared.processes().await?.len(), 2);
    first.self_cleanup().await?;
    second.resurrect(Duration::from_secs(5)).await?;
    assert_eq!(second.enqueued_count(&envelope.queue).await?, 1);
    assert_eq!(shared.processes().await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn heartbeat_after_sweep_snapshot_preserves_claims_and_registration() -> TestResult {
    for still_running in [false, true] {
        let (worker, envelope) = fixture().await?;
        worker.dequeue(&envelope.queue).await?;
        let proxy =
            RedisProxy::pause_once(vec!["LRANGE".into(), worker.current_processing_queue()])
                .await?;
        let peer = StorageInternal::new(proxy.pool.clone(), Some(worker.namespace().into()));
        let sweep = tokio::spawn(async move { peer.resurrect(Duration::from_secs(5)).await });
        tokio::time::timeout(Duration::from_secs(3), proxy.wait_until_paused()).await?;
        worker.ping().await?;
        if !still_running {
            worker.finish_with_success(&envelope).await?;
        }
        proxy.resume();
        sweep.await??;
        assert_eq!(worker.processes(Duration::from_secs(5)).await?.len(), 1);
        assert_eq!(
            worker.currently_processing_job_ids().await?.len(),
            usize::from(still_running)
        );
        assert_eq!(worker.enqueued_count(&envelope.queue).await?, 0);
    }
    Ok(())
}

#[tokio::test]
async fn cancellation_wins_before_heartbeat_or_recovery() -> TestResult {
    for action in ["success", "retry", "snooze", "dead", "throttle", "recover"] {
        let (storage, job) = fixture().await?;
        let other = storage.for_new_process();
        storage.dequeue(&job.queue).await?;
        assert!(other.cancel_job(&job.id).await?);
        assert!(other.cancel_job(&job.id).await?);
        match action {
            "success" => storage.finish_with_success(&job).await?,
            "retry" => {
                storage
                    .retry_in(&job, Duration::from_secs(60), "failed".into())
                    .await?;
            }
            "snooze" => {
                storage.snooze(&job, Duration::from_secs(60)).await?;
            }
            "dead" => storage.kill(&job, "failed".into()).await?,
            "throttle" => {
                let throttle =
                    crate::throttler::Throttler::new(storage.pool(), &job.queue, 1, 60000);
                let claim = (
                    &storage,
                    job.queue.as_str(),
                    job.id.as_str(),
                    job.meta.created_at,
                );
                let state = throttle.reserve(None, Some(claim)).await?;
                assert!(!state.is_allowed);
                assert_eq!(state.requests, 0);
            }
            _ => other.resurrect(Duration::from_secs(5)).await?,
        }
        assert!(storage.currently_processing_job_ids().await?.is_empty());
        assert_eq!(storage.jobs_count().await?, 0);
        assert_eq!(storage.enqueued_count(&job.queue).await?, 0);
        assert_eq!(storage.retries_count().await?, 0);
        assert_eq!(storage.scheduled_count().await?, 0);
        assert_eq!(storage.dead_count().await?, 0);
        let mut redis = storage.connection().await?;
        assert!(!redis.exists::<_, bool>(&storage.keys.cancellations).await?);
    }
    Ok(())
}

#[tokio::test]
async fn cancellation_leaves_pending_jobs_untouched() -> TestResult {
    for retry in [false, true] {
        let (storage, job) = fixture().await?;
        let key = schedule(&storage, &job, retry).await?;
        assert!(!storage.cancel_job(&job.id).await?);
        assert_eq!(storage.connection().await?.zcard::<_, usize>(key).await?, 1);
        assert!(storage.get_job(&job.id).await?.is_some());
    }
    Ok(())
}

#[tokio::test]
async fn first_check_sees_cancellation_delivered_before_any_poll() -> TestResult {
    let (storage, job) = fixture().await?;
    storage.dequeue(&job.queue).await?;
    let mut ctx = crate::JobContext {
        state: crate::JobState::new(
            crate::Storage::new(storage.clone()),
            job.id.clone(),
            &job.meta,
        ),
        meta: job.meta.clone(),
    };
    ctx.meta.id.push_str("-modified");
    ctx.meta.created_at += 1;
    let other = ctx.clone();
    assert_eq!(storage.cancellations.lock().unwrap().len(), 1);
    assert!(ctx.state.running.token.get().is_none());
    ctx.state.update(42).await?;
    assert_eq!(other.state.load::<i32>().await?, Some(42));

    assert!(storage.for_new_process().cancel_job(&job.id).await?);
    storage.ping().await?;
    assert!(other.is_cancelled());
    tokio::time::timeout(Duration::from_secs(1), ctx.cancelled()).await?;

    drop(ctx);
    storage.ping().await?;
    assert_eq!(storage.cancellations.lock().unwrap().len(), 1);
    drop(other);
    storage.ping().await?;
    assert!(storage.cancellations.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn batch_ack_validates_cancellation_key_and_preserves_unrelated_requests() -> TestResult {
    let (storage, first) = fixture().await?;
    let second = JobEnvelope::new(first.queue.clone(), TransitionJob)?;
    storage.enqueue(second.clone()).await?;
    storage.dequeue(&first.queue).await?;
    storage.dequeue(&first.queue).await?;
    let jobs = [&first, &second];
    let mut redis = storage.connection().await?;
    let key = &storage.keys.cancellations;
    let _: () = redis.set(key, "wrong type").await?;
    assert!(storage.finish_with_success_batch(jobs).await.is_err());
    assert_eq!(
        redis
            .llen::<_, usize>(storage.current_processing_queue())
            .await?,
        2
    );
    assert_eq!(storage.jobs_count().await?, 2);

    let _: () = redis.del(key).await?;
    assert!(storage.cancel_job(&second.id).await?);
    let _: () = redis.hset(key, "unrelated", 123).await?;
    storage.finish_with_success_batch(jobs).await?;
    assert_eq!(storage.jobs_count().await?, 0);
    assert!(storage.currently_processing_job_ids().await?.is_empty());
    assert_eq!(redis.hlen::<_, usize>(key).await?, 1);
    assert_eq!(redis.hget::<_, _, i64>(key, "unrelated").await?, 123);
    Ok(())
}

#[tokio::test]
async fn stale_cancellation_does_not_follow_a_reused_id() -> TestResult {
    let (storage, job) = fixture().await?;
    storage.dequeue(&job.queue).await?;
    // A 2.9 worker can leave the request behind when it finishes.
    let mut redis = storage.connection().await?;
    let _: () = redis
        .hset(
            &storage.keys.cancellations,
            &job.id,
            job.meta.created_at - 1,
        )
        .await?;
    let running = storage.register_running_job(job.id.clone(), job.meta.created_at);
    storage.ping().await?;
    assert!(!running.is_cancelled());
    assert!(running.token.get().is_none());
    storage
        .retry_in(&job, Duration::from_secs(60), "failed".into())
        .await?;
    assert_eq!(storage.retries_count().await?, 1);
    storage.delete_job(&job.id).await?;
    storage.cleanup().await?;
    assert!(!redis.exists::<_, bool>(&storage.keys.cancellations).await?);
    Ok(())
}

#[tokio::test]
async fn deadline_ack_requires_ownership_and_cancellation_takes_precedence() -> TestResult {
    for action in ["dispatch", "retry", "snooze"] {
        let (storage, mut job) = fixture().await?;
        job.meta.deadline_at = Some(job.meta.created_at + 1);
        storage.update_job(&job).await?;
        storage.dequeue(&job.queue).await?;
        let peer = storage.for_new_process();
        assert_eq!(peer.finish_expired(&[&job]).await?, 0);
        assert!(peer.cancel_job(&job.id).await?);
        match action {
            "retry" => assert!(
                !storage
                    .retry_in(&job, Duration::MAX, "failed".into())
                    .await?
            ),
            "snooze" => assert!(!storage.snooze(&job, Duration::MAX).await?),
            _ => assert_eq!(storage.finish_expired(&[&job]).await?, 0),
        }
        assert_eq!(storage.jobs_count().await?, 0);
        assert!(storage.currently_processing_job_ids().await?.is_empty());
        assert!(
            !storage
                .connection()
                .await?
                .exists::<_, bool>(&storage.keys.cancellations)
                .await?
        );
    }
    Ok(())
}

#[tokio::test]
async fn stale_expiry_releases_only_the_old_claim_when_a_unique_id_is_reused() -> TestResult {
    #[derive(serde::Serialize)]
    struct Unique;
    impl crate::Job for Unique {
        fn unique_id(&self) -> Option<String> {
            Some("same".into())
        }
    }

    let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
    let peer = storage.for_new_process();
    let mut old = JobEnvelope::new(random_string(), Unique)?;
    old.meta.deadline_at = Some(old.meta.created_at);
    storage.enqueue(old.clone()).await?;
    assert_eq!(storage.dequeue(&old.queue).await?, Some(old.id.clone()));

    // While the original claim waits for its batch, a peer deletes and
    // re-enqueues the same ID. Its new cancellation also belongs to the peer.
    peer.delete_job(&old.id).await?;
    let new = JobEnvelope::new(old.queue.clone(), Unique)?;
    peer.enqueue(new.clone()).await?;
    assert_eq!(peer.dequeue(&old.queue).await?, Some(old.id.clone()));
    assert!(peer.cancel_job(&new.id).await?);

    assert_eq!(storage.finish_expired(&[&old]).await?, 0);
    assert!(storage.currently_processing_job_ids().await?.is_empty());
    assert_eq!(
        peer.currently_processing_job_ids().await?,
        vec![new.id.clone()]
    );
    assert_eq!(
        peer.get_job(&new.id).await?.unwrap().meta.created_at,
        new.meta.created_at
    );
    let cancelled: i64 = peer
        .connection()
        .await?
        .hget(&peer.keys.cancellations, &new.id)
        .await?;
    assert_eq!(cancelled, new.meta.created_at);
    Ok(())
}

#[tokio::test]
async fn stale_failure_cannot_reschedule_expire_or_kill_a_reused_id() -> TestResult {
    for delay in [Duration::ZERO, Duration::from_secs(120)] {
        for action in ["retry", "snooze", "dead"] {
            let (storage, mut old) = fixture().await?;
            old.meta.deadline_at = Some(old.meta.created_at + 60_000_000);
            storage.update_job(&old).await?;
            storage.dequeue(&old.queue).await?;

            let peer = storage.for_new_process();
            peer.delete_job(&old.id).await?;
            let mut replacement = old.clone();
            replacement.meta.created_at += 1;
            replacement.meta.scheduled_at = replacement.meta.created_at;
            peer.enqueue(replacement.clone()).await?;

            match action {
                "retry" => assert!(!storage.retry_in(&old, delay, "failed".into()).await?),
                "snooze" => assert!(!storage.snooze(&old, delay).await?),
                _ => storage.kill(&old, "failed".into()).await?,
            }
            assert!(storage.currently_processing_job_ids().await?.is_empty());
            assert_eq!(storage.retries_count().await?, 0);
            assert_eq!(storage.scheduled_count().await?, 0);
            assert_eq!(storage.dead_count().await?, 0);
            assert_eq!(peer.dequeue(&old.queue).await?, Some(old.id.clone()));
            let saved = peer.get_job(&old.id).await?.unwrap();
            assert_eq!(
                serde_json::to_value(saved)?,
                serde_json::to_value(replacement)?
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn bulk_claim_rejects_bad_types_and_aliases_before_moving_ids() -> TestResult {
    let (storage, job) = fixture().await?;
    let mut redis = storage.connection().await?;
    let ready = storage.namespace_queue(&job.queue);
    let processing = storage.current_processing_queue();
    let jobs = &storage.keys.jobs;
    let wrong = random_string();
    let _: () = redis.set(&wrong, "wrong type").await?;
    let script = redis::Script::new(include_str!("../claim_jobs.lua"));
    for (source, destination, payloads) in [
        (&wrong, &processing, jobs),
        (&ready, &wrong, jobs),
        (&ready, &processing, &wrong),
        (&ready, &ready, jobs),
        (&ready, &processing, &ready),
        (&ready, &processing, &processing),
    ] {
        let result = script
            .key(source)
            .key(destination)
            .key(payloads)
            .arg(2)
            .invoke_async::<()>(&mut *redis)
            .await;
        assert!(result.is_err());
        assert_eq!(
            redis.lrange::<_, Vec<String>>(&ready, 0, -1).await?,
            std::slice::from_ref(&job.id)
        );
        assert!(!redis.exists::<_, bool>(&processing).await?);
        assert!(storage.get_job(&job.id).await?.is_some());
    }
    Ok(())
}

#[tokio::test]
async fn bulk_claim_and_tail_ack_preserve_order_and_multiplicity() -> TestResult {
    let (storage, a) = fixture().await?;
    let b = JobEnvelope::new(a.queue.clone(), TransitionJob)?;
    let c = JobEnvelope::new(a.queue.clone(), TransitionJob)?;
    storage.enqueue(b.clone()).await?;
    let mut redis = storage.connection().await?;
    let _: () = redis
        .lpush(storage.namespace_queue(&a.queue), &a.id)
        .await?;
    storage.enqueue(c.clone()).await?;
    let processing = storage.current_processing_queue();

    for (limit, expected) in [
        (2, vec![&a.id, &b.id]),
        (crate::runtime::MAX_PREFETCH, vec![&a.id, &c.id]),
        (2, vec![]),
    ] {
        let batch = storage
            .dequeue_many_w_conn(&mut redis, &a.queue, limit)
            .await?;
        assert_eq!(batch.len(), expected.len());
        for ((id, job), expected_id) in batch.into_iter().zip(expected) {
            assert_eq!(&id, expected_id);
            assert_eq!(job.unwrap().id, id);
        }
    }
    let claims: Vec<String> = redis.lrange(&processing, 0, -1).await?;
    assert_eq!(claims, [&c.id, &a.id, &b.id, &a.id].map(Clone::clone));

    // Complete out of order. Remove only the oldest occurrence of a.
    storage.finish_with_success_batch([&c, &a]).await?;
    let claims: Vec<String> = redis.lrange(&processing, 0, -1).await?;
    assert_eq!(claims, [a.id.clone(), b.id.clone()]);
    assert!(storage.get_job(&b.id).await?.is_some());
    storage.finish_with_success_batch([&b, &a]).await?;
    assert_eq!(storage.jobs_count().await?, 0);
    assert!(!redis.exists::<_, bool>(processing).await?);
    Ok(())
}

#[tokio::test]
async fn bulk_claim_does_not_split_a_move_when_writes_are_restricted() -> TestResult {
    // Limit only this invocation's commands. Never change server ACLs in a test.
    let script = redis::Script::new(concat!(
        r"
        local server, denied = redis, ARGV[2]
        local redis = {pcall = server.pcall, error_reply = server.error_reply}
        if denied ~= 'legacy' then
            redis.acl_check_cmd = function(cmd) return cmd ~= denied end
        end
        redis.call = function(cmd, ...)
            if cmd == denied or (denied == 'legacy' and (cmd == 'lpush' or cmd == 'ltrim')) then
                error('denied ' .. cmd)
            end
            return server.call(cmd, ...)
        end
        ",
        include_str!("../claim_jobs.lua")
    ));
    let (storage, job) = fixture().await?;
    let mut redis = storage.connection().await?;
    let ready = storage.namespace_queue(&job.queue);
    let processing = storage.current_processing_queue();
    for denied in ["lpush", "ltrim", "legacy"] {
        let result = script
            .key(&ready)
            .key(&processing)
            .key(&storage.keys.jobs)
            .arg(2)
            .arg(denied)
            .invoke_async::<(Vec<String>, Vec<String>)>(&mut *redis)
            .await;
        if denied == "legacy" {
            let (ids, payloads) = result?;
            assert_eq!(ids, std::slice::from_ref(&job.id));
            assert_eq!(payloads, [serde_json::to_string(&job)?]);
            assert!(!redis.exists::<_, bool>(&ready).await?);
            assert_eq!(
                redis.lrange::<_, Vec<String>>(&processing, 0, -1).await?,
                ids
            );
        } else {
            assert!(result.is_err());
            assert_eq!(
                redis.lrange::<_, Vec<String>>(&ready, 0, -1).await?,
                std::slice::from_ref(&job.id)
            );
            assert!(!redis.exists::<_, bool>(&processing).await?);
        }
    }
    Ok(())
}
