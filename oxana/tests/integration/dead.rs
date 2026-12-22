use serde::{Deserialize, Serialize};
use std::time::Duration;
use testresult::TestResult;

use crate::shared::*;

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkerFailJob {}

pub struct WorkerFail;

impl oxana::Job for WorkerFailJob {}

impl oxana::FromContext<()> for WorkerFail {
    fn from_context(_ctx: &oxana::Ctx<()>) -> Self {
        Self
    }
}

impl oxana::Worker<WorkerFailJob> for WorkerFail {
    type Error = WorkerError;

    async fn run_batch(
        &self,
        _jobs: Vec<oxana::BatchItem<WorkerFailJob>>,
    ) -> Result<(), WorkerError> {
        Err(WorkerError::Generic(
            "I have nothing to live for...".to_string(),
        ))
    }

    fn retry_delay(&self, _job: &WorkerFailJob, _retries: u32) -> Duration {
        Duration::ZERO
    }
    fn max_retries(&self, _job: &WorkerFailJob) -> u32 {
        0
    }
}

#[tokio::test]
pub async fn test_dead() -> TestResult {
    let redis_pool = setup();
    let ctx = ();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool.clone())?;
    let runtime = storage
        .runtime(ctx)
        .queue::<QueueOne>()
        .worker::<WorkerFail, WorkerFailJob>()
        .exit_when_processed(1);

    storage.enqueue(QueueOne, WorkerFailJob {}).await?;

    assert_eq!(storage.enqueued_count(QueueOne).await?, 1);

    runtime.run().await?;

    assert_eq!(storage.dead_count().await?, 1);
    assert_eq!(storage.enqueued_count(QueueOne).await?, 0);
    assert_eq!(storage.jobs_count().await?, 0);

    let dead = storage
        .list_dead(&oxana::QueueListOpts {
            count: 1,
            offset: 0,
        })
        .await?;
    assert_eq!(
        dead[0].meta.error.as_deref(),
        Some("Generic(\"I have nothing to live for...\")")
    );

    Ok(())
}

#[tokio::test]
pub async fn test_dead_uses_custom_error_formatter() -> TestResult {
    let redis_pool = setup();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool)?;
    let runtime = storage
        .runtime(())
        .queue::<QueueOne>()
        .worker::<WorkerFail, WorkerFailJob>()
        .error_formatter(|error| format!("diagnostic:\n{error:?}"))
        .exit_when_processed(1);

    storage.enqueue(QueueOne, WorkerFailJob {}).await?;
    runtime.run().await?;

    let dead = storage
        .list_dead(&oxana::QueueListOpts {
            count: 1,
            offset: 0,
        })
        .await?;
    assert_eq!(
        dead[0].meta.error.as_deref(),
        Some("diagnostic:\nGeneric(\"I have nothing to live for...\")")
    );

    Ok(())
}

#[tokio::test]
async fn dead_retention_can_preserve_more_than_one_thousand_payloads() -> TestResult {
    for (limit, expected) in [(None, 1001), (std::num::NonZeroUsize::new(2), 2)] {
        let storage = oxana::Storage::builder()
            .namespace(random_string())
            .dead_job_limit(limit)
            .build_from_pool(setup())?;
        let mut ids = std::collections::HashSet::new();
        for _ in 0..1001 {
            ids.insert(storage.enqueue(QueueOne, WorkerFailJob {}).await?.into_id());
        }
        let stats = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            storage
                .runtime(())
                .queue_with_concurrency::<QueueOne>(20)
                .worker::<WorkerFail, WorkerFailJob>()
                .idle_poll_interval(std::time::Duration::from_millis(10))
                .exit_when_processed(1001)
                .run(),
        )
        .await??;
        assert_eq!(stats.failed, 1001);
        let dead = storage
            .list_dead(&oxana::QueueListOpts {
                count: 1001,
                offset: 0,
            })
            .await?;
        assert_eq!(dead.len(), expected);
        if limit.is_none() {
            assert_eq!(
                dead.into_iter()
                    .map(|job| job.id)
                    .collect::<std::collections::HashSet<_>>(),
                ids
            );
        }
        assert_eq!(storage.jobs_count().await?, 0);
    }
    Ok(())
}

#[tokio::test]
async fn drain_respects_custom_dead_job_retention() -> TestResult {
    drain_with_dead_job_limit(std::num::NonZeroUsize::new(2), 3, 2).await
}

#[tokio::test]
async fn drain_can_retain_more_than_one_thousand_dead_jobs() -> TestResult {
    drain_with_dead_job_limit(None, 1001, 1001).await
}

async fn drain_with_dead_job_limit(
    limit: Option<std::num::NonZeroUsize>,
    count: usize,
    expected: usize,
) -> TestResult {
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .dead_job_limit(limit)
        .build_from_pool(setup())?;
    let mut ids = std::collections::HashSet::new();
    for _ in 0..count {
        ids.insert(storage.enqueue(QueueOne, WorkerFailJob {}).await?.into_id());
    }
    let stats = storage
        .runtime(())
        .queue::<QueueOne>()
        .worker::<WorkerFail, WorkerFailJob>()
        .drain(QueueOne)
        .await?;
    assert_eq!(stats.failed, count as u64);
    let dead = storage
        .list_dead(&oxana::QueueListOpts { count, offset: 0 })
        .await?;
    assert_eq!(dead.len(), expected);
    if limit.is_none() {
        assert_eq!(
            dead.into_iter()
                .map(|job| job.id)
                .collect::<std::collections::HashSet<_>>(),
            ids
        );
    }
    assert_eq!(storage.jobs_count().await?, 0);
    Ok(())
}
