use crate::shared::*;
use deadpool_redis::redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use testresult::TestResult;
use tokio_util::sync::CancellationToken;

#[derive(Serialize, Deserialize, oxana::Job)]
struct TimeoutJob {
    hang: bool,
}

#[derive(oxana::Worker)]
#[oxana(context = CancellationToken, registry = None)]
#[oxana(timeout_ms = 50, max_retries = 1, retry_delay = 0)]
struct TimeoutWorker {
    dropped: CancellationToken,
}

impl TimeoutWorker {
    async fn process(
        &self,
        job: TimeoutJob,
        _ctx: &oxana::JobContext,
    ) -> Result<(), oxana::BoxError> {
        if job.hang {
            let _guard = self.dropped.clone().drop_guard();
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn timeout_drops_worker_retries_and_releases_claims() -> TestResult {
    let pool = setup();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(pool.clone())?;
    let dropped = CancellationToken::new();
    let (tx, reports) = std::sync::mpsc::channel();
    let runtime = storage
        .runtime(dropped.clone())
        .queue::<QueueOne>()
        .worker::<TimeoutWorker, TimeoutJob>()
        .failure_reporter(move |report| {
            let oxana::WorkerFailure::Error(error) = report.failure else {
                panic!("expected a worker error");
            };
            assert!(matches!(
                error.downcast_ref::<oxana::OxanaError>(),
                Some(oxana::OxanaError::JobTimeout(limit)) if *limit == Duration::from_millis(50)
            ));
            tx.send(report.metadata.will_retry).unwrap();
        })
        .heartbeat_interval(Duration::from_millis(10))
        .dequeue_timeout(Duration::from_millis(50))
        .exit_when_processed(3);

    let id = storage.enqueue(QueueOne, TimeoutJob { hang: true }).await?;
    storage
        .enqueue(QueueOne, TimeoutJob { hang: false })
        .await?;
    let stats = tokio::time::timeout(Duration::from_secs(5), runtime.run()).await??;

    assert!(dropped.is_cancelled());
    assert_eq!(stats.succeeded, 1);
    assert_eq!(stats.failed, 2);
    assert_eq!(reports.try_iter().collect::<Vec<_>>(), [true, false]);
    let dead = storage
        .list_dead(&oxana::QueueListOpts {
            offset: 0,
            count: 1,
        })
        .await?;
    assert_eq!(dead[0].id, id);
    assert_eq!(dead[0].meta.retries, 1);
    assert_eq!(dead[0].meta.error.as_deref(), Some("JobTimeout(50ms)"));
    assert_eq!(storage.jobs_count().await?, 0);
    assert_eq!(storage.retries_count().await?, 0);
    assert!(storage.processes().await?.is_empty());
    let keys: Vec<String> = pool
        .get()
        .await?
        .keys(format!("{}:processing:*", storage.namespace()))
        .await?;
    assert!(keys.is_empty());
    Ok(())
}

#[tokio::test]
async fn drain_stops_a_timed_out_worker() -> TestResult {
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(setup())?;
    let runtime = storage
        .runtime(CancellationToken::new())
        .queue::<QueueOne>()
        .worker::<TimeoutWorker, TimeoutJob>();
    storage.enqueue(QueueOne, TimeoutJob { hang: true }).await?;

    let stats = tokio::time::timeout(Duration::from_secs(5), runtime.drain(QueueOne)).await??;
    assert_eq!(stats.failed, 1);
    assert_eq!(storage.dead_count().await?, 1);
    assert!(storage.processes().await?.is_empty());
    Ok(())
}

#[derive(oxana::Worker)]
#[oxana(context = oxana::Storage, job = WorkerNoopJob, registry = None)]
#[oxana(batch_size = 2, batch_timeout_ms = 1000)]
#[oxana(timeout_ms = 500, max_retries = 0)]
struct CancelDuringBatchWorker {
    storage: oxana::Storage,
}

impl CancelDuringBatchWorker {
    async fn process_batch(
        &self,
        jobs: Vec<oxana::BatchItem<WorkerNoopJob>>,
    ) -> Result<(), oxana::BoxError> {
        let [cancelled, other] = jobs.as_slice() else {
            panic!("expected two jobs");
        };
        assert!(self.storage.cancel_job(&cancelled.ctx.meta.id).await?);
        cancelled.ctx.cancelled().await;
        assert!(!other.ctx.is_cancelled());
        // Only the other job should keep this checkpoint after the timeout.
        other.ctx.state.update("peer cancelled").await?;
        std::future::pending().await
    }
}

#[tokio::test]
async fn batch_timeout_discards_only_the_cancelled_job() -> TestResult {
    let pool = setup();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(pool.clone())?;
    let runtime = storage
        .runtime(storage.clone())
        .queue_with_concurrency::<QueueOne>(2)
        .worker::<CancelDuringBatchWorker, WorkerNoopJob>()
        .heartbeat_interval(Duration::from_millis(20))
        .dequeue_timeout(Duration::from_millis(50))
        .exit_when_processed(2);
    storage.enqueue(QueueOne, WorkerNoopJob {}).await?;
    storage.enqueue(QueueOne, WorkerNoopJob {}).await?;
    let stats = tokio::time::timeout(Duration::from_secs(5), runtime.run()).await??;

    assert_eq!(stats.failed, 2);
    let dead = storage
        .list_dead(&oxana::QueueListOpts {
            offset: 0,
            count: 2,
        })
        .await?;
    assert_eq!(dead.len(), 1);
    assert_eq!(
        dead[0].meta.state,
        Some(serde_json::json!("peer cancelled"))
    );
    assert_eq!(dead[0].meta.error.as_deref(), Some("JobTimeout(500ms)"));
    assert_eq!(storage.jobs_count().await?, 0);
    assert_eq!(storage.retries_count().await?, 0);
    assert!(storage.processes().await?.is_empty());
    let mut redis = pool.get().await?;
    let namespace = storage.namespace();
    assert!(
        !redis
            .exists::<_, bool>(format!("{namespace}:cancellations"))
            .await?
    );
    let claims: Vec<String> = redis.keys(format!("{namespace}:processing:*")).await?;
    assert!(claims.is_empty());
    Ok(())
}

#[derive(oxana::Worker)]
#[oxana(context = CancellationToken)]
#[oxana(job = WorkerNoopJob, registry = None, timeout_ms = 0, max_retries = 0)]
#[oxana(batch_size = 2, batch_timeout_ms = 1000)]
struct ZeroTimeoutWorker {
    completed: CancellationToken,
}

impl ZeroTimeoutWorker {
    async fn process_batch(
        &self,
        jobs: Vec<oxana::BatchItem<WorkerNoopJob>>,
    ) -> Result<(), oxana::BoxError> {
        assert_eq!(jobs.len(), 2);
        tokio::time::sleep(Duration::from_millis(10)).await;
        self.completed.cancel();
        Ok(())
    }
}

#[tokio::test]
async fn zero_timeout_disables_the_batch_execution_limit() -> TestResult {
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(setup())?;
    let completed = CancellationToken::new();
    let runtime = storage
        .runtime(completed.clone())
        .queue_with_concurrency::<QueueOne>(2)
        .worker::<ZeroTimeoutWorker, WorkerNoopJob>()
        .exit_when_processed(2);
    storage.enqueue(QueueOne, WorkerNoopJob {}).await?;
    storage.enqueue(QueueOne, WorkerNoopJob {}).await?;

    let stats = tokio::time::timeout(Duration::from_secs(5), runtime.run()).await??;
    assert!(completed.is_cancelled());
    assert_eq!(stats.succeeded, 2);
    assert_eq!(stats.failed, 0);
    assert_eq!(storage.dead_count().await?, 0);
    Ok(())
}
