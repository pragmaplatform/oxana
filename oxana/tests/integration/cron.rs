use crate::shared::*;
use deadpool_redis::redis::AsyncCommands;
use oxana::{Queue, QueueConfig};
use serde::{Deserialize, Serialize};
use testresult::TestResult;

#[derive(Debug, Serialize, Deserialize)]
pub struct CronWorkerRedisCounterJob {}

pub struct CronWorkerRedisCounter {
    state: oxana::Context<WorkerState>,
}

impl oxana::Job for CronWorkerRedisCounterJob {}

impl oxana::FromContext<WorkerState> for CronWorkerRedisCounter {
    fn from_context(ctx: &oxana::Context<WorkerState>) -> Self {
        Self { state: ctx.clone() }
    }
}

impl oxana::Worker<CronWorkerRedisCounterJob> for CronWorkerRedisCounter {
    type Error = WorkerError;

    async fn run_batch(
        &self,
        jobs: Vec<oxana::BatchItem<CronWorkerRedisCounterJob>>,
    ) -> Result<(), WorkerError> {
        let mut redis = self.state.redis.get().await?;
        for _item in jobs {
            let _: () = redis.incr("cron:counter", 1).await?;
        }
        Ok(())
    }

    fn cron_schedule() -> Option<String> {
        Some("* * * * * *".to_string())
    }

    fn cron_queue_config() -> Option<QueueConfig> {
        Some(QueueOne::to_config())
    }
}

#[tokio::test]
pub async fn test_cron() -> TestResult {
    let redis_pool = setup();
    let mut redis_conn = redis_pool.get().await?;
    let _: i64 = redis_conn.del("cron:counter").await?;

    let ctx = WorkerState {
        redis: redis_pool.clone(),
    };

    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool.clone())?;
    let runtime = storage
        .runtime(ctx)
        .worker::<CronWorkerRedisCounter, CronWorkerRedisCounterJob>()
        .exit_when_processed(2);

    runtime.run().await?;

    let value: Option<i64> = redis_conn.get("cron:counter").await?;

    assert_eq!(value, Some(2));

    Ok(())
}
