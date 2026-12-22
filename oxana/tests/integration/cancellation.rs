use std::{sync::Arc, time::Duration};

use deadpool_redis::redis::AsyncCommands;
use oxana::{JobContext, Storage};
use testresult::TestResult;
use tokio::sync::Notify;

use crate::shared::{QueueOne, random_string, setup};

#[derive(serde::Serialize, serde::Deserialize)]
struct Cancellable;

impl oxana::Job for Cancellable {
    fn unique_id(&self) -> Option<String> {
        Some("one".into())
    }
}

struct WaitForCancellation(Arc<Notify>);

impl oxana::FromContext<Arc<Notify>> for WaitForCancellation {
    fn from_context(started: &oxana::Ctx<Arc<Notify>>) -> Self {
        Self(Arc::clone(started))
    }
}

impl oxana::Worker for WaitForCancellation {
    type Job = Cancellable;
    type Error = oxana::BoxError;

    async fn process(&self, _: Cancellable, ctx: &JobContext) -> Result<(), Self::Error> {
        assert!(!ctx.is_cancelled());
        self.0.notify_one();
        ctx.cancelled().await;
        assert!(ctx.is_cancelled());
        ctx.state.update("stopped").await?;
        Err(std::io::Error::other("interrupted").into())
    }
}

#[tokio::test]
async fn cancellation_wakes_the_worker_and_releases_the_unique_claim() -> TestResult {
    let pool = setup();
    let namespace = random_string();
    let storage = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(pool.clone())?;
    let started = Arc::new(Notify::new());
    let runtime = storage
        .runtime(Arc::clone(&started))
        .queue::<QueueOne>()
        .worker::<WaitForCancellation>()
        .heartbeat_interval(Duration::from_millis(20))
        .idle_poll_interval(Duration::from_millis(10))
        .exit_when_processed(1);
    let id = storage.enqueue(QueueOne, Cancellable).await?.into_id();
    assert!(!storage.cancel_job(&id).await?);
    let cancel = async {
        started.notified().await;
        assert!(storage.cancel_job(&id).await?);
        Ok::<_, oxana::OxanaError>(())
    };
    let (stats, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(runtime.run(), cancel)
    })
    .await??;
    assert_eq!(stats.processed, 1);
    assert_eq!(stats.panicked, 0);
    assert!(!storage.cancel_job(&id).await?);
    assert!(storage.get_job(&id).await?.is_none());
    assert_eq!(storage.retries_count().await?, 0);
    assert_eq!(storage.dead_count().await?, 0);
    let mut redis = pool.get().await?;
    let claims: Vec<String> = redis.keys(format!("{namespace}:processing:*")).await?;
    assert!(claims.is_empty());
    assert_eq!(
        storage.enqueue(QueueOne, Cancellable).await?,
        oxana::EnqueueOutcome::Enqueued(id)
    );
    Ok(())
}
