use crate::shared::{WorkerNoop, WorkerNoopJob, random_string, setup};
use oxana::Queue;
use std::time::Duration;
use testresult::TestResult;

mod groups {
    #[derive(oxana::QueueGroup)]
    pub struct Notifications;
}

#[derive(oxana::QueueGroup)]
struct Slow;

// This static key also matches the tenant prefix. Excluding the queue must
// prevent the dynamic watcher from claiming its jobs.
#[derive(oxana::Queue)]
#[oxana(registry = None, key = "tenant#digest", groups(groups::Notifications, Slow))]
struct Digest;

#[derive(serde::Serialize, serde::Deserialize, oxana::Job)]
struct SendDigest {}

struct DigestWorker;

#[oxana::worker(registry = None, cron(schedule = "* * * * * *", queue = Digest))]
impl DigestWorker {
    async fn process(&self, _: SendDigest) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(serde::Serialize, oxana::Queue)]
#[oxana(registry = None, prefix = "tenant", groups(groups::Notifications))]
struct Tenant(u64);

#[tokio::test]
async fn selected_dynamic_group_processes_subqueues_and_leaves_excluded_work() -> TestResult {
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(setup())?;
    let runtime = storage
        .runtime(())
        .with_config(serde_json::from_str(
            r#"{"only_groups":["notifications"],"except_groups":["slow"]}"#,
        )?)?
        .worker::<DigestWorker>()
        .queue_with_concurrency::<Tenant>(2)
        .worker::<WorkerNoop>()
        .exit_when_processed(2);

    assert!(Digest::to_config().in_group::<groups::Notifications>());
    assert!(Digest::to_config().in_group::<Slow>());
    storage.enqueue(Digest, SendDigest {}).await?;
    storage.enqueue(Tenant(1), WorkerNoopJob {}).await?;
    storage.enqueue(Tenant(2), WorkerNoopJob {}).await?;

    tokio::time::timeout(Duration::from_secs(10), runtime.run()).await??;
    assert_eq!(storage.enqueued_count(Tenant(1)).await?, 0);
    assert_eq!(storage.enqueued_count(Tenant(2)).await?, 0);
    assert_eq!(storage.enqueued_count(Digest).await?, 1);
    assert_eq!(storage.scheduled_count().await?, 0);
    Ok(())
}
