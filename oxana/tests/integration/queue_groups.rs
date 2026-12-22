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

#[derive(oxana::Queue)]
#[oxana(registry = None, groups(groups::Notifications, Slow))]
struct Digest;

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
        .only_group::<groups::Notifications>()
        .except_group::<Slow>()
        .queue::<Digest>()
        .queue_with_concurrency::<Tenant>(2)
        .worker::<WorkerNoop>()
        .exit_when_processed(2);

    assert!(Digest::to_config().in_group::<groups::Notifications>());
    assert!(Digest::to_config().in_group::<Slow>());
    storage.enqueue(Digest, WorkerNoopJob {}).await?;
    storage.enqueue(Tenant(1), WorkerNoopJob {}).await?;
    storage.enqueue(Tenant(2), WorkerNoopJob {}).await?;

    tokio::time::timeout(Duration::from_secs(10), runtime.run()).await??;
    assert_eq!(storage.enqueued_count(Tenant(1)).await?, 0);
    assert_eq!(storage.enqueued_count(Tenant(2)).await?, 0);
    assert_eq!(storage.enqueued_count(Digest).await?, 1);
    Ok(())
}
