use crate::shared::*;
use serde::Serialize;
use testresult::TestResult;

#[derive(Serialize)]
struct QueueDynamic(i32);

impl oxana::Queue for QueueDynamic {
    fn key(&self) -> String {
        format!(
            "dynamic#{}",
            oxana::value_to_queue_key(serde_json::to_value(self).unwrap_or_default())
        )
    }

    fn to_config() -> oxana::QueueConfig {
        oxana::QueueConfig::as_dynamic("dynamic")
    }
}

#[tokio::test]
pub async fn test_dynamic() -> TestResult {
    let redis_pool = setup();
    let ctx = ();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool)?;
    let runtime = storage
        .runtime(ctx)
        .queue::<QueueDynamic>()
        .worker::<WorkerNoop, WorkerNoopJob>()
        .exit_when_processed(2);

    storage.enqueue(QueueDynamic(1), WorkerNoopJob {}).await?;
    storage.enqueue(QueueDynamic(2), WorkerNoopJob {}).await?;

    assert_eq!(storage.enqueued_count(QueueDynamic(1)).await?, 1);
    assert_eq!(storage.enqueued_count(QueueDynamic(2)).await?, 1);
    assert_eq!(storage.enqueued_count(QueueDynamic(3)).await?, 0);

    let stats = runtime.run().await?;

    assert_eq!(stats.processed, 2);
    assert_eq!(storage.dead_count().await?, 0);
    assert_eq!(storage.enqueued_count(QueueDynamic(1)).await?, 0);
    assert_eq!(storage.enqueued_count(QueueDynamic(2)).await?, 0);
    assert_eq!(storage.enqueued_count(QueueDynamic(3)).await?, 0);
    assert_eq!(storage.jobs_count().await?, 0);

    Ok(())
}

#[tokio::test]
async fn idle_discovery_does_not_delay_shutdown() -> TestResult {
    use std::time::Duration;
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(setup())?;
    storage
        .runtime(())
        .queue_with(
            oxana::QueueConfig::as_dynamic("idle").discovery_interval(Duration::from_secs(60)),
        )
        .shutdown_on(async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok(())
        })
        .shutdown_timeout(Duration::from_secs(2))
        .run()
        .await?;
    Ok(())
}

struct LegacyTeam;

impl oxana::Queue for LegacyTeam {
    fn key(&self) -> String {
        "team-west".into()
    }

    fn to_config() -> oxana::QueueConfig {
        oxana::QueueConfig::as_dynamic("team")
    }
}

struct Billing;

impl oxana::Queue for Billing {
    fn to_config() -> oxana::QueueConfig {
        oxana::QueueConfig::as_static("team#billing")
    }
}

#[tokio::test]
async fn legacy_hyphenated_queue_still_runs() -> TestResult {
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(setup())?;
    storage.enqueue(LegacyTeam, WorkerNoopJob {}).await?;
    let runtime = storage
        .runtime(())
        .queue::<LegacyTeam>()
        .worker::<WorkerNoop, WorkerNoopJob>()
        .exit_when_processed(1);
    let stats = tokio::time::timeout(std::time::Duration::from_secs(3), runtime.run()).await??;
    assert_eq!(stats.processed, 1);
    assert_eq!(storage.enqueued_count(LegacyTeam).await?, 0);
    Ok(())
}

struct West;

impl oxana::Queue for West {
    fn key(&self) -> String {
        "team-west-1".into()
    }

    fn to_config() -> oxana::QueueConfig {
        oxana::QueueConfig::as_dynamic("team-west")
    }
}

#[tokio::test]
async fn dynamic_watcher_respects_excluded_static_child_and_nested_family() -> TestResult {
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(setup())?;
    storage.enqueue(Billing, WorkerNoopJob {}).await?;
    storage.enqueue(West, WorkerNoopJob {}).await?;
    storage.enqueue(LegacyTeam, WorkerNoopJob {}).await?;
    let stats = storage
        .runtime(())
        .queue::<LegacyTeam>()
        .queue::<Billing>()
        .except_queue::<Billing>()
        .queue::<West>()
        .except_queue::<West>()
        .worker::<WorkerNoop, WorkerNoopJob>()
        .shutdown_on(async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            Ok(())
        })
        .run()
        .await?;
    assert_eq!(stats.processed, 1);
    assert_eq!(storage.enqueued_count(LegacyTeam).await?, 0);
    assert_eq!(storage.enqueued_count(Billing).await?, 1);
    assert_eq!(storage.enqueued_count(West).await?, 1);
    Ok(())
}
