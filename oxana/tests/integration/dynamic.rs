use crate::shared::*;
use serde::Serialize;
use testresult::TestResult;

#[derive(Serialize)]
struct QueueDynamic(i32);

impl oxana::Queue for QueueDynamic {
    fn key(&self) -> Result<String, oxana::OxanaError> {
        Ok(format!(
            "dynamic#{}",
            oxana::value_to_queue_key(serde_json::to_value(self)?)
        ))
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
        .worker::<WorkerNoop>()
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
async fn idle_grace_applies_across_prefixes_for_retries_and_scheduled_work() -> TestResult {
    use crate::retry::{WorkerRedisSetWithRetry, WorkerRedisSetWithRetryJob};
    use std::time::Duration;

    let redis = setup();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis.clone())?;
    let job = || WorkerRedisSetWithRetryJob {
        key: random_string(),
        value_first: "first".into(),
        value_second: "second".into(),
    };
    storage.enqueue(QueueDynamic(1), job()).await?;
    storage.enqueue(LegacyTeam, job()).await?;
    storage
        .enqueue_in(QueueDynamic(1), job(), Duration::from_millis(600))
        .await?;
    let queue = |prefix| {
        oxana::QueueConfig::as_dynamic(prefix).discovery_interval(Duration::from_millis(20))
    };
    let runtime = storage
        .runtime(WorkerState { redis })
        .queue_with(queue("dynamic"))
        .queue_with(queue("team"))
        .dynamic_queue_idle_grace(Duration::from_millis(50))
        .worker::<WorkerRedisSetWithRetry>()
        // A retry can become ready before a busy runtime completes retirement.
        // The coordinator test waits for both prefixes to retire explicitly.
        .idle_poll_interval(Duration::from_millis(100))
        .retry_delay_override(|_, _, _| Some(Duration::from_millis(200)))
        .retry_poll_interval(Duration::from_millis(20))
        .schedule_poll_interval(Duration::from_millis(20))
        .exit_when_processed(6);
    let stats = tokio::time::timeout(Duration::from_secs(5), runtime.run()).await??;
    assert_eq!((stats.failed, stats.succeeded), (3, 3));
    assert_eq!(storage.scheduled_count().await?, 0);
    assert_eq!(storage.retries_count().await?, 0);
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
    fn key(&self) -> Result<String, oxana::OxanaError> {
        Ok("team-west".into())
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
        .worker::<WorkerNoop>()
        .exit_when_processed(1);
    let stats = tokio::time::timeout(std::time::Duration::from_secs(3), runtime.run()).await??;
    assert_eq!(stats.processed, 1);
    assert_eq!(storage.enqueued_count(LegacyTeam).await?, 0);
    Ok(())
}

struct West;

impl oxana::Queue for West {
    fn key(&self) -> Result<String, oxana::OxanaError> {
        Ok("team-west-1".into())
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
        .worker::<WorkerNoop>()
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

#[cfg(feature = "macros")]
#[tokio::test]
async fn failed_key_serialization_never_uses_an_empty_suffix() -> TestResult {
    use oxana::{OxanaError, Queue};

    #[derive(oxana::Queue)]
    #[oxana(prefix = "broken", registry = None)]
    struct BrokenQueue(u64);

    impl Serialize for BrokenQueue {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom(format!(
                "invalid tenant {}",
                self.0
            )))
        }
    }

    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(setup())?;
    let queue = || BrokenQueue(42);
    let errors = [
        queue().key().unwrap_err(),
        storage
            .enqueue(queue(), WorkerNoopJob {})
            .await
            .unwrap_err(),
        storage
            .enqueue_list(queue(), [WorkerNoopJob {}])
            .await
            .unwrap_err(),
        storage
            .enqueue_at(queue(), WorkerNoopJob {}, chrono::Utc::now())
            .await
            .unwrap_err(),
        storage.enqueued_count(queue()).await.unwrap_err(),
        storage.pause_queue(queue()).await.unwrap_err(),
        storage.runtime(()).drain(queue()).await.unwrap_err(),
    ];
    for error in errors {
        assert!(matches!(error, OxanaError::JsonError(e) if e.to_string() == "invalid tenant 42"));
    }
    assert_eq!(storage.jobs_count().await?, 0);
    assert_eq!(storage.enqueued_count("broken#").await?, 0);
    assert!(storage.queue_config("broken#").await?.is_none());
    Ok(())
}

#[tokio::test]
async fn exact_monitoring_keys_address_the_same_queue_as_typed_queues() -> TestResult {
    use oxana::{Queue, QueueListOpts};

    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(setup())?;
    let key = "dynamic#42";
    assert_eq!(QueueDynamic(42).key()?, key);
    let id = storage
        .enqueue(QueueDynamic(42), WorkerNoopJob {})
        .await?
        .into_id();
    storage.enqueue(QueueDynamic(43), WorkerNoopJob {}).await?;
    assert_eq!(storage.enqueued_count(key).await?, 1);
    assert!(storage.latency_ms(key).await? >= 0.0);
    let jobs = storage
        .list_queue_jobs(
            key,
            &QueueListOpts {
                offset: 0,
                count: 10,
            },
        )
        .await?;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].id, id);

    storage.pause_queue(QueueDynamic(42)).await?;
    let stored = storage.queue_config(key).await?.unwrap();
    assert_eq!(stored.state, oxana::QueueState::Paused);
    assert_eq!(stored.concurrency, None);
    let configs = storage.queue_configs(&[key, "dynamic#43"]).await?;
    assert_eq!(configs.len(), 1);
    assert_eq!(configs.get(key), Some(&stored));
    assert_eq!(
        storage
            .queue_config(QueueDynamic(42))
            .await?
            .unwrap()
            .concurrency,
        Some(1)
    );
    storage.reset_queue_config(key).await?;
    assert!(storage.queue_config(QueueDynamic(42)).await?.is_none());
    storage.wipe_queue(key).await?;
    assert_eq!(storage.enqueued_count(QueueDynamic(42)).await?, 0);
    assert_eq!(storage.enqueued_count("dynamic#43").await?, 1);
    Ok(())
}
