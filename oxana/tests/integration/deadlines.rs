use crate::claim_recovery::RedisProxy;
use crate::shared::{QueueOne, random_string, setup};
use chrono::{DateTime, Utc};
use oxana::{
    BatchItem, BatchResults, BoxError, Enqueue, Job, Snooze, Storage, testing::EnqueueRecorder,
};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use testresult::TestResult;
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(5);

#[derive(Serialize, Deserialize, Job)]
#[oxana(deadline = Self::deadline)]
struct Task(String, Option<DateTime<Utc>>);

impl Task {
    fn deadline(&self) -> Option<DateTime<Utc>> {
        self.1
    }
}

fn task(action: &str, deadline: Option<DateTime<Utc>>) -> Task {
    Task(action.into(), deadline)
}

fn storage(namespace: &str) -> Result<Storage, oxana::OxanaError> {
    Storage::builder()
        .namespace(namespace)
        .build_from_pool(setup())
}

struct Batch;

#[oxana::worker(registry = None, batch_size = 8, batch_timeout_ms = 350, max_retries = Self::limit)]
impl Batch {
    fn limit(&self, job: &Task) -> u32 {
        if job.0 == "exhausted" { 0 } else { 1 }
    }

    async fn process_batch(&self, jobs: Vec<BatchItem<Task>>) -> Result<(), BoxError> {
        let mut results = Vec::new();
        for item in jobs {
            assert_eq!(
                item.ctx.meta.deadline_at,
                item.job.1.map(|d| d.timestamp_micros())
            );
            results.push(match item.job.0.as_str() {
                "success" => Ok(()),
                "retry" | "exhausted" => Err(std::io::Error::other("failed").into()),
                "snooze" => Err(Snooze(Duration::from_secs(60)).into()),
                _ => panic!("expired job reached handler"),
            });
        }
        Err(BatchResults::new(results).into())
    }
}

struct Single;

#[oxana::worker(registry = None)]
impl Single {
    async fn process(&self, job: Task) -> Result<(), BoxError> {
        match job.0.as_str() {
            "success" => Ok(()),
            "snooze" => Err(Snooze(Duration::MAX).into()),
            "running" => {
                let deadline = job.1.unwrap();
                sleep((deadline - Utc::now()).to_std().unwrap_or_default()).await;
                Ok(())
            }
            "retry" => Err(std::io::Error::other("failed").into()),
            "panic" => panic!("attempt failed"),
            _ => panic!("expired job reached handler"),
        }
    }
}

#[tokio::test]
async fn bulk_validation_and_unique_deadline_conflicts() -> TestResult {
    let store = storage(&random_string())?;
    let at = Utc::now() + chrono::Duration::minutes(1);
    assert!(
        store
            .enqueue_list(
                QueueOne,
                [task("success", None), task("late", Some(Utc::now()))]
            )
            .await
            .is_err()
    );
    assert!(
        store
            .enqueue_at(QueueOne, task("late", Some(at)), at)
            .await
            .is_err()
    );
    assert_eq!(store.jobs_count().await?, 0);

    #[derive(Serialize, Job)]
    #[oxana(name = "unique", unique_id = "same", expires_after_ms = 300_000)]
    struct First;
    #[derive(Serialize, Job)]
    #[oxana(name = "unique", unique_id = "same", expires_after_ms = 600_000, on_conflict = Replace)]
    struct Next;

    let id = store.enqueue(QueueOne, First).await?.into_id();
    let original = store.get_job(&id).await?.unwrap().meta;
    assert_eq!(
        original.deadline_at,
        Some(original.created_at + 300_000_000)
    );
    assert_eq!(
        store.enqueue(QueueOne, First).await?,
        oxana::EnqueueOutcome::Skipped(id.clone())
    );
    assert_eq!(
        store.get_job(&id).await?.unwrap().meta.deadline_at,
        original.deadline_at
    );
    assert_eq!(
        store.enqueue(QueueOne, Next).await?,
        oxana::EnqueueOutcome::Replaced(id.clone())
    );
    let updated = store.get_job(&id).await?.unwrap().meta;
    assert_eq!(updated.deadline_at, Some(updated.created_at + 600_000_000));
    Ok(())
}

#[tokio::test]
async fn batch_wait_filters_expired_invalid_and_valid_jobs_before_mapping_results() -> TestResult {
    let store = storage(&random_string())?;
    let soon = Utc::now() + chrono::Duration::seconds(2);
    let short = Some(Utc::now() + chrono::Duration::seconds(40));
    let long = Some(Utc::now() + chrono::Duration::minutes(5));
    let recorder = EnqueueRecorder::default();
    recorder
        .enqueue_list(
            QueueOne,
            [
                task("invalid", Some(soon)),
                task("success", None),
                task("late", Some(soon)),
                task("invalid", None),
                task("retry", short),
                task("exhausted", long),
                task("snooze", short),
            ],
        )
        .await?;
    let mut ids = Vec::new();
    for (index, mut job) in recorder.envelopes().into_iter().enumerate() {
        if index == 0 || index == 3 {
            job.job.args = serde_json::Value::Null;
        }
        ids.push(store.enqueue_envelope(job).await?.into_id());
    }
    // Leave time for the serial enqueues, then start within the 350 ms batch window.
    sleep(
        (soon - Utc::now())
            .to_std()
            .unwrap_or_default()
            .saturating_sub(Duration::from_millis(200)),
    )
    .await;
    let reports = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&reports);
    let stats = timeout(
        WAIT,
        store
            .runtime(())
            .queue_with_concurrency::<QueueOne>(8)
            .worker::<Batch>()
            .retry_delay_override(|_, _, _| Some(Duration::from_secs(90)))
            .failure_reporter(move |report| seen.lock().unwrap().push(report.metadata.clone()))
            .exit_when_processed(4)
            .run(),
    )
    .await??;
    assert_eq!(
        (
            stats.processed,
            stats.expired,
            stats.succeeded,
            stats.failed,
            stats.panicked
        ),
        (4, 4, 1, 2, 0)
    );
    let persisted = store.stats().await?;
    assert_eq!(persisted.queues[0].expired, 4);
    assert_eq!(persisted.global.expired, 4);
    assert_eq!(
        (
            persisted.global.jobs,
            persisted.global.scheduled,
            persisted.global.retries
        ),
        (0, 0, 0)
    );
    let dead = store
        .list_dead(&oxana::QueueListOpts {
            offset: 0,
            count: 10,
        })
        .await?;
    assert_eq!(dead.len(), 2);
    for index in [3, 5] {
        assert!(dead.iter().any(|e| e.id == ids[index]));
    }
    #[cfg(feature = "prometheus")]
    assert!(
        store
            .metrics()
            .await?
            .encode_to_string()?
            .contains("oxana_jobs_expired_total 4")
    );
    let reports = reports.lock().unwrap();
    assert_eq!(reports.len(), 2);
    assert!(reports.iter().all(|r| r.batch_size == 4 && !r.will_retry));
    Ok(())
}

#[tokio::test]
async fn deadlines_survive_retry_and_snooze_and_expiry_during_the_start_write() -> TestResult {
    let namespace = random_string();
    let store = storage(&namespace)?;
    let proxy = RedisProxy::pause_once(vec!["HMSET".into(), format!("{namespace}:jobs")]).await?;
    let runtime_store = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(proxy.pool.clone())?;
    let long = Some(Utc::now() + chrono::Duration::minutes(5));
    // The batch waits 350 ms. Hold the write across expiry, within the
    // Redis client's 500 ms response timeout.
    let soon = Utc::now() + chrono::Duration::milliseconds(600);
    let ids: Vec<_> = store
        .enqueue_list(
            QueueOne,
            [
                task("success", None),
                task("exhausted", Some(soon)),
                task("retry", long),
                task("snooze", long),
            ],
        )
        .await?
        .into_iter()
        .map(oxana::EnqueueOutcome::into_id)
        .collect();
    let runtime = runtime_store
        .runtime(())
        .queue_with_concurrency::<QueueOne>(4)
        .worker::<Batch>()
        .exit_when_processed(3);
    let hold_start = async {
        proxy.wait_until_paused().await;
        assert!(Utc::now() < soon);
        sleep((soon - Utc::now()).to_std().unwrap_or_default() + Duration::from_millis(5)).await;
        proxy.resume();
    };
    let (stats, ()) = timeout(WAIT, async { tokio::join!(runtime.run(), hold_start) }).await?;
    let stats = stats?;
    assert_eq!(
        (
            stats.processed,
            stats.expired,
            stats.succeeded,
            stats.failed
        ),
        (3, 1, 1, 1)
    );
    for (index, retries) in [(2, 1), (3, 0)] {
        let meta = store.get_job(&ids[index]).await?.unwrap().meta;
        assert_eq!(meta.retries, retries);
        assert_eq!(meta.deadline_at, long.map(|d| d.timestamp_micros()));
    }
    assert_eq!(store.dead_count().await?, 0);
    assert_eq!(
        (store.retries_count().await?, store.scheduled_count().await?),
        (1, 1)
    );
    Ok(())
}

#[tokio::test]
async fn expired_job_leaves_the_only_throttle_slot_for_live_work() -> TestResult {
    #[derive(Serialize, oxana::Queue)]
    #[oxana(registry = None, prefix = "limited", throttle(window_ms = 60_000, limit = 1))]
    struct Limited(String);

    let store = storage(&random_string())?;
    let suffix = random_string();
    let deadline = Utc::now() + chrono::Duration::seconds(1);
    store
        .enqueue_list(
            Limited(suffix.clone()),
            [task("late", Some(deadline)), task("success", None)],
        )
        .await?;
    sleep((deadline - Utc::now()).to_std().unwrap_or_default()).await;
    let runtime = store
        .runtime(())
        .queue::<Limited>()
        .worker::<Single>()
        .exit_when_processed(1);
    let stats = timeout(WAIT, runtime.run()).await??;
    assert_eq!((stats.expired, stats.succeeded, stats.failed), (1, 1, 0));
    assert_eq!(store.jobs_count().await?, 0);
    #[cfg(feature = "prometheus")]
    {
        let metrics = store.metrics().await?.encode_to_string()?;
        assert!(metrics.contains(r#"oxana_queue_expired_total{queue="limited"} 1"#));
        assert!(metrics.contains(&format!(
            r#"oxana_dynamic_queue_expired_total{{queue="limited",suffix="{suffix}"}} 1"#
        )));
    }
    Ok(())
}

#[tokio::test]
async fn drain_skips_expired_jobs_and_counts_attempted_snoozes() -> TestResult {
    let store = storage(&random_string())?;
    let soon = Utc::now() + chrono::Duration::milliseconds(100);
    store
        .enqueue_list(
            QueueOne,
            [
                task("late", Some(soon)),
                task("snooze", Some(soon + chrono::Duration::minutes(1))),
            ],
        )
        .await?;
    sleep(Duration::from_millis(110)).await;
    let stats = store.runtime(()).worker::<Single>().drain(QueueOne).await?;
    assert_eq!(
        (
            stats.processed,
            stats.failed,
            stats.succeeded,
            stats.expired
        ),
        (1, 0, 0, 2)
    );
    assert_eq!(store.stats().await?.global.expired, 0);
    assert_eq!(store.jobs_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn running_jobs_finish_and_real_panics_are_reported_once() -> TestResult {
    let store = storage(&random_string())?;
    let reports = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&reports);
    let expired = Utc::now() + chrono::Duration::milliseconds(100);
    store.enqueue(QueueOne, task("late", Some(expired))).await?;
    sleep(Duration::from_millis(110)).await;
    let soon = Some(Utc::now() + chrono::Duration::milliseconds(500));
    store
        .enqueue_list(QueueOne, [task("running", soon), task("panic", soon)])
        .await?;
    let stats = timeout(
        WAIT,
        store
            .runtime(())
            .queue_with_concurrency::<QueueOne>(2)
            .worker::<Single>()
            .failure_reporter(move |report| seen.lock().unwrap().push(report.metadata.will_retry))
            .exit_when_processed(2)
            .run(),
    )
    .await??;
    assert_eq!(
        (stats.succeeded, stats.panicked, stats.failed, stats.expired),
        (1, 1, 1, 2)
    );
    assert_eq!(*reports.lock().unwrap(), [false]);
    assert_eq!(store.dead_count().await?, 0);
    assert_eq!(store.jobs_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn rejected_expiry_ack_recovers_as_an_all_expired_batch() -> TestResult {
    let namespace = random_string();
    let store = storage(&namespace)?;
    let soon = Some(Utc::now() + chrono::Duration::milliseconds(100));
    store
        .enqueue_list(QueueOne, [task("late", soon), task("late", soon)])
        .await?;
    sleep(Duration::from_millis(110)).await;
    let script = deadpool_redis::redis::Script::new(include_str!("../../src/finish_success.lua"));
    let proxy = RedisProxy::reject_once(vec![
        "EVALSHA".into(),
        script.get_hash().into(),
        "3".into(),
        format!("{namespace}:jobs"),
    ])
    .await?;
    let failing = Storage::builder()
        .namespace(&namespace)
        .build_from_pool(proxy.pool.clone())?;
    let result = timeout(
        WAIT,
        failing
            .runtime(())
            .queue_with_concurrency::<QueueOne>(2)
            .worker::<Batch>()
            .run(),
    )
    .await?;
    assert!(proxy.injected() && result.is_err());
    assert_eq!(store.jobs_count().await?, 2);
    assert_eq!(store.stats().await?.global.expired, 0);

    let done = Arc::new(tokio::sync::Notify::new());
    let signal = Arc::clone(&done);
    let runtime = store
        .runtime(())
        .queue_with_concurrency::<QueueOne>(2)
        .worker::<Batch>()
        .idle_poll_interval(Duration::from_millis(10))
        .resurrect_scan_interval(Duration::from_millis(20))
        .shutdown_on(async move {
            signal.notified().await;
            Ok(())
        });
    let observe = async {
        while store.jobs_count().await.unwrap() > 0 {
            sleep(Duration::from_millis(10)).await;
        }
        done.notify_one();
    };
    let (stats, ()) = timeout(WAIT, async { tokio::join!(runtime.run(), observe) }).await?;
    let stats = stats?;
    assert_eq!(
        (
            stats.expired,
            stats.processed,
            stats.failed,
            stats.succeeded
        ),
        (2, 0, 0, 0)
    );
    assert_eq!(store.stats().await?.global.expired, 2);
    assert_eq!(store.dead_count().await?, 0);
    Ok(())
}

#[tokio::test]
async fn slow_timeout_hook_cannot_start_late_jobs_in_runtime_or_drain() -> TestResult {
    struct SlowTimeout;
    #[oxana::worker(registry = None, timeout = Self::timeout)]
    impl SlowTimeout {
        fn timeout(&self) -> Option<Duration> {
            std::thread::sleep(Duration::from_millis(250));
            None
        }

        async fn process(&self, job: Task) -> std::io::Result<()> {
            assert_eq!(job.0, "success");
            Ok(())
        }
    }

    let store = storage(&random_string())?;
    for drain in [false, true] {
        let deadline = Utc::now() + chrono::Duration::milliseconds(200);
        store
            .enqueue_list(
                QueueOne,
                [task("late", Some(deadline)), task("success", None)],
            )
            .await?;
        let runtime = store
            .runtime(())
            .queue_with_concurrency::<QueueOne>(1)
            .worker::<SlowTimeout>();
        let counts = if drain {
            let stats = runtime.drain(QueueOne).await?;
            (stats.expired, stats.processed, stats.succeeded)
        } else {
            let stats = timeout(WAIT, runtime.exit_when_processed(1).run()).await??;
            (stats.expired, stats.processed, stats.succeeded)
        };
        assert_eq!(counts, (1, 1, 1));
    }
    Ok(())
}

#[tokio::test]
async fn a_slow_failure_reporter_does_not_move_the_retry_past_the_deadline() -> TestResult {
    let store = storage(&random_string())?;
    let deadline = Utc::now() + chrono::Duration::seconds(12);
    let id = store
        .enqueue(QueueOne, task("retry", Some(deadline)))
        .await?
        .into_id();
    let reported = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&reported);
    let stats = timeout(
        WAIT,
        store
            .runtime(())
            .queue::<QueueOne>()
            .worker::<Single>()
            .retry_delay_override(|_, _, _| Some(Duration::from_secs(10)))
            .failure_reporter(move |report| {
                *seen.lock().unwrap() = Some(report.metadata.will_retry);
                std::thread::sleep(Duration::from_millis(2_100));
            })
            .exit_when_processed(1)
            .run(),
    )
    .await??;
    assert_eq!(*reported.lock().unwrap(), Some(true));
    assert_eq!((stats.failed, stats.expired), (1, 0));
    let meta = store.get_job(&id).await?.unwrap().meta;
    assert_eq!(meta.retries, 1);
    assert!(meta.scheduled_at < deadline.timestamp_micros());
    assert_eq!(store.retries_count().await?, 1);
    Ok(())
}
