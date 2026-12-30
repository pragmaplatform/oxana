use crate::shared::{QueueOne, random_string, setup};
use oxana::{BatchItem, BatchResults, BoxError, QueueListOpts, Snooze, Storage, Terminal};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use testresult::TestResult;

#[derive(Clone, Copy, Serialize, Deserialize)]
enum Action {
    Success,
    Retry,
    Exhausted,
    Terminal,
    Snooze,
    Short,
    Long,
    Panic,
    Timeout,
}
impl oxana::Job for Action {}

#[derive(Debug, thiserror::Error)]
#[error("wrapped")]
struct Wrapped(#[source] BoxError);

struct Batch;

#[oxana::worker(
    registry = None,
    batch_size = 6,
    batch_timeout_ms = 100,
    timeout_ms = 100,
    max_retries = Self::limit,
)]
impl Batch {
    fn limit(&self, job: &Action) -> u32 {
        if matches!(job, Action::Exhausted) {
            0
        } else {
            2
        }
    }

    async fn process_batch(&self, jobs: Vec<BatchItem<Action>>) -> Result<(), BoxError> {
        let mut results = Vec::new();
        for item in jobs {
            let result = match item.job {
                Action::Success => Ok(()),
                Action::Retry | Action::Exhausted => Err(std::io::Error::other("temporary").into()),
                Action::Terminal => Err(Wrapped(Terminal("invalid".into()).into()).into()),
                Action::Snooze => Err(Wrapped(Snooze(Duration::from_secs(60)).into()).into()),
                Action::Short => continue,
                Action::Long => {
                    results.push(Ok(()));
                    Ok(())
                }
                Action::Panic => panic!("incomplete batch"),
                Action::Timeout => std::future::pending().await,
            };
            results.push(result);
        }
        Err(Wrapped(BatchResults::new(results).into()).into())
    }
}

fn storage() -> Result<Storage, oxana::OxanaError> {
    Storage::builder()
        .namespace(random_string())
        .build_from_pool(setup())
}

const PAGE: QueueListOpts = QueueListOpts {
    offset: 0,
    count: 10,
};

#[tokio::test]
async fn mixed_results_follow_valid_input_order_and_count_one_execution() -> TestResult {
    let storage = storage()?;
    let success = storage.enqueue(QueueOne, Action::Success).await?.into_id();
    let invalid = random_string();
    storage
        .enqueue_envelope(oxana::JobEnvelope {
            id: invalid.clone(),
            queue: "one".into(),
            job: oxana::JobData {
                name: std::any::type_name::<Action>().into(),
                args: serde_json::Value::Null,
            },
            meta: oxana::JobMeta::new(invalid.clone(), chrono::Utc::now().timestamp_micros()),
        })
        .await?;
    let retry = storage.enqueue(QueueOne, Action::Retry).await?.into_id();
    let exhausted = storage
        .enqueue(QueueOne, Action::Exhausted)
        .await?
        .into_id();
    let terminal = storage.enqueue(QueueOne, Action::Terminal).await?.into_id();
    let snooze = storage.enqueue(QueueOne, Action::Snooze).await?.into_id();

    let reports = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&reports);
    let before = chrono::Utc::now().timestamp_micros();
    let stats = storage
        .runtime(())
        .queue_with_concurrency::<QueueOne>(6)
        .worker::<Batch>()
        .failure_reporter(move |report| {
            recorded.lock().unwrap().push(report.metadata.clone());
        })
        .retry_delay_override(|err, _, _| {
            err.is::<std::io::Error>()
                .then_some(Duration::from_secs(90))
        })
        .error_formatter(|err| format!("formatted {err}"))
        .exit_when_processed(5)
        .run()
        .await?;
    assert_eq!(
        (
            stats.processed,
            stats.succeeded,
            stats.failed,
            stats.panicked
        ),
        (5, 1, 3, 0)
    );
    let queues = storage.stats_queues().await?;
    let queue = queues.iter().find(|queue| queue.key == "one").unwrap();
    assert_eq!((queue.processed, queue.succeeded, queue.failed), (5, 1, 3));
    assert!(storage.get_job(&success).await?.is_none());
    let retries = storage.list_retries(&PAGE).await?;
    assert_eq!(retries.len(), 1);
    assert_eq!(retries[0].id, retry);
    assert_eq!(retries[0].meta.retries, 1);
    assert!(retries[0].meta.scheduled_at >= before + 90_000_000);
    assert_eq!(
        retries[0].meta.error.as_deref(),
        Some("formatted temporary")
    );
    let scheduled = storage.list_scheduled(&PAGE).await?;
    assert_eq!(scheduled.len(), 1);
    assert_eq!(scheduled[0].id, snooze);
    assert_eq!(scheduled[0].meta.retries, 0);
    let dead = storage.list_dead(&PAGE).await?;
    assert_eq!(dead.len(), 3);
    for id in [&invalid, &terminal, &exhausted] {
        assert!(dead.iter().any(|job| &job.id == id));
    }
    let metrics = storage
        .job_metrics_for(
            &oxana::MetricIdentity {
                worker: std::any::type_name::<Action>().into(),
            },
            Default::default(),
        )
        .await?
        .totals;
    assert_eq!(
        (metrics.processed, metrics.succeeded, metrics.failed),
        (4, 1, 3)
    );
    assert_eq!(
        (metrics.successful_executions, metrics.failed_executions),
        (0, 1)
    );

    let reports = reports.lock().unwrap();
    assert_eq!(reports.len(), 3);
    for (id, will_retry) in [(retry, true), (exhausted, false), (terminal, false)] {
        let report = reports.iter().find(|r| r.jobs[0].job_id == id).unwrap();
        assert_eq!(report.batch_size, 5);
        assert_eq!(report.jobs.len(), 1);
        assert_eq!(report.will_retry, will_retry);
        assert_eq!(report.terminal, !will_retry);
    }
    Ok(())
}

#[tokio::test]
async fn successful_and_snoozed_items_record_at_most_one_timing() -> TestResult {
    use Action::{Snooze, Success};
    for (actions, successes) in [
        ([Success, Success], 2),
        ([Success, Snooze], 1),
        ([Snooze, Snooze], 0),
    ] {
        let storage = storage()?;
        storage.enqueue_list(QueueOne, actions).await?;
        let stats = storage
            .runtime(())
            .queue_with_concurrency::<QueueOne>(2)
            .worker::<Batch>()
            .exit_when_processed(2)
            .run()
            .await?;
        assert_eq!(
            (stats.processed, stats.succeeded, stats.failed),
            (2, successes, 0)
        );
        let metrics = storage
            .job_metrics_for(
                &oxana::MetricIdentity {
                    worker: std::any::type_name::<Action>().into(),
                },
                Default::default(),
            )
            .await?;
        let executions = u64::from(successes > 0);
        assert_eq!(metrics.totals.processed, successes);
        assert_eq!(metrics.totals.failed_executions, 0);
        assert_eq!(metrics.totals.successful_executions, executions);
        assert_eq!(
            metrics
                .histogram
                .iter()
                .map(|bucket| bucket.count)
                .sum::<u64>(),
            executions
        );
    }
    Ok(())
}

#[tokio::test]
async fn rejected_ack_for_all_success_items_counts_no_jobs() -> TestResult {
    dotenvy::from_filename(".env.test").ok();
    let namespace = random_string();
    let script = deadpool_redis::redis::Script::new(include_str!("../../src/finish_success.lua"));
    let proxy = crate::claim_recovery::RedisProxy::reject_once(vec![
        "EVALSHA".into(),
        script.get_hash().into(),
        "3".into(),
        format!("{namespace}:jobs"),
    ])
    .await?;
    let storage = Storage::builder()
        .namespace(namespace)
        .build_from_pool(proxy.pool.clone())?;
    storage
        .enqueue_list(QueueOne, [Action::Success, Action::Success])
        .await?;
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        storage
            .runtime(())
            .queue_with_concurrency::<QueueOne>(2)
            .worker::<Batch>()
            .run(),
    )
    .await?;
    assert!(proxy.injected());
    assert!(matches!(result, Err(oxana::OxanaError::Redis(_))));
    assert_eq!(storage.jobs_count().await?, 2);
    let metrics = storage
        .job_metrics_for(
            &oxana::MetricIdentity {
                worker: std::any::type_name::<Action>().into(),
            },
            Default::default(),
        )
        .await?
        .totals;
    assert_eq!(
        (
            metrics.processed,
            metrics.succeeded,
            metrics.successful_executions
        ),
        (0, 0, 0)
    );
    Ok(())
}

#[tokio::test]
async fn malformed_or_incomplete_results_never_acknowledge_a_prefix() -> TestResult {
    for action in [Action::Short, Action::Long, Action::Panic, Action::Timeout] {
        let storage = storage()?;
        storage
            .enqueue_list(QueueOne, [Action::Success, action])
            .await?;
        let stats = storage
            .runtime(())
            .queue_with_concurrency::<QueueOne>(2)
            .worker::<Batch>()
            .exit_when_processed(2)
            .run()
            .await?;
        assert_eq!((stats.succeeded, stats.failed), (0, 2));
        let retries = storage.list_retries(&PAGE).await?;
        assert_eq!(retries.len(), 2);
        let reason = match action {
            Action::Panic => "incomplete batch",
            Action::Timeout => "JobTimeout",
            _ => "BatchResults contained",
        };
        for job in retries {
            assert!(job.meta.error.unwrap().contains(reason));
        }
    }
    Ok(())
}

#[tokio::test]
async fn drain_resolves_singletons_and_keeps_drain_failure_policy() -> TestResult {
    let storage = storage()?;
    storage
        .enqueue_list(
            QueueOne,
            [
                Action::Success,
                Action::Snooze,
                Action::Retry,
                Action::Terminal,
                Action::Short,
                Action::Long,
            ],
        )
        .await?;
    let stats = storage
        .runtime(())
        .worker::<Batch>()
        .drain(QueueOne)
        .await?;
    assert_eq!((stats.processed, stats.succeeded, stats.failed), (6, 1, 4));
    assert_eq!(storage.scheduled_count().await?, 1);
    assert_eq!(storage.retries_count().await?, 0);
    assert_eq!(storage.dead_count().await?, 4);
    Ok(())
}

struct Single;

#[oxana::worker(registry = None, max_retries = 0)]
impl Single {
    async fn process(&self, _: Action) -> Result<(), BoxError> {
        Err(BatchResults::new([Ok(())]).into())
    }
}

#[tokio::test]
async fn single_workers_cannot_acknowledge_with_batch_results() -> TestResult {
    let storage = storage()?;
    let runtime = storage
        .runtime(())
        .queue::<QueueOne>()
        .worker::<Single>()
        .exit_when_processed(1);
    storage.enqueue(QueueOne, Action::Success).await?;
    assert_eq!(runtime.drain(QueueOne).await?.failed, 1);
    storage.enqueue(QueueOne, Action::Success).await?;
    assert_eq!(runtime.run().await?.failed, 1);
    assert_eq!(storage.dead_count().await?, 2);
    Ok(())
}

#[cfg(feature = "tracing-instrument")]
#[tokio::test]
async fn finished_event_and_job_span_match_batch_metrics() -> TestResult {
    use tracing::{Event, Subscriber, field::Visit, span};
    use tracing_subscriber::{Layer, layer::Context, prelude::*};

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<bool>>>);

    impl Visit for Capture {
        fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
            if field.name() == "success" {
                self.0.lock().unwrap().push(value);
            }
        }

        fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
    }

    impl<S: Subscriber> Layer<S> for Capture {
        fn on_record(&self, _: &span::Id, values: &span::Record<'_>, _: Context<'_, S>) {
            values.record(&mut self.clone());
        }

        fn on_event(&self, event: &Event<'_>, _: Context<'_, S>) {
            if event.metadata().target() == "oxana::executor" {
                event.record(&mut self.clone());
            }
        }
    }

    let capture = Capture::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
    for (actions, success) in [
        ([Action::Success, Action::Success], true),
        ([Action::Success, Action::Snooze], true),
        ([Action::Snooze, Action::Snooze], false),
        ([Action::Success, Action::Retry], false),
    ] {
        let storage = storage()?;
        storage.enqueue_list(QueueOne, actions).await?;
        storage
            .runtime(())
            .queue_with_concurrency::<QueueOne>(2)
            .worker::<Batch>()
            .exit_when_processed(2)
            .run()
            .await?;
        assert_eq!(*capture.0.lock().unwrap(), [success, success]);
        capture.0.lock().unwrap().clear();
    }
    Ok(())
}

#[cfg(feature = "anyhow")]
#[tokio::test]
async fn anyhow_items_preserve_top_level_controls_before_boxing() -> TestResult {
    struct AnyhowBatch;

    #[oxana::worker(registry = None, batch_size = 2, batch_timeout_ms = 100)]
    impl AnyhowBatch {
        async fn process_batch(&self, jobs: Vec<BatchItem<Action>>) -> anyhow::Result<()> {
            let results = jobs.into_iter().map(|item| match item.job {
                Action::Terminal => Err(Terminal("invalid".into()).into()),
                Action::Snooze => Err(Snooze(Duration::from_secs(60)).into()),
                _ => Ok(()),
            });
            Err(BatchResults::from_anyhow(results).into())
        }
    }

    let storage = storage()?;
    let terminal = storage.enqueue(QueueOne, Action::Terminal).await?.into_id();
    let snooze = storage.enqueue(QueueOne, Action::Snooze).await?.into_id();
    let stats = storage
        .runtime(())
        .queue_with_concurrency::<QueueOne>(2)
        .worker::<AnyhowBatch>()
        .exit_when_processed(2)
        .run()
        .await?;
    assert_eq!((stats.processed, stats.failed), (2, 1));
    assert_eq!(storage.retries_count().await?, 0);
    assert_eq!(storage.list_dead(&PAGE).await?[0].id, terminal);
    assert_eq!(storage.list_scheduled(&PAGE).await?[0].id, snooze);
    Ok(())
}
