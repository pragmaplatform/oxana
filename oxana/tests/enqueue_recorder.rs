use std::time::Duration;

use chrono::Utc;
use oxana::{
    Enqueue, EnqueueOutcome, Job, OxanaError, Queue, QueueConfig, Storage, testing::EnqueueRecorder,
};
use serde::{Deserialize, Serialize};
use testresult::TestResult;

struct Mail(u32);

impl Queue for Mail {
    fn to_config() -> QueueConfig {
        QueueConfig::as_dynamic("mail")
    }

    fn key(&self) -> Result<String, OxanaError> {
        Ok(format!("mail#{}", self.0))
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Welcome(u32);

impl Job for Welcome {
    fn name() -> &'static str {
        "welcome"
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Other(u32);

impl Job for Other {
    fn name() -> &'static str {
        Welcome::name()
    }
}

async fn register(q: &impl Enqueue, id: u32) -> Result<(), OxanaError> {
    q.enqueue(Mail(id), Welcome(id)).await?;
    Ok(())
}

#[tokio::test]
async fn typed_snapshots_are_shared_by_clones_and_isolated_by_instance() -> TestResult {
    let recorder = EnqueueRecorder::default();
    let producer = recorder.clone();
    register(&producer, 1).await?;
    let snapshot = recorder.envelopes();
    producer.enqueue(Mail(2), Other(2)).await?;
    register(&producer, 3).await?;

    assert_eq!(snapshot.len(), 1);
    assert_eq!(recorder.count::<Welcome>(), 2);
    assert_eq!(recorder.jobs::<Welcome>()?, [Welcome(1), Welcome(3)]);
    assert_eq!(recorder.jobs::<Other>()?, [Other(2)]);
    let envelopes = recorder.envelopes();
    let queues: Vec<_> = envelopes.iter().map(|e| e.queue.as_str()).collect();
    assert_eq!(queues, ["mail#1", "mail#2", "mail#3"]);
    assert_eq!(envelopes[0].job.name, "welcome");
    assert_eq!(envelopes[0].job.args, 1);
    assert!(EnqueueRecorder::default().jobs::<Welcome>()?.is_empty());
    Ok(())
}

#[tokio::test]
async fn lists_preserve_order_and_return_the_recorded_ids() -> TestResult {
    let recorder = EnqueueRecorder::default();
    let empty = recorder
        .enqueue_list(Mail(0), Vec::<Welcome>::new())
        .await?;
    assert!(empty.is_empty());
    let outcomes = recorder.enqueue_list(Mail(1), (1..=3).map(Welcome)).await?;
    assert_eq!(
        recorder.jobs::<Welcome>()?,
        [Welcome(1), Welcome(2), Welcome(3)]
    );
    let expected: Vec<_> = recorder
        .envelopes()
        .into_iter()
        .map(|e| EnqueueOutcome::Enqueued(e.id))
        .collect();
    assert_eq!(outcomes, expected);
    Ok(())
}

#[tokio::test]
async fn repeated_unique_submissions_are_all_recorded() -> TestResult {
    #[derive(Serialize)]
    struct Unique;
    impl Job for Unique {
        fn unique_id(&self) -> Option<String> {
            Some("one".into())
        }
    }

    let recorder = EnqueueRecorder::default();
    let expected = EnqueueOutcome::Enqueued(format!("{}/one", Unique::name()));
    assert_eq!(recorder.enqueue(Mail(1), Unique).await?, expected);
    assert_eq!(
        recorder.enqueue_list(Mail(1), [Unique, Unique]).await?,
        [expected.clone(), expected]
    );
    assert_eq!(recorder.count::<Unique>(), 3);
    assert!(recorder.envelopes().iter().all(|e| e.meta.unique));
    Ok(())
}

#[tokio::test]
async fn scheduled_submissions_are_visible_immediately_in_call_order() -> TestResult {
    let recorder = EnqueueRecorder::default();
    let at = Utc::now() + chrono::TimeDelta::hours(2);
    recorder.enqueue_at(Mail(1), Welcome(1), at).await?;
    let delay = Duration::from_secs(60);
    let earliest = Utc::now() + delay;
    recorder.enqueue_in(Mail(1), Welcome(2), delay).await?;
    let latest = Utc::now() + delay;
    recorder
        .enqueue_in(Mail(1), Welcome(3), Duration::ZERO)
        .await?;
    assert_eq!(
        recorder.jobs::<Welcome>()?,
        [Welcome(1), Welcome(2), Welcome(3)]
    );
    let entries = recorder.envelopes();
    assert_eq!(entries[0].meta.scheduled_at, at.timestamp_micros());
    assert!(
        (earliest.timestamp_micros()..=latest.timestamp_micros())
            .contains(&entries[1].meta.scheduled_at)
    );
    assert_eq!(entries[2].meta.scheduled_at, entries[2].meta.created_at);
    Ok(())
}

#[tokio::test]
async fn errors_leave_no_partial_submissions() -> TestResult {
    struct MissingKey;
    impl Queue for MissingKey {
        fn to_config() -> QueueConfig {
            QueueConfig::as_dynamic("missing")
        }
    }

    #[derive(Serialize)]
    struct Number(u128);
    impl Job for Number {}

    let recorder = EnqueueRecorder::default();
    assert!(matches!(
        recorder.enqueue(MissingKey, Welcome(1)).await,
        Err(OxanaError::ConfigError(_))
    ));
    assert!(matches!(
        recorder
            .enqueue_in(Mail(1), Welcome(1), Duration::MAX)
            .await,
        Err(OxanaError::ConfigError(_))
    ));
    assert!(matches!(
        recorder
            .enqueue_list(Mail(1), [Number(1), Number(u128::MAX)])
            .await,
        Err(OxanaError::JsonError(_))
    ));
    assert!(recorder.envelopes().is_empty());
    Ok(())
}

#[tokio::test]
async fn deserializers_can_read_the_log_and_return_errors() -> TestResult {
    use std::sync::LazyLock;

    static RECORDER: LazyLock<EnqueueRecorder> = LazyLock::new(EnqueueRecorder::default);

    #[derive(Serialize)]
    struct WriteOnly;
    impl Job for WriteOnly {}

    impl<'de> Deserialize<'de> for WriteOnly {
        fn deserialize<D: serde::Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
            assert_eq!(RECORDER.count::<WriteOnly>(), 1);
            Err(serde::de::Error::custom("write only"))
        }
    }

    RECORDER.enqueue(Mail(1), WriteOnly).await?;
    assert!(matches!(
        RECORDER.jobs::<WriteOnly>(),
        Err(OxanaError::JsonError(_))
    ));
    assert_eq!(RECORDER.count::<WriteOnly>(), 1);
    Ok(())
}

#[test]
fn producers_support_send_futures() {
    fn check<E: Enqueue>(q: &E) {
        fn send(_: impl Send) {}
        send(register(q, 1));
        send(q.enqueue_in(Mail(1), Welcome(1), Duration::ZERO));
        send(q.enqueue_at(Mail(1), Welcome(1), Utc::now()));
        send(q.enqueue_list(Mail(1), [Welcome(1)]));
    }
    let _ = check::<Storage>;
    check(&EnqueueRecorder::default());
}

#[cfg(feature = "macros")]
#[tokio::test]
async fn deadlines_are_fixed_at_enqueue_and_rejected_before_recording() -> TestResult {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static CALLS: AtomicUsize = AtomicUsize::new(0);

    #[derive(Serialize, oxana::Job)]
    #[oxana(expires_after_ms = 300_000)]
    struct Relative;

    #[derive(Serialize, oxana::Job)]
    #[oxana(deadline = Self::deadline)]
    struct Absolute(Option<chrono::DateTime<Utc>>);
    impl Absolute {
        fn deadline(&self) -> Option<chrono::DateTime<Utc>> {
            CALLS.fetch_add(1, Ordering::Relaxed);
            self.0
        }
    }

    #[derive(Serialize, oxana::Job)]
    #[oxana(expires_after_ms = 18446744073709551615)]
    struct Overflow;

    let recorder = EnqueueRecorder::default();
    let at = Utc::now() + chrono::Duration::minutes(1);
    recorder
        .enqueue_in(Mail(1), Relative, Duration::from_secs(30))
        .await?;
    recorder
        .enqueue_list(Mail(1), [Absolute(Some(at)), Absolute(None)])
        .await?;
    assert_eq!(CALLS.load(Ordering::Relaxed), 2);
    let jobs = recorder.envelopes();
    assert_eq!(
        jobs[0].meta.deadline_at,
        Some(jobs[0].meta.created_at + 300_000_000)
    );
    assert_eq!(jobs[1].meta.deadline_at, Some(at.timestamp_micros()));
    assert!(
        serde_json::to_value(&jobs[2].meta)?
            .get("deadline_at")
            .is_none()
    );
    assert!(recorder.enqueue(Mail(1), Overflow).await.is_err());
    assert!(
        recorder
            .enqueue_in(Mail(1), Relative, Duration::from_secs(300))
            .await
            .is_err()
    );
    assert!(
        recorder
            .enqueue_at(Mail(1), Absolute(Some(at)), at)
            .await
            .is_err()
    );
    assert!(
        recorder
            .enqueue_list(Mail(1), [Absolute(None), Absolute(Some(Utc::now()))])
            .await
            .is_err()
    );
    assert_eq!(recorder.envelopes().len(), 3);
    Ok(())
}
