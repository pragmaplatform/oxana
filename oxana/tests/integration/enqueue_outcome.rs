use std::sync::Arc;
use std::time::Duration;

use deadpool_redis::redis::AsyncCommands;
use oxana::EnqueueOutcome::{Enqueued, Replaced, Skipped};
use oxana::{Enqueue, JobConflictStrategy, OxanaError, Storage};
use serde::Serialize;
use testresult::TestResult;

use crate::shared::{QueueOne, WorkerNoopJob, random_string, setup};

#[derive(Clone, Serialize)]
struct UniqueJob {
    value: usize,
    conflict: JobConflictStrategy,
}

impl oxana::Job for UniqueJob {
    fn unique_id(&self) -> Option<String> {
        Some("singleton".into())
    }

    fn on_conflict(&self) -> JobConflictStrategy {
        self.conflict.clone()
    }
}

fn storage() -> TestResult<Storage> {
    Ok(Storage::builder()
        .namespace(random_string())
        .build_from_pool(setup())?)
}

#[tokio::test]
async fn enqueue_trait_routes_ready_and_scheduled_jobs() -> TestResult {
    async fn submit(jobs: &impl Enqueue) -> TestResult {
        let delay = Duration::from_secs(60);
        jobs.enqueue(QueueOne, WorkerNoopJob {}).await?;
        jobs.enqueue_in(QueueOne, WorkerNoopJob {}, delay).await?;
        jobs.enqueue_at(QueueOne, WorkerNoopJob {}, chrono::Utc::now() + delay)
            .await?;
        let outcomes = jobs
            .enqueue_list(QueueOne, [WorkerNoopJob {}, WorkerNoopJob {}])
            .await?;
        assert!(matches!(outcomes.as_slice(), [Enqueued(_), Enqueued(_)]));
        Ok(())
    }

    let storage = storage()?;
    submit(&storage).await?;
    assert_eq!(storage.enqueued_count(QueueOne).await?, 3);
    assert_eq!(storage.scheduled_count().await?, 2);
    Ok(())
}

#[tokio::test]
async fn ordinary_jobs_always_return_their_new_ids() -> TestResult {
    let storage = storage()?;
    let Enqueued(first) = storage.enqueue(QueueOne, WorkerNoopJob {}).await? else {
        panic!("ordinary job should be inserted")
    };
    let Enqueued(second) = storage.enqueue(QueueOne, WorkerNoopJob {}).await? else {
        panic!("ordinary job should be inserted")
    };

    assert_ne!(first, second);
    assert!(storage.get_job(&first).await?.is_some());
    assert!(storage.get_job(&second).await?.is_some());
    assert_eq!(storage.enqueued_count(QueueOne).await?, 2);
    assert_eq!(storage.jobs_count().await?, 2);
    Ok(())
}

#[tokio::test]
async fn skip_returns_existing_id_and_preserves_payload() -> TestResult {
    let storage = storage()?;
    let mut job = UniqueJob {
        value: 1,
        conflict: JobConflictStrategy::Skip,
    };
    let Enqueued(id) = storage.enqueue(QueueOne, job.clone()).await? else {
        panic!("expected an insert")
    };

    job.value = 2;
    assert_eq!(
        storage.enqueue(QueueOne, job.clone()).await?,
        Skipped(id.clone())
    );
    assert_eq!(storage.get_job(&id).await?.unwrap().job.args["value"], 1);
    assert_eq!(storage.enqueued_count(QueueOne).await?, 1);

    storage.delete_job(&id).await?;
    assert_eq!(storage.enqueue(QueueOne, job).await?, Enqueued(id.clone()));
    assert_eq!(storage.get_job(&id).await?.unwrap().job.args["value"], 2);
    assert_eq!(storage.enqueued_count(QueueOne).await?, 1);
    Ok(())
}

#[tokio::test]
async fn replace_reports_replacement_for_ready_and_scheduled_jobs() -> TestResult {
    for scheduled in [false, true] {
        let storage = storage()?;
        let mut job = UniqueJob {
            value: 1,
            conflict: JobConflictStrategy::Replace,
        };
        let first = if scheduled {
            storage
                .enqueue_in(QueueOne, job.clone(), Duration::from_secs(60))
                .await?
        } else {
            storage.enqueue(QueueOne, job.clone()).await?
        };
        let Enqueued(id) = first else {
            panic!("expected an insert")
        };

        job.value = 2;
        assert_eq!(storage.enqueue(QueueOne, job).await?, Replaced(id.clone()));
        assert_eq!(storage.get_job(&id).await?.unwrap().job.args["value"], 2);
        assert_eq!(storage.enqueued_count(QueueOne).await?, 1);
        assert_eq!(storage.scheduled_count().await?, 0);
        assert_eq!(storage.jobs_count().await?, 1);
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_skip_producers_report_exactly_one_insert() -> TestResult {
    let storage = storage()?;
    let producers = 16;
    let barrier = Arc::new(tokio::sync::Barrier::new(producers));
    let mut tasks = tokio::task::JoinSet::new();
    for value in 0..producers {
        let storage = storage.clone();
        let barrier = Arc::clone(&barrier);
        tasks.spawn(async move {
            barrier.wait().await;
            let result = storage
                .enqueue(
                    QueueOne,
                    UniqueJob {
                        value,
                        conflict: JobConflictStrategy::Skip,
                    },
                )
                .await;
            (value, result)
        });
    }

    let mut inserted = Vec::new();
    let mut skipped = 0;
    while let Some(result) = tasks.join_next().await {
        let (value, outcome) = result?;
        match outcome? {
            Enqueued(id) => inserted.push((value, id)),
            Skipped(_) => skipped += 1,
            Replaced(_) => panic!("unexpected replacement"),
        }
    }
    assert_eq!(inserted.len(), 1);
    assert_eq!(skipped, producers - 1);
    let (value, id) = inserted.pop().unwrap();
    assert_eq!(
        storage.get_job(&id).await?.unwrap().job.args["value"],
        value
    );
    assert_eq!(storage.enqueued_count(QueueOne).await?, 1);
    assert_eq!(storage.jobs_count().await?, 1);
    Ok(())
}

#[tokio::test]
async fn serialization_failure_is_an_error() -> TestResult {
    struct Unserializable;

    impl Serialize for Unserializable {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("cannot serialize job"))
        }
    }

    impl oxana::Job for Unserializable {}

    let storage = storage()?;
    let error = storage
        .enqueue(QueueOne, Unserializable)
        .await
        .expect_err("serialization failure must not be reported as a skip");
    assert!(matches!(error, OxanaError::JsonError(_)));
    assert_eq!(storage.jobs_count().await?, 0);
    assert_eq!(storage.enqueued_count(QueueOne).await?, 0);
    Ok(())
}

#[tokio::test]
async fn redis_failure_is_an_error_for_ordinary_and_unique_jobs() -> TestResult {
    let pool = setup();
    let storage = Storage::builder()
        .namespace(random_string())
        .build_from_pool(pool.clone())?;
    let mut redis = pool.get().await?;
    let _: () = redis
        .set(format!("{}:jobs", storage.namespace()), "wrong-type")
        .await?;

    let outcomes = [
        storage.enqueue(QueueOne, WorkerNoopJob {}).await,
        storage
            .enqueue(
                QueueOne,
                UniqueJob {
                    value: 1,
                    conflict: JobConflictStrategy::Skip,
                },
            )
            .await,
        storage
            .enqueue(
                QueueOne,
                UniqueJob {
                    value: 1,
                    conflict: JobConflictStrategy::Replace,
                },
            )
            .await,
    ];
    for outcome in outcomes {
        let Err(OxanaError::Redis(error)) = outcome else {
            panic!("expected Redis error, got {outcome:?}");
        };
        let error = error
            .downcast::<deadpool_redis::redis::RedisError>()
            .unwrap();
        let errors = error
            .into_server_errors()
            .expect("Redis command errors should be preserved, including pipeline errors");
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].1.code(), "WRONGTYPE");
    }
    Ok(())
}

#[tokio::test]
async fn repeated_ids_keep_each_attempt_in_input_order() -> TestResult {
    let storage = storage()?;
    let job = |value, conflict| UniqueJob { value, conflict };
    use JobConflictStrategy::{Replace, Skip};
    let outcomes = storage
        .enqueue_list(
            QueueOne,
            [
                job(1, Skip),
                job(2, Skip),
                job(3, Replace),
                job(4, Skip),
                job(5, Replace),
            ],
        )
        .await?;
    let id = outcomes[0].clone().into_id();
    assert_eq!(
        outcomes,
        [
            Enqueued(id.clone()),
            Skipped(id.clone()),
            Replaced(id.clone()),
            Skipped(id.clone()),
            Replaced(id.clone())
        ]
    );
    let mut envelope = storage.get_job(&id).await?.unwrap();
    assert_eq!(envelope.job.args["value"], 5);
    assert_eq!(
        storage.enqueue_envelope(envelope.clone()).await?,
        Replaced(id.clone())
    );
    envelope.meta.on_conflict = Some(Skip);
    assert_eq!(storage.enqueue_envelope(envelope).await?, Skipped(id));
    Ok(())
}

#[cfg(feature = "macros")]
#[tokio::test]
async fn explicit_aliases_share_unique_conflicts_and_return_the_requested_id() -> TestResult {
    #[derive(Serialize, oxana::Job)]
    #[oxana(name = "old/mail", unique_id = "{key}")]
    struct OldMail {
        key: &'static str,
    }

    #[derive(Serialize, oxana::Job)]
    #[oxana(name = "new/mail", aliases("older", "old/mail"), unique_id = "{key}")]
    struct Mail {
        key: &'static str,
    }

    #[derive(Serialize, oxana::Job)]
    #[oxana(name = "new/mail", aliases("older", "old/mail"), unique_id = "{key}", on_conflict = Replace)]
    struct Replacement {
        key: &'static str,
    }

    let storage = storage()?;
    let key = "tenant/42";
    let old = storage.enqueue(QueueOne, OldMail { key }).await?.into_id();
    let id = "new/mail/tenant/42".to_owned();
    assert_eq!(
        storage
            .enqueue_list(QueueOne, [Mail { key }, Mail { key }, Mail { key: "43" }])
            .await?,
        [
            Skipped(id.clone()),
            Skipped(id.clone()),
            Enqueued("new/mail/43".into())
        ]
    );
    assert!(storage.get_job(&id).await?.is_none());
    assert_eq!(storage.get_job(&old).await?.unwrap().job.name, "old/mail");
    assert_eq!(
        storage
            .enqueue_in(QueueOne, Replacement { key }, Duration::from_secs(60))
            .await?,
        Replaced(id.clone())
    );
    assert!(storage.get_job(&old).await?.is_none());
    let saved = storage.get_job(&id).await?.unwrap();
    assert_eq!(saved.job.name, "new/mail");
    assert_eq!(saved.meta.id, id);
    assert_eq!(storage.enqueued_count(QueueOne).await?, 1);
    assert_eq!(storage.scheduled_count().await?, 1);
    Ok(())
}
