use serde::{Deserialize, Serialize};
use std::time::Duration;
use testresult::TestResult;

use crate::shared::*;

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkerTerminalJob {}

pub struct WorkerTerminal;

impl oxana::Job for WorkerTerminalJob {}

#[oxana::worker(registry = None, retry_delay_secs = 0, max_retries = 5)]
impl WorkerTerminal {
    async fn process(
        &self,
        _job: WorkerTerminalJob,
        _ctx: &oxana::JobContext,
    ) -> Result<(), oxana::BoxError> {
        Err(oxana::Terminal("invalid recipient".to_string()).into())
    }
}

#[tokio::test]
pub async fn test_terminal_error_kills_job_on_first_run() -> TestResult {
    let redis_pool = setup();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool)?;
    let runtime = storage
        .runtime(())
        .queue::<QueueOne>()
        .worker::<WorkerTerminal, WorkerTerminalJob>()
        .idle_poll_interval(Duration::from_millis(50))
        .exit_when_processed(1);

    let id = storage
        .enqueue(QueueOne, WorkerTerminalJob {})
        .await?
        .into_id();
    runtime.run().await?;

    assert_eq!(storage.retries_count().await?, 0);
    assert_eq!(storage.dead_count().await?, 1);
    assert_eq!(storage.jobs_count().await?, 0);

    let dead = storage
        .list_dead(&oxana::QueueListOpts {
            count: 1,
            offset: 0,
        })
        .await?;
    assert_eq!(dead[0].id, id);
    assert_eq!(dead[0].meta.retries, 0);
    assert!(
        dead[0]
            .meta
            .error
            .as_deref()
            .is_some_and(|error| error.contains("invalid recipient")),
        "dead job should keep the terminal reason, got {:?}",
        dead[0].meta.error
    );

    Ok(())
}

/// A worker-defined error that wraps `Terminal` as its source.
#[derive(Debug, thiserror::Error)]
pub enum SendError {
    #[error("send rejected")]
    Rejected(#[source] oxana::Terminal),
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkerWrappedTerminalJob {}

pub struct WorkerWrappedTerminal;

impl oxana::Job for WorkerWrappedTerminalJob {}

impl oxana::FromContext<()> for WorkerWrappedTerminal {
    fn from_context(_ctx: &oxana::Ctx<()>) -> Self {
        Self
    }
}

impl oxana::Worker<WorkerWrappedTerminalJob> for WorkerWrappedTerminal {
    type Error = SendError;

    async fn run_batch(
        &self,
        _jobs: Vec<oxana::BatchItem<WorkerWrappedTerminalJob>>,
    ) -> Result<(), SendError> {
        Err(SendError::Rejected(oxana::Terminal(
            "server refused".to_string(),
        )))
    }

    fn retry_delay(&self, _job: &WorkerWrappedTerminalJob, _retries: u32) -> Duration {
        Duration::ZERO
    }

    fn max_retries(&self, _job: &WorkerWrappedTerminalJob) -> u32 {
        5
    }
}

#[tokio::test]
pub async fn test_terminal_error_found_in_source_chain_kills_job() -> TestResult {
    let redis_pool = setup();
    let storage = oxana::Storage::builder()
        .namespace(random_string())
        .build_from_pool(redis_pool)?;
    let runtime = storage
        .runtime(())
        .queue::<QueueOne>()
        .worker::<WorkerWrappedTerminal, WorkerWrappedTerminalJob>()
        .idle_poll_interval(Duration::from_millis(50))
        .exit_when_processed(1);

    storage
        .enqueue(QueueOne, WorkerWrappedTerminalJob {})
        .await?;
    runtime.run().await?;

    assert_eq!(storage.retries_count().await?, 0);
    assert_eq!(storage.dead_count().await?, 1);

    let dead = storage
        .list_dead(&oxana::QueueListOpts {
            count: 1,
            offset: 0,
        })
        .await?;
    assert!(
        dead[0]
            .meta
            .error
            .as_deref()
            .is_some_and(|error| error.contains("server refused")),
        "dead job should keep the wrapped terminal reason, got {:?}",
        dead[0].meta.error
    );

    Ok(())
}
