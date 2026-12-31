use futures::FutureExt;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use crate::job_control::{JobControl, job_control};
use crate::job_envelope::JobEnvelope;
use crate::job_state::JobState;
use crate::result_collector::{WorkerResult, WorkerResultKind};
use crate::runtime::Runtime;
use crate::worker::{BoxError, BoxedProcessable};
use crate::write_batcher::WorkerWriteBatcher;
use crate::{
    BatchResults, FailedJobMetadata, JobContext, OxanaError, WorkerFailure, WorkerFailureMetadata,
    WorkerFailureReport,
};
use tokio::sync::mpsc::Sender;

#[derive(Debug)]
enum ExecutionResult {
    Success,
    Failed(BoxError),
    Items {
        results: BatchResults,
        success: bool,
    },
    Panicked(String),
}

impl ExecutionResult {
    fn success(&self) -> bool {
        matches!(self, Self::Success | Self::Items { success: true, .. })
    }
}

struct ProcessResult {
    result: ExecutionResult,
    sentry_hub: crate::failure::ExecutionSentryHub,
}

pub(crate) struct ExecutionOutcome {
    pub(crate) kind: WorkerResultKind,
    pub(crate) duration_ms: u64,
    pub(crate) job_count: usize,
}

#[derive(Clone, Copy)]
struct ExecutionInfo<'a> {
    result_tx: &'a Sender<WorkerResult>,
    job: &'static str,
    worker: &'static str,
    batch_size: usize,
}

/// Return the cutoff used for this acknowledgment so all parallel vectors
/// can be filtered with exactly the same timestamp.
pub(crate) async fn expire_due<'a>(
    storage: &crate::Storage,
    result_tx: &Sender<WorkerResult>,
    jobs: impl IntoIterator<Item = &'a JobEnvelope>,
) -> Result<Option<i64>, OxanaError> {
    let now = chrono::Utc::now().timestamp_micros();
    let expired: Vec<_> = jobs
        .into_iter()
        .filter(|job| job.meta.expired_at(now))
        .collect();
    let Some(first) = expired.first() else {
        return Ok(None);
    };
    let count = storage.internal.finish_expired(&expired).await?;
    WorkerResult::record_expiry(result_tx, first, count).await;
    Ok(Some(now))
}

pub async fn run_batch<DT>(
    config: Arc<Runtime<DT>>,
    mut worker: BoxedProcessable,
    envelopes: &mut Vec<JobEnvelope>,
    result_tx: &Sender<WorkerResult>,
    write_batcher: Option<&WorkerWriteBatcher>,
) -> Result<ExecutionOutcome, OxanaError>
where
    DT: 'static,
{
    if worker.len() != envelopes.len() {
        return Err(OxanaError::GenericError(format!(
            "Batch worker has {} jobs but received {} envelopes",
            worker.len(),
            envelopes.len()
        )));
    }

    let mut policies: Vec<JobExecutionPolicy> = envelopes
        .iter()
        .enumerate()
        .map(|(index, envelope)| execution_policy(&worker, index, envelope))
        .collect();

    if !worker.should_resume() {
        for envelope in envelopes.iter_mut() {
            envelope.meta.state = None;
        }
    }

    if let (Some(batcher), [envelope]) = (write_batcher, envelopes.as_mut_slice()) {
        batcher.start(&config, envelope).await?;
    } else {
        config
            .storage
            .internal
            .set_started_at_batch(envelopes)
            .await?;
    }

    // Resolve user code before the last check, preserving timeout hook panics
    // as attempt failures. Recheck after each potentially blocking expiry ACK.
    let sentry_hub = crate::failure::execution_sentry_hub();
    let timeout = crate::failure::on_execution_sentry_hub(&sentry_hub, || {
        std::panic::catch_unwind(AssertUnwindSafe(|| worker.timeout()))
    });
    while let Some(now) = expire_due(&config.storage, result_tx, envelopes.iter()).await? {
        let keep: Vec<_> = envelopes
            .iter()
            .map(|job| !job.meta.expired_at(now))
            .collect();
        worker.retain_jobs(&keep);
        let mut decisions = keep.into_iter();
        policies.retain(|_| decisions.next().expect("one decision per policy"));
        envelopes.retain(|job| !job.meta.expired_at(now));
    }
    let Some(first_envelope) = envelopes.first() else {
        return Ok(ExecutionOutcome {
            kind: WorkerResultKind::Expired,
            duration_ms: 0,
            job_count: 0,
        });
    };
    let queue = first_envelope.queue.clone();
    let info = ExecutionInfo {
        result_tx,
        job: worker.job_name(),
        worker: worker.worker_name(),
        batch_size: envelopes.len(),
    };
    if envelopes.len() == 1 {
        tracing::info!(
            job_id = first_envelope.id,
            queue = queue,
            job = info.job,
            worker = info.worker,
            latency_ms = first_envelope.meta.latency_millis(),
            "Job started"
        );
    } else {
        tracing::info!(
            batch_size = envelopes.len(),
            queue = queue,
            job = info.job,
            worker = info.worker,
            "Job batch started"
        );
    }
    let start = std::time::Instant::now();
    let job_contexts = job_contexts(&config.storage, envelopes);

    let is_batch = config
        .registry
        .batch_config(&first_envelope.job.name)
        .is_some();
    let process_result = run_process(
        worker,
        job_contexts,
        first_envelope,
        is_batch,
        timeout,
        sentry_hub,
    )
    .await;

    let duration = start.elapsed();
    let duration_ms = u64::try_from(duration.as_millis()).unwrap_or(u64::MAX);
    let success = process_result.result.success();
    if envelopes.len() == 1 {
        tracing::info!(
            job_id = first_envelope.id,
            queue = queue,
            job = info.job,
            worker = info.worker,
            success,
            duration = duration_ms,
            retries = first_envelope.meta.retries,
            "Job finished"
        );
    } else {
        tracing::info!(
            batch_size = envelopes.len(),
            queue = queue,
            job = info.job,
            worker = info.worker,
            success,
            duration = duration_ms,
            "Job batch finished"
        );
    }

    let (kind, job_count) = finish_batch_result(
        &config,
        process_result,
        envelopes,
        &mut policies,
        info,
        write_batcher,
    )
    .await;
    Ok(ExecutionOutcome {
        kind,
        duration_ms,
        job_count,
    })
}

struct JobExecutionPolicy {
    max_retries: u32,
    retry_delay: Duration,
    retry_at: Option<i64>,
}

fn execution_policy(
    worker: &BoxedProcessable,
    index: usize,
    envelope: &JobEnvelope,
) -> JobExecutionPolicy {
    JobExecutionPolicy {
        max_retries: worker.max_retries(index),
        retry_delay: worker.retry_delay(index, envelope.meta.retries),
        retry_at: None,
    }
}

async fn run_process(
    worker: BoxedProcessable,
    job_contexts: Vec<JobContext>,
    envelope: &JobEnvelope,
    is_batch: bool,
    timeout: std::thread::Result<Option<Duration>>,
    sentry_hub: crate::failure::ExecutionSentryHub,
) -> ProcessResult {
    let future = AssertUnwindSafe(async move {
        match timeout {
            Ok(limit) => process(worker, job_contexts, envelope, is_batch, limit).await,
            Err(panic) => ExecutionResult::Panicked(panic_message(panic)),
        }
    })
    .catch_unwind();
    let result = sentry_hub.run(future).await;
    let result = result.unwrap_or_else(|panic| ExecutionResult::Panicked(panic_message(panic)));
    ProcessResult { result, sentry_hub }
}

fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "Unknown panic occurred".to_string()
    }
}

async fn finish_batch_result<DT>(
    config: &Arc<Runtime<DT>>,
    process_result: ProcessResult,
    envelopes: &[JobEnvelope],
    policies: &mut [JobExecutionPolicy],
    info: ExecutionInfo<'_>,
    write_batcher: Option<&WorkerWriteBatcher>,
) -> (WorkerResultKind, usize)
where
    DT: 'static,
{
    let ProcessResult { result, sentry_hub } = process_result;
    // Whole-batch outcomes count the handler attempt even if persistence fails.
    // Stop the runtime before the coordinator releases any claim permits.
    let kind = match result {
        ExecutionResult::Success => {
            let result = if let (Some(batcher), [envelope]) = (write_batcher, envelopes) {
                batcher.ack(config, envelope.id.clone()).await
            } else {
                config
                    .storage
                    .internal
                    .finish_with_success_batch(envelopes)
                    .await
                    .map(|_| ())
            };
            if let Err(error) = result {
                config.fail(error);
            }
            WorkerResultKind::Success
        }
        ExecutionResult::Failed(e) => {
            finish_error(config, e.as_ref(), &sentry_hub, envelopes, policies, info)
                .await
                .unwrap_or_else(|error| {
                    config.fail(error);
                    if matches!(job_control(e.as_ref()), Some(JobControl::Snooze(_))) {
                        WorkerResultKind::Snoozed
                    } else {
                        WorkerResultKind::Failed
                    }
                })
        }
        ExecutionResult::Items { results, .. } => {
            // A failed retry or snooze must not leave later successes for replay.
            let successes = envelopes
                .iter()
                .zip(results.0.iter())
                .filter_map(|(envelope, item)| item.is_ok().then_some(envelope));
            let succeeded = match config
                .storage
                .internal
                .finish_with_success_batch(successes)
                .await
            {
                Ok(count) => count,
                Err(error) => {
                    config.fail(error);
                    return (
                        WorkerResultKind::Items {
                            succeeded: 0,
                            failed: 0,
                        },
                        0,
                    );
                }
            };
            let mut confirmed = succeeded;
            let mut failed = 0;
            for ((envelope, policy), item) in envelopes
                .iter()
                .zip(policies.iter_mut())
                .zip(results.0.iter())
            {
                let Err(error) = item else { continue };
                match finish_error(
                    config,
                    error.as_ref(),
                    &sentry_hub,
                    std::slice::from_ref(envelope),
                    std::slice::from_mut(policy),
                    info,
                )
                .await
                {
                    Ok(kind) => {
                        confirmed += 1;
                        if matches!(kind, WorkerResultKind::Failed) {
                            failed += 1;
                        }
                    }
                    Err(error) => {
                        config.fail(error);
                        break;
                    }
                }
            }
            return (
                WorkerResultKind::Items {
                    succeeded: succeeded as u64,
                    failed,
                },
                confirmed,
            );
        }
        ExecutionResult::Panicked(panic_msg) => {
            let failure_metadata = failure_metadata(envelopes, policies, info, false);
            config.settings.report_failure(
                WorkerFailureReport {
                    failure: WorkerFailure::Panic {
                        message: &panic_msg,
                    },
                    metadata: &failure_metadata,
                },
                &sentry_hub,
            );

            for (envelope, policy) in envelopes.iter().zip(policies.iter()) {
                if let Err(error) =
                    handle_err(config, &panic_msg, envelope, policy, info.result_tx).await
                {
                    config.fail(error);
                    break;
                }
            }

            WorkerResultKind::Panicked
        }
    };
    (kind, envelopes.len())
}

async fn finish_error<DT: 'static>(
    config: &Runtime<DT>,
    error: &(dyn std::error::Error + Send + Sync + 'static),
    sentry_hub: &crate::failure::ExecutionSentryHub,
    envelopes: &[JobEnvelope],
    policies: &mut [JobExecutionPolicy],
    info: ExecutionInfo<'_>,
) -> Result<WorkerResultKind, OxanaError> {
    let control = job_control(error);
    if let Some(JobControl::Snooze(delay)) = control {
        if let Some(envelope) = envelopes.first() {
            tracing::info!(
                job_id = envelope.id,
                queue = envelope.queue,
                job = info.job,
                worker = info.worker,
                batch_size = envelopes.len(),
                delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                "Job snoozed"
            );
        }
        for envelope in envelopes {
            if config.storage.internal.snooze(envelope, delay).await? {
                WorkerResult::record_expiry(info.result_tx, envelope, 1).await;
            }
        }
        return Ok(WorkerResultKind::Snoozed);
    }
    let terminal = control == Some(JobControl::Terminal);

    if !terminal {
        for (envelope, policy) in envelopes.iter().zip(policies.iter_mut()) {
            policy.retry_delay = retry_delay(config, error, envelope, policy);
        }
    }
    let failure_metadata = failure_metadata(envelopes, policies, info, terminal);
    config.settings.report_failure(
        WorkerFailureReport {
            failure: WorkerFailure::Error(error),
            metadata: &failure_metadata,
        },
        sentry_hub,
    );

    if let Some(envelope) = envelopes.first() {
        if envelopes.len() == 1 {
            tracing::error!(
                job_id = envelope.id,
                queue = envelope.queue,
                job = info.job,
                worker = info.worker,
                "Job failed"
            );
        } else {
            tracing::error!(
                batch_size = envelopes.len(),
                queue = envelope.queue,
                job = info.job,
                worker = info.worker,
                "Job batch failed"
            );
        }
    }

    let err_msg = config.settings.format_error(error);
    for (envelope, policy) in envelopes.iter().zip(policies.iter()) {
        if terminal {
            tracing::error!(job_id = envelope.id, "Job failed terminally: {}", err_msg);
            config
                .storage
                .internal
                .kill(envelope, err_msg.clone())
                .await?;
        } else {
            handle_err(config, &err_msg, envelope, policy, info.result_tx).await?;
        }
    }
    Ok(WorkerResultKind::Failed)
}

fn failure_metadata(
    envelopes: &[JobEnvelope],
    policies: &mut [JobExecutionPolicy],
    info: ExecutionInfo<'_>,
    terminal: bool,
) -> WorkerFailureMetadata {
    let jobs = envelopes
        .iter()
        .zip(policies)
        .map(|(envelope, policy)| {
            // The reporter can block. Persist exactly the time used for this decision.
            policy.retry_at = (!terminal && envelope.meta.retries < policy.max_retries)
                .then(|| crate::job_envelope::retry_at(policy.retry_delay));
            let will_retry = policy
                .retry_at
                .is_some_and(|at| !envelope.meta.expired_at(at));
            FailedJobMetadata {
                job_id: envelope.id.clone(),
                args: envelope.job.args.clone(),
                retry_count: envelope.meta.retries,
                max_retries: policy.max_retries,
                will_retry,
                terminal: !will_retry,
            }
        })
        .collect::<Vec<_>>();
    let will_retry = jobs.iter().any(|job| job.will_retry);

    WorkerFailureMetadata {
        batch_size: info.batch_size,
        jobs,
        queue: envelopes
            .first()
            .map_or_else(String::new, |envelope| envelope.queue.clone()),
        job_name: info.job.to_string(),
        worker_name: info.worker.to_string(),
        will_retry,
        terminal: !will_retry,
    }
}

fn retry_delay<DT>(
    config: &Runtime<DT>,
    error: &(dyn std::error::Error + Send + Sync + 'static),
    envelope: &JobEnvelope,
    policy: &JobExecutionPolicy,
) -> Duration {
    config
        .settings
        .retry_delay_override
        .as_ref()
        .and_then(|f| f(error, envelope.meta.retries, policy.retry_delay))
        .unwrap_or(policy.retry_delay)
}

#[cfg_attr(feature = "tracing-instrument", tracing::instrument(skip_all, name = "job", fields(
    job_id = envelope.id,
    queue = envelope.queue,
    job = worker.job_name(),
    worker = worker.worker_name(),
    args = %envelope.job.args,
    retries = envelope.meta.retries,
    latency_ms = envelope.meta.latency_millis(),
    success = false,
)))]
async fn process(
    worker: BoxedProcessable,
    job_contexts: Vec<JobContext>,
    #[cfg_attr(not(feature = "tracing-instrument"), allow(unused_variables))]
    envelope: &JobEnvelope,
    is_batch: bool,
    timeout: Option<Duration>,
) -> ExecutionResult {
    #[cfg(feature = "tracing-instrument")]
    let span = tracing::Span::current();

    let result = match process_with_timeout(worker, job_contexts, is_batch, timeout).await {
        Ok(Some(results)) => {
            let success = results.0.iter().any(Result::is_ok)
                && results.0.iter().all(|item| match item {
                    Ok(()) => true,
                    Err(error) => {
                        matches!(job_control(error.as_ref()), Some(JobControl::Snooze(_)))
                    }
                });
            ExecutionResult::Items { results, success }
        }
        Ok(None) => ExecutionResult::Success,
        Err(error) => ExecutionResult::Failed(error),
    };
    #[cfg(feature = "tracing-instrument")]
    span.record("success", result.success());
    result
}

pub(crate) async fn process_with_timeout(
    worker: BoxedProcessable,
    job_contexts: Vec<JobContext>,
    is_batch: bool,
    timeout: Option<Duration>,
) -> Result<Option<BatchResults>, BoxError> {
    let count = job_contexts.len();
    let result = match timeout.filter(|limit| !limit.is_zero()) {
        None => worker.process(job_contexts).await,
        Some(limit) => tokio::time::timeout(limit, worker.process(job_contexts))
            .await
            .map_err(|_elapsed| OxanaError::JobTimeout(limit))?,
    };
    match result {
        Ok(()) => Ok(None),
        Err(error) if is_batch => BatchResults::resolve(error, count),
        Err(error) => Err(error),
    }
}

fn job_context(storage: &crate::Storage, envelope: &JobEnvelope) -> JobContext {
    JobContext {
        meta: envelope.meta.clone(),
        state: JobState::new(storage.clone(), envelope.id.clone(), &envelope.meta),
    }
}

fn job_contexts(storage: &crate::Storage, envelopes: &[JobEnvelope]) -> Vec<JobContext> {
    envelopes
        .iter()
        .map(|envelope| job_context(storage, envelope))
        .collect()
}
async fn handle_err<DT>(
    config: &Runtime<DT>,
    err_msg: &str,
    envelope: &JobEnvelope,
    policy: &JobExecutionPolicy,
    result_tx: &Sender<WorkerResult>,
) -> Result<(), OxanaError>
where
    DT: 'static,
{
    if let Some(at) = policy.retry_at {
        if config
            .storage
            .internal
            .retry_at(envelope, at, err_msg.to_string())
            .await?
        {
            WorkerResult::record_expiry(result_tx, envelope, 1).await;
        }
        Ok(())
    } else {
        tracing::error!(
            "Job {} failed after {} retries: {}",
            envelope.id,
            policy.max_retries,
            err_msg
        );
        config
            .storage
            .internal
            .kill(envelope, err_msg.to_string())
            .await
    }
}
