use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::config::{Config, RuntimeSettings};
use crate::context::ContextValue;
use crate::coordinator;
use crate::error::OxanaError;
use crate::queue::QueueConfig;
use crate::result_collector::Stats;
use crate::runtime::Runtime;
use crate::storage::Storage;
use crate::worker_registry::CronJob;

pub(crate) async fn run<DT>(
    storage: Storage,
    config: Config<DT>,
    settings: RuntimeSettings,
    ctx: ContextValue<DT>,
) -> Result<Stats, OxanaError>
where
    DT: Send + Sync + Clone + 'static,
{
    tracing::info!("Starting worker (namespace: {})", storage.namespace());

    let runtime = Runtime::new(storage, config, settings);
    let shutdown_signal = runtime.settings.consume_shutdown_signal();
    let runtime: Arc<Runtime<DT>> = Arc::new(runtime);
    // Dropping run() also cancels descendants whose spawn handles live outside
    // the launcher's JoinSets.
    let _force_cancel_on_drop = runtime.force_cancel_token.clone().drop_guard();
    let mut joinset = JoinSet::new();
    let mut ping_joinset = JoinSet::new();
    let mut coordinator_joinset = JoinSet::new();
    let stats = Arc::new(Mutex::new(Stats::default()));
    let ping_cancel_token = CancellationToken::new();

    ping_joinset.spawn(ping_loop(Arc::clone(&runtime), ping_cancel_token.clone()));
    joinset.spawn(retry_loop(Arc::clone(&runtime)));
    joinset.spawn(schedule_loop(Arc::clone(&runtime)));
    joinset.spawn(resurrect_loop(Arc::clone(&runtime)));
    joinset.spawn(cron_loop(Arc::clone(&runtime)));
    joinset.spawn(cleanup_loop(Arc::clone(&runtime)));

    for queue_config in &runtime.queues {
        if !runtime.settings.runs_queue(queue_config) {
            continue;
        }
        coordinator_joinset.spawn(coordinator_loop(
            Arc::clone(&runtime),
            Arc::clone(&stats),
            ctx.clone(),
            queue_config.clone(),
        ));
    }

    tokio::select! {
        Some(task_result) = joinset.join_next() => {
            record_task_result(&runtime, task_result);
        }
        Some(task_result) = coordinator_joinset.join_next() => {
            record_task_result(&runtime, task_result);
        }
        Some(task_result) = ping_joinset.join_next() => {
            record_task_result(&runtime, task_result);
        }
        _ = runtime.cancel_token.cancelled() => {}
        signal = shutdown_signal => {
            if let Err(error) = signal {
                runtime.fail(error.into());
            } else {
                tracing::info!("Received shutdown signal");
            }
        }
    }

    tracing::info!("Shutting down");
    let deadline = runtime
        .settings
        .shutdown_timeout
        .and_then(|timeout| tokio::time::Instant::now().checked_add(timeout));
    runtime.cancel_token.cancel();
    runtime.tasks.close();

    let drain = async {
        while let Some(task_result) = coordinator_joinset.join_next().await {
            record_task_result(&runtime, task_result);
        }
        while let Some(task_result) = joinset.join_next().await {
            record_task_result(&runtime, task_result);
        }
        // Descendants can outlive their coordinator (notably batch workers).
        // Keep heartbeating until every execution future has been dropped.
        runtime.tasks.wait().await;
        ping_cancel_token.cancel();
        while let Some(task_result) = ping_joinset.join_next().await {
            record_task_result(&runtime, task_result);
        }

        // Only remove registration after execution and heartbeats have stopped.
        // This does not delete processing lists, so interrupted jobs survive.
        if let Err(error) = runtime.storage.internal.self_cleanup().await {
            runtime.fail(error);
        }
    };
    let drained = match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline, drain).await,
        None => {
            drain.await;
            Ok(())
        }
    };

    if drained.is_err() {
        tracing::error!("Shutdown timeout reached; cancelling remaining owned tasks");
        runtime.force_cancel_token.cancel();
        abort_and_join(&runtime, &mut coordinator_joinset).await;
        abort_and_join(&runtime, &mut joinset).await;
        // Aborting a parent only requests cancellation of its JoinSet children.
        // Wait for their futures to actually drop before stopping heartbeats.
        runtime.tasks.wait().await;
        ping_cancel_token.cancel();
        abort_and_join(&runtime, &mut ping_joinset).await;
        tracing::warn!("Forced cancellation complete; interrupted jobs retained for resurrection");
        // No fresh Redis timeout after the deadline. Registration can expire
        // naturally, and the replacement process will recover processing lists.
    }

    debug_assert!(runtime.tasks.is_empty());
    debug_assert_eq!(Arc::strong_count(&runtime), 1, "runtime tasks leaked");
    let error = runtime
        .take_shutdown_error()
        .or_else(|| drained.is_err().then_some(OxanaError::ShutdownTimeout));
    let stats = Arc::try_unwrap(stats)
        .expect("Failed to unwrap Arc - there are still references to stats")
        .into_inner();

    match error {
        None => {
            tracing::info!("Gracefully shut down");
            Ok(stats)
        }
        Some(error) => {
            tracing::error!(error = %error, "Shut down with error");
            Err(error)
        }
    }
}

async fn abort_and_join<DT>(runtime: &Runtime<DT>, tasks: &mut JoinSet<Result<(), OxanaError>>) {
    tasks.abort_all();
    while let Some(result) = tasks.join_next().await {
        // Intentional cancellation must not obscure a failure already observed,
        // but preserve real errors from tasks that finished before the abort.
        if !matches!(&result, Err(error) if error.is_cancelled()) {
            record_task_result(runtime, result);
        }
    }
}

fn record_task_result<DT>(
    runtime: &Runtime<DT>,
    result: Result<Result<(), OxanaError>, tokio::task::JoinError>,
) {
    if let Err(error) = result.map_err(OxanaError::from).and_then(|result| result) {
        runtime.fail(error);
    }
}

async fn retry_loop<DT>(runtime: Arc<Runtime<DT>>) -> Result<(), OxanaError>
where
    DT: Send + Sync + Clone + 'static,
{
    runtime
        .storage
        .internal
        .retry_loop(
            runtime.cancel_token.clone(),
            runtime.settings.retry_poll_interval,
            runtime.settings.redis_failure_tolerance,
        )
        .await?;

    tracing::trace!("Retry loop finished");

    Ok(())
}

async fn cleanup_loop<DT>(runtime: Arc<Runtime<DT>>) -> Result<(), OxanaError>
where
    DT: Send + Sync + Clone + 'static,
{
    runtime
        .storage
        .internal
        .cleanup_loop(
            runtime.cancel_token.clone(),
            runtime.settings.redis_failure_tolerance,
        )
        .await?;

    tracing::trace!("Cleanup loop finished");

    Ok(())
}

async fn schedule_loop<DT>(runtime: Arc<Runtime<DT>>) -> Result<(), OxanaError>
where
    DT: Send + Sync + Clone + 'static,
{
    runtime
        .storage
        .internal
        .schedule_loop(
            runtime.cancel_token.clone(),
            runtime.settings.schedule_poll_interval,
            runtime.settings.redis_failure_tolerance,
        )
        .await?;

    tracing::trace!("Schedule loop finished");

    Ok(())
}

async fn ping_loop<DT>(
    runtime: Arc<Runtime<DT>>,
    cancel_token: CancellationToken,
) -> Result<(), OxanaError>
where
    DT: Send + Sync + Clone + 'static,
{
    runtime
        .storage
        .internal
        .ping_loop(
            cancel_token,
            runtime.settings.heartbeat_interval,
            runtime.settings.redis_failure_tolerance,
        )
        .await?;

    tracing::trace!("Ping loop finished");

    Ok(())
}

/// Registers this process, once for the whole runtime.
///
/// Returns `false` when the runtime was cancelled before a ping landed. Every
/// task that must not act before the process is registered awaits this, so a
/// Redis outage at startup is retried by one task rather than by each of them,
/// which would burn the shared failure tolerance that much faster.
async fn register<DT>(runtime: &Runtime<DT>) -> Result<bool, OxanaError>
where
    DT: Send + Sync + Clone + 'static,
{
    runtime
        .registered
        .get_or_try_init(|| {
            runtime.storage.internal.register(
                &runtime.cancel_token,
                runtime.settings.heartbeat_interval,
                runtime.settings.redis_failure_tolerance,
            )
        })
        .await
        .copied()
}

async fn coordinator_loop<DT>(
    runtime: Arc<Runtime<DT>>,
    stats: Arc<Mutex<Stats>>,
    ctx: ContextValue<DT>,
    queue_config: QueueConfig,
) -> Result<(), OxanaError>
where
    DT: Send + Sync + Clone + 'static,
{
    // Claim nothing before this process is registered: a processing list with
    // no process record is a dead process's as far as a peer's sweep can tell,
    // and it would put the job back on the queue while it still runs.
    if !register(&runtime).await? {
        return Ok(());
    }

    coordinator::run(runtime, stats, ctx, queue_config).await?;

    tracing::trace!("Coordinator finished");

    Ok(())
}

async fn resurrect_loop<DT>(runtime: Arc<Runtime<DT>>) -> Result<(), OxanaError>
where
    DT: Send + Sync + Clone + 'static,
{
    // Sweeping before this process is registered would let it resurrect the
    // jobs it is about to claim itself.
    if !register(&runtime).await? {
        return Ok(());
    }

    runtime
        .storage
        .internal
        .resurrect_loop(
            runtime.cancel_token.clone(),
            runtime.settings.resurrect_scan_interval,
            runtime.settings.dead_process_threshold,
            runtime.settings.redis_failure_tolerance,
        )
        .await?;

    tracing::trace!("Resurrect loop finished");

    Ok(())
}

async fn cron_loop<DT>(runtime: Arc<Runtime<DT>>) -> Result<(), OxanaError>
where
    DT: Send + Sync + Clone + 'static,
{
    let mut set = JoinSet::new();

    for (name, cron_job) in &runtime.registry.schedules {
        if !runtime.settings.runs_static_queue(&cron_job.queue_key) {
            continue;
        }
        set.spawn(runtime.tasks.track_future(cron_job_loop(
            Arc::clone(&runtime),
            name.clone(),
            cron_job.clone(),
        )));
    }

    while let Some(result) = set.join_next().await {
        result??;
    }
    // Finite schedules can run out. Only shutdown should stop other workers.
    runtime.cancel_token.cancelled().await;
    Ok(())
}

async fn cron_job_loop<DT>(
    runtime: Arc<Runtime<DT>>,
    job_name: String,
    cron_job: CronJob,
) -> Result<(), OxanaError>
where
    DT: Send + Sync + Clone + 'static,
{
    let storage = runtime.storage.internal.clone();
    let registry = runtime.registry.clone();
    storage
        .cron_job_loop(
            runtime.cancel_token.clone(),
            runtime.settings.clone(),
            cron_job,
            |scheduled_at| registry.cron_envelope(&job_name, scheduled_at),
        )
        .await?;

    tracing::trace!("Cron job loop finished for {}", job_name);

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_helper::redis_pool;
    use std::time::Duration;

    #[tokio::test]
    async fn exhausted_cron_does_not_stop_the_runtime() -> testresult::TestResult {
        let mut config = Config::<()>::new();
        config.registry.schedules.insert(
            "expired".into(),
            CronJob {
                schedule: "0 0 0 1 1 * 2001".parse()?,
                queue_key: "expired".into(),
                resurrect: true,
            },
        );
        let storage = Storage::builder().build_from_pool(redis_pool().await?)?;
        let runtime = Arc::new(Runtime::new(storage, config, RuntimeSettings::new()));
        let cron = cron_loop(Arc::clone(&runtime));
        tokio::pin!(cron);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut cron)
                .await
                .is_err()
        );
        runtime.cancel_token.cancel();
        tokio::time::timeout(Duration::from_secs(1), cron).await??;
        Ok(())
    }
}
