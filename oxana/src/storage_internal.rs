use deadpool_redis::redis::{self, AsyncCommands};
use futures::TryStreamExt;
use std::{
    collections::{HashMap, HashSet},
    sync::atomic::{AtomicU32, Ordering},
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

use crate::{
    OxanaError, PoolRetryConfig,
    job_envelope::{JobConflictStrategy, JobEnvelope, JobId},
    metrics::*,
    queue::{QueueRuntimeConfig, QueueState},
    result_collector::QueueResultStats,
    stats::{Process, QueueRateStats, QueueStats, Stats, StatsGlobal, StatsProcessing},
    storage_keys::StorageKeys,
    storage_types::{EnqueueOutcome, QueueListOpts},
    worker_registry::CronJob,
};

mod queue_stats;

#[cfg(test)]
mod enqueue_tests;

#[cfg(test)]
mod transition_tests;

#[cfg(test)]
mod connection_tests;

use queue_stats::{aggregate_queue_stats, queue_rate_stats};

const JOB_EXPIRE_TIME: i64 = 7 * 24 * 3600; // 7 days
const SCAN_BATCH_SIZE: usize = 500;
const STATS_READ_BATCH_SIZE: usize = 500;
const ENQUEUE_LIST_CHUNK_SIZE: usize = 100;
const CLAIMED_JOB_READ_RETRY_WINDOW: Duration = Duration::from_secs(5);
const MIN_CLAIMED_CONNECTION_RETRY_WINDOW: Duration = Duration::from_secs(2);

#[derive(Debug, PartialEq, Eq)]
enum UniqueCronAction {
    Enqueue,
    Wait,
    Skip,
}

fn unique_cron_action(
    existing_job: bool,
    previously_observed_existing_job: bool,
    scheduled_at: i64,
    now: i64,
) -> UniqueCronAction {
    if now >= scheduled_at && (existing_job || previously_observed_existing_job) {
        UniqueCronAction::Skip
    } else if existing_job {
        UniqueCronAction::Wait
    } else {
        UniqueCronAction::Enqueue
    }
}

fn scan_prefix(prefix: &str) -> String {
    // Escape SCAN metacharacters, including any in the namespace.
    let mut pattern = String::new();
    for ch in prefix.chars() {
        if matches!(ch, '*' | '?' | '[' | ']' | '\\') {
            pattern.push('\\');
        }
        pattern.push(ch);
    }
    pattern.push('*');
    pattern
}

/// Matches the exact transient checkout failure policy in `claimed_connection_until`.
pub(crate) fn is_transient_checkout_error(error: &OxanaError) -> bool {
    match error {
        OxanaError::Pool(err) => err
            .downcast_ref::<deadpool_redis::PoolError>()
            .is_some_and(|err| {
                matches!(err, deadpool_redis::PoolError::Timeout(_))
                    || matches!(err, deadpool_redis::PoolError::Backend(redis_err) if redis_err.is_io_error())
            }),
        OxanaError::Redis(err) => err
            .downcast_ref::<redis::RedisError>()
            .is_some_and(|err| err.is_timeout() || err.is_io_error()),
        _ => false,
    }
}

fn unix_timestamp_secs_f64() -> f64 {
    chrono::Utc::now().timestamp_millis() as f64 / 1000.0
}

#[derive(Clone)]
pub(crate) struct StorageInternal {
    pool: deadpool_redis::Pool,
    stats_pool: Option<deadpool_redis::Pool>,
    claimed_connection_retries: Option<PoolRetryConfig>,
    keys: StorageKeys,
    started_at: i64,
    instance_id: String,
    consecutive_redis_failures: Arc<AtomicU32>,
    cancellations: Arc<Mutex<Vec<Weak<RunningJob>>>>,
    dead_job_limit: Option<usize>,
}

pub(crate) struct RunningJob {
    pub(crate) id: JobId,
    created_at: i64,
    token: OnceLock<CancellationToken>,
}

impl RunningJob {
    pub(crate) fn new(id: JobId, created_at: i64) -> Self {
        Self {
            id,
            created_at,
            token: OnceLock::new(),
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.token
            .get()
            .is_some_and(CancellationToken::is_cancelled)
    }

    fn token(&self) -> &CancellationToken {
        self.token.get_or_init(CancellationToken::new)
    }

    pub(crate) async fn cancelled(&self) {
        self.token().cancelled().await;
    }
}

// Keep the fixed-width enqueue protocol for chunks without aliases. Both
// scripts validate the same replacement snapshots before planning any writes.
static ENQUEUE: std::sync::LazyLock<redis::Script> = std::sync::LazyLock::new(|| {
    redis::Script::new(concat!(
        include_str!("enqueue_snapshots.lua"),
        "\n",
        include_str!("enqueue.lua")
    ))
});
static ENQUEUE_ALIASES: std::sync::LazyLock<redis::Script> = std::sync::LazyLock::new(|| {
    redis::Script::new(concat!(
        include_str!("enqueue_snapshots.lua"),
        "\n",
        include_str!("enqueue_aliases.lua")
    ))
});

#[derive(Clone, Copy)]
enum EnqueueStatus {
    Enqueued,
    Replaced,
    Skipped,
}

impl EnqueueStatus {
    fn with_id(self, id: JobId) -> EnqueueOutcome {
        match self {
            Self::Enqueued => EnqueueOutcome::Enqueued(id),
            Self::Replaced => EnqueueOutcome::Replaced(id),
            Self::Skipped => EnqueueOutcome::Skipped(id),
        }
    }
}

#[derive(Clone, Copy)]
enum JobDestination {
    Queue,
    Schedule,
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum EnqueueSnapshotComparison {
    Exact = 1,
    Suffix = 2,
    Prefix = 3,
}

struct EnqueueSnapshot {
    expected: String,
    queue: String,
    comparison: EnqueueSnapshotComparison,
}

impl EnqueueSnapshot {
    fn parse(mut payload: String) -> Result<Self, OxanaError> {
        // Ignore job arguments while extracting the queue. Redis only compares
        // original bytes; it never parses or re-encodes the job JSON.
        #[derive(serde::Deserialize)]
        struct Queue<'a> {
            #[serde(borrow)]
            queue: &'a serde_json::value::RawValue,
        }
        let raw: Queue<'_> = serde_json::from_str(&payload)?;
        let queue = serde_json::from_str(raw.queue.get())?;
        let offset = raw.queue.get().as_ptr() as usize - payload.as_ptr() as usize;
        let end = offset + raw.queue.get().len();
        let key = ",\"queue\":";
        let start = offset
            .checked_sub(key.len())
            .filter(|&start| payload.get(start..offset) == Some(key));
        let comparison = if let Some(start) = start {
            // JobEnvelope writes queue between job.args and meta.state. Keep
            // the smaller side so either can be large without being sent back.
            if end <= payload.len() - start {
                // Identical leading bytes end at the same parsed root queue.
                payload.truncate(end);
                // Release the unused state capacity retained by truncate.
                payload.shrink_to_fit();
                EnqueueSnapshotComparison::Prefix
            } else {
                // Starting at this root field leaves one unmatched closing
                // brace, so valid JSON with this tail has the same root queue.
                payload = payload.split_off(start);
                EnqueueSnapshotComparison::Suffix
            }
        } else {
            // Other layouts retain the full-byte comparison as a fallback.
            EnqueueSnapshotComparison::Exact
        };
        Ok(Self {
            expected: payload,
            queue,
            comparison,
        })
    }
}

struct QueueStatsInputs {
    stats: HashMap<String, i64>,
    starting_lengths: HashMap<String, i64>,
    queue_counter_totals: HashMap<String, QueueCounterTotals>,
}

impl StorageInternal {
    pub(crate) fn with_claimed_connection_retries(
        mut self,
        config: Option<PoolRetryConfig>,
    ) -> Self {
        self.claimed_connection_retries = config;
        self
    }

    pub(crate) fn with_dead_job_limit(mut self, limit: Option<usize>) -> Self {
        self.dead_job_limit = limit;
        self
    }

    pub fn new(pool: deadpool_redis::Pool, namespace: Option<String>) -> Self {
        Self::with_optional_stats_pool(pool, None, namespace)
    }

    pub fn with_stats_pool(
        pool: deadpool_redis::Pool,
        stats_pool: deadpool_redis::Pool,
        namespace: Option<String>,
    ) -> Self {
        Self::with_optional_stats_pool(pool, Some(stats_pool), namespace)
    }

    fn with_optional_stats_pool(
        pool: deadpool_redis::Pool,
        stats_pool: Option<deadpool_redis::Pool>,
        namespace: Option<String>,
    ) -> Self {
        let keys = StorageKeys::new(namespace.unwrap_or_default());
        Self {
            pool,
            stats_pool,
            claimed_connection_retries: Some(PoolRetryConfig::default()),
            keys,
            started_at: chrono::Utc::now().timestamp(),
            instance_id: uuid::Uuid::new_v4().simple().to_string(),
            cancellations: Arc::default(),
            consecutive_redis_failures: Arc::new(AtomicU32::new(0)),
            dead_job_limit: Some(1000),
        }
    }

    /// Shares the pools and namespace with a new process identity.
    pub fn for_new_process(&self) -> Self {
        Self::with_optional_stats_pool(
            self.pool.clone(),
            self.stats_pool.clone(),
            Some(self.keys.namespace.clone()),
        )
        .with_dead_job_limit(self.dead_job_limit)
        .with_claimed_connection_retries(self.claimed_connection_retries)
    }

    fn record_redis_success(&self) {
        if self.consecutive_redis_failures.load(Ordering::Relaxed) != 0 {
            self.consecutive_redis_failures.store(0, Ordering::Relaxed);
        }
    }

    fn record_redis_failure(&self, err: &OxanaError, failure_tolerance: u32) -> bool {
        let count = self
            .consecutive_redis_failures
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        tracing::warn!(error = %err, consecutive_failures = count, "Transient Redis error");
        count >= failure_tolerance
    }

    /// Wraps a Redis operation result with resilience tracking.
    /// Returns `Ok(Some(value))` on success, `Ok(None)` on transient failure,
    /// or `Err(e)` if the consecutive failure threshold has been exceeded.
    pub(crate) fn track_redis_result<T>(
        &self,
        result: Result<T, OxanaError>,
        failure_tolerance: u32,
    ) -> Result<Option<T>, OxanaError> {
        match result {
            Ok(val) => {
                self.record_redis_success();
                Ok(Some(val))
            }
            Err(e) => {
                if self.record_redis_failure(&e, failure_tolerance) {
                    Err(e)
                } else {
                    Ok(None)
                }
            }
        }
    }

    pub fn namespace(&self) -> &str {
        &self.keys.namespace
    }

    #[cfg(test)]
    pub(crate) fn has_dedicated_stats_pool(&self) -> bool {
        self.stats_pool.is_some()
    }

    pub fn pool(&self) -> deadpool_redis::Pool {
        self.pool.clone()
    }

    pub async fn connection(&self) -> Result<deadpool_redis::Connection, OxanaError> {
        Self::connection_from_pool(&self.pool).await
    }

    async fn stats_connection(&self) -> Result<deadpool_redis::Connection, OxanaError> {
        let pool = self.stats_pool.as_ref().unwrap_or(&self.pool);
        Self::connection_from_pool(pool).await
    }

    async fn connection_from_pool(
        pool: &deadpool_redis::Pool,
    ) -> Result<deadpool_redis::Connection, OxanaError> {
        pool.get().await.map_err(OxanaError::from)
    }

    /// Computes this caller's absolute checkout retry deadline from submission
    /// time, or `None` when claimed-connection retries are disabled.
    pub(crate) fn claimed_connection_deadline(
        &self,
    ) -> Result<Option<tokio::time::Instant>, OxanaError> {
        let Some(config) = self.claimed_connection_retries else {
            return Ok(None);
        };
        let retry_window = config.retry_window.unwrap_or_else(|| {
            let timeouts = self.pool.timeouts();
            [timeouts.wait, timeouts.create, timeouts.recycle]
                .into_iter()
                .flatten()
                .max()
                .unwrap_or_default()
                .saturating_mul(2)
                .max(MIN_CLAIMED_CONNECTION_RETRY_WINDOW)
        });
        tokio::time::Instant::now()
            .checked_add(retry_window)
            .map(Some)
            .ok_or_else(|| OxanaError::ConfigError("pool retry deadline is out of range".into()))
    }

    /// Retry acquisition only, before sending a claimed-job transition. Once a
    /// command is sent its result may be ambiguous, so callers must not replay it.
    /// The deadline includes the first attempt. It does not use the shared
    /// failure counter, which successful heartbeats can reset.
    pub(crate) async fn claimed_connection(
        &self,
        operation: &'static str,
    ) -> Result<deadpool_redis::Connection, OxanaError> {
        let deadline = self.claimed_connection_deadline()?;
        self.claimed_connection_until(operation, deadline).await
    }

    pub(crate) async fn claimed_connection_until(
        &self,
        operation: &'static str,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<deadpool_redis::Connection, OxanaError> {
        let (Some(config), Some(deadline)) = (self.claimed_connection_retries, deadline) else {
            return self.connection().await;
        };
        let mut result = tokio::time::timeout_at(deadline, self.pool.get())
            .await
            .map_err(|elapsed| {
                redis::RedisError::from(std::io::Error::new(std::io::ErrorKind::TimedOut, elapsed))
            })?;
        let mut backoff = config.initial_backoff;
        loop {
            let error = match result {
                Ok(connection) => return Ok(connection),
                Err(error)
                    if matches!(&error, deadpool_redis::PoolError::Timeout(_))
                        || matches!(&error, deadpool_redis::PoolError::Backend(error) if error.is_io_error()) =>
                {
                    error
                }
                Err(error) => return Err(error.into()),
            };
            let half = backoff / 2;
            let jitter = u32::from(uuid::Uuid::new_v4().as_bytes()[0]);
            // Scale before multiplying to avoid overflowing long backoffs.
            let delay = half + (backoff - half) / 255 * jitter;
            let status = self.pool.status();
            tracing::warn!(
                operation,
                error = %error,
                pool_size = status.size,
                pool_available = status.available,
                pool_waiting = status.waiting,
                retry_in_ms = delay.as_millis(),
                "Retrying claimed job Redis connection"
            );
            result = match tokio::time::timeout_at(deadline, async {
                tokio::time::sleep(delay).await;
                self.pool.get().await
            })
            .await
            {
                Ok(result) => result,
                Err(_) => return Err(error.into()),
            };
            backoff = backoff.saturating_mul(2).min(config.max_backoff);
        }
    }

    async fn scan_keys_w_conn(
        &self,
        redis: &mut deadpool_redis::Connection,
        pattern: &str,
    ) -> Result<HashSet<String>, OxanaError> {
        let opts = redis::ScanOptions::default()
            .with_pattern(pattern)
            .with_type("list")
            .with_count(SCAN_BATCH_SIZE);
        let iter = redis.scan_options::<String>(opts).await?;
        let keys: Vec<String> = iter.try_collect().await?;
        Ok(keys.into_iter().collect())
    }

    #[cfg(test)]
    pub async fn queue_keys(&self, pattern: &str) -> Result<HashSet<String>, OxanaError> {
        let mut conn = self.connection().await?;
        self.scan_keys_w_conn(&mut conn, &self.namespace_queue(pattern))
            .await
    }

    pub async fn queue_config_or_default(
        &self,
        queue: &str,
        default_config: QueueRuntimeConfig,
    ) -> Result<QueueRuntimeConfig, OxanaError> {
        Ok(match self.queue_config(queue).await? {
            Some(config) => config.with_defaults(default_config),
            None => default_config,
        })
    }

    pub async fn queue_config(
        &self,
        queue: &str,
    ) -> Result<Option<QueueRuntimeConfig>, OxanaError> {
        let mut redis = self.connection().await?;
        let config: Option<String> = redis.hget(&self.keys.queue_configs, queue).await?;
        Ok(config
            .map(|value| serde_json::from_str(&value))
            .transpose()?)
    }

    pub async fn queue_configs(
        &self,
        queues: &[impl AsRef<str>],
    ) -> Result<HashMap<String, QueueRuntimeConfig>, OxanaError> {
        if queues.is_empty() {
            return Ok(HashMap::new());
        }

        let mut redis = self.connection().await?;
        let mut command = redis::cmd("HMGET");
        command.arg(&self.keys.queue_configs);
        for queue in queues {
            command.arg(queue.as_ref());
        }
        let configs: Vec<Option<String>> = command.query_async(&mut redis).await?;
        let mut map = HashMap::new();

        for (queue, config) in queues.iter().zip(configs) {
            if let Some(config) = config {
                map.insert(queue.as_ref().to_owned(), serde_json::from_str(&config)?);
            }
        }

        Ok(map)
    }

    pub async fn set_queue_config(
        &self,
        queue: &str,
        config: &QueueRuntimeConfig,
    ) -> Result<(), OxanaError> {
        let mut redis = self.connection().await?;
        let _: () = (*redis)
            .hset(
                &self.keys.queue_configs,
                queue,
                serde_json::to_string(config)?,
            )
            .await?;
        Ok(())
    }

    pub async fn reset_queue_config(&self, queue: &str) -> Result<(), OxanaError> {
        let mut redis = self.connection().await?;
        let _: () = (*redis).hdel(&self.keys.queue_configs, queue).await?;
        Ok(())
    }

    pub(crate) async fn change_queue_config(
        &self,
        queue: &str,
        skip_missing: bool,
        change: impl Fn(&mut QueueRuntimeConfig),
    ) -> Result<(), OxanaError> {
        static UPDATE: std::sync::LazyLock<redis::Script> = std::sync::LazyLock::new(|| {
            redis::Script::new(
                r"
            local previous = redis.call('hget', KEYS[1], ARGV[1])
            if (previous or '') ~= ARGV[2] then return 0 end
            redis.call('hset', KEYS[1], ARGV[1], ARGV[3])
            return 1
        ",
            )
        });
        let mut redis = self.connection().await?;
        loop {
            let previous: Option<String> = redis.hget(&self.keys.queue_configs, queue).await?;
            let mut config = previous
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?
                .unwrap_or_default();
            change(&mut config);
            if skip_missing && previous.is_none() {
                return Ok(());
            }
            let updated: bool = UPDATE
                .key(&self.keys.queue_configs)
                .arg(queue)
                .arg(previous.unwrap_or_default())
                .arg(serde_json::to_string(&config)?)
                .invoke_async(&mut *redis)
                .await?;
            if updated {
                return Ok(());
            }
        }
    }

    pub async fn set_queue_state(&self, queue: &str, state: QueueState) -> Result<(), OxanaError> {
        self.change_queue_config(queue, false, |config| config.state = state)
            .await
    }

    pub(crate) async fn dynamic_queues(&self, prefix: &str) -> Result<Vec<String>, OxanaError> {
        let key = self.namespace_queue(prefix);
        let namespace = self.namespace();
        let pattern = scan_prefix(&key);
        let mut redis = self.connection().await?;
        // Build names from the matched suffix. Older deployments store queues
        // beginning with the namespace verbatim, without a queue prefix.
        Ok(self
            .scan_keys_w_conn(&mut redis, &pattern)
            .await?
            .into_iter()
            .filter_map(|name| {
                let suffix = if key != prefix
                    && let Some(suffix) = name.strip_prefix(&key)
                {
                    suffix
                } else {
                    // Raw names can include ':' in the instance. Skip only
                    // reserved lists, including those in sibling namespaces.
                    let raw = name.strip_prefix(namespace)?;
                    if raw.contains(":queue:")
                        || raw.contains(":processing:")
                        || raw.ends_with(":dead")
                    {
                        return None;
                    }
                    name.strip_prefix(prefix)?
                };
                crate::queue::is_dynamic_suffix(suffix).then(|| format!("{prefix}{suffix}"))
            })
            .collect())
    }

    #[cfg(test)]
    pub(crate) async fn queues(&self, pattern: &str) -> Result<Vec<String>, OxanaError> {
        let mut redis = self.connection().await?;
        self.queues_w_conn(&mut redis, pattern).await
    }

    async fn queues_w_conn(
        &self,
        redis: &mut deadpool_redis::Connection,
        pattern: &str,
    ) -> Result<Vec<String>, OxanaError> {
        let queue_keys = self
            .scan_keys_w_conn(redis, &self.namespace_queue(pattern))
            .await?;
        // remove namespace prefix from beginning of each key
        let prefix = format!("{}:", self.keys.queue_prefix);
        let queues = queue_keys
            .into_iter()
            .filter_map(|key| key.strip_prefix(&prefix).map(ToOwned::to_owned))
            .collect();
        Ok(queues)
    }

    pub async fn enqueue(&self, envelope: JobEnvelope) -> Result<EnqueueOutcome, OxanaError> {
        let mut redis = self.connection().await?;
        self.enqueue_w_conn(&mut redis, envelope, JobDestination::Queue)
            .await
    }

    pub async fn enqueue_list(
        &self,
        envelopes: Vec<JobEnvelope>,
    ) -> Result<Vec<EnqueueOutcome>, OxanaError> {
        if envelopes.is_empty() {
            return Ok(Vec::new());
        }

        let mut redis = self.connection().await?;
        let mut written_unique = HashSet::new();
        // Filtered duplicates keep their initial status. The remaining entries
        // get the result of the atomic write at their original input position.
        let mut statuses = vec![EnqueueStatus::Skipped; envelopes.len()];
        for (chunk, results) in envelopes
            .chunks(ENQUEUE_LIST_CHUNK_SIZE)
            .zip(statuses.chunks_mut(ENQUEUE_LIST_CHUNK_SIZE))
        {
            self.enqueue_chunk_w_conn(
                &mut redis,
                chunk,
                JobDestination::Queue,
                &mut written_unique,
                results,
            )
            .await?;
        }
        Ok(envelopes
            .into_iter()
            .zip(statuses)
            .map(|(job, status)| status.with_id(job.id))
            .collect())
    }

    async fn enqueue_w_conn(
        &self,
        redis: &mut deadpool_redis::Connection,
        envelope: JobEnvelope,
        destination: JobDestination,
    ) -> Result<EnqueueOutcome, OxanaError> {
        let mut status = EnqueueStatus::Skipped;
        self.enqueue_chunk_w_conn(
            redis,
            std::slice::from_ref(&envelope),
            destination,
            &mut HashSet::new(),
            std::slice::from_mut(&mut status),
        )
        .await?;
        Ok(status.with_id(envelope.id))
    }

    async fn enqueue_ordinary(
        &self,
        redis: &mut deadpool_redis::Connection,
        envelopes: &[JobEnvelope],
        destination: JobDestination,
    ) -> Result<(), OxanaError> {
        let mut pipe = redis::pipe();
        pipe.cmd("HSET").arg(&self.keys.jobs);
        for job in envelopes {
            pipe.arg(&job.id).arg(serde_json::to_string(job)?);
        }

        // Multi-value LPUSH preserves the order of successive pushes. Scheduled
        // jobs share a single sorted set regardless of their eventual queue.
        let groups = || {
            envelopes.chunk_by(|a, b| {
                matches!(destination, JobDestination::Schedule) || a.queue == b.queue
            })
        };
        for group in groups() {
            match destination {
                JobDestination::Queue => {
                    let queue = &group.first().expect("nonempty queue group").queue;
                    pipe.cmd("LPUSH").arg(self.namespace_queue(queue));
                    for job in group {
                        pipe.arg(&job.id);
                    }
                }
                JobDestination::Schedule => {
                    pipe.cmd("ZADD").arg(&self.keys.schedule);
                    for job in group {
                        pipe.arg(job.meta.scheduled_at).arg(&job.id);
                    }
                }
            }
        }

        if let Err(error) = pipe.query_async::<()>(redis).await {
            // These IDs are fresh UUIDs. Undo one-sided writes only on explicit
            // command errors. A lost reply may mean the whole enqueue succeeded.
            if let Some(errors) = error.clone().into_server_errors() {
                let failed = |index| errors.iter().any(|(i, _)| *i == index);
                let payload_failed = failed(0);
                let mut cleanup = redis::pipe();
                for (index, group) in groups().enumerate() {
                    if payload_failed == failed(index + 1) {
                        continue;
                    }
                    for job in group {
                        if !payload_failed {
                            cleanup.hdel(&self.keys.jobs, &job.id);
                        } else if matches!(destination, JobDestination::Schedule) {
                            cleanup.zrem(&self.keys.schedule, &job.id);
                        } else {
                            cleanup.lrem(self.namespace_queue(&job.queue), 1, &job.id);
                        }
                    }
                }
                if !cleanup.is_empty() {
                    // Best-effort cleanup must preserve the original enqueue error.
                    let _ = cleanup.query_async::<()>(redis).await;
                }
            }
            return Err(error.into());
        }
        Ok(())
    }

    async fn enqueue_chunk_w_conn(
        &self,
        redis: &mut deadpool_redis::Connection,
        envelopes: &[JobEnvelope],
        destination: JobDestination,
        written_unique: &mut HashSet<JobId>,
        statuses: &mut [EnqueueStatus],
    ) -> Result<(), OxanaError> {
        if envelopes.iter().all(|job| !job.meta.unique) {
            self.enqueue_ordinary(redis, envelopes, destination).await?;
            statuses.fill(EnqueueStatus::Enqueued);
            return Ok(());
        }

        // Retain request-wide Skip semantics even if a worker finishes a job
        // between chunks. Within an atomic chunk, an earlier occurrence always
        // leaves the ID present, so later Skip occurrences can also be omitted.
        let mut seen = HashSet::new();
        let pending: Vec<_> = statuses
            .iter_mut()
            .zip(envelopes)
            .filter(|(_, envelope)| {
                if envelope.meta.unique
                    && envelope.meta.on_conflict != Some(JobConflictStrategy::Replace)
                    && (written_unique.contains(&envelope.id) || seen.contains(&envelope.id))
                {
                    tracing::warn!(
                        "Unique job {} already enqueued in this request, skipping",
                        envelope.id
                    );
                    false
                } else {
                    seen.insert(&envelope.id);
                    true
                }
            })
            .collect();
        if pending.is_empty() {
            return Ok(());
        }

        // A preceding unconditional write supplies the queue for later
        // replacements. Otherwise snapshot each replaced ID just once.
        let mut overwritten = HashSet::new();
        let mut replacement_ids = HashSet::new();
        for (_, envelope) in &pending {
            if !envelope.meta.unique {
                overwritten.insert(&envelope.id);
            } else if envelope.meta.on_conflict == Some(JobConflictStrategy::Replace) {
                for id in envelope.conflict_ids() {
                    if !overwritten.contains(id) {
                        replacement_ids.insert(id);
                    }
                }
            }
        }
        let mut snapshots = HashMap::new();
        if !replacement_ids.is_empty() {
            let ids: Vec<_> = replacement_ids.into_iter().cloned().collect();
            let payloads: Vec<Option<String>> = redis::cmd("HMGET")
                .arg(&self.keys.jobs)
                .arg(&ids)
                .query_async(redis)
                .await?;
            for (id, payload) in ids.into_iter().zip(payloads) {
                snapshots.insert(id, payload.map(EnqueueSnapshot::parse).transpose()?);
            }
        }

        // Resolve existing Skip jobs before serializing their incoming payloads.
        // A missing ID is checked again by Lua, atomically with insertion.
        let mut existing_skips = HashSet::new();
        let mut skip_ids = Vec::new();
        let mut existence = redis::pipe();
        for (_, envelope) in &pending {
            if envelope.meta.unique
                && envelope.meta.on_conflict != Some(JobConflictStrategy::Replace)
            {
                for id in envelope.conflict_ids() {
                    if let Some(snapshot) = snapshots.get(id) {
                        if snapshot.is_some() {
                            existing_skips.insert(&envelope.id);
                        }
                    } else {
                        skip_ids.push(&envelope.id);
                        existence.hexists(&self.keys.jobs, id);
                    }
                }
            }
        }
        if !skip_ids.is_empty() {
            let exists: Vec<bool> = existence.query_async(redis).await?;
            for (id, exists) in skip_ids.into_iter().zip(exists) {
                if exists {
                    existing_skips.insert(id);
                }
            }
        }
        let pending: Vec<_> = pending
            .into_iter()
            .filter(|(_, envelope)| {
                let skip = envelope.meta.unique
                    && envelope.meta.on_conflict != Some(JobConflictStrategy::Replace)
                    && existing_skips.contains(&envelope.id);
                if skip {
                    tracing::warn!("Unique job {} already exists, skipping", envelope.id);
                }
                !skip
            })
            .map(|(status, envelope)| {
                serde_json::to_string(envelope).map(|payload| (status, envelope, payload))
            })
            .collect::<Result<_, _>>()?;
        if pending.is_empty() {
            return Ok(());
        }

        let has_aliases = pending
            .iter()
            .any(|(_, job, _)| !job.meta.alias_ids.is_empty());
        let script = if has_aliases {
            &ENQUEUE_ALIASES
        } else {
            &ENQUEUE
        };
        loop {
            let mut invocation = script.prepare_invoke();
            invocation
                .key(&self.keys.jobs)
                .key(&self.keys.schedule)
                .key(&self.keys.retry);
            // Every old and new queue is declared through KEYS, even on retry.
            let mut queues = HashMap::new();
            for queue in pending
                .iter()
                .map(|(_, envelope, _)| envelope.queue.as_str())
                .chain(
                    snapshots
                        .values()
                        .flatten()
                        .map(|snapshot| snapshot.queue.as_str()),
                )
            {
                let index = queues.len() + 4;
                queues.entry(queue).or_insert_with(|| {
                    invocation.key(self.namespace_queue(queue));
                    index
                });
            }
            invocation
                .arg(match destination {
                    JobDestination::Queue => "queue",
                    JobDestination::Schedule => "schedule",
                })
                .arg(snapshots.len());
            for (id, snapshot) in &snapshots {
                invocation.arg(id);
                if let Some(snapshot) = snapshot {
                    invocation
                        .arg(snapshot.comparison as u8)
                        .arg(&snapshot.expected)
                        .arg(
                            queues
                                .get(snapshot.queue.as_str())
                                .expect("snapshot queue was declared"),
                        );
                } else {
                    invocation.arg(0).arg("").arg(0);
                }
            }
            for (_, envelope, payload) in &pending {
                let conflict = if !envelope.meta.unique {
                    "default"
                } else if envelope.meta.on_conflict == Some(JobConflictStrategy::Replace) {
                    "replace"
                } else {
                    "skip"
                };
                invocation
                    .arg(&envelope.id)
                    .arg(payload)
                    .arg(
                        queues
                            .get(envelope.queue.as_str())
                            .expect("destination queue was declared"),
                    )
                    .arg(conflict)
                    .arg(envelope.meta.scheduled_at);
                if has_aliases {
                    invocation
                        .arg(envelope.meta.alias_ids.len())
                        .arg(&envelope.meta.alias_ids);
                }
            }

            let (changed, outcomes): (Vec<(JobId, Option<String>)>, Vec<u8>) =
                invocation.invoke_async(&mut *redis).await?;
            if changed.is_empty() {
                if outcomes.len() != pending.len() {
                    return Err(OxanaError::GenericError(
                        "Missing or extra enqueue outcomes".into(),
                    ));
                }
                for ((status, envelope, _), outcome) in pending.into_iter().zip(outcomes) {
                    *status = match outcome {
                        0 => {
                            tracing::warn!("Unique job {} already exists, skipping", envelope.id);
                            continue;
                        }
                        1 => EnqueueStatus::Enqueued,
                        2 => {
                            tracing::warn!("Unique job {} already exists, replacing", envelope.id);
                            EnqueueStatus::Replaced
                        }
                        _ => {
                            return Err(OxanaError::GenericError(format!(
                                "Invalid enqueue outcome {outcome}"
                            )));
                        }
                    };
                    if envelope.meta.unique {
                        written_unique.insert(envelope.id.clone());
                    }
                }
                return Ok(());
            }

            // No writes occurred. Parse the changed snapshots outside Redis and
            // retry without an arbitrary contention limit or another read trip.
            for (id, payload) in changed {
                snapshots.insert(id, payload.map(EnqueueSnapshot::parse).transpose()?);
            }
        }
    }

    pub async fn enqueue_in(
        &self,
        envelope: JobEnvelope,
        delay: Duration,
    ) -> Result<EnqueueOutcome, OxanaError> {
        if delay.is_zero() {
            self.enqueue(envelope).await
        } else {
            self.enqueue_at(envelope.with_delay(delay)?).await
        }
    }

    pub async fn enqueue_at(&self, envelope: JobEnvelope) -> Result<EnqueueOutcome, OxanaError> {
        if envelope.meta.scheduled_at <= chrono::Utc::now().timestamp_micros() {
            return self.enqueue(envelope).await;
        }

        let mut redis = self.connection().await?;
        self.enqueue_w_conn(&mut redis, envelope, JobDestination::Schedule)
            .await
    }

    /// Reschedules a claimed job after `delay` with the same id and retry count.
    pub async fn snooze(
        &self,
        job: &JobEnvelope,
        delay: std::time::Duration,
    ) -> Result<bool, OxanaError> {
        let run_at = chrono::TimeDelta::from_std(delay)
            .ok()
            .and_then(|delay| chrono::Utc::now().checked_add_signed(delay))
            .unwrap_or(chrono::DateTime::<chrono::Utc>::MAX_UTC);
        self.finish_claimed(job, &self.keys.schedule, "snooze", |envelope| {
            let mut envelope = envelope.with_scheduled_at(run_at);
            envelope.meta.started_at = None;
            envelope
        })
        .await
    }

    #[cfg(test)]
    async fn retry_in(
        &self,
        job: &JobEnvelope,
        delay: Duration,
        error: String,
    ) -> Result<bool, OxanaError> {
        self.retry_at(job, crate::job_envelope::retry_at(delay), error)
            .await
    }

    pub(crate) async fn retry_at(
        &self,
        job: &JobEnvelope,
        run_at: i64,
        error: String,
    ) -> Result<bool, OxanaError> {
        self.finish_claimed(job, &self.keys.retry, "retry", |envelope| {
            let mut envelope = envelope.with_retries_incremented(error.clone());
            envelope.meta.scheduled_at = run_at;
            envelope
        })
        .await
    }

    pub async fn kill(&self, job: &JobEnvelope, error: String) -> Result<(), OxanaError> {
        self.finish_claimed(job, &self.keys.dead, "dead", |envelope| {
            envelope.with_error(error.clone())
        })
        .await
        .map(|_| ())
    }

    // Returns true only for a confirmed deadline expiry.
    async fn finish_claimed(
        &self,
        job: &JobEnvelope,
        destination: &str,
        action: &'static str,
        update: impl Fn(JobEnvelope) -> JobEnvelope,
    ) -> Result<bool, OxanaError> {
        static RESCHEDULE: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| redis::Script::new(include_str!("retry_failed.lua")));
        static KILL: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| redis::Script::new(include_str!("finish_dead.lua")));
        let mut redis = self.claimed_connection(action).await?;
        loop {
            let (raw, current) = self.transition_snapshot(&mut redis, &job.id).await?;
            let Some((raw, current)) = raw
                .zip(current)
                .filter(|(_, current)| current.meta.created_at == job.meta.created_at)
            else {
                // Deletion or ID reuse can win even after a checkpoint conflict.
                let _: usize = redis
                    .lrem(self.current_processing_queue(), 1, &job.id)
                    .await?;
                return Ok(false);
            };
            let updated = update(current);
            if destination != self.keys.dead && updated.meta.expired_at(updated.meta.scheduled_at) {
                return Ok(self
                    .acknowledge_expired(&mut redis, &[&updated], &mut [raw], action)
                    .await?
                    > 0);
            }
            let (script, arg) = if destination == self.keys.dead {
                (&*KILL, self.dead_job_limit.unwrap_or(0).to_string())
            } else {
                (&*RESCHEDULE, updated.meta.scheduled_at.to_string())
            };
            let changed: bool = script
                .key(&self.keys.jobs)
                .key(destination)
                .key(self.current_processing_queue())
                .key(&self.keys.cancellations)
                .arg(&job.id)
                .arg(serde_json::to_string(&updated)?)
                .arg(arg)
                .arg(raw)
                .arg(job.meta.created_at)
                .invoke_async(&mut *redis)
                .await?;
            if !changed {
                return Ok(false);
            }
        }
    }

    pub async fn dequeue(&self, queue: &str) -> Result<Option<JobId>, OxanaError> {
        let mut redis = self.connection().await?;
        self.dequeue_w_conn(&mut redis, queue).await
    }

    pub(crate) async fn dequeue_w_conn(
        &self,
        redis: &mut deadpool_redis::Connection,
        queue: &str,
    ) -> Result<Option<JobId>, OxanaError> {
        let job_id: Option<JobId> = redis
            .lmove(
                self.namespace_queue(queue),
                self.current_processing_queue(),
                redis::Direction::Right,
                redis::Direction::Left,
            )
            .await?;
        Ok(job_id)
    }

    pub(crate) fn throttle_return_keys(&self, queue: &str) -> (String, String, &str, &str, &str) {
        (
            self.current_processing_queue(),
            self.namespace_queue(queue),
            &self.keys.jobs,
            &self.keys.recovery_epoch,
            &self.keys.cancellations,
        )
    }

    /// Claim in FIFO order. Only payload reads may be retried after a claim.
    pub(crate) async fn dequeue_many_w_conn(
        &self,
        redis: &mut deadpool_redis::Connection,
        queue: &str,
        limit: usize,
    ) -> Result<Vec<(JobId, Option<JobEnvelope>)>, OxanaError> {
        assert!((1..=crate::runtime::MAX_PREFETCH).contains(&limit));
        static CLAIM: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| redis::Script::new(include_str!("claim_jobs.lua")));
        // Decode raw bytes so even invalid UTF-8 cannot hide the claimed IDs.
        let (ids, records): (Vec<JobId>, Vec<Option<Vec<u8>>>) = CLAIM
            .key(self.namespace_queue(queue))
            .key(self.current_processing_queue())
            .key(&self.keys.jobs)
            .arg(limit)
            .invoke_async(&mut **redis)
            .await?;
        if records.len() != ids.len() {
            tracing::warn!("Incomplete bulk payload reply, reading claimed jobs individually");
            return Ok(ids.into_iter().map(|id| (id, None)).collect());
        }
        // Missing or malformed records take the coordinator's normal read,
        // retry and cleanup path. Keep every slot, including duplicate IDs.
        Ok(ids
            .into_iter()
            .zip(records)
            .map(|(id, record)| {
                let envelope = record.and_then(|raw| serde_json::from_slice(&raw).ok());
                (id, envelope)
            })
            .collect())
    }

    /// Pipeline ordinary claims in FIFO order. Each LMOVE still records its own
    /// processing-list entry, even if the connection loses the pipeline reply.
    pub(crate) async fn dequeue_then_fetch_w_conn(
        &self,
        redis: &mut deadpool_redis::Connection,
        queue: &str,
        limit: usize,
    ) -> Result<Vec<(JobId, Option<JobEnvelope>)>, OxanaError> {
        let source = self.namespace_queue(queue);
        let processing = self.current_processing_queue();
        let mut pipe = redis::pipe();
        for _ in 0..limit {
            pipe.cmd("LMOVE")
                .arg(&source)
                .arg(&processing)
                .arg("RIGHT")
                .arg("LEFT");
        }
        let replies: Vec<Option<JobId>> = pipe.query_async(&mut **redis).await?;
        let ids: Vec<_> = replies.into_iter().flatten().collect();
        let keys: Vec<_> = ids.iter().map(String::as_str).collect();
        // Only reads can be repeated. Fall back to the coordinator's per-job
        // read and retry policy without ever replaying the claims.
        let envelopes = match self.jobs_w_conn(redis, &keys).await {
            Ok(envelopes) if envelopes.len() == ids.len() => envelopes,
            Ok(_) => {
                tracing::warn!("Unexpected HMGET result length, reading claimed jobs individually");
                vec![None; ids.len()]
            }
            Err(error) => {
                tracing::warn!(%error, "Falling back to individual claimed job reads");
                vec![None; ids.len()]
            }
        };
        Ok(ids.into_iter().zip(envelopes).collect())
    }

    /// Retry transient payload reads while the caller retains the claim and permit.
    /// The retry window starts after the first failure and is independent of
    /// successful heartbeats or other operations resetting the failure counter.
    pub async fn get_claimed_job(&self, id: &JobId) -> Result<Option<JobEnvelope>, OxanaError> {
        let mut result = self.get_job(id).await;
        let deadline = tokio::time::Instant::now() + CLAIMED_JOB_READ_RETRY_WINDOW;
        let mut backoff_ms = 100_u64;
        loop {
            let error = match result {
                Ok(envelope) => return Ok(envelope),
                Err(error) if is_transient_read_error(&error) => error,
                Err(error) => return Err(error),
            };
            // Equal jitter keeps workers from retrying in lockstep, while a
            // minimum delay limits Redis traffic even during a shared outage.
            let half = backoff_ms / 2;
            let delay_ms = half + uuid::Uuid::new_v4().as_u64_pair().1 % (half + 1);
            tracing::warn!(job_id = id, error = %error, retry_in_ms = delay_ms, "Retrying claimed job payload read");
            result = match tokio::time::timeout_at(deadline, async {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                self.get_job(id).await
            })
            .await
            {
                Ok(result) => result,
                Err(_) => return Err(error),
            };
            backoff_ms = (backoff_ms * 2).min(1000);
        }
    }

    pub async fn get_job(&self, id: &JobId) -> Result<Option<JobEnvelope>, OxanaError> {
        let mut redis = self.connection().await?;
        self.get_job_w_conn(&mut redis, id).await
    }

    async fn get_job_w_conn(
        &self,
        redis: &mut deadpool_redis::Connection,
        id: &JobId,
    ) -> Result<Option<JobEnvelope>, OxanaError> {
        let envelope: Option<String> = redis.hget(&self.keys.jobs, id).await?;
        match envelope {
            Some(envelope) => Ok(Some(serde_json::from_str(&envelope)?)),
            None => Ok(None),
        }
    }

    async fn jobs_w_conn(
        &self,
        redis: &mut deadpool_redis::Connection,
        ids: &[&str],
    ) -> Result<Vec<Option<JobEnvelope>>, OxanaError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let records: Vec<Option<String>> = redis.hmget(&self.keys.jobs, ids).await?;
        records
            .into_iter()
            .map(|record| {
                record
                    .map(|record| serde_json::from_str(&record).map_err(OxanaError::from))
                    .transpose()
            })
            .collect()
    }

    pub async fn update_job(&self, envelope: &JobEnvelope) -> Result<(), OxanaError> {
        let mut redis = self.connection().await?;
        let _: () = redis
            .hset(
                &self.keys.jobs,
                &envelope.id,
                serde_json::to_string(envelope)?,
            )
            .await?;
        Ok(())
    }

    pub async fn update_jobs(&self, envelopes: &[JobEnvelope]) -> Result<(), OxanaError> {
        if envelopes.is_empty() {
            return Ok(());
        }

        let items = envelopes
            .iter()
            .map(|envelope| Ok((envelope.id.as_str(), serde_json::to_string(envelope)?)))
            .collect::<Result<Vec<_>, OxanaError>>()?;

        let mut redis = self.claimed_connection("start").await?;
        self.update_jobs_serialized_w_conn(&mut redis, &items).await
    }

    pub(crate) async fn update_jobs_serialized_w_conn<F, V>(
        &self,
        redis: &mut deadpool_redis::Connection,
        items: &[(F, V)],
    ) -> Result<(), OxanaError>
    where
        F: redis::ToRedisArgs + Send + Sync,
        V: redis::ToRedisArgs + Send + Sync,
    {
        if items.is_empty() {
            return Ok(());
        }

        let _: () = redis.hset_multiple(&self.keys.jobs, items).await?;
        Ok(())
    }

    pub async fn update_state(
        &self,
        id: &JobId,
        state: serde_json::Value,
    ) -> Result<(), OxanaError> {
        static SAVE: std::sync::LazyLock<redis::Script> = std::sync::LazyLock::new(|| {
            redis::Script::new(
                r"
                if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
                redis.call('hset', KEYS[1], ARGV[1], ARGV[3])
                return 1
            ",
            )
        });
        let mut redis = self.connection().await?;
        let mut state = Some(state);
        loop {
            let (Some(raw), Some(mut job)) = self.transition_snapshot(&mut redis, id).await? else {
                return Err(OxanaError::JobNotFound);
            };
            job.meta.state = state;
            let saved: bool = SAVE
                .key(&self.keys.jobs)
                .arg(id)
                .arg(raw)
                .arg(serde_json::to_string(&job)?)
                .invoke_async(&mut *redis)
                .await?;
            if saved {
                return Ok(());
            }
            state = job.meta.state;
        }
    }

    pub async fn set_started_at_batch(
        &self,
        envelopes: &mut [JobEnvelope],
    ) -> Result<(), OxanaError> {
        let now = chrono::Utc::now().timestamp_micros();
        for envelope in envelopes.iter_mut() {
            envelope.meta.started_at = Some(now);
        }
        self.update_jobs(envelopes).await
    }

    // Register before the handler runs so its first check sees earlier heartbeats.
    // Only a waiter or a matching request needs a cancellation token.
    pub(crate) fn register_running_job(&self, id: JobId, created_at: i64) -> Arc<RunningJob> {
        let job = Arc::new(RunningJob::new(id, created_at));
        self.cancellations
            .lock()
            .unwrap()
            .push(Arc::downgrade(&job));
        job
    }

    pub(crate) async fn cancel_job(&self, id: &JobId) -> Result<bool, OxanaError> {
        static CANCEL: std::sync::LazyLock<redis::Script> = std::sync::LazyLock::new(|| {
            redis::Script::new(
                r"
                if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return nil end
                -- As in enqueue.lua, a stored job outside the pending queues is claimed.
                if redis.call('zscore', KEYS[3], ARGV[1])
                    or redis.call('zscore', KEYS[4], ARGV[1])
                    or redis.call('lpos', KEYS[5], ARGV[1]) then return 0 end
                redis.call('hset', KEYS[2], ARGV[1], ARGV[3])
                return 1
                ",
            )
        });
        let mut redis = self.connection().await?;
        let mut created_at = None;
        while let (Some(raw), Some(job)) = self.transition_snapshot(&mut redis, id).await? {
            // Retry concurrent checkpoints, but never target a reused unique ID.
            if *created_at.get_or_insert(job.meta.created_at) != job.meta.created_at {
                break;
            }
            if let Some(recorded) = CANCEL
                .key(&self.keys.jobs)
                .key(&self.keys.cancellations)
                .key(&self.keys.retry)
                .key(&self.keys.schedule)
                .key(self.namespace_queue(&job.queue))
                .arg(id)
                .arg(raw)
                .arg(job.meta.created_at)
                .invoke_async::<Option<bool>>(&mut *redis)
                .await?
            {
                return Ok(recorded);
            }
        }
        Ok(false)
    }

    pub(crate) async fn delete_job_if_current(
        &self,
        id: &JobId,
        queue: &str,
        created_at: Option<i64>,
    ) -> Result<bool, OxanaError> {
        let mut redis = self.connection().await?;
        let (Some(raw), Some(job)) = self.transition_snapshot(&mut redis, id).await? else {
            return Ok(false);
        };
        if job.queue != queue || created_at.is_some_and(|ts| ts != job.meta.created_at) {
            return Ok(false);
        }
        // Compare original bytes again in Redis to catch replacement after HGET.
        static DELETE: std::sync::LazyLock<redis::Script> = std::sync::LazyLock::new(|| {
            redis::Script::new(
                r"
            if redis.call('hget', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
            -- Script errors do not roll back earlier removals.
            local types = {'hash', 'list', 'zset', 'zset', 'list'}
            for i, expected in ipairs(types) do
                local actual = redis.call('type', KEYS[i]).ok
                if actual ~= 'none' and actual ~= expected then
                    return redis.error_reply('WRONGTYPE delete key is not a ' .. expected)
                end
            end
            redis.call('lrem', KEYS[2], 0, ARGV[1])
            redis.call('zrem', KEYS[3], ARGV[1])
            redis.call('zrem', KEYS[4], ARGV[1])
            redis.call('lrem', KEYS[5], 0, ARGV[1])
            return redis.call('hdel', KEYS[1], ARGV[1])
        ",
            )
        });
        Ok(DELETE
            .key(&self.keys.jobs)
            .key(self.namespace_queue(queue))
            .key(&self.keys.schedule)
            .key(&self.keys.retry)
            .key(self.current_processing_queue())
            .arg(id)
            .arg(raw)
            .invoke_async(&mut *redis)
            .await?)
    }

    pub async fn delete_job(&self, id: &JobId) -> Result<(), OxanaError> {
        let mut redis = self.connection().await?;
        let raw_envelope: Option<String> = redis.hget(&self.keys.jobs, id).await?;
        let queue = raw_envelope
            .as_deref()
            .and_then(|envelope| serde_json::from_str::<serde_json::Value>(envelope).ok())
            .and_then(|envelope| {
                envelope
                    .get("queue")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned)
            });
        let queue_keys = if let Some(queue) = queue {
            HashSet::from([self.namespace_queue(&queue)])
        } else if raw_envelope.is_some() {
            self.scan_keys_w_conn(&mut redis, &self.namespace_queue("*"))
                .await?
        } else {
            HashSet::new()
        };
        let mut pipe = redis::pipe();
        pipe.atomic()
            .hdel(&self.keys.jobs, id)
            .zrem(&self.keys.schedule, id)
            .zrem(&self.keys.retry, id)
            .lrem(self.current_processing_queue(), 0, id);

        for queue_key in queue_keys {
            pipe.lrem(queue_key, 0, id);
        }

        let _: () = pipe.query_async(&mut redis).await?;
        Ok(())
    }

    pub async fn finish_with_success(&self, envelope: &JobEnvelope) -> Result<(), OxanaError> {
        self.finish_with_success_batch([envelope]).await.map(|_| ())
    }

    pub async fn finish_with_success_batch<'a>(
        &self,
        envelopes: impl IntoIterator<Item = &'a JobEnvelope>,
    ) -> Result<usize, OxanaError> {
        let (invocation, count) =
            self.success_acknowledgment(envelopes.into_iter().map(|envelope| envelope.id.as_str()));
        self.invoke_success_acknowledgment(invocation, count).await
    }

    pub(crate) async fn finish_with_success_ids_w_conn<'a>(
        &self,
        redis: &mut deadpool_redis::Connection,
        ids: impl IntoIterator<Item = &'a str>,
    ) -> Result<usize, OxanaError> {
        let (invocation, count) = self.success_acknowledgment(ids);
        if count == 0 {
            return Ok(0);
        }
        let _: () = invocation.invoke_async(&mut **redis).await?;
        Ok(count)
    }

    fn success_acknowledgment<'a>(
        &self,
        ids: impl IntoIterator<Item = &'a str>,
    ) -> (redis::ScriptInvocation<'static>, usize) {
        let mut invocation = self.acknowledgment(1);
        let mut count = 0;
        for id in ids {
            invocation.arg(id);
            count += 1;
        }
        (invocation, count)
    }

    async fn invoke_success_acknowledgment(
        &self,
        invocation: redis::ScriptInvocation<'static>,
        count: usize,
    ) -> Result<usize, OxanaError> {
        if count == 0 {
            return Ok(0);
        }
        let mut redis = self.claimed_connection("acknowledge").await?;
        let _: () = invocation.invoke_async(&mut *redis).await?;
        Ok(count)
    }

    fn acknowledgment(&self, stride: u8) -> redis::ScriptInvocation<'static> {
        static FINISH: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| redis::Script::new(include_str!("finish_success.lua")));
        let mut invocation = FINISH.prepare_invoke();
        invocation
            .key(&self.keys.jobs)
            .key(self.current_processing_queue())
            .key(&self.keys.cancellations)
            .arg(stride);
        invocation
    }

    pub(crate) async fn finish_expired(
        &self,
        envelopes: &[&JobEnvelope],
    ) -> Result<usize, OxanaError> {
        let mut redis = self.claimed_connection("acknowledge").await?;
        let mut snapshots = envelopes
            .iter()
            .map(serde_json::to_string)
            .collect::<Result<Vec<_>, _>>()?;
        self.acknowledge_expired(&mut redis, envelopes, &mut snapshots, "dispatch")
            .await
    }

    async fn acknowledge_expired(
        &self,
        redis: &mut deadpool_redis::Connection,
        envelopes: &[&JobEnvelope],
        snapshots: &mut [String],
        reason: &str,
    ) -> Result<usize, OxanaError> {
        let expired = loop {
            let mut invocation = self.acknowledgment(3);
            for (job, raw) in envelopes.iter().zip(snapshots.iter()) {
                invocation.arg(&job.id).arg(job.meta.created_at).arg(raw);
            }
            if let Some(expired) = invocation
                .invoke_async::<Option<Vec<usize>>>(&mut **redis)
                .await?
            {
                break expired;
            }
            // A checkpoint or noncanonical JSON can change the bytes. Retry
            // against the stored snapshot only for the same job generation.
            for (job, snapshot) in envelopes.iter().zip(snapshots.iter_mut()) {
                let (raw, current) = self.transition_snapshot(redis, &job.id).await?;
                *snapshot = match (raw, current) {
                    (Some(raw), Some(current))
                        if current.meta.created_at == job.meta.created_at
                            && current.meta.deadline_at == job.meta.deadline_at =>
                    {
                        raw
                    }
                    _ => String::new(),
                };
            }
        };
        for index in &expired {
            if let Some(job) = envelopes.get(*index) {
                tracing::info!(
                    job_id = job.id,
                    queue = job.queue,
                    job = job.job.name,
                    deadline_at = job.meta.deadline_at,
                    scheduled_at = job.meta.scheduled_at,
                    reason,
                    "Job expired"
                );
            }
        }
        Ok(expired.len())
    }

    pub async fn enqueue_scheduled(&self, schedule_queue: &str) -> Result<usize, OxanaError> {
        let now = chrono::Utc::now().timestamp_micros();
        let mut redis = self.connection().await?;
        let jobs: Vec<(JobId, f64)> = redis
            .zrangebyscore_withscores(schedule_queue, 0, now)
            .await?;
        self.promote_scheduled_jobs(&mut redis, schedule_queue, jobs)
            .await
    }

    async fn promote_scheduled_jobs(
        &self,
        redis: &mut deadpool_redis::Connection,
        schedule_queue: &str,
        jobs: Vec<(JobId, f64)>,
    ) -> Result<usize, OxanaError> {
        static PROMOTE: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| redis::Script::new(include_str!("promote_scheduled.lua")));
        let mut count = 0;
        for (id, score) in jobs {
            let (payload, mut envelope) = match self.transition_snapshot(redis, &id).await {
                Ok(snapshot) => snapshot,
                Err(OxanaError::JsonError(error)) => {
                    tracing::warn!(job_id = id, %error, "Skipping malformed scheduled payload");
                    continue;
                }
                Err(error) => return Err(error),
            };
            // Older workers kept the original scheduled_at on retries, and
            // Retry All can move a future retry forward to now.
            let mut updated = String::new();
            if schedule_queue == self.keys.retry
                && let Some(job) = &mut envelope
            {
                let due = (score as i64).min(chrono::Utc::now().timestamp_micros());
                if job.meta.scheduled_at != due {
                    job.meta.scheduled_at = due;
                    updated = serde_json::to_string(job)?;
                }
            }
            let queue = envelope
                .as_ref()
                .map_or("", |envelope| envelope.queue.as_str());
            let moved: usize = PROMOTE
                .key(&self.keys.jobs)
                .key(schedule_queue)
                .key(self.namespace_queue(queue))
                .arg(id)
                .arg(payload.unwrap_or_default())
                .arg(score)
                .arg(updated)
                .invoke_async(&mut **redis)
                .await?;
            count += moved;
        }
        Ok(count)
    }

    // Keep the original JSON for a compare-and-move check, without parsing or
    // re-encoding potentially large job arguments inside Redis.
    async fn transition_snapshot(
        &self,
        redis: &mut deadpool_redis::Connection,
        id: &JobId,
    ) -> Result<(Option<String>, Option<JobEnvelope>), OxanaError> {
        let payload: Option<String> = redis.hget(&self.keys.jobs, id).await?;
        let envelope = payload.as_deref().map(serde_json::from_str).transpose()?;
        Ok((payload, envelope))
    }

    pub async fn retry_all_now(&self) -> Result<usize, OxanaError> {
        let mut redis = self.connection().await?;
        let jobs: Vec<(JobId, f64)> = redis.zrange_withscores(&self.keys.retry, 0, -1).await?;
        self.promote_scheduled_jobs(&mut redis, &self.keys.retry, jobs)
            .await
    }

    pub async fn list_queue_jobs(
        &self,
        queue: &str,
        opts: &QueueListOpts,
    ) -> Result<Vec<JobEnvelope>, OxanaError> {
        self.list_jobs(redis::cmd("LRANGE").arg(self.namespace_queue(queue)), opts)
            .await
    }

    async fn list_jobs(
        &self,
        range: &mut redis::Cmd,
        opts: &QueueListOpts,
    ) -> Result<Vec<JobEnvelope>, OxanaError> {
        let mut redis = self.connection().await?;
        let stop = (opts.offset + opts.count).saturating_sub(1) as isize;
        let ids: Vec<JobId> = range
            .arg(opts.offset as isize)
            .arg(stop)
            .query_async(&mut redis)
            .await?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let records: Vec<Option<String>> = redis.hmget(&self.keys.jobs, &ids).await?;
        records
            .into_iter()
            .flatten()
            .map(|record| Ok(serde_json::from_str(&record)?))
            .collect()
    }

    pub async fn wipe_queue(&self, queue: &str) -> Result<(), OxanaError> {
        let mut redis = self.connection().await?;
        static WIPE: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| redis::Script::new(include_str!("wipe_queue.lua")));
        let _: () = WIPE
            .key(&self.keys.jobs)
            .key(self.namespace_queue(queue))
            .invoke_async(&mut *redis)
            .await?;
        Ok(())
    }

    pub async fn wipe_dead(&self) -> Result<(), OxanaError> {
        let mut redis = self.connection().await?;
        let _: () = (*redis).del(&self.keys.dead).await?;
        Ok(())
    }

    pub async fn revive_all_dead(&self) -> Result<usize, OxanaError> {
        self.revive_dead(None).await
    }

    pub(crate) async fn revive_dead(
        &self,
        selected: Option<(&str, i64, i64)>,
    ) -> Result<usize, OxanaError> {
        static REVIVE: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| redis::Script::new(include_str!("revive_dead.lua")));
        let mut redis = self.connection().await?;
        // Only remove an entry as part of its successful enqueue. A crash or
        // lost reply leaves every unprocessed entry on the ordinary dead list.
        let entries: Vec<String> = redis.lrange(&self.keys.dead, 0, -1).await?;
        let mut count = 0;
        for raw in entries {
            let Ok(mut job) = serde_json::from_str::<JobEnvelope>(&raw) else {
                continue;
            };
            if let Some(selection) = selected {
                if selection != (job.id.as_str(), job.meta.created_at, job.meta.scheduled_at) {
                    continue;
                }
                job.meta.retries = 0;
            }
            job.meta.started_at = None;
            job.meta.scheduled_at = chrono::Utc::now().timestamp_micros();
            if job.meta.expired_at(job.meta.scheduled_at) {
                continue;
            }
            let moved: usize = REVIVE
                .key(&self.keys.jobs)
                .key(&self.keys.dead)
                .key(self.namespace_queue(&job.queue))
                .arg(&job.id)
                .arg(raw)
                .arg(serde_json::to_string(&job)?)
                .invoke_async(&mut *redis)
                .await?;
            count += moved;
            if selected.is_some() {
                break;
            }
        }
        Ok(count)
    }

    pub async fn list_dead(&self, opts: &QueueListOpts) -> Result<Vec<JobEnvelope>, OxanaError> {
        let mut redis = self.connection().await?;
        let start = opts.offset as isize;
        let stop = (opts.offset + opts.count).saturating_sub(1) as isize;
        let entries: Vec<String> = (*redis).lrange(&self.keys.dead, start, stop).await?;

        let jobs: Vec<JobEnvelope> = entries
            .into_iter()
            .filter_map(|s| serde_json::from_str::<JobEnvelope>(&s).ok())
            .collect();

        Ok(jobs)
    }

    pub async fn list_retries(&self, opts: &QueueListOpts) -> Result<Vec<JobEnvelope>, OxanaError> {
        self.list_jobs(redis::cmd("ZRANGE").arg(&self.keys.retry), opts)
            .await
    }

    pub async fn list_scheduled(
        &self,
        opts: &QueueListOpts,
    ) -> Result<Vec<JobEnvelope>, OxanaError> {
        self.list_jobs(redis::cmd("ZRANGE").arg(&self.keys.schedule), opts)
            .await
    }

    pub async fn enqueued_count(&self, queue: &str) -> Result<usize, OxanaError> {
        let mut redis = self.connection().await?;
        Ok(redis.llen(self.namespace_queue(queue)).await?)
    }

    pub async fn latency_ms(&self, queue: &str) -> Result<f64, OxanaError> {
        self.latency_micros(queue)
            .await
            .map(|latency| latency / 1_000.0)
    }

    pub async fn latency_micros(&self, queue: &str) -> Result<f64, OxanaError> {
        let mut redis = self.connection().await?;
        let head: Option<JobId> = redis.lindex(self.namespace_queue(queue), -1).await?;
        let Some(id) = head else { return Ok(0.0) };
        let envelope = self.get_job_w_conn(&mut redis, &id).await?;
        Ok(envelope.map_or(0.0, |envelope| {
            let now = chrono::Utc::now().timestamp_micros();
            (now - envelope.meta.effective_scheduled_at_micros()) as f64
        }))
    }

    pub async fn dead_count(&self) -> Result<usize, OxanaError> {
        let mut redis = self.connection().await?;
        let count: i64 = (*redis).llen(&self.keys.dead).await?;
        Ok(count as usize)
    }

    pub async fn retries_count(&self) -> Result<usize, OxanaError> {
        let mut redis = self.connection().await?;
        let count: i64 = (*redis).zcard(&self.keys.retry).await?;
        Ok(count as usize)
    }

    pub async fn scheduled_count(&self) -> Result<usize, OxanaError> {
        let mut redis = self.connection().await?;
        let count: i64 = (*redis).zcard(&self.keys.schedule).await?;
        Ok(count as usize)
    }

    pub async fn jobs_count(&self) -> Result<usize, OxanaError> {
        let mut redis = self.connection().await?;
        let count: i64 = (*redis).hlen(&self.keys.jobs).await?;
        Ok(count as usize)
    }

    pub async fn stats_queues_for(&self, patterns: &[&str]) -> Result<Vec<QueueStats>, OxanaError> {
        let mut redis = self.connection().await?;
        let mut matched_queues = Vec::new();
        for pattern in patterns {
            matched_queues.extend(self.queues_w_conn(&mut redis, pattern).await?);
        }
        matched_queues.sort();
        matched_queues.dedup();

        self.build_queue_stats(&mut redis, &matched_queues, true, true)
            .await
    }

    pub async fn stats_queues(&self) -> Result<Vec<QueueStats>, OxanaError> {
        let mut redis = self.connection().await?;
        let queues = self.queues_w_conn(&mut redis, "*").await?;
        self.build_queue_stats(&mut redis, &queues, false, true)
            .await
    }

    pub async fn stats(&self, dead_process_threshold: Duration) -> Result<Stats, OxanaError> {
        self.stats_with_rates(dead_process_threshold, true).await
    }

    pub async fn dashboard_stats(
        &self,
        dead_process_threshold: Duration,
    ) -> Result<Stats, OxanaError> {
        self.stats_with_rates(dead_process_threshold, false).await
    }

    async fn stats_with_rates(
        &self,
        dead_process_threshold: Duration,
        include_rates: bool,
    ) -> Result<Stats, OxanaError> {
        let mut redis = self.connection().await?;

        let queues = self.queues_w_conn(&mut redis, "*").await?;
        let values = self
            .build_queue_stats(&mut redis, &queues, false, include_rates)
            .await?;

        let mut processed_count_total = 0;
        let mut enqueued_count_total = 0;
        let mut failed_count_total = 0;
        let mut latency_s_max: f64 = 0.0;

        for value in &values {
            if value.latency_s > latency_s_max {
                latency_s_max = value.latency_s;
            }
            for dq in &value.queues {
                if dq.latency_s > latency_s_max {
                    latency_s_max = dq.latency_s;
                }
            }
            processed_count_total += value.processed;
            enqueued_count_total += value.enqueued;
            failed_count_total += value.failed;
        }

        let processes = self
            .processes_w_conn(&mut redis, dead_process_threshold)
            .await?;
        let mut processing = vec![];
        for chunk in processes.chunks(STATS_READ_BATCH_SIZE) {
            let mut pipe = redis::pipe();
            for process in chunk {
                pipe.lrange(self.processing_queue(&process.id()), 0, -1);
            }
            let lists: Vec<Vec<String>> = pipe.query_async(&mut redis).await?;
            let entries: Vec<_> = chunk
                .iter()
                .zip(lists)
                .flat_map(|(process, ids)| ids.into_iter().map(move |id| (process.id(), id)))
                .collect();
            for entries in entries.chunks(STATS_READ_BATCH_SIZE) {
                let ids: Vec<_> = entries.iter().map(|(_, id)| id.as_str()).collect();
                let envelopes = self.jobs_w_conn(&mut redis, &ids).await?;
                for ((process_id, _), envelope) in entries.iter().zip(envelopes) {
                    if let Some(job_envelope) = envelope {
                        processing.push(StatsProcessing {
                            process_id: process_id.clone(),
                            job_envelope,
                        });
                    }
                }
            }
        }
        let (jobs, dead, scheduled, retries): (usize, usize, usize, usize) = redis::pipe()
            .hlen(&self.keys.jobs)
            .llen(&self.keys.dead)
            .zcard(&self.keys.schedule)
            .zcard(&self.keys.retry)
            .query_async(&mut redis)
            .await?;

        Ok(Stats {
            global: StatsGlobal {
                jobs,
                enqueued: enqueued_count_total,
                processed: processed_count_total,
                failed: failed_count_total,
                expired: values.iter().map(|queue| queue.expired).sum(),
                dead,
                scheduled,
                retries,
                latency_s_max,
            },
            processing,
            processes,
            queues: values,
        })
    }

    async fn build_queue_stats(
        &self,
        redis: &mut deadpool_redis::Connection,
        queues: &[String],
        filter: bool,
        include_rates: bool,
    ) -> Result<Vec<QueueStats>, OxanaError> {
        let now = chrono::Utc::now().timestamp();
        let rate_minutes = if include_rates {
            metric_minutes(now, JobMetricsQuery::new(QUEUE_RATE_WINDOW_MINUTES))
        } else {
            Vec::new()
        };
        let inputs = self.queue_stats_inputs(redis, &rate_minutes).await?;

        let (mut values, enqueued_snapshots) =
            aggregate_queue_stats(queues, inputs.stats, filter, now);

        let keys: Vec<String> = values
            .iter()
            .flat_map(|value| {
                if value.queues.is_empty() {
                    vec![value.key.clone()]
                } else {
                    value
                        .queues
                        .iter()
                        .map(|queue| format!("{}#{}", value.key, queue.suffix))
                        .collect()
                }
            })
            .collect();
        let live = self
            .queue_lengths_and_latencies(redis, &keys, &enqueued_snapshots)
            .await?;

        for value in values.iter_mut() {
            if value.queues.is_empty() {
                (value.enqueued, value.latency_s) = *live
                    .get(&value.key)
                    .expect("every queue has a batched result");
                if include_rates {
                    value.rate = queue_rate_stats(
                        &value.key,
                        value.enqueued,
                        &inputs.starting_lengths,
                        &inputs.queue_counter_totals,
                    );
                }
            } else {
                for dynamic_queue in value.queues.iter_mut() {
                    let dynamic_queue_key = format!("{}#{}", value.key, dynamic_queue.suffix);
                    let (enqueued, latency_s) = *live
                        .get(&dynamic_queue_key)
                        .expect("every dynamic queue has a batched result");

                    dynamic_queue.enqueued = enqueued;
                    dynamic_queue.latency_s = latency_s;
                    if include_rates {
                        dynamic_queue.rate = queue_rate_stats(
                            &dynamic_queue_key,
                            dynamic_queue.enqueued,
                            &inputs.starting_lengths,
                            &inputs.queue_counter_totals,
                        );
                    }

                    if value.latency_s < latency_s {
                        value.latency_s = latency_s;
                    }
                    value.enqueued += enqueued;
                }
                if include_rates {
                    value.rate = QueueRateStats::aggregate(
                        QUEUE_RATE_WINDOW_MINUTES,
                        value.enqueued,
                        value.queues.iter().map(|queue| queue.rate),
                    );
                }
            }

            value.queues.sort_by(|a, b| a.suffix.cmp(&b.suffix));
        }

        values.sort_by(|a, b| a.key.cmp(&b.key));

        Ok(values)
    }

    async fn queue_lengths_and_latencies(
        &self,
        redis: &mut deadpool_redis::Connection,
        keys: &[String],
        snapshots: &HashMap<String, usize>,
    ) -> Result<HashMap<String, (usize, f64)>, OxanaError> {
        let mut live = HashMap::new();
        for keys in keys.chunks(STATS_READ_BATCH_SIZE) {
            let mut pipe = redis::pipe();
            for key in keys {
                pipe.lindex(self.namespace_queue(key), -1);
            }
            let heads: Vec<Option<String>> = pipe.query_async(redis).await?;
            let missing_lengths: Vec<_> = keys
                .iter()
                .filter(|key| !snapshots.contains_key(*key))
                .collect();
            let lengths: Vec<usize> = if missing_lengths.is_empty() {
                Vec::new()
            } else {
                let mut pipe = redis::pipe();
                for key in &missing_lengths {
                    pipe.llen(self.namespace_queue(key));
                }
                pipe.query_async(redis).await?
            };
            let mut lengths = lengths.into_iter();
            let ids: Vec<_> = heads.iter().filter_map(|head| head.as_deref()).collect();
            let mut envelopes = self.jobs_w_conn(redis, &ids).await?.into_iter();
            for (key, head) in keys.iter().zip(heads) {
                let latency = if head.is_some() {
                    envelopes.next().flatten().map_or(0.0, |envelope| {
                        (chrono::Utc::now().timestamp_micros()
                            - envelope.meta.effective_scheduled_at_micros())
                            as f64
                            / 1_000_000.0
                    })
                } else {
                    0.0
                };
                let count = snapshots.get(key).copied().unwrap_or_else(|| {
                    lengths.next().expect("uncached queue lengths were fetched")
                });
                live.insert(key.clone(), (count, latency));
            }
        }
        Ok(live)
    }

    async fn queue_stats_inputs(
        &self,
        redis: &mut deadpool_redis::Connection,
        rate_minutes: &[i64],
    ) -> Result<QueueStatsInputs, OxanaError> {
        let mut stats_redis;
        let redis = if let Some(pool) = &self.stats_pool {
            stats_redis = Self::connection_from_pool(pool).await?;
            &mut stats_redis
        } else {
            redis
        };

        let mut pipe = redis::pipe();
        pipe.hgetall(&self.keys.stats);
        if let Some(start) = rate_minutes.first() {
            // Growth needs only the initial length. Throughput uses every minute.
            pipe.hgetall(self.metrics_queue_length_key(*start));
            for minute in rate_minutes {
                pipe.hgetall(self.metrics_queue_counter_key(*minute));
            }
        }
        let hashes: Vec<HashMap<String, i64>> = pipe.query_async(redis).await?;
        let mut hashes = hashes.into_iter();
        Ok(QueueStatsInputs {
            stats: hashes.next().expect("stats are always requested"),
            starting_lengths: hashes.next().unwrap_or_default(),
            queue_counter_totals: aggregate_queue_counter_hashes(hashes),
        })
    }

    pub(crate) async fn flush_result_stats(
        &self,
        stats: &HashMap<String, QueueResultStats>,
    ) -> Result<(), OxanaError> {
        if stats.is_empty() {
            return Ok(());
        }

        let mut redis = self.stats_connection().await?;
        let mut pipe = redis::pipe();
        let mut has_commands = false;

        for (queue, queue_stats) in stats {
            for (stat_name, value) in [
                ("processed", queue_stats.processed),
                ("succeeded", queue_stats.succeeded),
                ("panicked", queue_stats.panicked),
                ("failed", queue_stats.failed),
                ("expired", queue_stats.expired),
            ] {
                if value > 0 {
                    pipe.hincr(&self.keys.stats, format!("{queue}:{stat_name}"), value);
                    has_commands = true;
                }
            }
        }

        if has_commands {
            let _: () = pipe.query_async(&mut redis).await?;
        }

        Ok(())
    }

    pub(crate) async fn refresh_queue_length_stats(
        &self,
        queues: &[String],
    ) -> Result<HashMap<String, i64>, OxanaError> {
        if queues.is_empty() {
            return Ok(HashMap::new());
        }

        let mut redis = self.connection().await?;
        let mut queues = queues.to_vec();
        queues.sort();
        queues.dedup();
        let mut lengths = HashMap::with_capacity(queues.len());

        for queue in &queues {
            let count: i64 = (*redis).llen(self.namespace_queue(queue)).await?;
            lengths.insert(queue.clone(), count);
        }

        let refreshed_at = chrono::Utc::now().timestamp();

        if self.stats_pool.is_some() {
            let mut stats_redis = self.stats_connection().await?;
            self.write_queue_length_stats(&mut stats_redis, &lengths, refreshed_at)
                .await?;
        } else {
            self.write_queue_length_stats(&mut redis, &lengths, refreshed_at)
                .await?;
        }

        Ok(lengths)
    }

    async fn write_queue_length_stats(
        &self,
        redis: &mut deadpool_redis::Connection,
        lengths: &HashMap<String, i64>,
        refreshed_at: i64,
    ) -> Result<(), OxanaError> {
        let queue_length_key = self.metrics_queue_length_key(refreshed_at.div_euclid(60));
        let mut pipe = redis::pipe();

        for (queue, count) in lengths {
            pipe.hset(&self.keys.stats, format!("{queue}:enqueued"), *count)
                .hset(
                    &self.keys.stats,
                    format!("{queue}:enqueued_at"),
                    refreshed_at,
                )
                .hset(&queue_length_key, queue, *count);
        }
        pipe.expire(queue_length_key, METRICS_RETENTION_SECS);

        let _: () = pipe.query_async(redis).await?;

        Ok(())
    }

    pub async fn flush_job_metrics(&self, buffer: &JobMetricsBuffer) -> Result<(), OxanaError> {
        if buffer.is_empty() {
            return Ok(());
        }

        let mut redis = self.stats_connection().await?;
        let mut pipe = redis::pipe();

        for (minute, identity, metrics) in buffer.records() {
            let counter_key = self.metrics_counter_key(minute);
            for (metric, value) in metrics.increments() {
                if value > 0 {
                    pipe.hincr(
                        &counter_key,
                        identity.metric_field(metric),
                        redis_metric_increment(value),
                    );
                }
            }
            pipe.expire(&counter_key, METRICS_RETENTION_SECS);

            let histogram_args = histogram_bitfield_increment_args(&metrics.histogram);
            if histogram_args.len() > 2 {
                let histogram_key = self.metrics_histogram_key(identity, minute);
                let mut cmd = redis::cmd("BITFIELD");
                cmd.arg(&histogram_key);
                for arg in histogram_args {
                    cmd.arg(arg);
                }
                pipe.add_command(cmd).ignore();
                pipe.expire(histogram_key, METRICS_RETENTION_SECS);
            }
        }

        for (minute, queue, metrics) in buffer.queue_records() {
            let counter_key = self.metrics_queue_counter_key(minute);

            for (metric, value) in metrics.increments() {
                if value > 0 {
                    pipe.hincr(
                        &counter_key,
                        queue_metric_field(queue, metric),
                        redis_metric_increment(value),
                    );
                }
            }
            pipe.expire(&counter_key, METRICS_RETENTION_SECS);
        }

        let _: () = pipe.query_async(&mut redis).await?;

        Ok(())
    }

    pub async fn job_metrics(
        &self,
        query: JobMetricsQuery,
    ) -> Result<JobMetricsSnapshot, OxanaError> {
        let mut redis = self.stats_connection().await?;
        let minutes = metric_minutes(chrono::Utc::now().timestamp(), query);
        let mut pipe = redis::pipe();
        for minute in &minutes {
            pipe.hgetall(self.metrics_counter_key(*minute));
        }
        let hashes = pipe.query_async(&mut redis).await?;
        let aggregation = aggregate_counter_hashes(&minutes, hashes);
        let starts_at = minutes.first().copied().unwrap_or_default() * 60;
        let ends_at = minutes.last().copied().unwrap_or_default() * 60;

        Ok(JobMetricsSnapshot {
            starts_at,
            ends_at,
            minutes: minutes.len(),
            totals: aggregation.totals,
            series: aggregation.series,
            workers: aggregation.workers,
        })
    }

    pub async fn job_metrics_for(
        &self,
        identity: &MetricIdentity,
        query: JobMetricsQuery,
    ) -> Result<JobMetricsDetail, OxanaError> {
        let mut redis = self.stats_connection().await?;
        let minutes = metric_minutes(chrono::Utc::now().timestamp(), query);
        let fields = JOB_METRIC_KEYS.map(|metric| identity.metric_field(metric));
        let mut pipe = redis::pipe();
        for minute in &minutes {
            pipe.hmget(self.metrics_counter_key(*minute), &fields);
        }
        let rows = pipe.query_async(&mut redis).await?;
        let (totals, series) = aggregate_worker_counters(&minutes, rows);
        let histogram = self
            .metrics_histogram_counts_for(&mut redis, &minutes, identity)
            .await?;
        let starts_at = minutes.first().copied().unwrap_or_default() * 60;
        let ends_at = minutes.last().copied().unwrap_or_default() * 60;

        Ok(JobMetricsDetail {
            identity: identity.clone(),
            starts_at,
            ends_at,
            minutes: minutes.len(),
            totals,
            series,
            histogram: histogram_buckets_from_counts(&histogram),
        })
    }

    pub async fn queue_length_metrics(
        &self,
        query: JobMetricsQuery,
    ) -> Result<QueueLengthMetricsSnapshot, OxanaError> {
        let mut redis = self.stats_connection().await?;
        let minutes = metric_minutes(chrono::Utc::now().timestamp(), query);
        let mut pipe = redis::pipe();
        for minute in &minutes {
            pipe.hgetall(self.metrics_queue_length_key(*minute));
        }
        let hashes = pipe.query_async(&mut redis).await?;
        let starts_at = minutes.first().copied().unwrap_or_default() * 60;
        let ends_at = minutes.last().copied().unwrap_or_default() * 60;

        Ok(QueueLengthMetricsSnapshot {
            starts_at,
            ends_at,
            minutes: minutes.len(),
            queues: queue_length_series_from_hashes(&minutes, hashes),
        })
    }

    async fn poll_redis<T, F, Fut>(
        &self,
        cancel_token: CancellationToken,
        poll_interval: Duration,
        failure_tolerance: u32,
        mut operation: F,
    ) -> Result<(), OxanaError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, OxanaError>>,
    {
        loop {
            tokio::select! {
                _ = cancel_token.cancelled() => return Ok(()),
                _ = tokio::time::sleep(poll_interval) => {
                    self.track_redis_result(operation().await, failure_tolerance)?;
                }
            }
        }
    }

    pub async fn retry_loop(
        &self,
        cancel_token: CancellationToken,
        poll_interval: Duration,
        failure_tolerance: u32,
    ) -> Result<(), OxanaError> {
        tracing::info!("Starting retry loop");

        self.poll_redis(cancel_token, poll_interval, failure_tolerance, || {
            self.enqueue_scheduled(&self.keys.retry)
        })
        .await
    }

    pub async fn schedule_loop(
        &self,
        cancel_token: CancellationToken,
        poll_interval: Duration,
        failure_tolerance: u32,
    ) -> Result<(), OxanaError> {
        tracing::info!("Starting schedule loop");

        self.poll_redis(cancel_token, poll_interval, failure_tolerance, || {
            self.enqueue_scheduled(&self.keys.schedule)
        })
        .await
    }

    pub async fn cleanup_loop(
        &self,
        cancel_token: CancellationToken,
        failure_tolerance: u32,
    ) -> Result<(), OxanaError> {
        tracing::info!("Starting cleanup loop");

        self.poll_redis(
            cancel_token,
            Duration::from_secs(600),
            failure_tolerance,
            || self.cleanup(),
        )
        .await
    }

    pub async fn ping_loop(
        &self,
        cancel_token: CancellationToken,
        heartbeat_interval: Duration,
        failure_tolerance: u32,
    ) -> Result<(), OxanaError> {
        self.poll_redis(cancel_token, heartbeat_interval, failure_tolerance, || {
            self.ping()
        })
        .await
    }

    pub async fn ping(&self) -> Result<(), OxanaError> {
        let mut redis = self.connection().await?;
        let process = self.current_process();
        let mut pipe = redis::pipe();
        pipe.zadd(
            &self.keys.processes,
            process.id(),
            unix_timestamp_secs_f64(),
        )
        .ignore()
        .hset(
            &self.keys.processes_data,
            process.id(),
            serde_json::to_string(&process)?,
        )
        .ignore();
        // Snapshot live jobs without holding the registry lock across Redis I/O.
        let mut running = Vec::new();
        self.cancellations.lock().unwrap().retain(|job| {
            let Some(job) = job.upgrade() else {
                return false;
            };
            running.push(job);
            true
        });
        if running.is_empty() {
            let _: () = pipe.query_async(&mut redis).await?;
        } else {
            let ids: Vec<_> = running.iter().map(|job| &job.id).collect();
            let (requests,): (Vec<Option<i64>>,) = pipe
                .hmget(&self.keys.cancellations, ids)
                .query_async(&mut redis)
                .await?;
            for (job, request) in running.into_iter().zip(requests) {
                if request == Some(job.created_at) {
                    job.token().cancel();
                }
            }
        }
        Ok(())
    }

    pub async fn cleanup(&self) -> Result<usize, OxanaError> {
        let mut redis = self.connection().await?;

        static EXPIRE: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| redis::Script::new(include_str!("expire_job.lua")));
        let cutoff = chrono::Utc::now().timestamp() - JOB_EXPIRE_TIME;
        let mut expired: HashMap<String, HashMap<JobId, String>> = HashMap::new();
        let mut cursor = 0;
        loop {
            let (next, items): (u64, Vec<(JobId, String)>) = redis::cmd("HSCAN")
                .arg(&self.keys.jobs)
                .arg(cursor)
                .query_async(&mut redis)
                .await?;
            for (id, raw) in items {
                let queue = match serde_json::from_str::<JobEnvelope>(&raw) {
                    Ok(job) => {
                        if job.meta.created_at.max(job.meta.scheduled_at) / 1_000_000 >= cutoff {
                            continue;
                        }
                        self.namespace_queue(&job.queue)
                    }
                    Err(_) => String::new(),
                };
                expired.entry(queue).or_default().insert(id, raw);
            }
            cursor = next;
            if cursor == 0 {
                break;
            }
        }

        let mut count = 0;
        let mut unqueued = Vec::new();
        for (queue, jobs) in expired {
            let (removed, missing): (usize, Vec<JobId>) = EXPIRE
                .key(&self.keys.jobs)
                .key(&self.keys.retry)
                .key(&self.keys.schedule)
                .key(&queue)
                .arg(&jobs)
                .invoke_async(&mut *redis)
                .await?;
            count += removed;
            for id in missing {
                let mut expire = EXPIRE.key(&self.keys.jobs);
                expire
                    .key(&self.keys.retry)
                    .key(&self.keys.schedule)
                    .key(&queue)
                    .arg(&id)
                    .arg(jobs.get(&id).expect("expiry only returns submitted IDs"));
                unqueued.push(expire);
            }
        }

        // Scan only after observing absence from ready. A worker can claim
        // and unregister during cleanup, leaving its list for recovery.
        if !unqueued.is_empty() {
            let epoch: Option<u64> = redis.get(&self.keys.recovery_epoch).await?;
            let pattern = scan_prefix(&format!("{}:", self.keys.processing_queue_prefix));
            let lists = self.scan_keys_w_conn(&mut redis, &pattern).await?;
            for mut expire in unqueued {
                let Some(removed) = expire
                    .key(&self.keys.recovery_epoch)
                    .key(&lists)
                    .arg(epoch.unwrap_or_default())
                    .invoke_async::<Option<usize>>(&mut *redis)
                    .await?
                else {
                    break;
                };
                count += removed;
            }
        }
        // Older workers can finish a job without removing its cancellation.
        static PRUNE: std::sync::LazyLock<redis::Script> = std::sync::LazyLock::new(|| {
            redis::Script::new(
                r"
                for _, id in ipairs(redis.call('hkeys', KEYS[2])) do
                    if redis.call('hexists', KEYS[1], id) == 0 then
                        redis.call('hdel', KEYS[2], id)
                    end
                end
                ",
            )
        });
        let _: () = PRUNE
            .key(&self.keys.jobs)
            .key(&self.keys.cancellations)
            .invoke_async(&mut *redis)
            .await?;
        Ok(count)
    }

    pub async fn processes(
        &self,
        dead_process_threshold: Duration,
    ) -> Result<Vec<Process>, OxanaError> {
        let mut redis = self.connection().await?;
        self.processes_w_conn(&mut redis, dead_process_threshold)
            .await
    }

    async fn processes_w_conn(
        &self,
        redis: &mut deadpool_redis::Connection,
        dead_process_threshold: Duration,
    ) -> Result<Vec<Process>, OxanaError> {
        let process_ids: Vec<String> = redis
            .zrangebyscore(
                &self.keys.processes,
                unix_timestamp_secs_f64() - dead_process_threshold.as_secs_f64(),
                unix_timestamp_secs_f64(),
            )
            .await?;
        let mut processes = Vec::new();
        for ids in process_ids.chunks(STATS_READ_BATCH_SIZE) {
            let records: Vec<Option<String>> = redis::cmd("HMGET")
                .arg(&self.keys.processes_data)
                .arg(ids)
                .query_async(redis)
                .await?;
            for record in records.into_iter().flatten() {
                processes.push(serde_json::from_str(&record)?);
            }
        }
        Ok(processes)
    }

    pub async fn resurrect_loop(
        &self,
        cancel_token: CancellationToken,
        scan_interval: Duration,
        dead_process_threshold: Duration,
        failure_tolerance: u32,
    ) -> Result<(), OxanaError> {
        tracing::info!("Starting resurrect loop");

        self.poll_redis(cancel_token, scan_interval, failure_tolerance, || {
            self.resurrect(dead_process_threshold)
        })
        .await
    }

    /// Pings until a ping lands, routing each failure through the failure
    /// tolerance so a transient Redis error at startup does not abort the whole
    /// runtime. Returns `false` when cancelled first.
    pub async fn register(
        &self,
        cancel_token: &CancellationToken,
        retry_interval: Duration,
        failure_tolerance: u32,
    ) -> Result<bool, OxanaError> {
        loop {
            if cancel_token.is_cancelled() {
                return Ok(false);
            }
            if self
                .track_redis_result(self.ping().await, failure_tolerance)?
                .is_some()
            {
                return Ok(true);
            }
            tokio::select! {
                () = tokio::time::sleep(retry_interval) => {}
                () = cancel_token.cancelled() => return Ok(false),
            }
        }
    }

    async fn unique_cron_exists(&self, job: &JobEnvelope) -> Result<bool, OxanaError> {
        if job.meta.alias_ids.is_empty() {
            return Ok(self.get_job(&job.id).await?.is_some());
        }
        let mut redis = self.connection().await?;
        let mut pipe = redis::pipe();
        for id in job.conflict_ids() {
            pipe.hexists(&self.keys.jobs, id);
        }
        let exists: Vec<bool> = pipe.query_async(&mut redis).await?;
        Ok(exists.into_iter().any(|present| present))
    }

    async fn enqueue_cron(&self, job: &JobEnvelope, occurrence: i64) -> Result<(), OxanaError> {
        static ENQUEUE_CRON: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| redis::Script::new(include_str!("enqueue_cron.lua")));
        static ENQUEUE_CRON_ALIASES: std::sync::LazyLock<redis::Script> =
            std::sync::LazyLock::new(|| {
                redis::Script::new(concat!(
                    "for i = 5, #ARGV do\n",
                    "    if redis.call('hexists', KEYS[1], ARGV[i]) == 1 then return nil end\n",
                    "end\n",
                    include_str!("enqueue_cron.lua")
                ))
            });
        let script = if job.meta.alias_ids.is_empty() {
            &ENQUEUE_CRON
        } else {
            &ENQUEUE_CRON_ALIASES
        };
        let mut redis = self.connection().await?;
        let now = chrono::Utc::now().timestamp_micros();
        let scheduled = job.meta.scheduled_at > now;
        let destination = if scheduled {
            self.keys.schedule.clone()
        } else {
            self.namespace_queue(&job.queue)
        };
        // Use the original occurrence, even when a late factory clamps scheduled_at
        // to now or a unique job uses the same ID for every occurrence.
        let marker = format!("{}:cron:{}:{occurrence}", self.keys.namespace, job.job.name);
        let until_due = u64::try_from(occurrence - now).unwrap_or_default();
        let ttl_secs = until_due.div_ceil(1_000_000) + 3600;
        let _: () = script
            .key(&self.keys.jobs)
            .key(destination)
            .key(marker)
            .arg(&job.id)
            .arg(serde_json::to_string(job)?)
            .arg(if scheduled { job.meta.scheduled_at } else { 0 })
            .arg(ttl_secs)
            .arg(&job.meta.alias_ids)
            .invoke_async(&mut *redis)
            .await?;
        Ok(())
    }

    pub async fn cron_job_loop(
        &self,
        cancel_token: CancellationToken,
        settings: crate::config::RuntimeSettings,
        cron_job: CronJob,
        name: &str,
    ) -> Result<(), OxanaError> {
        // Clamp instead of panicking: out-of-range offsets overflow both
        // chrono::Duration and the DateTime addition.
        let initial_offset = chrono::Duration::from_std(settings.cron_initial_offset)
            .unwrap_or(chrono::Duration::MAX);
        let start = chrono::Utc::now()
            .checked_add_signed(initial_offset)
            .unwrap_or(chrono::DateTime::<chrono::Utc>::MAX_UTC);
        let iterator = cron_job.schedule.after(&start);
        let wait_for_tick =
            || cancel_token.run_until_cancelled(tokio::time::sleep(settings.cron_tick_interval));

        let mut previous: Option<chrono::DateTime<chrono::Utc>> = None;

        for next in iterator {
            loop {
                if cancel_token.is_cancelled() {
                    return Ok(());
                }

                let now = chrono::Utc::now();
                let lookahead = chrono::Duration::from_std(settings.cron_lookahead)
                    .unwrap_or(chrono::Duration::MAX);
                let max_schedule_time = now
                    .checked_add_signed(lookahead)
                    .unwrap_or(chrono::DateTime::<chrono::Utc>::MAX_UTC);

                if next > max_schedule_time {
                    wait_for_tick().await;
                    continue;
                }

                if let Some(previous) = previous
                    && previous > now
                {
                    wait_for_tick().await;
                    continue;
                }

                break;
            }

            let scheduled_at = next.timestamp_micros();
            let (envelope, declared_unique) = match cron_job.envelope(name, scheduled_at) {
                Err(OxanaError::InvalidDeadline) => {
                    tracing::warn!(
                        job = name,
                        scheduled_at,
                        "Skipping cron occurrence outside its deadline"
                    );
                    previous = Some(next);
                    continue;
                }
                result => result?,
            };

            let should_enqueue = if declared_unique {
                let mut observed_existing_job = false;
                loop {
                    if cancel_token.is_cancelled() {
                        return Ok(());
                    }
                    let action = match self.track_redis_result(
                        self.unique_cron_exists(&envelope).await,
                        settings.redis_failure_tolerance,
                    )? {
                        Some(existing_job) => {
                            let action = unique_cron_action(
                                existing_job,
                                observed_existing_job,
                                scheduled_at,
                                chrono::Utc::now().timestamp_micros(),
                            );
                            observed_existing_job |= existing_job;
                            action
                        }
                        None => UniqueCronAction::Wait,
                    };
                    match action {
                        UniqueCronAction::Skip => {
                            tracing::warn!(
                                "Unique cron job {} is still active at its next occurrence, skipping",
                                envelope.id
                            );
                            break false;
                        }
                        UniqueCronAction::Wait => {
                            wait_for_tick().await;
                        }
                        UniqueCronAction::Enqueue => break true,
                    }
                }
            } else {
                true
            };

            if should_enqueue {
                loop {
                    if cancel_token.is_cancelled() {
                        return Ok(());
                    }
                    match self.track_redis_result(
                        self.enqueue_cron(&envelope, scheduled_at).await,
                        settings.redis_failure_tolerance,
                    )? {
                        Some(_) => break,
                        None => {
                            wait_for_tick().await;
                        }
                    }
                }
            }

            previous = Some(next);
        }

        Ok(())
    }

    pub async fn resurrect(&self, dead_process_threshold: Duration) -> Result<(), OxanaError> {
        let mut redis = self.connection().await?;
        let cutoff = unix_timestamp_secs_f64() - dead_process_threshold.as_secs_f64();
        for process_id in self
            .dead_process_ids(&mut redis, dead_process_threshold)
            .await?
        {
            tracing::info!("Dead process detected: {}", process_id);

            let processing_queue = self.processing_queue(&process_id);
            let mut resurrected_count = 0;
            // Snapshot IDs once: positional cursors skip work when another
            // recovery pass shrinks the list. Payloads are still read one at a
            // time, and the script checks ownership before moving each claim.
            let job_ids: Vec<JobId> = redis.lrange(&processing_queue, 0, -1).await?;

            for id in job_ids {
                let (payload, envelope) = match self.transition_snapshot(&mut redis, &id).await {
                    Ok(snapshot) => snapshot,
                    Err(OxanaError::JsonError(error)) => {
                        tracing::warn!(job_id = id, %error, "Skipping malformed recovery payload");
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                let queue = envelope
                    .as_ref()
                    .map_or("", |envelope| envelope.queue.as_str());
                let should_resurrect = envelope
                    .as_ref()
                    .is_some_and(|envelope| envelope.meta.resurrect);
                static RESURRECT: std::sync::LazyLock<redis::Script> =
                    std::sync::LazyLock::new(|| {
                        redis::Script::new(include_str!("resurrect_claim.lua"))
                    });
                let moved: usize = RESURRECT
                    .key(&self.keys.jobs)
                    .key(&processing_queue)
                    .key(self.namespace_queue(queue))
                    .key(&self.keys.processes)
                    .key(&self.keys.recovery_epoch)
                    .key(&self.keys.cancellations)
                    .arg(&id)
                    .arg(payload.unwrap_or_default())
                    .arg(usize::from(should_resurrect))
                    .arg(&process_id)
                    .arg(cutoff)
                    .arg(envelope.as_ref().map_or(0, |job| job.meta.created_at))
                    .invoke_async(&mut *redis)
                    .await?;
                resurrected_count += moved;
                if moved > 0 {
                    match envelope {
                        Some(envelope) => tracing::info!(
                            job_id = id,
                            queue = envelope.queue,
                            job = envelope.job.name,
                            resurrect_enabled = should_resurrect,
                            "Recovered interrupted job"
                        ),
                        None => {
                            tracing::warn!(job_id = id, "Job payload not found during recovery");
                        }
                    }
                }
            }

            // The registration and empty-list checks must hold at removal too.
            static UNREGISTER: std::sync::LazyLock<redis::Script> =
                std::sync::LazyLock::new(|| {
                    redis::Script::new(
                        r"
                    local heartbeat = redis.call('zscore', KEYS[1], ARGV[1])
                    if heartbeat and tonumber(heartbeat) >= tonumber(ARGV[2]) then return end
                    if redis.call('llen', KEYS[3]) == 0 then
                        redis.call('zrem', KEYS[1], ARGV[1])
                        redis.call('hdel', KEYS[2], ARGV[1])
                    end
                ",
                    )
                });
            let _: () = UNREGISTER
                .key(&self.keys.processes)
                .key(&self.keys.processes_data)
                .key(&processing_queue)
                .arg(&process_id)
                .arg(cutoff)
                .invoke_async(&mut *redis)
                .await?;

            if resurrected_count > 0 {
                tracing::info!(
                    "Resurrected process: {} ({} jobs)",
                    process_id,
                    resurrected_count
                );
            }
        }

        Ok(())
    }

    pub async fn self_cleanup(&self) -> Result<(), OxanaError> {
        let mut redis = self.connection().await?;
        let process = self.current_process();
        let _: () = redis::pipe()
            .zrem(&self.keys.processes, process.id())
            .hdel(&self.keys.processes_data, process.id())
            .query_async(&mut redis)
            .await?;

        Ok(())
    }

    fn processing_queue(&self, process_id: &str) -> String {
        format!("{}:{}", self.keys.processing_queue_prefix, process_id)
    }

    fn current_processing_queue(&self) -> String {
        self.processing_queue(&self.current_process().id())
    }

    #[cfg(test)]
    async fn currently_processing_job_ids(&self) -> Result<Vec<String>, OxanaError> {
        let mut redis = self.connection().await?;
        let job_id: Option<String> = (*redis).lindex(self.current_processing_queue(), 0).await?;
        Ok(job_id.into_iter().collect())
    }

    fn current_process(&self) -> Process {
        let hostname = gethostname::gethostname().to_string_lossy().to_string();
        let pid = std::process::id();
        Process {
            hostname,
            pid,
            instance_id: self.instance_id.clone(),
            heartbeat_at: chrono::Utc::now().timestamp(),
            started_at: self.started_at,
        }
    }

    fn namespace_queue(&self, queue: &str) -> String {
        if queue.starts_with(self.keys.namespace.as_str()) {
            queue.to_string()
        } else {
            format!("{}:{}", self.keys.queue_prefix, queue)
        }
    }

    fn metrics_counter_key(&self, minute: i64) -> String {
        format!("{}:j:{minute}", self.keys.metrics_prefix)
    }

    fn metrics_queue_length_key(&self, minute: i64) -> String {
        format!("{}:q:{minute}", self.keys.metrics_prefix)
    }

    fn metrics_queue_counter_key(&self, minute: i64) -> String {
        format!("{}:qc:{minute}", self.keys.metrics_prefix)
    }

    fn metrics_histogram_key(&self, identity: &MetricIdentity, minute: i64) -> String {
        format!(
            "{}:h:{}:{minute}",
            self.keys.metrics_prefix,
            identity.field_key()
        )
    }

    async fn metrics_histogram_counts_for(
        &self,
        redis: &mut deadpool_redis::Connection,
        minutes: &[i64],
        identity: &MetricIdentity,
    ) -> Result<[u64; HISTOGRAM_BUCKET_COUNT], OxanaError> {
        let fetch_args = histogram_bitfield_fetch_args();
        let mut pipe = redis::pipe();
        for minute in minutes {
            pipe.cmd("BITFIELD")
                .arg(self.metrics_histogram_key(identity, *minute))
                .arg(&fetch_args);
        }

        let values: Vec<Vec<Option<u64>>> = pipe.query_async(redis).await?;
        let mut totals = [0_u64; HISTOGRAM_BUCKET_COUNT];

        for bucket_values in values {
            for (total, value) in totals.iter_mut().zip(bucket_values) {
                *total = total.saturating_add(value.unwrap_or_default());
            }
        }

        Ok(totals)
    }

    async fn dead_process_ids(
        &self,
        redis: &mut deadpool_redis::Connection,
        dead_process_threshold: Duration,
    ) -> Result<Vec<String>, OxanaError> {
        let all_processing_queues = self
            .scan_keys_w_conn(
                redis,
                &scan_prefix(&format!("{}:", self.keys.processing_queue_prefix)),
            )
            .await?;

        self.dead_process_ids_in(redis, &all_processing_queues, dead_process_threshold)
            .await
    }

    /// Dead processes among the given processing lists, reading the process set
    /// now, after the scan that produced them.
    ///
    /// The scan grows with the keyspace, so a process set read before it goes
    /// stale while it runs: a process that registers and claims a job meanwhile
    /// holds a processing list that the earlier read cannot account for, and a
    /// process that heartbeats meanwhile still carries its earlier score. Both
    /// would be swept while alive, and their jobs would run a second time,
    /// concurrently. Reading the set afterwards leaves no such window, since a
    /// process registers before it claims (see `launcher::register`).
    async fn dead_process_ids_in(
        &self,
        redis: &mut deadpool_redis::Connection,
        all_processing_queues: &HashSet<String>,
        dead_process_threshold: Duration,
    ) -> Result<Vec<String>, OxanaError> {
        let process_ids: Vec<(String, f64)> = (*redis)
            .zrange_withscores(&self.keys.processes, 0, -1)
            .await?;

        let threshold = unix_timestamp_secs_f64() - dead_process_threshold.as_secs_f64();
        let mut active_process_ids = HashSet::with_capacity(process_ids.len());
        let mut dead_process_ids = Vec::new();

        // A zset member is returned once, and the loop below only reports ids
        // absent from the set, so no id can be reported twice.
        for (process_id, score) in process_ids {
            if score < threshold {
                dead_process_ids.push(process_id.clone());
            }
            active_process_ids.insert(process_id);
        }

        for processing_queue in all_processing_queues {
            let Some(process_id) = processing_queue.rsplit(':').next() else {
                continue;
            };

            if !active_process_ids.contains(process_id) {
                dead_process_ids.push(process_id.to_string());
            }
        }

        Ok(dead_process_ids)
    }
}

pub(crate) fn is_transient_read_error(error: &OxanaError) -> bool {
    let redis_error = match error {
        OxanaError::Redis(source) => source.downcast_ref::<redis::RedisError>(),
        OxanaError::Pool(source) => match source.downcast_ref::<deadpool_redis::PoolError>() {
            Some(deadpool_redis::PoolError::Timeout(_)) => return true,
            Some(deadpool_redis::PoolError::Backend(error)) => Some(error),
            _ => None,
        },
        _ => None,
    };
    let Some(error) = redis_error else {
        return false;
    };
    error.is_io_error()
        || matches!(
            error.kind(),
            redis::ErrorKind::Server(
                redis::ServerErrorKind::BusyLoading
                    | redis::ServerErrorKind::TryAgain
                    | redis::ServerErrorKind::ClusterDown
                    | redis::ServerErrorKind::MasterDown
            )
        )
}

fn redis_metric_increment(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_helper::{random_string, redis_pool};
    use futures::FutureExt;
    use rand::RngExt;
    use serde::Serialize;
    use testresult::TestResult;

    #[derive(Serialize)]
    struct TestJob {}

    impl crate::worker::Job for TestJob {}

    #[tokio::test]
    async fn malformed_retry_or_dead_destination_preserves_payload_and_claim() -> TestResult {
        for terminal in [false, true] {
            let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
            let queue = random_string();
            let job = JobEnvelope::new(queue.clone(), TestJob {})?;
            storage.enqueue(job.clone()).await?;
            assert_eq!(storage.dequeue(&queue).await?, Some(job.id.clone()));
            let mut redis = storage.connection().await?;
            let destination = if terminal {
                &storage.keys.dead
            } else {
                &storage.keys.retry
            };
            let _: () = redis.set(destination, "wrong type").await?;
            let result = if terminal {
                storage.kill(&job, "failed".into()).await
            } else {
                storage
                    .retry_in(&job, Duration::ZERO, "failed".into())
                    .await
                    .map(|_| ())
            };
            assert!(result.is_err());
            assert_eq!(storage.get_job(&job.id).await?.unwrap().meta.retries, 0);
            let claimed: Vec<String> = redis
                .lrange(storage.current_processing_queue(), 0, -1)
                .await?;
            assert_eq!(claimed, vec![job.id]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn claimed_payload_read_retries_pool_saturation() -> TestResult {
        dotenvy::from_filename(".env.test").ok();
        let storage = crate::Storage::builder()
            .namespace(random_string())
            .max_pool_size(1)
            .timeouts(crate::StorageBuilderTimeouts {
                wait: Some(Duration::from_millis(20)),
                ..Default::default()
            })
            .build_from_redis_url(std::env::var("REDIS_URL")?)?
            .internal;
        let queue = random_string();
        let envelope = JobEnvelope::new(queue.clone(), TestJob {})?;
        storage.enqueue(envelope.clone()).await?;
        assert_eq!(storage.dequeue(&queue).await?, Some(envelope.id.clone()));

        let held_connection = storage.connection().await?;
        let job_id = envelope.id.clone();
        let read = storage.get_claimed_job(&job_id);
        tokio::pin!(read);
        assert!(read.as_mut().now_or_never().is_none());
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(read.as_mut().now_or_never().is_none());
        drop(held_connection);
        let actual = tokio::time::timeout(Duration::from_secs(2), read)
            .await??
            .unwrap();
        assert_eq!(actual.id, envelope.id);
        assert_eq!(actual.meta.retries, 0);
        let mut redis = storage.connection().await?;
        let claimed: Vec<String> = redis
            .lrange(storage.current_processing_queue(), 0, -1)
            .await?;
        assert_eq!(claimed, vec![envelope.id]);
        Ok(())
    }

    #[tokio::test]
    async fn claimed_payload_read_does_not_retry_corrupt_json() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let job_id = random_string();
        let mut redis = storage.connection().await?;
        let _: () = redis
            .hset(&storage.keys.jobs, &job_id, "invalid json")
            .await?;
        drop(redis);
        let result =
            tokio::time::timeout(Duration::from_secs(1), storage.get_claimed_job(&job_id)).await?;
        assert!(matches!(result, Err(OxanaError::JsonError(_))));
        Ok(())
    }

    /// The dead process threshold the resurrect tests sweep with.
    const DEAD_PROCESS_THRESHOLD: Duration = Duration::from_secs(5);

    /// Backdates the process's last heartbeat past [`DEAD_PROCESS_THRESHOLD`],
    /// so the next sweep sees the process as dead.
    async fn expire_heartbeat(storage: &StorageInternal) -> Result<(), OxanaError> {
        let mut redis = storage.connection().await?;
        let _: () = redis
            .zadd(
                &storage.keys.processes,
                storage.current_process().id(),
                unix_timestamp_secs_f64() - DEAD_PROCESS_THRESHOLD.as_secs_f64() - 1.0,
            )
            .await?;

        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn polling_waits_before_each_operation_and_finishes_in_flight_work() -> TestResult {
        let storage = crate::Storage::from_url("redis://127.0.0.1/0")?.internal;
        let cancel = CancellationToken::new();
        let calls = std::cell::Cell::new(0);
        let poll = storage.poll_redis(cancel.clone(), Duration::from_secs(10), 3, || {
            calls.set(calls.get() + 1);
            async {
                tokio::time::sleep(Duration::from_secs(4)).await;
                Ok(())
            }
        });
        tokio::pin!(poll);

        assert!(poll.as_mut().now_or_never().is_none());
        tokio::time::advance(Duration::from_secs(9)).await;
        assert!(poll.as_mut().now_or_never().is_none());
        assert_eq!(calls.get(), 0);

        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(poll.as_mut().now_or_never().is_none());
        assert_eq!(calls.get(), 1);
        tokio::time::advance(Duration::from_secs(4)).await;
        assert!(poll.as_mut().now_or_never().is_none());
        tokio::time::advance(Duration::from_secs(9)).await;
        assert!(poll.as_mut().now_or_never().is_none());
        assert_eq!(calls.get(), 1);

        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(poll.as_mut().now_or_never().is_none());
        assert_eq!(calls.get(), 2);
        cancel.cancel();
        assert!(poll.as_mut().now_or_never().is_none());
        tokio::time::advance(Duration::from_secs(4)).await;
        poll.await?;
        assert_eq!(calls.get(), 2);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn polling_cancels_while_waiting_without_starting_an_operation() -> TestResult {
        let storage = crate::Storage::from_url("redis://127.0.0.1/0")?.internal;
        let cancel = CancellationToken::new();
        let calls = std::cell::Cell::new(0);
        let poll = storage.poll_redis(cancel.clone(), Duration::from_secs(10), 3, || {
            calls.set(calls.get() + 1);
            std::future::ready(Ok(()))
        });
        tokio::pin!(poll);

        assert!(poll.as_mut().now_or_never().is_none());
        cancel.cancel();
        poll.await?;
        assert_eq!(calls.get(), 0);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn polling_shares_failure_tracking_and_resets_it_after_success() -> TestResult {
        let storage = crate::Storage::from_url("redis://127.0.0.1/0")?.internal;
        let failure = || Err::<(), _>(OxanaError::GenericError("redis failure".to_string()));
        assert!(storage.clone().track_redis_result(failure(), 2)?.is_none());

        let calls = std::cell::Cell::new(0);
        let result = storage
            .poll_redis(CancellationToken::new(), Duration::from_secs(1), 2, || {
                calls.set(calls.get() + 1);
                std::future::ready(failure())
            })
            .await;
        assert!(result.is_err());
        assert_eq!(calls.get(), 1);

        calls.set(0);
        let mut successes = [true, false, true, false, false].into_iter();
        let result = storage
            .poll_redis(CancellationToken::new(), Duration::from_secs(1), 2, || {
                calls.set(calls.get() + 1);
                std::future::ready(
                    if successes.next().expect("loop should stop at threshold") {
                        Ok(())
                    } else {
                        failure()
                    },
                )
            })
            .await;
        assert!(result.is_err());
        assert_eq!(calls.get(), 5);
        Ok(())
    }

    #[tokio::test]
    async fn cron_marker_lasts_an_hour_beyond_a_fractional_wait() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let occurrence = chrono::Utc::now().timestamp_micros() + 30_500_000;
        let (job, _) = JobEnvelope::new_cron(
            random_string(),
            random_string(),
            &TestJob {},
            occurrence,
            true,
        )?;
        storage.enqueue_cron(&job, occurrence).await?;
        let marker = format!("{}:cron:{}:{occurrence}", storage.namespace(), job.job.name);
        let ttl_ms: i64 = storage.connection().await?.pttl(marker).await?;
        let expiry = chrono::Utc::now().timestamp_micros() + ttl_ms * 1000;
        assert!(expiry >= occurrence + 3_600_000_000);
        Ok(())
    }

    #[tokio::test]
    async fn lost_cron_reply_cannot_replay_a_finished_occurrence() -> TestResult {
        use crate::test_helper::redis_proxy::RedisProxy;
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let occurrence = chrono::Utc::now().timestamp_micros() - 2_000_000;
        let (job, _) = JobEnvelope::new_cron(
            queue.clone(),
            random_string(),
            &TestJob {},
            occurrence,
            true,
        )?;
        let proxy = RedisProxy::start(
            vec![
                "EVALSHA".into(),
                redis::Script::new(include_str!("enqueue_cron.lua"))
                    .get_hash()
                    .into(),
            ],
            true,
        )
        .await?;
        let mut other = storage.clone();
        other.pool = proxy.pool.clone();
        assert!(other.enqueue_cron(&job, occurrence).await.is_err());
        assert!(proxy.injected());
        assert_eq!(storage.dequeue(&queue).await?, Some(job.id.clone()));
        storage.finish_with_success(&job).await?;
        storage.enqueue_cron(&job, occurrence).await?;
        assert_eq!(storage.enqueued_count(&queue).await?, 0);
        // A unique job can reuse the same ID on the next occurrence.
        storage.enqueue_cron(&job, occurrence + 1_000_000).await?;
        assert_eq!(storage.enqueued_count(&queue).await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn shutdown_interrupts_long_cron_ticks() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let cancel = CancellationToken::new();
        let mut settings = crate::config::RuntimeSettings::new();
        settings.cron_tick_interval = Duration::from_secs(3600);
        settings.cron_lookahead = Duration::ZERO;
        let cron = CronJob {
            envelope_factory: |_, _, _, _| panic!("unexpected enqueue"),
            schedule: "* * * * * *".parse()?,
            queue_key: random_string(),
            resurrect: true,
        };
        let scheduler = storage.cron_job_loop(cancel.clone(), settings, cron, "test");
        tokio::pin!(scheduler);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), &mut scheduler)
                .await
                .is_err()
        );
        cancel.cancel();
        tokio::time::timeout(Duration::from_secs(1), scheduler).await??;
        Ok(())
    }

    #[test]
    fn unique_cron_skips_an_observed_occurrence_if_it_vanishes_after_due() {
        assert_eq!(
            unique_cron_action(true, false, 2_000, 1_000),
            UniqueCronAction::Wait
        );
        assert_eq!(
            unique_cron_action(true, true, 2_000, 2_000),
            UniqueCronAction::Skip
        );
        assert_eq!(
            unique_cron_action(false, false, 2_000, 1_000),
            UniqueCronAction::Enqueue
        );
        assert_eq!(
            unique_cron_action(false, true, 2_000, 2_000),
            UniqueCronAction::Skip
        );
    }

    fn assert_close(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1e-9,
            "expected {expected}, got {actual}"
        );
    }

    async fn assert_latency_ms_in_measurement_window(
        storage: &StorageInternal,
        queue: &str,
        scheduled_at_micros: i64,
    ) -> Result<f64, OxanaError> {
        let before = chrono::Utc::now().timestamp_micros();
        let latency_ms = storage.latency_ms(queue).await?;
        let after = chrono::Utc::now().timestamp_micros();

        let min_ms = (before - scheduled_at_micros) as f64 / 1_000.0;
        let max_ms = (after - scheduled_at_micros) as f64 / 1_000.0;
        assert!(
            (min_ms..=max_ms).contains(&latency_ms),
            "expected latency_ms {latency_ms} to be between {min_ms} and {max_ms}"
        );

        Ok(latency_ms)
    }

    async fn assert_latency_micros_in_measurement_window(
        storage: &StorageInternal,
        queue: &str,
        scheduled_at_micros: i64,
    ) -> Result<f64, OxanaError> {
        let before = chrono::Utc::now().timestamp_micros();
        let latency_micros = storage.latency_micros(queue).await?;
        let after = chrono::Utc::now().timestamp_micros();

        let min_micros = (before - scheduled_at_micros) as f64;
        let max_micros = (after - scheduled_at_micros) as f64;
        assert!(
            (min_micros..=max_micros).contains(&latency_micros),
            "expected latency_micros {latency_micros} to be between {min_micros} and {max_micros}"
        );

        Ok(latency_micros)
    }

    #[tokio::test]
    async fn redis_failure_tolerance_controls_escalation() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));

        assert!(
            storage
                .track_redis_result::<()>(
                    Err(OxanaError::GenericError("transient".to_string())),
                    2,
                )?
                .is_none()
        );
        assert!(
            storage
                .track_redis_result::<()>(
                    Err(OxanaError::GenericError("transient".to_string())),
                    2,
                )
                .is_err()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_ping() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        storage.ping().await?;

        let processes = storage.processes(DEAD_PROCESS_THRESHOLD).await?;
        assert_eq!(processes.len(), 1);
        let process = processes.first().expect("ping should register a process");
        assert_eq!(process.id(), storage.current_process().id());
        assert_eq!(
            process.hostname,
            gethostname::gethostname().to_string_lossy().to_string()
        );
        assert_eq!(process.pid, std::process::id());
        assert!(process.heartbeat_at > chrono::Utc::now().timestamp() - 3);

        Ok(())
    }

    #[tokio::test]
    async fn test_latency() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        let mut envelope = JobEnvelope::new(queue.clone(), TestJob {})?;
        let now = chrono::Utc::now();
        let actual_latency = 7777;
        let past = now.timestamp_micros() - actual_latency * 1_000;
        envelope.meta.created_at = past;
        envelope.meta.scheduled_at = past;
        storage.enqueue(envelope).await?;

        assert_latency_ms_in_measurement_window(&storage, &queue, past).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_latency_multiple_jobs() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        let latency_ms = storage.latency_ms(&queue).await?;
        assert_eq!(latency_ms, 0.0);

        let latency_micros = storage.latency_micros(&queue).await?;
        assert_eq!(latency_micros, 0.0);

        let mut envelope = JobEnvelope::new(queue.clone(), TestJob {})?;
        let now = chrono::Utc::now();
        let actual_latency_ms = 7777;
        let actual_latency_micros = actual_latency_ms * 1_000;
        let past = now.timestamp_micros() - actual_latency_micros;
        envelope.meta.created_at = past;
        envelope.meta.scheduled_at = past;
        storage.enqueue(envelope).await?;

        assert_latency_ms_in_measurement_window(&storage, &queue, past).await?;
        assert_latency_micros_in_measurement_window(&storage, &queue, past).await?;

        let mut envelope2 = JobEnvelope::new(queue.clone(), TestJob {})?;
        let actual_latency_ms2 = 5000;
        let actual_latency_micros2 = actual_latency_ms2 * 1_000;
        let past2 = now.timestamp_micros() - actual_latency_micros2;
        envelope2.meta.created_at = past2;
        envelope2.meta.scheduled_at = past2;
        storage.enqueue(envelope2).await?;

        assert_latency_ms_in_measurement_window(&storage, &queue, past).await?;
        assert_latency_micros_in_measurement_window(&storage, &queue, past).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_cleanup() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let mut expired_envelope1 = JobEnvelope::new(queue.clone(), TestJob {})?;
        expired_envelope1.meta.created_at =
            (chrono::Utc::now().timestamp() - JOB_EXPIRE_TIME - 1) * 1000000;
        expired_envelope1.meta.scheduled_at = expired_envelope1.meta.created_at;
        // A later latest-start deadline does not extend ready-job retention.
        expired_envelope1.meta.deadline_at =
            Some(chrono::Utc::now().timestamp_micros() + 60_000_000);
        let mut expired_envelope2 = JobEnvelope::new(queue.clone(), TestJob {})?;
        expired_envelope2.meta.created_at =
            (chrono::Utc::now().timestamp() - JOB_EXPIRE_TIME - 1) * 1000000;
        expired_envelope2.meta.scheduled_at = 0;

        let active_envelope = JobEnvelope::new(queue.clone(), TestJob {})?;

        let older_active = JobEnvelope::new(queue.clone(), TestJob {})?;
        storage.enqueue(older_active.clone()).await?;
        storage.enqueue(expired_envelope1.clone()).await?;
        storage.enqueue(active_envelope.clone()).await?;
        storage.enqueue(expired_envelope2.clone()).await?;

        assert!(storage.get_job(&expired_envelope1.id).await?.is_some());
        assert!(storage.get_job(&expired_envelope2.id).await?.is_some());
        assert!(storage.get_job(&active_envelope.id).await?.is_some());

        assert_eq!(storage.cleanup().await?, 2);

        assert!(storage.get_job(&expired_envelope1.id).await?.is_none());
        assert!(storage.get_job(&expired_envelope2.id).await?.is_none());
        assert!(storage.get_job(&active_envelope.id).await?.is_some());
        assert_eq!(storage.dequeue(&queue).await?, Some(older_active.id));
        assert_eq!(storage.dequeue(&queue).await?, Some(active_envelope.id));
        assert_eq!(storage.dequeue(&queue).await?, None);

        Ok(())
    }

    #[tokio::test]
    async fn test_cleanup_preserves_future_scheduled_job_until_due() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let now = chrono::Utc::now();
        let created_at = now - chrono::Duration::days(8);
        let scheduled_at = created_at + chrono::Duration::days(10);
        let mut envelope = JobEnvelope::new_scheduled(queue.clone(), TestJob {}, scheduled_at)?;
        envelope.meta.created_at = created_at.timestamp_micros();
        storage.enqueue_at(envelope.clone()).await?;

        assert_eq!(storage.cleanup().await?, 0);
        assert!(storage.get_job(&envelope.id).await?.is_some());
        assert_eq!(storage.scheduled_count().await?, 1);
        assert_eq!(storage.enqueue_scheduled(&storage.keys.schedule).await?, 0);

        // Move the scheduled time into the past to simulate the job becoming due.
        envelope.meta.scheduled_at = (now - chrono::Duration::seconds(1)).timestamp_micros();
        storage.update_jobs(std::slice::from_ref(&envelope)).await?;
        let mut redis = storage.connection().await?;
        let _: () = redis
            .zadd(
                &storage.keys.schedule,
                &envelope.id,
                envelope.meta.scheduled_at,
            )
            .await?;

        assert_eq!(storage.cleanup().await?, 0);
        assert_eq!(storage.enqueue_scheduled(&storage.keys.schedule).await?, 1);
        assert_eq!(storage.scheduled_count().await?, 0);
        assert_eq!(storage.cleanup().await?, 0);
        assert_eq!(storage.dequeue(&queue).await?, Some(envelope.id.clone()));
        assert!(storage.get_job(&envelope.id).await?.is_some());
        storage.finish_with_success(&envelope).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_cleanup_uses_later_creation_or_scheduled_time() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let now = chrono::Utc::now();

        for (created_days_ago, scheduled_days_ago, should_expire) in
            [(10, 6, false), (6, 10, false), (10, 8, true)]
        {
            let mut envelope = JobEnvelope::new(queue.clone(), TestJob {})?;
            envelope.meta.created_at =
                (now - chrono::Duration::days(created_days_ago)).timestamp_micros();
            envelope.meta.scheduled_at =
                (now - chrono::Duration::days(scheduled_days_ago)).timestamp_micros();
            storage.enqueue(envelope.clone()).await?;

            assert_eq!(storage.cleanup().await?, usize::from(should_expire));
            assert_eq!(
                storage.get_job(&envelope.id).await?.is_none(),
                should_expire
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_cleanup_empty() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));

        assert_eq!(storage.cleanup().await?, 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_resurrect() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let envelope = JobEnvelope::new(queue.clone(), TestJob {})?;

        storage.enqueue(envelope.clone()).await?;

        assert_eq!(storage.enqueued_count(&queue).await?, 1);
        assert!(storage.currently_processing_job_ids().await?.is_empty());

        let job_id = storage.dequeue(&queue).await?;

        assert_eq!(job_id, Some(envelope.id));

        assert_eq!(storage.enqueued_count(&queue).await?, 0);
        assert_eq!(
            storage.currently_processing_job_ids().await?,
            vec![job_id.unwrap()]
        );

        expire_heartbeat(&storage).await?;

        storage.resurrect(DEAD_PROCESS_THRESHOLD).await?;

        assert_eq!(storage.enqueued_count(&queue).await?, 1);
        assert!(storage.currently_processing_job_ids().await?.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn test_resurrect_unique_job() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let envelope = JobEnvelope::new_cron(
            queue.clone(),
            "CronWorker-1234567890".to_string(),
            &TestJob {},
            1234567890,
            true,
        )?
        .0;

        assert!(envelope.meta.unique);
        assert_eq!(envelope.meta.on_conflict, Some(JobConflictStrategy::Skip));

        storage.enqueue(envelope.clone()).await?;

        assert_eq!(storage.enqueued_count(&queue).await?, 1);
        assert!(storage.currently_processing_job_ids().await?.is_empty());
        assert!(storage.get_job(&envelope.id).await?.is_some());

        let job_id = storage.dequeue(&queue).await?;

        assert_eq!(job_id, Some(envelope.id.clone()));

        assert_eq!(storage.enqueued_count(&queue).await?, 0);
        assert_eq!(
            storage.currently_processing_job_ids().await?,
            vec![job_id.expect("job_id should be Some")]
        );

        expire_heartbeat(&storage).await?;

        storage.resurrect(DEAD_PROCESS_THRESHOLD).await?;

        assert_eq!(storage.enqueued_count(&queue).await?, 1);
        assert!(storage.currently_processing_job_ids().await?.is_empty());
        assert!(
            storage.get_job(&envelope.id).await?.is_some(),
            "unique job should still exist in jobs hash after resurrection"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_resurrect_when_process_is_missing() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let envelope = JobEnvelope::new(queue.clone(), TestJob {})?;

        storage.enqueue(envelope.clone()).await?;

        assert_eq!(storage.enqueued_count(&queue).await?, 1);
        assert!(storage.currently_processing_job_ids().await?.is_empty());

        let job_id = storage.dequeue(&queue).await?;

        assert_eq!(job_id, Some(envelope.id));

        assert_eq!(storage.enqueued_count(&queue).await?, 0);
        assert_eq!(
            storage.currently_processing_job_ids().await?,
            vec![job_id.unwrap()]
        );

        storage.resurrect(Duration::from_secs(5)).await?;

        assert_eq!(storage.enqueued_count(&queue).await?, 1);
        assert!(storage.currently_processing_job_ids().await?.is_empty());

        Ok(())
    }

    /// A container restarted in place keeps its hostname and its pid. The
    /// restarted process heartbeats before it sweeps, as the runtime does, so a
    /// job its predecessor was running when it died must still be resurrected.
    #[tokio::test]
    async fn test_resurrect_after_restart_with_same_hostname_and_pid() -> TestResult {
        let pool = redis_pool().await?;
        let namespace = random_string();
        let crashed = StorageInternal::new(pool.clone(), Some(namespace.clone()));
        let queue = random_string();
        let envelope = JobEnvelope::new(queue.clone(), TestJob {})?;

        crashed.enqueue(envelope.clone()).await?;
        assert_eq!(crashed.dequeue(&queue).await?, Some(envelope.id));
        expire_heartbeat(&crashed).await?;

        let restarted = StorageInternal::new(pool, Some(namespace));
        restarted.ping().await?;
        restarted.resurrect(DEAD_PROCESS_THRESHOLD).await?;

        assert_eq!(restarted.enqueued_count(&queue).await?, 1);
        assert!(crashed.currently_processing_job_ids().await?.is_empty());

        Ok(())
    }

    /// The process set is read after the scan, not before. A process that
    /// registers while the scan runs is alive, and the processing list the scan
    /// found for it must not be swept.
    #[tokio::test]
    async fn test_a_process_registered_after_the_scan_is_not_dead() -> TestResult {
        let pool = redis_pool().await?;
        let namespace = random_string();
        let peer = StorageInternal::new(pool.clone(), Some(namespace.clone()));
        let queue = random_string();
        let envelope = JobEnvelope::new(queue.clone(), TestJob {})?;
        peer.enqueue(envelope.clone()).await?;

        // Claims first and registers second, as it would halfway through a scan.
        let started = StorageInternal::new(pool, Some(namespace));
        assert_eq!(started.dequeue(&queue).await?, Some(envelope.id));

        let scanned = HashSet::from([started.current_processing_queue()]);
        started.ping().await?;

        let mut redis = peer.connection().await?;
        let dead = peer
            .dead_process_ids_in(&mut redis, &scanned, DEAD_PROCESS_THRESHOLD)
            .await?;

        assert!(
            !dead.contains(&started.current_process().id()),
            "a process that registered after the scan was taken for dead: {dead:?}"
        );

        Ok(())
    }

    #[tokio::test]
    async fn raw_queue_discovery_skips_sibling_internal_lists() -> TestResult {
        let prefix = random_string();
        let storage = StorageInternal::new(redis_pool().await?, Some(prefix.clone()));
        let mut redis = storage.connection().await?;
        for suffix in ["-staging:dead", "-staging:queue:x", "-staging:processing:1"] {
            let _: () = redis.lpush(format!("{prefix}{suffix}"), "foreign").await?;
        }
        let local = format!("{prefix}-west");
        storage
            .enqueue(JobEnvelope::new(local.clone(), TestJob {})?)
            .await?;
        assert_eq!(storage.dynamic_queues(&prefix).await?, [local]);
        Ok(())
    }

    #[tokio::test]
    async fn guarded_delete_preflights_all_keys_before_removing_memberships() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let job = JobEnvelope::new(random_string(), TestJob {})?;
        storage.enqueue(job.clone()).await?;
        let mut redis = storage.connection().await?;
        for key in [
            &storage.keys.schedule,
            &storage.keys.retry,
            &storage.current_processing_queue(),
        ] {
            let _: () = redis.set(key, "wrong type").await?;
            assert!(
                storage
                    .delete_job_if_current(&job.id, &job.queue, Some(job.meta.created_at))
                    .await
                    .is_err()
            );
            assert_eq!(storage.enqueued_count(&job.queue).await?, 1);
            assert!(storage.get_job(&job.id).await?.is_some());
            let _: () = redis.del(key).await?;
        }
        assert!(
            storage
                .delete_job_if_current(&job.id, &job.queue, None)
                .await?
        );
        assert_eq!(storage.enqueued_count(&job.queue).await?, 0);
        Ok(())
    }

    #[tokio::test]
    async fn dynamic_discovery_matches_only_literal_children_with_legacy_keys() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        for prefix in [
            "team".to_string(),
            "team*?".to_string(),
            format!("{}team", storage.namespace()),
        ] {
            let child = format!("{prefix}#a");
            let _: () = storage
                .connection()
                .await?
                .set(storage.namespace_queue(&format!("{prefix}-counter")), "1")
                .await?;
            for name in [
                child.clone(),
                format!("{prefix}_other"),
                format!("{prefix}2#b"),
                format!("{prefix}-west#b"),
            ] {
                storage.enqueue(JobEnvelope::new(name, TestJob {})?).await?;
            }
            assert_eq!(storage.dynamic_queues(&prefix).await?, vec![child]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_queue_discovery_only_returns_queue_keys() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue_a = storage.namespace_queue("prefix-a");
        let queue_b = storage.namespace_queue("prefix#fast");
        let queue_c = storage.namespace_queue("other");
        let unrelated_key = format!("{}:misc", storage.keys.namespace);

        let mut redis = storage.connection().await?;
        let _: () = redis.lpush(&queue_a, "job-a").await?;
        let _: () = redis.lpush(&queue_b, "job-b").await?;
        let _: () = redis.lpush(&queue_c, "job-c").await?;
        let _: () = redis.set(&unrelated_key, "not-a-queue").await?;
        let _: () = redis.hset(&storage.keys.jobs, "job-1", "payload").await?;

        let queue_keys = storage.queue_keys("prefix*").await?;
        assert_eq!(
            queue_keys,
            HashSet::from([queue_a.clone(), queue_b.clone()])
        );

        let mut queues = storage.queues("*").await?;
        queues.sort();
        assert_eq!(
            queues,
            vec![
                "other".to_string(),
                "prefix#fast".to_string(),
                "prefix-a".to_string(),
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_queue_config_defaults_and_updates() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        let default_config = QueueRuntimeConfig::new(3);
        let config = storage
            .queue_config_or_default(&queue, default_config.clone())
            .await?;
        assert_eq!(config, default_config);
        assert_eq!(storage.queue_config(&queue).await?, None);
        assert!(
            storage
                .queue_configs(std::slice::from_ref(&queue))
                .await?
                .is_empty()
        );

        let changed_default = storage
            .queue_config_or_default(&queue, QueueRuntimeConfig::new(5))
            .await?;
        assert_eq!(changed_default.concurrency, Some(5));
        assert_eq!(changed_default.state, QueueState::Active);
        assert_eq!(storage.queue_config(&queue).await?, None);

        storage
            .set_queue_config(&queue, &QueueRuntimeConfig::new(7))
            .await?;
        storage.set_queue_state(&queue, QueueState::Paused).await?;

        let config = storage
            .queue_config(&queue)
            .await?
            .expect("queue config should exist");
        assert_eq!(config.concurrency, Some(7));
        assert_eq!(config.state, QueueState::Paused);

        let preserved = storage
            .queue_config_or_default(&queue, QueueRuntimeConfig::new(1))
            .await?;
        assert_eq!(preserved.concurrency, Some(7));
        assert_eq!(preserved.state, QueueState::Paused);

        let configs = storage.queue_configs(std::slice::from_ref(&queue)).await?;
        assert_eq!(configs.get(&queue), Some(&preserved));

        storage.reset_queue_config(&queue).await?;
        assert_eq!(storage.queue_config(&queue).await?, None);

        Ok(())
    }

    #[tokio::test]
    async fn concurrent_concurrency_change_keeps_pause() -> TestResult {
        use crate::test_helper::redis_proxy::RedisProxy;
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let proxy =
            RedisProxy::pause_once(vec!["HGET".into(), storage.keys.queue_configs.clone()]).await?;
        let peer = StorageInternal::new(proxy.pool.clone(), Some(storage.namespace().into()));
        let change = tokio::spawn(async move {
            peer.change_queue_config("q", false, |c| c.concurrency = Some(3))
                .await
        });
        tokio::time::timeout(Duration::from_secs(3), proxy.wait_until_paused()).await?;
        storage.set_queue_state("q", QueueState::Paused).await?;
        proxy.resume();
        change.await??;
        assert_eq!(
            storage.queue_config("q").await?,
            Some(QueueRuntimeConfig {
                state: QueueState::Paused,
                concurrency: Some(3)
            })
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_queue_state_update_without_config_does_not_store_concurrency() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        storage.set_queue_state(&queue, QueueState::Paused).await?;

        let stored = storage
            .queue_config(&queue)
            .await?
            .expect("queue config should exist");
        assert_eq!(stored.concurrency, None);
        assert_eq!(stored.state, QueueState::Paused);

        let runtime_config = storage
            .queue_config_or_default(&queue, QueueRuntimeConfig::new(4))
            .await?;
        assert_eq!(runtime_config.concurrency, Some(4));
        assert_eq!(runtime_config.state, QueueState::Paused);

        let stored = storage
            .queue_config(&queue)
            .await?
            .expect("queue config should still exist");
        assert_eq!(stored.concurrency, None);
        assert_eq!(stored.state, QueueState::Paused);

        Ok(())
    }

    #[tokio::test]
    async fn test_flush_result_stats_batches_counts() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let static_queue = random_string();
        let dynamic_prefix = random_string();
        let dynamic_queue = format!("{dynamic_prefix}#fast");

        let mut updates = HashMap::new();
        updates.insert(
            static_queue.clone(),
            QueueResultStats {
                processed: 3,
                succeeded: 1,
                panicked: 1,
                failed: 2,
                expired: 0,
            },
        );
        updates.insert(
            dynamic_queue,
            QueueResultStats {
                processed: 2,
                succeeded: 2,
                panicked: 0,
                failed: 0,
                expired: 0,
            },
        );

        storage.flush_result_stats(&updates).await?;

        let stats = storage.stats(std::time::Duration::from_secs(5)).await?;
        let static_stats = stats
            .queues
            .iter()
            .find(|queue| queue.key == static_queue)
            .expect("static queue stats should exist");
        assert_eq!(static_stats.processed, 3);
        assert_eq!(static_stats.succeeded, 1);
        assert_eq!(static_stats.panicked, 1);
        assert_eq!(static_stats.failed, 2);

        let dynamic_stats = stats
            .queues
            .iter()
            .find(|queue| queue.key == dynamic_prefix)
            .expect("dynamic queue stats should exist");
        assert_eq!(dynamic_stats.processed, 2);
        assert_eq!(dynamic_stats.succeeded, 2);
        assert_eq!(dynamic_stats.panicked, 0);
        assert_eq!(dynamic_stats.failed, 0);
        assert_eq!(dynamic_stats.queues.len(), 1);
        let dynamic_queue_stats = dynamic_stats
            .queues
            .first()
            .expect("fast dynamic queue stats should exist");
        assert_eq!(dynamic_queue_stats.suffix, "fast");
        assert_eq!(dynamic_queue_stats.processed, 2);
        assert_eq!(dynamic_queue_stats.succeeded, 2);

        Ok(())
    }

    #[tokio::test]
    async fn test_stats_batch_processing_with_one_connection() -> TestResult {
        let pool = redis_pool().await?;
        pool.resize(1);
        let storage = StorageInternal::new(pool, Some(random_string()));
        let mut redis = storage.connection().await?;
        let mut pipe = redis::pipe();
        let mut expected = Vec::new();
        for index in 0..=STATS_READ_BATCH_SIZE {
            let mut process = storage.current_process();
            process.instance_id = format!("process-{index:04}");
            let id = process.id();
            let envelope = JobEnvelope::new(format!("queue-{index}"), TestJob {})?;
            pipe.zadd(&storage.keys.processes, &id, unix_timestamp_secs_f64())
                .hset(
                    &storage.keys.processes_data,
                    &id,
                    serde_json::to_string(&process)?,
                )
                .hset(
                    &storage.keys.jobs,
                    &envelope.id,
                    serde_json::to_string(&envelope)?,
                )
                .rpush(storage.processing_queue(&id), &["missing", &envelope.id]);
            expected.push((id, envelope.id, envelope.queue));
        }
        // A heartbeat with no process record must not create a process row.
        pipe.zadd(
            &storage.keys.processes,
            "missing-process",
            unix_timestamp_secs_f64(),
        );
        let _: () = pipe.query_async(&mut redis).await?;
        drop(redis);

        let stats = tokio::time::timeout(
            Duration::from_secs(10),
            storage.stats(Duration::from_secs(60)),
        )
        .await??;
        assert_eq!(stats.processes.len(), STATS_READ_BATCH_SIZE + 1);
        assert_eq!(stats.global.jobs, STATS_READ_BATCH_SIZE + 1);
        let mut actual: Vec<_> = stats
            .processing
            .into_iter()
            .map(|entry| {
                (
                    entry.process_id,
                    entry.job_envelope.id,
                    entry.job_envelope.queue,
                )
            })
            .collect();
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected);
        Ok(())
    }

    #[tokio::test]
    async fn test_stats_batch_queue_heads_and_snapshot_lengths() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let mut redis = storage.connection().await?;
        let mut pipe = redis::pipe();
        let mut keys = Vec::new();
        let mut snapshots = HashMap::new();
        for index in 0..=STATS_READ_BATCH_SIZE {
            let key = format!("queue-{index}");
            if index % 3 == 0 {
                let mut envelope = JobEnvelope::new(key.clone(), TestJob {})?;
                envelope.meta.scheduled_at = chrono::Utc::now().timestamp_micros() - 60_000_000;
                pipe.hset(
                    &storage.keys.jobs,
                    &envelope.id,
                    serde_json::to_string(&envelope)?,
                )
                .rpush(storage.namespace_queue(&key), &envelope.id);
            } else if index % 3 == 1 {
                pipe.rpush(storage.namespace_queue(&key), "missing-job");
            }
            if index % 2 == 0 {
                snapshots.insert(key.clone(), 42);
            }
            keys.push(key);
        }
        let _: () = pipe.query_async(&mut redis).await?;
        let before = std::time::Instant::now();
        let values = storage
            .queue_lengths_and_latencies(&mut redis, &keys, &snapshots)
            .await?;
        for (index, key) in keys.iter().enumerate() {
            let (length, latency) = *values.get(key).expect("queue result should exist");
            assert_eq!(
                length,
                if index % 2 == 0 {
                    42
                } else {
                    usize::from(index % 3 != 2)
                }
            );
            if index % 3 == 0 {
                assert!((60.0..65.0 + before.elapsed().as_secs_f64()).contains(&latency));
            } else {
                assert_eq!(latency, 0.0);
            }
        }
        assert!(
            storage
                .queue_lengths_and_latencies(&mut redis, &[], &HashMap::new())
                .await?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_dashboard_stats_skip_history_and_preserve_counts() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let threshold = Duration::from_secs(60);
        let empty = storage.dashboard_stats(threshold).await?;
        assert!(empty.queues.is_empty());
        assert!(empty.processing.is_empty());
        assert!(empty.processes.is_empty());
        storage.ping().await?;
        for key in ["static", "dynamic#a", "dynamic#b"] {
            storage
                .enqueue(JobEnvelope::new(key.to_string(), TestJob {})?)
                .await?;
        }
        let full = storage.stats(threshold).await?;
        let dashboard = storage.dashboard_stats(threshold).await?;
        assert_eq!(full.global.enqueued, dashboard.global.enqueued);
        assert_eq!(full.global.jobs, dashboard.global.jobs);
        assert_eq!(full.global.dead, dashboard.global.dead);
        assert_eq!(full.global.scheduled, dashboard.global.scheduled);
        assert_eq!(full.global.retries, dashboard.global.retries);
        assert_eq!(full.processes.len(), dashboard.processes.len());
        for (full, dashboard) in full.queues.iter().zip(&dashboard.queues) {
            assert_eq!(full.key, dashboard.key);
            assert_eq!(full.enqueued, dashboard.enqueued);
            assert!((full.latency_s - dashboard.latency_s).abs() < 5.0);
            assert_eq!(dashboard.rate.window_minutes, 0);
            for (full, dashboard) in full.queues.iter().zip(&dashboard.queues) {
                assert_eq!(full.suffix, dashboard.suffix);
                assert_eq!(full.enqueued, dashboard.enqueued);
                assert_eq!(dashboard.rate.window_minutes, 0);
            }
        }
        // Wrong-type history keys prove the dashboard never reads rate history.
        let mut redis = storage.connection().await?;
        let mut pipe = redis::pipe();
        for minute in metric_minutes(chrono::Utc::now().timestamp(), JobMetricsQuery::new(10)) {
            pipe.set(storage.metrics_queue_length_key(minute), "not-a-hash")
                .set(storage.metrics_queue_counter_key(minute), "not-a-hash");
        }
        let _: () = pipe.query_async(&mut redis).await?;
        drop(redis);
        assert_eq!(storage.dashboard_stats(threshold).await?.global.enqueued, 3);
        assert!(storage.stats(threshold).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn queue_rates_use_starting_length_and_all_counter_minutes() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let mut redis = storage.connection().await?;
        let processed = queue_metric_field("queue", QUEUE_METRIC_PROCESSED_JOBS);
        redis::pipe()
            .hset(storage.metrics_queue_length_key(10), "queue", 8)
            .hset(storage.metrics_queue_length_key(11), "queue", 3)
            .hset(storage.metrics_queue_counter_key(10), &processed, 2)
            .hset(storage.metrics_queue_counter_key(11), &processed, 5)
            .query_async::<()>(&mut redis)
            .await?;
        let inputs = storage.queue_stats_inputs(&mut redis, &[10, 11]).await?;
        assert_eq!(inputs.starting_lengths.get("queue"), Some(&8));
        assert_eq!(
            inputs.queue_counter_totals.get("queue").unwrap().processed,
            7
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_stats_include_queue_rates_from_historical_counters() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let static_queue = random_string();
        let dynamic_prefix = random_string();
        let dynamic_queue_a = format!("{dynamic_prefix}#a");
        let dynamic_queue_b = format!("{dynamic_prefix}#b");

        let mut metrics = JobMetricsBuffer::default();
        metrics.record(&crate::result_collector::WorkerResult {
            kind: crate::result_collector::WorkerResultKind::Success,
            worker_name: "Worker".to_string(),
            queue: static_queue.clone(),
            execution_ms: 10,
            job_count: 4,
        });
        metrics.record(&crate::result_collector::WorkerResult {
            kind: crate::result_collector::WorkerResultKind::Failed,
            worker_name: "Worker".to_string(),
            queue: static_queue.clone(),
            execution_ms: 10,
            job_count: 2,
        });
        metrics.record(&crate::result_collector::WorkerResult {
            kind: crate::result_collector::WorkerResultKind::Success,
            worker_name: "Worker".to_string(),
            queue: dynamic_queue_a.clone(),
            execution_ms: 10,
            job_count: 4,
        });
        metrics.record(&crate::result_collector::WorkerResult {
            kind: crate::result_collector::WorkerResultKind::Panicked,
            worker_name: "Worker".to_string(),
            queue: dynamic_queue_b.clone(),
            execution_ms: 10,
            job_count: 2,
        });
        storage.flush_job_metrics(&metrics).await?;

        let mut updates = HashMap::new();
        updates.insert(
            static_queue.clone(),
            QueueResultStats {
                processed: 6,
                succeeded: 4,
                panicked: 0,
                failed: 2,
                expired: 0,
            },
        );
        updates.insert(
            dynamic_queue_a.clone(),
            QueueResultStats {
                processed: 4,
                succeeded: 4,
                panicked: 0,
                failed: 0,
                expired: 0,
            },
        );
        updates.insert(
            dynamic_queue_b.clone(),
            QueueResultStats {
                processed: 2,
                succeeded: 0,
                panicked: 2,
                failed: 2,
                expired: 0,
            },
        );
        storage.flush_result_stats(&updates).await?;

        for _ in 0..3 {
            storage
                .enqueue(JobEnvelope::new(static_queue.clone(), TestJob {})?)
                .await?;
        }
        for _ in 0..2 {
            storage
                .enqueue(JobEnvelope::new(dynamic_queue_a.clone(), TestJob {})?)
                .await?;
        }
        storage
            .enqueue(JobEnvelope::new(dynamic_queue_b.clone(), TestJob {})?)
            .await?;

        let stats = storage.stats(std::time::Duration::from_secs(5)).await?;
        let static_stats = stats
            .queues
            .iter()
            .find(|queue| queue.key == static_queue)
            .expect("static queue stats should exist");
        assert_close(static_stats.rate.processed_per_minute, 0.6);
        assert_close(static_stats.rate.succeeded_per_minute, 0.4);
        assert_close(static_stats.rate.failed_per_minute, 0.2);
        assert_close(static_stats.rate.growth_per_minute, 0.3);
        assert_close(static_stats.rate.effective_drain_per_minute, 0.0);
        assert!(static_stats.rate.eta_s.is_none());

        let dynamic_stats = stats
            .queues
            .iter()
            .find(|queue| queue.key == dynamic_prefix)
            .expect("dynamic queue stats should exist");
        assert_close(dynamic_stats.rate.processed_per_minute, 0.6);
        assert_close(dynamic_stats.rate.succeeded_per_minute, 0.4);
        assert_close(dynamic_stats.rate.failed_per_minute, 0.2);
        assert_close(dynamic_stats.rate.growth_per_minute, 0.3);
        assert_close(dynamic_stats.rate.effective_drain_per_minute, 0.0);
        assert!(dynamic_stats.rate.eta_s.is_none());

        let dynamic_queue_stats = dynamic_stats
            .queues
            .iter()
            .find(|queue| queue.suffix == "b")
            .expect("dynamic sub-queue stats should exist");
        assert_close(dynamic_queue_stats.rate.processed_per_minute, 0.2);
        assert_close(dynamic_queue_stats.rate.succeeded_per_minute, 0.0);
        assert_close(dynamic_queue_stats.rate.failed_per_minute, 0.2);
        assert_close(dynamic_queue_stats.rate.growth_per_minute, 0.1);
        assert_close(dynamic_queue_stats.rate.effective_drain_per_minute, 0.0);
        assert!(dynamic_queue_stats.rate.eta_s.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_refresh_queue_length_stats_reports_llen() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let static_queue = random_string();
        let dynamic_prefix = random_string();
        let dynamic_queue = format!("{dynamic_prefix}#fast");

        storage
            .enqueue(JobEnvelope::new(static_queue.clone(), TestJob {})?)
            .await?;
        storage
            .enqueue(JobEnvelope::new(static_queue.clone(), TestJob {})?)
            .await?;
        storage
            .enqueue(JobEnvelope::new(dynamic_queue.clone(), TestJob {})?)
            .await?;
        storage
            .enqueue(JobEnvelope::new(dynamic_queue.clone(), TestJob {})?)
            .await?;
        storage
            .enqueue(JobEnvelope::new(dynamic_queue.clone(), TestJob {})?)
            .await?;

        let reported_lengths = storage
            .refresh_queue_length_stats(&[static_queue.clone(), dynamic_queue.clone()])
            .await?;
        assert_eq!(reported_lengths.get(&static_queue), Some(&2));
        assert_eq!(reported_lengths.get(&dynamic_queue), Some(&3));

        let mut redis = storage.connection().await?;
        let static_enqueued: i64 = (*redis)
            .hget(&storage.keys.stats, format!("{static_queue}:enqueued"))
            .await?;
        let static_refreshed_at: i64 = (*redis)
            .hget(&storage.keys.stats, format!("{static_queue}:enqueued_at"))
            .await?;
        assert_eq!(static_enqueued, 2);
        assert!(static_refreshed_at >= chrono::Utc::now().timestamp() - 3);

        let stats = storage.stats(std::time::Duration::from_secs(5)).await?;
        let static_stats = stats
            .queues
            .iter()
            .find(|queue| queue.key == static_queue)
            .expect("static queue stats should exist");
        assert_eq!(static_stats.enqueued, 2);

        let dynamic_stats = stats
            .queues
            .iter()
            .find(|queue| queue.key == dynamic_prefix)
            .expect("dynamic queue stats should exist");
        assert_eq!(dynamic_stats.enqueued, 3);
        assert_eq!(dynamic_stats.queues.len(), 1);
        let dynamic_queue_stats = dynamic_stats
            .queues
            .first()
            .expect("fast dynamic queue stats should exist");
        assert_eq!(dynamic_queue_stats.suffix, "fast");
        assert_eq!(dynamic_queue_stats.enqueued, 3);

        let queue_lengths = storage
            .queue_length_metrics(JobMetricsQuery::new(2))
            .await?;
        let static_series = queue_lengths
            .queues
            .iter()
            .find(|series| series.queue == static_queue)
            .expect("static queue length series should exist");
        assert_eq!(
            static_series
                .series
                .iter()
                .map(|point| point.enqueued)
                .max(),
            Some(2)
        );
        let dynamic_series = queue_lengths
            .queues
            .iter()
            .find(|series| series.queue == dynamic_queue)
            .expect("dynamic queue length series should exist");
        assert_eq!(
            dynamic_series
                .series
                .iter()
                .map(|point| point.enqueued)
                .max(),
            Some(3)
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_stats_use_fresh_queue_length_snapshots() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let static_queue = random_string();
        let dynamic_prefix = random_string();
        let dynamic_queue_a = format!("{dynamic_prefix}#a");
        let dynamic_queue_b = format!("{dynamic_prefix}#b");
        let refreshed_at = chrono::Utc::now().timestamp();

        let mut redis = storage.connection().await?;
        let _: () = redis::pipe()
            .hset(&storage.keys.stats, format!("{static_queue}:enqueued"), 42)
            .hset(
                &storage.keys.stats,
                format!("{static_queue}:enqueued_at"),
                refreshed_at,
            )
            .hset(
                &storage.keys.stats,
                format!("{dynamic_queue_a}:enqueued"),
                3,
            )
            .hset(
                &storage.keys.stats,
                format!("{dynamic_queue_a}:enqueued_at"),
                refreshed_at,
            )
            .hset(
                &storage.keys.stats,
                format!("{dynamic_queue_b}:enqueued"),
                4,
            )
            .hset(
                &storage.keys.stats,
                format!("{dynamic_queue_b}:enqueued_at"),
                refreshed_at,
            )
            .query_async(&mut redis)
            .await?;

        let stats = storage.stats(std::time::Duration::from_secs(5)).await?;
        assert_eq!(stats.global.enqueued, 49);

        let static_stats = stats
            .queues
            .iter()
            .find(|queue| queue.key == static_queue)
            .expect("static queue stats should exist");
        assert_eq!(static_stats.enqueued, 42);

        let dynamic_stats = stats
            .queues
            .iter()
            .find(|queue| queue.key == dynamic_prefix)
            .expect("dynamic queue stats should exist");
        assert_eq!(dynamic_stats.enqueued, 7);
        assert_eq!(dynamic_stats.queues.len(), 2);
        let first_dynamic_queue = dynamic_stats
            .queues
            .first()
            .expect("first dynamic queue stats should exist");
        assert_eq!(first_dynamic_queue.suffix, "a");
        assert_eq!(first_dynamic_queue.enqueued, 3);
        let second_dynamic_queue = dynamic_stats
            .queues
            .get(1)
            .expect("second dynamic queue stats should exist");
        assert_eq!(second_dynamic_queue.suffix, "b");
        assert_eq!(second_dynamic_queue.enqueued, 4);

        Ok(())
    }

    #[tokio::test]
    async fn test_stats_ignore_zero_queue_length_snapshots_without_other_stats() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let static_queue = random_string();
        let dynamic_prefix = random_string();
        let dynamic_queue = format!("{dynamic_prefix}#empty");
        let refreshed_at = chrono::Utc::now().timestamp();

        let mut redis = storage.connection().await?;
        let _: () = redis::pipe()
            .hset(&storage.keys.stats, format!("{static_queue}:enqueued"), 0)
            .hset(
                &storage.keys.stats,
                format!("{static_queue}:enqueued_at"),
                refreshed_at,
            )
            .hset(&storage.keys.stats, format!("{dynamic_queue}:enqueued"), 0)
            .hset(
                &storage.keys.stats,
                format!("{dynamic_queue}:enqueued_at"),
                refreshed_at,
            )
            .query_async(&mut redis)
            .await?;

        let stats = storage.stats(std::time::Duration::from_secs(5)).await?;

        assert_eq!(stats.global.enqueued, 0);
        assert!(
            !stats
                .queues
                .iter()
                .any(|queue_stats| queue_stats.key == static_queue)
        );
        assert!(
            !stats
                .queues
                .iter()
                .any(|queue_stats| queue_stats.key == dynamic_prefix)
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_stats_use_live_llen_when_queue_length_snapshot_is_stale() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        storage
            .enqueue(JobEnvelope::new(queue.clone(), TestJob {})?)
            .await?;
        storage
            .enqueue(JobEnvelope::new(queue.clone(), TestJob {})?)
            .await?;

        let stale_refreshed_at =
            chrono::Utc::now().timestamp() - queue_stats::QUEUE_LENGTH_SNAPSHOT_TTL_SECS - 1;
        let mut redis = storage.connection().await?;
        let _: () = redis::pipe()
            .hset(&storage.keys.stats, format!("{queue}:enqueued"), 42)
            .hset(
                &storage.keys.stats,
                format!("{queue}:enqueued_at"),
                stale_refreshed_at,
            )
            .query_async(&mut redis)
            .await?;

        let stats = storage.stats(std::time::Duration::from_secs(5)).await?;
        let queue_stats = stats
            .queues
            .iter()
            .find(|queue_stats| queue_stats.key == queue)
            .expect("queue stats should exist");
        assert_eq!(queue_stats.enqueued, 2);

        Ok(())
    }

    #[tokio::test]
    async fn list_jobs_with_one_connection_skips_missing_payloads_in_order() -> TestResult {
        let pool = redis_pool().await?;
        pool.resize(1);
        let storage = StorageInternal::new(pool, Some(random_string()));
        let queue = random_string();
        let first = storage
            .enqueue(JobEnvelope::new(queue.clone(), TestJob {})?)
            .await?
            .into_id();
        let last = storage
            .enqueue(JobEnvelope::new(queue.clone(), TestJob {})?)
            .await?
            .into_id();
        let mut redis = storage.connection().await?;
        let mut pipe = redis::pipe();
        pipe.lpush(storage.namespace_queue(&queue), "missing");
        for key in [&storage.keys.retry, &storage.keys.schedule] {
            pipe.zadd(key, "missing", 0)
                .zadd(key, &last, 1)
                .zadd(key, &first, 2);
        }
        pipe.query_async::<()>(&mut redis).await?;
        drop(redis);

        let opts = QueueListOpts {
            offset: 0,
            count: 3,
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            for jobs in [
                storage.list_queue_jobs(&queue, &opts).await?,
                storage.list_retries(&opts).await?,
                storage.list_scheduled(&opts).await?,
            ] {
                let ids: Vec<_> = jobs.iter().map(|job| &job.id).collect();
                assert_eq!(ids, [&last, &first]);
            }
            Ok::<_, OxanaError>(())
        })
        .await??;
        Ok(())
    }

    #[tokio::test]
    async fn test_delete_job_cleans_up_corrupt_job_memberships() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let envelope = JobEnvelope::new(queue.clone(), TestJob {})?;
        let job_id = envelope.id.clone();

        storage.enqueue(envelope).await?;

        let mut redis = storage.connection().await?;
        let _: () = redis::pipe()
            .hset(&storage.keys.jobs, &job_id, "{invalid json")
            .zadd(&storage.keys.schedule, &job_id, 1)
            .zadd(&storage.keys.retry, &job_id, 1)
            .lpush(storage.current_processing_queue(), &job_id)
            .query_async(&mut redis)
            .await?;

        storage.delete_job(&job_id).await?;

        let payload_exists: bool = redis.hexists(&storage.keys.jobs, &job_id).await?;
        assert!(!payload_exists);
        assert_eq!(storage.enqueued_count(&queue).await?, 0);
        assert_eq!(storage.scheduled_count().await?, 0);
        assert_eq!(storage.retries_count().await?, 0);
        assert!(storage.currently_processing_job_ids().await?.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn ordinary_bulk_enqueue_preserves_fifo_across_queues_and_chunks() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let envelopes = (0..=ENQUEUE_LIST_CHUNK_SIZE)
            .map(|index| {
                let queue = if index == 2 { "other" } else { "ready" };
                JobEnvelope::new(queue.to_string(), TestJob {})
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut expected: Vec<_> = envelopes.iter().map(|job| job.id.clone()).collect();
        assert_eq!(
            storage.enqueue_list(envelopes).await?,
            expected
                .iter()
                .cloned()
                .map(EnqueueOutcome::Enqueued)
                .collect::<Vec<_>>()
        );
        let other = expected.remove(2);
        assert_eq!(storage.dequeue("other").await?, Some(other));
        let opts = QueueListOpts {
            offset: 0,
            count: expected.len(),
        };
        let jobs = storage.list_queue_jobs("ready", &opts).await?;
        let fifo: Vec<_> = jobs.into_iter().rev().map(|job| job.id).collect();
        assert_eq!(fifo, expected);
        Ok(())
    }

    #[tokio::test]
    async fn test_list_queue_jobs() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        let envelope1 = JobEnvelope::new(queue.clone(), TestJob {})?;
        let envelope2 = JobEnvelope::new(queue.clone(), TestJob {})?;
        let envelope3 = JobEnvelope::new(queue.clone(), TestJob {})?;

        storage.enqueue(envelope1.clone()).await?;
        storage.enqueue(envelope2.clone()).await?;
        storage.enqueue(envelope3.clone()).await?;

        let opts = QueueListOpts {
            count: 10,
            offset: 0,
        };
        let jobs = storage.list_queue_jobs(&queue, &opts).await?;
        assert_eq!(jobs.len(), 3);

        let opts = QueueListOpts {
            count: 2,
            offset: 0,
        };
        let jobs = storage.list_queue_jobs(&queue, &opts).await?;
        assert_eq!(jobs.len(), 2);

        let opts = QueueListOpts {
            count: 10,
            offset: 1,
        };
        let jobs = storage.list_queue_jobs(&queue, &opts).await?;
        assert_eq!(jobs.len(), 2);

        let opts = QueueListOpts {
            count: 10,
            offset: 5,
        };
        let jobs = storage.list_queue_jobs(&queue, &opts).await?;
        assert!(jobs.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn test_wipe_queue() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        let envelope1 = JobEnvelope::new(queue.clone(), TestJob {})?;
        let envelope2 = JobEnvelope::new(queue.clone(), TestJob {})?;

        storage.enqueue(envelope1.clone()).await?;
        storage.enqueue(envelope2.clone()).await?;

        assert_eq!(storage.enqueued_count(&queue).await?, 2);
        assert!(storage.get_job(&envelope1.id).await?.is_some());
        assert!(storage.get_job(&envelope2.id).await?.is_some());

        storage.wipe_queue(&queue).await?;

        assert_eq!(storage.enqueued_count(&queue).await?, 0);
        assert!(storage.get_job(&envelope1.id).await?.is_none());
        assert!(storage.get_job(&envelope2.id).await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_wipe_dead() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let envelope1 = JobEnvelope::new(queue.clone(), TestJob {})?;
        let envelope2 = JobEnvelope::new(queue, TestJob {})?;

        for job in [&envelope1, &envelope2] {
            storage.enqueue(job.clone()).await?;
            storage.dequeue(&job.queue).await?;
        }
        storage.kill(&envelope1, "first failed".into()).await?;
        storage
            .kill(&envelope2, "second failed".to_string())
            .await?;

        assert_eq!(storage.dead_count().await?, 2);

        storage.wipe_dead().await?;

        assert_eq!(storage.dead_count().await?, 0);
        assert!(
            storage
                .list_dead(&QueueListOpts {
                    count: 10,
                    offset: 0,
                })
                .await?
                .is_empty()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_revive_all_dead() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let envelope1 = JobEnvelope::new(queue.clone(), TestJob {})?;
        let envelope2 = JobEnvelope::new(queue.clone(), TestJob {})?;

        for job in [&envelope1, &envelope2] {
            storage.enqueue(job.clone()).await?;
            storage.dequeue(&job.queue).await?;
        }
        storage.kill(&envelope1, "first failed".into()).await?;
        storage
            .kill(&envelope2, "second failed".to_string())
            .await?;

        assert_eq!(storage.dead_count().await?, 2);
        assert_eq!(storage.enqueued_count(&queue).await?, 0);

        let revived = storage.revive_all_dead().await?;

        assert_eq!(revived, 2);
        assert_eq!(storage.dead_count().await?, 0);
        assert_eq!(storage.enqueued_count(&queue).await?, 2);
        assert!(storage.get_job(&envelope1.id).await?.is_some());
        assert!(storage.get_job(&envelope2.id).await?.is_some());

        Ok(())
    }

    #[tokio::test]
    async fn test_retry_all_now_enqueues_all_pending_retries() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let envelope1 = JobEnvelope::new(queue.clone(), TestJob {})?;
        let envelope2 = JobEnvelope::new(queue.clone(), TestJob {})?;

        storage.enqueue(envelope1.clone()).await?;
        storage.enqueue(envelope2.clone()).await?;
        assert_eq!(storage.dequeue(&queue).await?, Some(envelope1.id.clone()));
        assert_eq!(storage.dequeue(&queue).await?, Some(envelope2.id.clone()));
        storage
            .retry_in(
                &envelope1,
                Duration::from_secs(3_600),
                "first failed".to_string(),
            )
            .await?;
        storage
            .retry_in(
                &envelope2,
                Duration::from_secs(3_600),
                "second failed".to_string(),
            )
            .await?;

        assert_eq!(storage.retries_count().await?, 2);
        assert_eq!(storage.enqueued_count(&queue).await?, 0);

        let retried = storage.retry_all_now().await?;

        assert_eq!(retried, 2);
        assert_eq!(storage.retries_count().await?, 0);
        assert_eq!(storage.enqueued_count(&queue).await?, 2);

        Ok(())
    }

    #[tokio::test]
    async fn test_set_started_at_batch() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        let mut envelopes = vec![
            JobEnvelope::new(queue.clone(), TestJob {})?,
            JobEnvelope::new(queue.clone(), TestJob {})?,
        ];
        for envelope in &envelopes {
            assert!(envelope.meta.started_at.is_none());
            storage.enqueue(envelope.clone()).await?;
        }

        let before = chrono::Utc::now().timestamp_micros();
        storage.set_started_at_batch(&mut envelopes).await?;
        let after = chrono::Utc::now().timestamp_micros();

        let started_at = envelopes
            .first()
            .expect("batch should contain an envelope")
            .meta
            .started_at
            .expect("started_at should be set");
        assert!(started_at >= before);
        assert!(started_at <= after);

        for envelope in &envelopes {
            assert_eq!(envelope.meta.started_at, Some(started_at));
            let persisted = storage
                .get_job(&envelope.id)
                .await?
                .expect("job should exist");
            assert_eq!(persisted.meta.started_at, Some(started_at));
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_finish_with_success_batch() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        let envelopes = vec![
            JobEnvelope::new(queue.clone(), TestJob {})?,
            JobEnvelope::new(queue.clone(), TestJob {})?,
        ];
        for envelope in &envelopes {
            storage.enqueue(envelope.clone()).await?;
        }

        for envelope in &envelopes {
            assert_eq!(storage.dequeue(&queue).await?, Some(envelope.id.clone()));
        }

        let mut redis = storage.connection().await?;
        let processing_before: Vec<JobId> = (*redis)
            .lrange(storage.current_processing_queue(), 0, -1)
            .await?;
        assert_eq!(processing_before.len(), 2);
        drop(redis);

        storage.finish_with_success_batch(&envelopes).await?;

        for envelope in &envelopes {
            assert!(storage.get_job(&envelope.id).await?.is_none());
        }
        assert_eq!(storage.enqueued_count(&queue).await?, 0);
        assert_eq!(storage.jobs_count().await?, 0);

        let mut redis = storage.connection().await?;
        let processing_after: Vec<JobId> = (*redis)
            .lrange(storage.current_processing_queue(), 0, -1)
            .await?;
        assert!(processing_after.is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn test_enqueue_envelope() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        let now = chrono::Utc::now().timestamp_micros();
        let id = uuid::Uuid::new_v4().to_string();
        let envelope = JobEnvelope {
            id: id.clone(),
            queue: queue.clone(),
            job: crate::job_envelope::JobData {
                name: "MyWorker".to_string(),
                args: serde_json::json!({"key": "value"}),
            },
            meta: crate::job_envelope::JobMeta {
                id: id.clone(),
                on_demand: None,
                retries: 0,
                unique: false,
                alias_ids: Vec::new(),
                on_conflict: None,
                created_at: now,
                scheduled_at: now,
                deadline_at: None,
                started_at: None,
                state: None,
                resurrect: true,
                error: None,
                throttle_cost: None,
            },
        };

        let returned_id = storage.enqueue(envelope).await?.into_id();
        assert_eq!(returned_id, id);
        assert_eq!(storage.enqueued_count(&queue).await?, 1);

        let job = storage.get_job(&id).await?.expect("job should exist");
        assert_eq!(job.queue, queue);
        assert_eq!(job.job.name, "MyWorker");
        assert_eq!(job.job.args, serde_json::json!({"key": "value"}));
        assert_eq!(job.meta.retries, 0);
        assert!(job.meta.error.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_enqueue_in_envelope() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        let now = chrono::Utc::now().timestamp_micros();
        let id = uuid::Uuid::new_v4().to_string();
        let envelope = JobEnvelope {
            id: id.clone(),
            queue: queue.clone(),
            job: crate::job_envelope::JobData {
                name: "MyWorker".to_string(),
                args: serde_json::json!({"key": "value"}),
            },
            meta: crate::job_envelope::JobMeta {
                id: id.clone(),
                on_demand: None,
                retries: 0,
                unique: false,
                alias_ids: Vec::new(),
                on_conflict: None,
                created_at: now,
                scheduled_at: now,
                deadline_at: None,
                started_at: None,
                state: None,
                resurrect: true,
                error: None,
                throttle_cost: None,
            },
        };
        let delay = Duration::from_micros(750_123);
        let before = chrono::Utc::now().timestamp_micros();
        let returned_id = storage.enqueue_in(envelope, delay).await?.into_id();
        let after = chrono::Utc::now().timestamp_micros();
        assert_eq!(returned_id, id);
        assert_eq!(storage.enqueued_count(&queue).await?, 0);
        assert_eq!(storage.scheduled_count().await?, 1);

        let job = storage.get_job(&id).await?.expect("job should exist");
        assert_eq!(job.queue, queue);
        assert_eq!(job.job.name, "MyWorker");
        assert_eq!(job.job.args, serde_json::json!({"key": "value"}));

        let delay_us = i64::try_from(delay.as_micros())?;
        assert!((before..=after).contains(&(job.meta.scheduled_at - delay_us)));
        assert_eq!(job.meta.retries, 0);
        assert!(job.meta.error.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_enqueue_at_unique_skip_keeps_existing_occurrence() -> TestResult {
        #[derive(Serialize)]
        struct UniqueTestJob;

        impl crate::worker::Job for UniqueTestJob {
            fn unique_id(&self) -> Option<String> {
                Some("singleton".to_string())
            }
        }

        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();
        let envelope = JobEnvelope::new(queue, UniqueTestJob)?;
        let first_at = chrono::Utc::now() + chrono::Duration::seconds(60);
        let second_at = first_at + chrono::Duration::seconds(60);

        storage
            .enqueue_at(envelope.clone().with_scheduled_at(first_at))
            .await?;
        storage
            .enqueue_at(envelope.clone().with_scheduled_at(second_at))
            .await?;

        assert_eq!(storage.scheduled_count().await?, 1);
        let job = storage
            .get_job(&envelope.id)
            .await?
            .expect("first occurrence should remain scheduled");
        assert_eq!(job.meta.scheduled_at, first_at.timestamp_micros());

        Ok(())
    }

    #[tokio::test]
    async fn test_enqueue_at_unique_replace_envelope() -> TestResult {
        let storage = StorageInternal::new(redis_pool().await?, Some(random_string()));
        let queue = random_string();

        let now = chrono::Utc::now().timestamp_micros();
        let id = uuid::Uuid::new_v4().to_string();
        let envelope = JobEnvelope {
            id: id.clone(),
            queue: queue.clone(),
            job: crate::job_envelope::JobData {
                name: "MyWorker".to_string(),
                args: serde_json::json!({"key": "value"}),
            },
            meta: crate::job_envelope::JobMeta {
                id: id.clone(),
                on_demand: None,
                retries: 0,
                unique: true,
                alias_ids: Vec::new(),
                on_conflict: Some(JobConflictStrategy::Replace),
                created_at: now,
                scheduled_at: now,
                deadline_at: None,
                started_at: None,
                state: None,
                resurrect: true,
                error: None,
                throttle_cost: None,
            },
        };

        let first_at = chrono::Utc::now() + chrono::Duration::seconds(60);
        let second_at = first_at + chrono::Duration::seconds(60);

        storage
            .enqueue_at(envelope.clone().with_scheduled_at(first_at))
            .await?;
        let returned_id = storage
            .enqueue_at(envelope.with_scheduled_at(second_at))
            .await?
            .into_id();

        assert_eq!(returned_id, id);
        assert_eq!(storage.scheduled_count().await?, 1);
        assert_eq!(storage.enqueued_count(&queue).await?, 0);

        let job = storage.get_job(&id).await?.expect("job should exist");
        assert_eq!(job.meta.scheduled_at, second_at.timestamp_micros());

        Ok(())
    }

    #[tokio::test]
    async fn test_envelope_new_scheduled() -> TestResult {
        let queue = random_string();
        let delay_s = rand::rng().random_range(1..3600);
        let scheduled_at = chrono::Utc::now() + chrono::Duration::seconds(delay_s);

        let envelope = JobEnvelope::new_scheduled(queue.clone(), TestJob {}, scheduled_at)?;

        assert_eq!(envelope.meta.scheduled_at, scheduled_at.timestamp_micros());

        Ok(())
    }
}
