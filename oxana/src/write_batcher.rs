use std::future::Future;
use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::error::OxanaError;
use crate::job_envelope::{JobEnvelope, JobId};
use crate::runtime::Runtime;
use crate::storage_internal::is_transient_checkout_error;

const MAX_START_BATCH_ITEMS: usize = 64;
const MAX_START_ITEM_BYTES: usize = 32 * 1024;
const MAX_START_BATCH_BYTES: usize = 256 * 1024;

const MAX_ACK_BATCH_ITEMS: usize = 64;
const MAX_ACK_ITEM_BYTES: usize = 1024;
const MAX_ACK_BATCH_BYTES: usize = 16 * 1024;

/// Per-queue coalescer for individual-worker start (`HMSET`) and success-ack
/// (`finish_success.lua`) Redis writes.
///
/// Concurrent callers on the same queue join the currently open cohort ONLY
/// while its short-lived tracked flush task is acquiring a Redis connection.
/// Once the connection is obtained — or the cohort reaches its item/byte cap —
/// the cohort is sealed and detached before any Redis command is sent, so a
/// stalled Redis response never blocks subsequent cohorts on the same queue,
/// high concurrency forms multiple full cohorts instead of bypassing one-by-one,
/// and follower wakeups are completely decoupled from user handlers.
pub(crate) struct WorkerWriteBatcher {
    starts: Arc<BatcherLane<StartOp>>,
    acks: Arc<BatcherLane<AckOp>>,
}

impl WorkerWriteBatcher {
    pub(crate) fn new() -> Self {
        Self {
            starts: Arc::new(BatcherLane::new(
                StartOp,
                MAX_START_BATCH_ITEMS,
                MAX_START_ITEM_BYTES,
                MAX_START_BATCH_BYTES,
            )),
            acks: Arc::new(BatcherLane::new(
                AckOp,
                MAX_ACK_BATCH_ITEMS,
                MAX_ACK_ITEM_BYTES,
                MAX_ACK_BATCH_BYTES,
            )),
        }
    }

    /// Durably persists `started_at` (and any cleared state) for one individual
    /// job before its handler runs, coalescing concurrent callers on the same
    /// queue into one `HMSET`.
    pub(crate) async fn start<DT>(
        &self,
        runtime: &Arc<Runtime<DT>>,
        envelope: &mut JobEnvelope,
    ) -> Result<(), OxanaError>
    where
        DT: 'static,
    {
        let now = chrono::Utc::now().timestamp_micros();
        envelope.meta.started_at = Some(now);
        let payload = serde_json::to_string(envelope)?;
        let item = (envelope.id.clone(), payload);
        let item_bytes = item.0.len().saturating_add(item.1.len());
        self.starts.submit(runtime, item, item_bytes).await
    }

    /// Durably acknowledges one completed individual job before its concurrency
    /// permit is released, coalescing concurrent callers on the same queue into
    /// one `finish_success.lua` call.
    pub(crate) async fn ack<DT>(
        &self,
        runtime: &Arc<Runtime<DT>>,
        job_id: JobId,
    ) -> Result<(), OxanaError>
    where
        DT: 'static,
    {
        let item_bytes = job_id.len();
        self.acks.submit(runtime, job_id, item_bytes).await
    }

    #[cfg(test)]
    pub(crate) fn open_start_len(&self) -> usize {
        self.starts.open_len()
    }

    #[cfg(test)]
    pub(crate) fn open_ack_len(&self) -> usize {
        self.acks.open_len()
    }
}

trait WriteOp: Send + Sync + 'static {
    type Item: Send + 'static;
    type Conn: Send + 'static;

    const NAME: &'static str;

    fn deadline<DT: 'static>(&self, runtime: &Runtime<DT>) -> Result<Option<Instant>, OxanaError> {
        runtime.storage.internal.claimed_connection_deadline()
    }

    fn acquire<DT: 'static>(
        &self,
        runtime: &Runtime<DT>,
        deadline: Option<Instant>,
    ) -> impl Future<Output = Result<Self::Conn, OxanaError>> + Send;

    fn flush<DT: 'static>(
        &self,
        runtime: &Runtime<DT>,
        conn: &mut Self::Conn,
        items: &[Self::Item],
    ) -> impl Future<Output = Result<(), OxanaError>> + Send;
}

struct StartOp;

impl WriteOp for StartOp {
    type Item = (JobId, String);
    type Conn = deadpool_redis::Connection;

    const NAME: &'static str = "start";

    async fn acquire<DT: 'static>(
        &self,
        runtime: &Runtime<DT>,
        deadline: Option<Instant>,
    ) -> Result<Self::Conn, OxanaError> {
        runtime
            .storage
            .internal
            .claimed_connection_until("start", deadline)
            .await
    }

    async fn flush<DT: 'static>(
        &self,
        runtime: &Runtime<DT>,
        conn: &mut Self::Conn,
        items: &[Self::Item],
    ) -> Result<(), OxanaError> {
        runtime
            .storage
            .internal
            .update_jobs_serialized_w_conn(conn, items)
            .await
    }
}

struct AckOp;

impl WriteOp for AckOp {
    type Item = JobId;
    type Conn = deadpool_redis::Connection;

    const NAME: &'static str = "ack";

    async fn acquire<DT: 'static>(
        &self,
        runtime: &Runtime<DT>,
        deadline: Option<Instant>,
    ) -> Result<Self::Conn, OxanaError> {
        runtime
            .storage
            .internal
            .claimed_connection_until("acknowledge", deadline)
            .await
    }

    async fn flush<DT: 'static>(
        &self,
        runtime: &Runtime<DT>,
        conn: &mut Self::Conn,
        items: &[Self::Item],
    ) -> Result<(), OxanaError> {
        runtime
            .storage
            .internal
            .finish_with_success_ids_w_conn(conn, items.iter().map(String::as_str))
            .await
            .map(|_| ())
    }
}

type CohortHandle<T> = Arc<Mutex<OpenCohort<T>>>;
type OpenSlot<T> = Arc<Mutex<Option<CohortHandle<T>>>>;

struct EnqueuedCohort<T> {
    rx: oneshot::Receiver<CohortOutcome<T>>,
    spawn: Option<OpenCohortDetach<T>>,
}

struct BatcherLane<O: WriteOp> {
    op: O,
    max_items: usize,
    max_item_bytes: usize,
    max_batch_bytes: usize,
    open: OpenSlot<O::Item>,
}

struct OpenCohort<T> {
    bytes: usize,
    items: Vec<CohortEntry<T>>,
}

struct CohortEntry<T> {
    item: T,
    bytes: usize,
    deadline: Instant,
    tx: oneshot::Sender<CohortOutcome<T>>,
}

enum CohortOutcome<T> {
    Ok,
    /// Single-item cohort returned its concrete error directly.
    FailedExact(OxanaError),
    /// Multi-item cohort failed (root error already recorded on `runtime.fail`).
    Failed(String),
    /// Connection checkout failed before any Redis command was sent; caller
    /// retries directly using its remaining original checkout deadline.
    RetryDirect(T),
}

impl<T> OpenCohort<T> {
    fn prune_closed(&mut self) {
        self.items.retain(|entry| !entry.tx.is_closed());
        self.bytes = self
            .items
            .iter()
            .fold(0usize, |acc, entry| acc.saturating_add(entry.bytes));
    }
}

/// Owned guard created BEFORE spawning `run_cohort` so even cancellation before
/// the spawned task's very first poll detaches the open cohort and wakes waiters.
struct OpenCohortDetach<T> {
    open: OpenSlot<T>,
    cohort: CohortHandle<T>,
    detached: bool,
}

impl<T> OpenCohortDetach<T> {
    fn detach(&mut self) {
        if !self.detached {
            self.detached = true;
            let mut open = self.open.lock().unwrap_or_else(|err| err.into_inner());
            if open
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(current, &self.cohort))
            {
                *open = None;
            }
        }
    }

    fn take_entries(&mut self) -> Vec<CohortEntry<T>> {
        self.detach();
        let mut cohort = self.cohort.lock().unwrap_or_else(|err| err.into_inner());
        cohort.bytes = 0;
        std::mem::take(&mut cohort.items)
    }
}

impl<T> Drop for OpenCohortDetach<T> {
    fn drop(&mut self) {
        self.detach();
        let mut cohort = self.cohort.lock().unwrap_or_else(|err| err.into_inner());
        cohort.bytes = 0;
        cohort.items.clear();
    }
}

impl<O: WriteOp> BatcherLane<O> {
    fn new(op: O, max_items: usize, max_item_bytes: usize, max_batch_bytes: usize) -> Self {
        Self {
            op,
            max_items: max_items.max(1),
            max_item_bytes,
            max_batch_bytes,
            open: Arc::new(Mutex::new(None)),
        }
    }

    #[cfg(test)]
    fn open_len(&self) -> usize {
        let open = self.open.lock().unwrap_or_else(|err| err.into_inner());
        open.as_ref()
            .map_or(0, |cohort| cohort.lock().unwrap().items.len())
    }

    async fn submit<DT: 'static>(
        self: &Arc<Self>,
        runtime: &Arc<Runtime<DT>>,
        item: O::Item,
        item_bytes: usize,
    ) -> Result<(), OxanaError> {
        if runtime.force_cancel_token.is_cancelled() {
            return Err(OxanaError::ShutdownTimeout);
        }

        // When claimed-connection retries are disabled (`None`), bypass batching
        // entirely so each worker performs its own single checkout attempt.
        let Some(deadline) = self.op.deadline(runtime)? else {
            return self.run_direct(runtime, item, None).await;
        };

        // Oversize items bypass coalescing so large jobs never stall small ones
        // or serialize behind them.
        if item_bytes > self.max_item_bytes || item_bytes > self.max_batch_bytes {
            return self.run_direct(runtime, item, Some(deadline)).await;
        }

        let enqueued = self.enqueue_into_cohort(item, item_bytes, deadline);
        if let Some(detach) = enqueued.spawn {
            let lane = Arc::clone(self);
            let task_runtime = Arc::clone(runtime);
            runtime.spawn(async move {
                lane.run_cohort(task_runtime, detach, deadline).await;
            });
        }

        match enqueued.rx.await {
            Ok(CohortOutcome::Ok) => Ok(()),
            Ok(CohortOutcome::FailedExact(error)) => Err(error),
            Ok(CohortOutcome::Failed(msg)) => Err(OxanaError::GenericError(msg)),
            Ok(CohortOutcome::RetryDirect(item)) => {
                if runtime.force_cancel_token.is_cancelled() {
                    return Err(OxanaError::ShutdownTimeout);
                }
                self.run_direct(runtime, item, Some(deadline)).await
            }
            Err(_) => {
                if runtime.force_cancel_token.is_cancelled() {
                    return Err(OxanaError::ShutdownTimeout);
                }
                // The flush task was cancelled/dropped mid-write; the Redis command
                // may have been sent, so never replay an ambiguous write.
                Err(OxanaError::GenericError(format!(
                    "Batched {} write cancelled before acknowledgment",
                    O::NAME
                )))
            }
        }
    }

    fn enqueue_into_cohort(
        &self,
        item: O::Item,
        item_bytes: usize,
        deadline: Instant,
    ) -> EnqueuedCohort<O::Item> {
        let mut open = self.open.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(cohort_arc) = open.as_ref() {
            let mut cohort = cohort_arc.lock().unwrap_or_else(|err| err.into_inner());
            if cohort.items.len() >= self.max_items
                || cohort.bytes.saturating_add(item_bytes) > self.max_batch_bytes
            {
                cohort.prune_closed();
            }
            if cohort.items.len() < self.max_items
                && cohort.bytes.saturating_add(item_bytes) <= self.max_batch_bytes
            {
                let (tx, rx) = oneshot::channel();
                cohort.bytes = cohort.bytes.saturating_add(item_bytes);
                cohort.items.push(CohortEntry {
                    item,
                    bytes: item_bytes,
                    deadline,
                    tx,
                });
                let full =
                    cohort.items.len() >= self.max_items || cohort.bytes >= self.max_batch_bytes;
                drop(cohort);
                if full {
                    *open = None;
                }
                return EnqueuedCohort { rx, spawn: None };
            }
            // Existing cohort cannot fit this item: seal it and open a fresh one.
            drop(cohort);
            *open = None;
        }

        let (tx, rx) = oneshot::channel();
        let cohort = Arc::new(Mutex::new(OpenCohort {
            bytes: item_bytes,
            items: vec![CohortEntry {
                item,
                bytes: item_bytes,
                deadline,
                tx,
            }],
        }));
        let full = 1 >= self.max_items || item_bytes >= self.max_batch_bytes;
        if !full {
            *open = Some(Arc::clone(&cohort));
        }
        EnqueuedCohort {
            rx,
            spawn: Some(OpenCohortDetach {
                open: Arc::clone(&self.open),
                cohort,
                detached: full,
            }),
        }
    }

    async fn run_direct<DT: 'static>(
        &self,
        runtime: &Runtime<DT>,
        item: O::Item,
        deadline: Option<Instant>,
    ) -> Result<(), OxanaError> {
        let mut conn = tokio::select! {
            biased;
            _ = runtime.force_cancel_token.cancelled() => return Err(OxanaError::ShutdownTimeout),
            result = self.op.acquire(runtime, deadline) => result?,
        };
        if runtime.force_cancel_token.is_cancelled() {
            return Err(OxanaError::ShutdownTimeout);
        }
        self.op
            .flush(runtime, &mut conn, std::slice::from_ref(&item))
            .await
    }

    async fn run_cohort<DT: 'static>(
        &self,
        runtime: Arc<Runtime<DT>>,
        mut detach: OpenCohortDetach<O::Item>,
        leader_deadline: Instant,
    ) {
        // Group ONLY while obtaining the Redis connection.
        let conn_result = self.op.acquire(&runtime, Some(leader_deadline)).await;

        // Seal and detach BEFORE any Redis write so a stalled response never
        // blocks subsequent cohorts on this queue.
        let entries = detach.take_entries();
        if runtime.force_cancel_token.is_cancelled() {
            return;
        }

        let mut live = entries
            .into_iter()
            .filter(|entry| !entry.tx.is_closed())
            .collect::<Vec<_>>();
        if live.is_empty() {
            return;
        }

        let mut conn = match conn_result {
            Ok(conn) => conn,
            Err(error) => {
                // No Redis write was sent. Only let later peers retry directly
                // after an exhausted transient checkout error; never retry
                // permanent checkout errors (e.g., closed pool, auth errors).
                let now = Instant::now();
                let exhausted_transient =
                    is_transient_checkout_error(&error) && now >= leader_deadline;
                let any_failed =
                    !exhausted_transient || live.iter().any(|entry| entry.deadline <= now);
                if !any_failed {
                    // Original leader dropped before transient checkout timed out;
                    // surviving late peers still have their own checkout budget.
                    for entry in live {
                        let _ = entry.tx.send(CohortOutcome::RetryDirect(entry.item));
                    }
                    return;
                }
                if live.len() == 1 {
                    if let Some(only) = live.pop() {
                        let _ = only.tx.send(CohortOutcome::FailedExact(error));
                    }
                    return;
                }
                let msg = format!("Batched {} write failed: {error}", O::NAME);
                runtime.fail(error);
                for entry in live {
                    if exhausted_transient && entry.deadline > now {
                        let _ = entry.tx.send(CohortOutcome::RetryDirect(entry.item));
                    } else {
                        let _ = entry.tx.send(CohortOutcome::Failed(msg.clone()));
                    }
                }
                return;
            }
        };

        let (items, txs): (Vec<_>, Vec<_>) =
            live.into_iter().map(|entry| (entry.item, entry.tx)).unzip();
        match self.op.flush(&runtime, &mut conn, &items).await {
            Ok(()) => {
                for tx in txs {
                    let _ = tx.send(CohortOutcome::Ok);
                }
            }
            Err(error) => {
                if txs.len() == 1 {
                    if let Some(tx) = txs.into_iter().next() {
                        let _ = tx.send(CohortOutcome::FailedExact(error));
                    }
                } else {
                    let msg = format!("Batched {} write failed: {error}", O::NAME);
                    runtime.fail(error);
                    for tx in txs {
                        let _ = tx.send(CohortOutcome::Failed(msg.clone()));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Storage;
    use crate::config::{Config, RuntimeSettings};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use testresult::TestResult;
    use tokio::sync::Notify;

    fn test_runtime() -> Arc<Runtime<()>> {
        let storage = Storage::builder()
            .build_from_redis_url("redis://127.0.0.1/0")
            .expect("test storage should build");
        Arc::new(Runtime::new(storage, Config::new(), RuntimeSettings::new()))
    }

    #[derive(Clone)]
    struct MockControl {
        acquire_gate: Option<(Arc<Notify>, Arc<Notify>)>,
        gate_all_acquires: bool,
        acquire_entered_count: Arc<AtomicUsize>,
        acquire_error_on_call: Option<usize>,
        acquire_permanent_error: bool,
        flush_gate_on_call: Option<(usize, Arc<Notify>, Arc<Notify>)>,
        flush_error: bool,
        retry_window: Option<Duration>,
        acquire_calls: Arc<AtomicUsize>,
        batches: Arc<Mutex<Vec<Vec<String>>>>,
        deadlines: Arc<Mutex<Vec<Option<Instant>>>>,
    }

    impl Default for MockControl {
        fn default() -> Self {
            Self {
                acquire_gate: None,
                gate_all_acquires: false,
                acquire_entered_count: Arc::default(),
                acquire_error_on_call: None,
                acquire_permanent_error: false,
                flush_gate_on_call: None,
                flush_error: false,
                retry_window: Some(Duration::from_secs(2)),
                acquire_calls: Arc::default(),
                batches: Arc::default(),
                deadlines: Arc::default(),
            }
        }
    }

    struct MockOp(MockControl);

    impl WriteOp for MockOp {
        type Item = String;
        type Conn = usize;

        const NAME: &'static str = "mock";

        fn deadline<DT: 'static>(
            &self,
            _runtime: &Runtime<DT>,
        ) -> Result<Option<Instant>, OxanaError> {
            Ok(self.0.retry_window.map(|window| Instant::now() + window))
        }

        async fn acquire<DT: 'static>(
            &self,
            _runtime: &Runtime<DT>,
            deadline: Option<Instant>,
        ) -> Result<Self::Conn, OxanaError> {
            let call = self.0.acquire_calls.fetch_add(1, Ordering::SeqCst) + 1;
            self.0.deadlines.lock().unwrap().push(deadline);
            if (self.0.gate_all_acquires || call == 1)
                && let Some((entered, release)) = &self.0.acquire_gate
            {
                self.0.acquire_entered_count.fetch_add(1, Ordering::SeqCst);
                entered.notify_waiters();
                release.notified().await;
            }
            if self.0.acquire_error_on_call == Some(call) {
                let pool_err = if self.0.acquire_permanent_error {
                    deadpool_redis::PoolError::Closed
                } else {
                    deadpool_redis::PoolError::Timeout(deadpool_redis::TimeoutType::Create)
                };
                return Err(OxanaError::from(pool_err));
            }
            if let Some(deadline) = deadline
                && deadline <= Instant::now()
            {
                return Err(OxanaError::from(deadpool_redis::PoolError::Timeout(
                    deadpool_redis::TimeoutType::Create,
                )));
            }
            Ok(call)
        }

        async fn flush<DT: 'static>(
            &self,
            _runtime: &Runtime<DT>,
            conn: &mut Self::Conn,
            items: &[Self::Item],
        ) -> Result<(), OxanaError> {
            self.0.batches.lock().unwrap().push(items.to_vec());
            if let Some((target_call, entered, release)) = &self.0.flush_gate_on_call
                && *conn == *target_call
            {
                entered.notify_one();
                release.notified().await;
            }
            if self.0.flush_error {
                return Err(OxanaError::from(deadpool_redis::PoolError::Closed));
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn idle_submit_runs_immediately_without_waiting() -> TestResult {
        let runtime = test_runtime();
        let ctrl = MockControl::default();
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 64, 1024, 4096));

        lane.submit(&runtime, "job-1".to_string(), 5).await?;
        runtime.tasks.close();
        runtime.tasks.wait().await;

        assert_eq!(
            *ctrl.batches.lock().unwrap(),
            vec![vec!["job-1".to_string()]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn sealing_full_cohorts_batches_12_items_into_exactly_3x4() -> TestResult {
        let runtime = test_runtime();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ctrl = MockControl {
            acquire_gate: Some((Arc::clone(&entered), Arc::clone(&release))),
            gate_all_acquires: true,
            ..Default::default()
        };
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 4, 100, 100));

        let mut handles = Vec::new();
        for cohort_idx in 0..3 {
            let base = cohort_idx * 4;
            for offset in 0..4 {
                let id = base + offset;
                let runtime = Arc::clone(&runtime);
                let task_lane = Arc::clone(&lane);
                handles.push(tokio::spawn(async move {
                    task_lane.submit(&runtime, id.to_string(), 1).await
                }));
                if offset < 3 {
                    let expected = offset + 1;
                    tokio::time::timeout(Duration::from_secs(1), async {
                        while lane.open_len() < expected {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await?;
                } else {
                    // 4th item seals the cohort immediately.
                    tokio::time::timeout(Duration::from_secs(1), async {
                        while lane.open.lock().unwrap().is_some() {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await?;
                }
            }
        }

        // Wait until all 3 cohort flush tasks have entered acquire.
        tokio::time::timeout(Duration::from_secs(1), async {
            while ctrl.acquire_entered_count.load(Ordering::SeqCst) < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        release.notify_waiters();
        for handle in handles {
            tokio::time::timeout(Duration::from_secs(1), handle).await???;
        }
        runtime.tasks.close();
        runtime.tasks.wait().await;

        let batches = ctrl.batches.lock().unwrap();
        assert_eq!(batches.len(), 3);
        assert!(batches.iter().all(|b| b.len() == 4));
        Ok(())
    }

    #[tokio::test]
    async fn same_queue_stalled_response_does_not_block_next_cohort() -> TestResult {
        let runtime = test_runtime();
        let flush_entered = Arc::new(Notify::new());
        let flush_release = Arc::new(Notify::new());
        let ctrl = MockControl {
            flush_gate_on_call: Some((1, Arc::clone(&flush_entered), Arc::clone(&flush_release))),
            ..Default::default()
        };
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 64, 100, 100));

        let stalled = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "stalled".to_string(), 7).await }
        });
        tokio::time::timeout(Duration::from_secs(1), flush_entered.notified()).await?;

        tokio::time::timeout(
            Duration::from_secs(1),
            lane.submit(&runtime, "fast".to_string(), 4),
        )
        .await??;

        flush_release.notify_one();
        tokio::time::timeout(Duration::from_secs(1), stalled).await???;
        runtime.tasks.close();
        runtime.tasks.wait().await;

        assert_eq!(
            *ctrl.batches.lock().unwrap(),
            vec![vec!["stalled".to_string()], vec!["fast".to_string()]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn oversize_item_bypasses_cohort_directly() -> TestResult {
        let runtime = test_runtime();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ctrl = MockControl {
            acquire_gate: Some((Arc::clone(&entered), Arc::clone(&release))),
            ..Default::default()
        };
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 64, 10, 64));

        let small = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "small".to_string(), 5).await }
        });
        tokio::time::timeout(Duration::from_secs(1), entered.notified()).await?;

        let large = "x".repeat(20);
        tokio::time::timeout(
            Duration::from_secs(1),
            lane.submit(&runtime, large.clone(), large.len()),
        )
        .await??;

        release.notify_one();
        tokio::time::timeout(Duration::from_secs(1), small).await???;
        runtime.tasks.close();
        runtime.tasks.wait().await;

        assert_eq!(
            *ctrl.batches.lock().unwrap(),
            vec![vec![large], vec!["small".to_string()]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_leader_task_does_not_delay_follower_wakeup() -> TestResult {
        let runtime = test_runtime();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ctrl = MockControl {
            acquire_gate: Some((Arc::clone(&entered), Arc::clone(&release))),
            ..Default::default()
        };
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 64, 100, 100));

        let leader = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "leader".to_string(), 6).await }
        });
        tokio::time::timeout(Duration::from_secs(1), entered.notified()).await?;

        let follower = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "follower".to_string(), 8).await }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while lane.open_len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        leader.abort();
        let _ = leader.await;
        release.notify_one();

        tokio::time::timeout(Duration::from_secs(1), follower).await???;
        runtime.tasks.close();
        runtime.tasks.wait().await;

        assert_eq!(
            *ctrl.batches.lock().unwrap(),
            vec![vec!["follower".to_string()]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn disabled_retries_bypasses_batching_so_each_job_gets_single_attempt() -> TestResult {
        let runtime = test_runtime();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ctrl = MockControl {
            acquire_gate: Some((Arc::clone(&entered), Arc::clone(&release))),
            acquire_error_on_call: Some(1),
            retry_window: None,
            ..Default::default()
        };
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 64, 100, 100));

        // First caller bypasses batching (open_len stays 0) and fails its single attempt.
        let first = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "a".to_string(), 1).await }
        });
        tokio::time::timeout(Duration::from_secs(1), entered.notified()).await?;
        assert_eq!(lane.open_len(), 0);

        // Second caller also bypasses batching and gets its own independent single attempt!
        lane.submit(&runtime, "b".to_string(), 1).await?;

        release.notify_one();
        assert!(matches!(first.await?, Err(OxanaError::Pool(_))));
        runtime.tasks.close();
        runtime.tasks.wait().await;

        assert_eq!(ctrl.acquire_calls.load(Ordering::SeqCst), 2);
        assert_eq!(*ctrl.batches.lock().unwrap(), vec![vec!["b".to_string()]]);
        Ok(())
    }

    #[tokio::test]
    async fn permanent_checkout_error_never_retries_followers_even_when_next_acquire_would_succeed()
    -> TestResult {
        let runtime = test_runtime();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ctrl = MockControl {
            acquire_gate: Some((Arc::clone(&entered), Arc::clone(&release))),
            acquire_error_on_call: Some(1),
            acquire_permanent_error: true,
            retry_window: Some(Duration::from_secs(2)),
            ..Default::default()
        };
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 64, 100, 100));

        let leader = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "leader".to_string(), 6).await }
        });
        tokio::time::timeout(Duration::from_secs(1), entered.notified()).await?;

        let follower = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "late".to_string(), 4).await }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while lane.open_len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        // Call 1 returns permanent PoolError::Closed while Call 2 would succeed
        // and follower's deadline is still ~2s in the future: must NOT retry!
        release.notify_one();
        assert!(leader.await?.is_err());
        assert!(follower.await?.is_err());
        runtime.tasks.close();
        runtime.tasks.wait().await;

        assert_eq!(ctrl.acquire_calls.load(Ordering::SeqCst), 1);
        assert!(ctrl.batches.lock().unwrap().is_empty());
        let Some(OxanaError::Pool(error)) = runtime.take_shutdown_error() else {
            panic!("expected concrete permanent Pool error");
        };
        assert!(matches!(
            error.downcast_ref::<deadpool_redis::PoolError>(),
            Some(deadpool_redis::PoolError::Closed)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn checkout_failure_preserves_each_callers_absolute_deadline() -> TestResult {
        let runtime = test_runtime();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ctrl = MockControl {
            acquire_gate: Some((Arc::clone(&entered), Arc::clone(&release))),
            acquire_error_on_call: Some(1),
            retry_window: Some(Duration::from_millis(200)),
            ..Default::default()
        };
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 64, 100, 100));

        tokio::time::pause();
        let leader = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "leader".to_string(), 6).await }
        });
        entered.notified().await;

        let early = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "early".to_string(), 5).await }
        });
        while lane.open_len() < 2 {
            tokio::task::yield_now().await;
        }

        tokio::time::advance(Duration::from_millis(150)).await;
        let late = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "late".to_string(), 4).await }
        });
        while lane.open_len() < 3 {
            tokio::task::yield_now().await;
        }

        tokio::time::advance(Duration::from_millis(50)).await;
        let expected_late_deadline = Instant::now() + Duration::from_millis(150);
        release.notify_one();

        assert!(leader.await?.is_err());
        assert!(early.await?.is_err());
        late.await??;

        runtime.tasks.close();
        runtime.tasks.wait().await;

        assert_eq!(ctrl.acquire_calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            ctrl.deadlines.lock().unwrap().get(1).copied().flatten(),
            Some(expected_late_deadline)
        );
        assert_eq!(
            *ctrl.batches.lock().unwrap(),
            vec![vec!["late".to_string()]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn late_follower_keeps_deadline_when_original_leader_drops() -> TestResult {
        let runtime = test_runtime();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ctrl = MockControl {
            acquire_gate: Some((Arc::clone(&entered), Arc::clone(&release))),
            acquire_error_on_call: Some(1),
            retry_window: Some(Duration::from_millis(200)),
            ..Default::default()
        };
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 64, 100, 100));

        tokio::time::pause();
        let leader = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "leader".to_string(), 6).await }
        });
        entered.notified().await;

        tokio::time::advance(Duration::from_millis(150)).await;
        let late = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "late".to_string(), 4).await }
        });
        while lane.open_len() < 2 {
            tokio::task::yield_now().await;
        }

        // Original leader drops; late follower is now the first live entry!
        leader.abort();
        let _ = leader.await;

        tokio::time::advance(Duration::from_millis(50)).await;
        let expected_late_deadline = Instant::now() + Duration::from_millis(150);
        release.notify_one();

        late.await??;
        runtime.tasks.close();
        runtime.tasks.wait().await;

        assert!(runtime.take_shutdown_error().is_none());
        assert_eq!(ctrl.acquire_calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            ctrl.deadlines.lock().unwrap().get(1).copied().flatten(),
            Some(expected_late_deadline)
        );
        assert_eq!(
            *ctrl.batches.lock().unwrap(),
            vec![vec!["late".to_string()]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn failed_sent_command_never_replays_and_records_root_error() -> TestResult {
        let runtime = test_runtime();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ctrl = MockControl {
            acquire_gate: Some((Arc::clone(&entered), Arc::clone(&release))),
            flush_error: true,
            ..Default::default()
        };
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 64, 100, 100));

        let leader = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "a".to_string(), 1).await }
        });
        tokio::time::timeout(Duration::from_secs(1), entered.notified()).await?;

        let follower = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "b".to_string(), 1).await }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while lane.open_len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        release.notify_one();
        assert!(leader.await?.is_err());
        assert!(follower.await?.is_err());
        runtime.tasks.close();
        runtime.tasks.wait().await;

        assert_eq!(ctrl.acquire_calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            *ctrl.batches.lock().unwrap(),
            vec![vec!["a".to_string(), "b".to_string()]]
        );
        assert!(runtime.cancel_token.is_cancelled());
        let Some(OxanaError::Pool(error)) = runtime.take_shutdown_error() else {
            panic!("expected concrete Pool error");
        };
        assert!(matches!(
            error.downcast_ref::<deadpool_redis::PoolError>(),
            Some(deadpool_redis::PoolError::Closed)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn force_cancel_detaches_open_cohort_and_wakes_all_waiters() -> TestResult {
        let runtime = test_runtime();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ctrl = MockControl {
            acquire_gate: Some((Arc::clone(&entered), Arc::clone(&release))),
            ..Default::default()
        };
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 64, 100, 100));

        let first = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "a".to_string(), 1).await }
        });
        tokio::time::timeout(Duration::from_secs(1), entered.notified()).await?;

        let second = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "b".to_string(), 1).await }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while lane.open_len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        runtime.force_cancel_token.cancel();
        let res1 = tokio::time::timeout(Duration::from_secs(1), first).await??;
        let res2 = tokio::time::timeout(Duration::from_secs(1), second).await??;
        runtime.tasks.close();
        tokio::time::timeout(Duration::from_secs(1), runtime.tasks.wait()).await?;

        assert!(matches!(res1, Err(OxanaError::ShutdownTimeout)));
        assert!(matches!(res2, Err(OxanaError::ShutdownTimeout)));
        assert_eq!(lane.open_len(), 0);
        assert_eq!(ctrl.acquire_calls.load(Ordering::SeqCst), 1);
        assert!(ctrl.batches.lock().unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn owned_detach_guard_cleans_open_cohort_even_if_dropped_before_first_poll() -> TestResult
    {
        let ctrl = MockControl::default();
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl), 64, 100, 100));
        let enqueued = lane.enqueue_into_cohort("a".to_string(), 1, Instant::now());
        assert_eq!(lane.open_len(), 1);
        // Simulate force-cancel dropping the spawned task before its first poll.
        drop(enqueued.spawn);
        assert_eq!(lane.open_len(), 0);
        assert!(enqueued.rx.await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_follower_is_pruned_and_reclaims_byte_budget() -> TestResult {
        let runtime = test_runtime();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ctrl = MockControl {
            acquire_gate: Some((Arc::clone(&entered), Arc::clone(&release))),
            ..Default::default()
        };
        let lane = Arc::new(BatcherLane::new(MockOp(ctrl.clone()), 3, 10, 10));

        let first = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "a".to_string(), 1).await }
        });
        tokio::time::timeout(Duration::from_secs(1), entered.notified()).await?;

        let cancelled = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "12345678".to_string(), 8).await }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while lane.open_len() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        cancelled.abort();
        let _ = cancelled.await;

        let replacement = tokio::spawn({
            let runtime = Arc::clone(&runtime);
            let lane = Arc::clone(&lane);
            async move { lane.submit(&runtime, "bbbbbbbb".to_string(), 8).await }
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while lane.open.lock().unwrap().as_ref().is_some_and(|c| {
                c.lock()
                    .unwrap()
                    .items
                    .iter()
                    .filter(|e| !e.tx.is_closed())
                    .count()
                    < 2
            }) {
                tokio::task::yield_now().await;
            }
        })
        .await?;

        release.notify_one();
        first.await??;
        replacement.await??;
        runtime.tasks.close();
        runtime.tasks.wait().await;

        assert_eq!(
            *ctrl.batches.lock().unwrap(),
            vec![vec!["a".to_string(), "bbbbbbbb".to_string()]]
        );
        Ok(())
    }
}
