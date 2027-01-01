use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use tokio::sync::Notify;
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

use crate::queue::{QueueRuntimeConfig, QueueState};
use crate::write_batcher::WorkerWriteBatcher;

pub struct QueueControlsMap {
    inner: HashMap<String, Arc<QueueControl>>,
}

impl QueueControlsMap {
    pub fn new() -> Self {
        Self {
            inner: HashMap::new(),
        }
    }

    pub fn get_or_create(&mut self, key: String, config: QueueRuntimeConfig) -> Arc<QueueControl> {
        Arc::clone(
            self.inner
                .entry(key)
                .or_insert_with(|| Arc::new(QueueControl::new(config))),
        )
    }

    /// Leave only newly discovered names in `ready` and return the retired ones.
    pub fn reconcile(&mut self, ready: &mut HashSet<String>, grace: Duration) -> HashSet<String> {
        let now = Instant::now();
        let mut retired = HashSet::new();
        self.inner.retain(|key, control| {
            if !control.retire_if_idle(ready.remove(key), now, grace) {
                return true;
            }
            retired.insert(key.clone());
            false
        });
        retired
    }

    #[cfg(test)]
    pub fn busy_count(&self) -> usize {
        self.inner
            .values()
            .map(|control| control.active_count())
            .sum()
    }
}

pub struct QueueControl {
    inner: Mutex<QueueControlState>,
    notify: Notify,
    pub(crate) retired: CancellationToken,
    write_batcher: OnceLock<Arc<WorkerWriteBatcher>>,
}

struct QueueControlState {
    concurrency: usize,
    active: usize,
    queue_state: QueueState,
    // Guard acquisition under this lock without locking the wakeup token on every claim.
    retired: bool,
    idle_since: Option<Instant>,
}

pub struct QueuePermit {
    control: Arc<QueueControl>,
    // Empty polls and spare prefetch permits must not renew the grace period.
    pub(crate) claimed: bool,
}

impl QueuePermit {
    pub(crate) fn write_batcher(&self) -> &Arc<WorkerWriteBatcher> {
        self.control.write_batcher()
    }
}

impl std::fmt::Debug for QueuePermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueuePermit").finish_non_exhaustive()
    }
}

impl QueueControl {
    fn new(config: QueueRuntimeConfig) -> Self {
        Self {
            inner: Mutex::new(QueueControlState {
                concurrency: config.concurrency.unwrap_or(1),
                active: 0,
                queue_state: config.state,
                retired: false,
                idle_since: None,
            }),
            notify: Notify::new(),
            retired: CancellationToken::new(),
            write_batcher: OnceLock::new(),
        }
    }

    pub(crate) fn write_batcher(&self) -> &Arc<WorkerWriteBatcher> {
        self.write_batcher
            .get_or_init(|| Arc::new(WorkerWriteBatcher::new()))
    }

    pub async fn acquire(self: &Arc<Self>) -> QueuePermit {
        loop {
            let notified = self.notify.notified();
            if let Some(permit) = self.try_acquire() {
                return permit;
            }
            notified.await;
        }
    }

    pub fn try_acquire(self: &Arc<Self>) -> Option<QueuePermit> {
        let mut state = self.lock_state();
        if state.retired || !state.queue_state.is_active() || state.active >= state.concurrency {
            return None;
        }
        state.active += 1;
        Some(QueuePermit {
            control: Arc::clone(self),
            claimed: false,
        })
    }

    fn retire_if_idle(&self, ready: bool, now: Instant, grace: Duration) -> bool {
        // Serialize with try_acquire. Even a claim still awaiting its Redis
        // reply owns a permit, and a retired control can never claim again.
        let mut state = self.lock_state();
        if ready {
            state.idle_since = None;
            return false;
        }
        if state.active != 0 || now.duration_since(*state.idle_since.get_or_insert(now)) < grace {
            return false;
        }
        state.retired = true;
        drop(state);
        self.retired.cancel();
        true
    }

    pub fn apply_config(&self, config: QueueRuntimeConfig) {
        {
            let mut state = self.lock_state();
            if let Some(concurrency) = config.concurrency {
                state.concurrency = concurrency;
            }
            state.queue_state = config.state;
        }
        self.notify.notify_waiters();
    }

    #[cfg(test)]
    fn active_count(&self) -> usize {
        self.lock_state().active
    }

    fn release(&self, claimed: bool) {
        {
            let mut state = self.lock_state();
            state.active = state.active.saturating_sub(1);
            // A whole job can arrive and finish between discovery passes.
            if claimed {
                state.idle_since = None;
            }
        }
        self.notify.notify_waiters();
    }

    fn lock_state(&self) -> MutexGuard<'_, QueueControlState> {
        self.inner.lock().unwrap_or_else(|err| err.into_inner())
    }
}

impl Drop for QueuePermit {
    fn drop(&mut self) {
        self.control.release(self.claimed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::timeout;

    #[tokio::test(start_paused = true)]
    async fn ready_queue_restarts_default_idle_grace_but_empty_polls_do_not() {
        let grace = crate::config::RuntimeSettings::new().dynamic_queue_idle_grace;
        assert_eq!(grace, Duration::from_secs(30));
        let mut controls = QueueControlsMap::new();
        let key = "queue#one".to_owned();
        let control = controls.get_or_create(key.clone(), QueueRuntimeConfig::new(1));
        let mut ready = HashSet::new();
        assert!(controls.reconcile(&mut ready, grace).is_empty());

        tokio::time::advance(grace).await;
        ready.insert(key.clone());
        assert!(controls.reconcile(&mut ready, grace).is_empty());
        assert!(ready.is_empty());
        assert!(controls.reconcile(&mut ready, grace).is_empty());

        tokio::time::advance(grace - Duration::from_millis(1)).await;
        drop(control.acquire().await);
        assert!(controls.reconcile(&mut ready, grace).is_empty());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(controls.reconcile(&mut ready, grace), HashSet::from([key]));
        assert!(control.retired.is_cancelled());
    }

    #[tokio::test]
    async fn only_missing_idle_children_retire_and_stale_controls_stay_closed() {
        let mut controls = QueueControlsMap::new();
        let key = "queue#one".to_owned();
        let control = controls.get_or_create(key.clone(), QueueRuntimeConfig::new(1));
        let permit = control.acquire().await;
        assert!(
            controls
                .reconcile(&mut HashSet::new(), Duration::ZERO)
                .is_empty()
        );
        drop(permit);

        control.apply_config(QueueRuntimeConfig {
            concurrency: Some(1),
            state: QueueState::Paused,
        });
        let mut ready = HashSet::from([key.clone()]);
        assert!(controls.reconcile(&mut ready, Duration::ZERO).is_empty());
        assert!(ready.is_empty());
        assert!(!control.retired.is_cancelled());

        assert_eq!(
            controls.reconcile(&mut ready, Duration::ZERO),
            HashSet::from([key.clone()])
        );
        assert!(control.retired.is_cancelled());
        // A config read can finish after retirement and a new enqueue can
        // race the scan that missed this child.
        control.apply_config(QueueRuntimeConfig::new(1));
        assert!(control.try_acquire().is_none());
        ready.insert(key.clone());
        assert!(controls.reconcile(&mut ready, Duration::ZERO).is_empty());
        assert!(ready.contains(&key));
        let replacement = controls.get_or_create(key, QueueRuntimeConfig::new(1));
        assert!(replacement.try_acquire().is_some());
    }

    #[tokio::test]
    async fn paused_control_blocks_until_active() {
        let control = Arc::new(QueueControl::new(QueueRuntimeConfig {
            concurrency: Some(1),
            state: QueueState::Paused,
        }));

        assert!(
            timeout(Duration::from_millis(20), control.acquire())
                .await
                .is_err()
        );

        control.apply_config(QueueRuntimeConfig::new(1));

        assert!(
            timeout(Duration::from_millis(20), control.acquire())
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn reducing_concurrency_waits_for_active_permits_to_finish() {
        let control = Arc::new(QueueControl::new(QueueRuntimeConfig::new(2)));

        let first = control.acquire().await;
        let second = control.acquire().await;

        control.apply_config(QueueRuntimeConfig::new(1));

        assert!(
            timeout(Duration::from_millis(20), control.acquire())
                .await
                .is_err()
        );

        drop(second);
        assert!(
            timeout(Duration::from_millis(20), control.acquire())
                .await
                .is_err()
        );

        drop(first);
        assert!(
            timeout(Duration::from_millis(20), control.acquire())
                .await
                .is_ok()
        );
    }
}
