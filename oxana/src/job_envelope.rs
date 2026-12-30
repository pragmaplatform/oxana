use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::OxanaError;
use crate::worker::Job;

pub type JobId = String;

/// Resolves the deterministic ID used by a unique job.
pub trait UniqueJobId {
    /// Returns the job ID, or [`None`] when a [`Job`] does not define a unique ID.
    fn unique_job_id(&self) -> Option<JobId>;
}

impl UniqueJobId for JobId {
    fn unique_job_id(&self) -> Option<JobId> {
        Some(self.clone())
    }
}

impl<T: Job + 'static> UniqueJobId for T {
    fn unique_job_id(&self) -> Option<JobId> {
        self.unique_id()
            .map(|unique_id| named_id(T::name(), &unique_id))
    }
}

fn named_id(name: &str, unique_id: &str) -> JobId {
    format!("{name}/{unique_id}")
}

// Evaluate a custom unique_id hook only once, including for names and keys containing '/'.
fn enqueue_ids<T: Job + 'static>(job: &T) -> (Option<JobId>, Vec<JobId>) {
    let Some(key) = job.unique_id() else {
        return (None, Vec::new());
    };
    let mut aliases = Vec::new();
    for &name in T::aliases() {
        if name != T::name() {
            let id = named_id(name, &key);
            if !aliases.contains(&id) {
                aliases.push(id);
            }
        }
    }
    (Some(named_id(T::name(), &key)), aliases)
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct JobEnvelope {
    pub id: JobId,
    pub job: JobData,
    pub queue: String,
    pub meta: JobMeta,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct JobData {
    pub name: String,
    pub args: serde_json::Value,
}

pub(crate) fn retry_at(delay: std::time::Duration) -> i64 {
    let delay_us = i64::try_from(delay.as_micros()).unwrap_or(i64::MAX);
    Utc::now().timestamp_micros().saturating_add(delay_us)
}

fn default_resurrect() -> bool {
    true
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[non_exhaustive]
pub struct JobMeta {
    pub id: JobId,
    /// Whether this job was enqueued through the on-demand catalog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_demand: Option<bool>,
    pub retries: u32,
    pub unique: bool,
    // Only the incoming job type defines conflicts. Persisted jobs carry no alias policy.
    #[serde(skip)]
    pub(crate) alias_ids: Vec<JobId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub on_conflict: Option<JobConflictStrategy>,
    pub created_at: i64,
    #[serde(default)]
    pub scheduled_at: i64,
    /// Exclusive latest start in UTC Unix microseconds, fixed at initial enqueue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<serde_json::Value>,
    #[serde(default = "default_resurrect")]
    pub resurrect: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throttle_cost: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum JobConflictStrategy {
    #[default]
    Skip,
    /// Replace all pending matches under the canonical ID. If any match
    /// is claimed, leave all of them untouched.
    Replace,
}

impl JobEnvelope {
    pub(crate) fn conflict_ids(&self) -> impl Iterator<Item = &JobId> {
        std::iter::once(&self.id).chain(&self.meta.alias_ids)
    }

    pub(crate) fn new<T: Job + 'static>(queue: String, job: T) -> Result<Self, OxanaError> {
        let job_name = T::name().to_string();
        let (unique_job_id, alias_ids) = enqueue_ids(&job);
        let unique = unique_job_id.is_some();
        let resurrect = T::should_resurrect();
        let id = unique_job_id.unwrap_or_else(|| Uuid::new_v4().to_string());
        Ok(Self {
            id: id.clone(),
            queue,
            job: JobData {
                name: job_name,
                args: serde_json::to_value(&job)?,
            },
            meta: JobMeta {
                unique,
                alias_ids,
                on_conflict: unique.then(|| job.on_conflict()),
                resurrect,
                throttle_cost: job.throttle_cost(),
                ..JobMeta::for_enqueue(id, &job, None)?
            },
        })
    }

    pub(crate) fn new_scheduled<T: Job + 'static>(
        queue: String,
        job: T,
        scheduled_at: DateTime<Utc>,
    ) -> Result<Self, OxanaError> {
        Self::new(queue, job)?.schedule_initial(scheduled_at)
    }

    pub(crate) fn new_cron<T: Job + 'static>(
        queue: String,
        occurrence_id: String,
        job: &T,
        scheduled_at: i64,
        resurrect: bool,
    ) -> Result<(Self, bool), OxanaError> {
        let name = T::name().to_string();
        let on_conflict = job.on_conflict();
        if matches!(on_conflict, JobConflictStrategy::Replace) {
            return Err(OxanaError::GenericError(format!(
                "{name}: cron jobs do not support `on_conflict = Replace`; use `Skip`"
            )));
        }
        let (unique_job_id, alias_ids) = enqueue_ids(job);
        let (id, on_conflict, declared_unique) = match unique_job_id {
            Some(unique_job_id) => (unique_job_id, on_conflict, true),
            None => (occurrence_id, JobConflictStrategy::Skip, false),
        };
        Ok((
            Self {
                id: id.clone(),
                queue,
                job: JobData {
                    name,
                    args: serde_json::to_value(job)?,
                },
                meta: JobMeta {
                    unique: true,
                    alias_ids,
                    on_conflict: Some(on_conflict),
                    resurrect,
                    throttle_cost: job.throttle_cost(),
                    ..JobMeta::for_enqueue(id, job, Some(scheduled_at))?
                },
            },
            declared_unique,
        ))
    }

    pub(crate) fn with_delay(self, delay: std::time::Duration) -> Result<Self, OxanaError> {
        let time = chrono::TimeDelta::from_std(delay)
            .ok()
            .and_then(|delay| Utc::now().checked_add_signed(delay))
            .ok_or_else(|| OxanaError::ConfigError("Job delay is out of range".into()))?;
        self.schedule_initial(time)
    }

    fn schedule_initial(self, scheduled_at: DateTime<Utc>) -> Result<Self, OxanaError> {
        let job = self.with_scheduled_at(scheduled_at);
        job.meta.validate_schedule()?;
        Ok(job)
    }

    pub(crate) fn with_scheduled_at(mut self, scheduled_at: DateTime<Utc>) -> Self {
        let now = chrono::Utc::now().timestamp_micros();
        self.meta.scheduled_at = scheduled_at.timestamp_micros().max(now);
        self
    }

    pub(crate) fn with_error(mut self, error: String) -> Self {
        self.meta.error = Some(error);
        self
    }

    pub(crate) fn with_retries_incremented(mut self, error: String) -> Self {
        self.meta.id.clone_from(&self.id);
        self.meta.retries += 1;
        self.meta.started_at = None;
        self.with_error(error)
    }
}

impl JobMeta {
    /// Metadata for a new non-unique job. Timestamps are Unix microseconds.
    pub fn new(id: JobId, created_at: i64) -> Self {
        Self {
            id,
            on_demand: None,
            retries: 0,
            unique: false,
            alias_ids: Vec::new(),
            on_conflict: None,
            created_at,
            scheduled_at: created_at,
            deadline_at: None,
            started_at: None,
            state: None,
            resurrect: true,
            error: None,
            throttle_cost: None,
        }
    }

    pub(crate) fn for_enqueue(
        id: JobId,
        job: &impl Job,
        scheduled_at: Option<i64>,
    ) -> Result<Self, OxanaError> {
        let now = Utc::now();
        let mut meta = Self::new(id, now.timestamp_micros());
        if let Some(at) = scheduled_at {
            meta.scheduled_at = at.max(meta.created_at);
        }
        meta.deadline_at = match (job.expires_after(), job.deadline()) {
            (Some(_), Some(_)) => {
                return Err(OxanaError::ConfigError(
                    "expires_after and deadline are mutually exclusive".into(),
                ));
            }
            (Some(delay), None) => Some(
                chrono::TimeDelta::from_std(delay)
                    .ok()
                    .and_then(|delay| now.checked_add_signed(delay))
                    .ok_or_else(|| OxanaError::ConfigError("Job deadline is out of range".into()))?
                    .timestamp_micros(),
            ),
            (None, deadline) => deadline.map(|at| at.timestamp_micros()),
        };
        meta.validate_schedule()?;
        Ok(meta)
    }

    pub(crate) fn validate_schedule(&self) -> Result<(), OxanaError> {
        if self.expired_at(self.effective_scheduled_at_micros()) || self.expired() {
            return Err(OxanaError::InvalidDeadline);
        }
        Ok(())
    }

    pub(crate) fn expired_at(&self, at: i64) -> bool {
        self.deadline_at.is_some_and(|deadline| at >= deadline)
    }

    pub(crate) fn expired(&self) -> bool {
        self.deadline_at
            .is_some_and(|deadline| Utc::now().timestamp_micros() >= deadline)
    }

    pub fn created_at_secs(&self) -> i64 {
        self.created_at / 1000000
    }

    pub fn effective_scheduled_at_micros(&self) -> i64 {
        if self.scheduled_at > 0 {
            self.scheduled_at
        } else {
            self.created_at
        }
    }

    pub fn latency_micros(&self) -> i64 {
        let reference = self
            .started_at
            .unwrap_or_else(|| chrono::Utc::now().timestamp_micros());
        (reference - self.effective_scheduled_at_micros()).max(0)
    }

    pub fn latency_millis(&self) -> i64 {
        self.latency_micros() / 1000
    }

    pub fn scheduled_at(&self) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp_micros(self.scheduled_at).unwrap_or_else(Utc::now)
    }

    pub fn created_at(&self) -> DateTime<Utc> {
        DateTime::<Utc>::from_timestamp_micros(self.created_at).unwrap_or_else(Utc::now)
    }

    pub fn started_at(&self) -> Option<DateTime<Utc>> {
        self.started_at
            .and_then(DateTime::<Utc>::from_timestamp_micros)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_meta(scheduled_at: i64, started_at: Option<i64>) -> JobMeta {
        JobMeta {
            id: "test".to_string(),
            on_demand: None,
            retries: 0,
            unique: false,
            alias_ids: Vec::new(),
            on_conflict: None,
            created_at: scheduled_at,
            scheduled_at,
            deadline_at: None,
            started_at,
            state: None,
            resurrect: true,
            error: None,
            throttle_cost: None,
        }
    }

    #[test]
    fn test_started_at_none() {
        let meta = make_meta(1_000_000, None);
        assert!(meta.started_at().is_none());
    }

    #[test]
    fn on_demand_metadata_survives_serialization_and_retries() {
        #[derive(Serialize)]
        struct TestJob {}

        impl Job for TestJob {}

        let mut envelope = JobEnvelope::new("default".to_string(), TestJob {}).unwrap();
        assert_eq!(envelope.meta.on_demand, None);
        envelope.meta.on_demand = Some(true);

        let json = serde_json::to_string(&envelope).unwrap();
        let restored: JobEnvelope = serde_json::from_str(&json).unwrap();
        assert_eq!(restored.meta.on_demand, Some(true));
        assert_eq!(
            restored
                .with_retries_incremented("retry".to_string())
                .meta
                .on_demand,
            Some(true)
        );
    }

    #[test]
    fn absent_on_demand_metadata_is_omitted_and_defaults_to_none() {
        let json = serde_json::to_value(make_meta(1_000_000, None)).unwrap();
        assert!(json.get("on_demand").is_none());

        let meta: JobMeta = serde_json::from_value(json).unwrap();
        assert_eq!(meta.on_demand, None);
    }

    #[test]
    fn test_started_at_some() {
        let scheduled = 1_700_000_000_000_000i64;
        let started = scheduled + 5_500_000;
        let meta = make_meta(scheduled, Some(started));

        assert_eq!(
            meta.started_at().map(|t| t.timestamp_micros()),
            Some(started)
        );
    }

    #[test]
    fn test_latency_uses_started_at_when_available() {
        let scheduled = 1_700_000_000_000_000i64;
        let started = scheduled + 5_500_000;
        let meta = make_meta(scheduled, Some(started));

        assert_eq!(meta.latency_micros(), 5_500_000);
        assert_eq!(meta.latency_millis(), 5_500);
    }

    #[test]
    fn test_latency_falls_back_to_now_without_started_at() {
        let scheduled = chrono::Utc::now().timestamp_micros() - 2_000_000;
        let meta = make_meta(scheduled, None);

        let latency = meta.latency_micros();
        assert!(latency >= 2_000_000);
        assert!(latency < 3_000_000);
    }

    #[test]
    fn test_latency_clamped_to_zero() {
        let scheduled = 1_700_000_000_000_000i64;
        let started = scheduled - 100;
        let meta = make_meta(scheduled, Some(started));

        assert_eq!(meta.latency_micros(), 0);
    }

    #[test]
    fn test_with_retries_incremented_resets_started_at() {
        let envelope = JobEnvelope {
            id: "test".to_string(),
            queue: "default".to_string(),
            job: JobData {
                name: "TestJob".to_string(),
                args: serde_json::json!({}),
            },
            meta: JobMeta {
                id: "test".to_string(),
                on_demand: None,
                retries: 0,
                unique: false,
                alias_ids: Vec::new(),
                on_conflict: None,
                created_at: 1_000_000,
                scheduled_at: 1_000_000,
                deadline_at: None,
                started_at: Some(2_000_000),
                state: None,
                resurrect: true,
                error: None,
                throttle_cost: None,
            },
        };

        let retried = envelope.with_retries_incremented("something went wrong".to_string());
        assert_eq!(retried.meta.retries, 1);
        assert!(retried.meta.started_at.is_none());
        assert_eq!(retried.meta.error.as_deref(), Some("something went wrong"));
    }

    #[test]
    fn test_cannot_schedule_in_past() {
        let envelope = JobEnvelope {
            id: "test".to_string(),
            queue: "default".to_string(),
            job: JobData {
                name: "TestJob".to_string(),
                args: serde_json::json!({}),
            },
            meta: JobMeta {
                id: "test".to_string(),
                on_demand: None,
                retries: 0,
                unique: false,
                alias_ids: Vec::new(),
                on_conflict: None,
                created_at: 1_000_000,
                scheduled_at: 1_000_000,
                deadline_at: None,
                started_at: None,
                state: None,
                resurrect: true,
                error: None,
                throttle_cost: None,
            },
        };
        let past = Utc::now() - chrono::Duration::hours(1);

        let envelope = envelope.with_scheduled_at(past);

        let drift_micros = Utc::now().timestamp_micros() - envelope.meta.scheduled_at;
        assert!(drift_micros >= 0);
        assert!(drift_micros < 1_000_000);
        assert_eq!(envelope.meta.on_demand, None);
    }

    #[test]
    fn test_cannot_schedule_cron_in_past() {
        #[derive(Serialize)]
        struct CronJob {}

        impl Job for CronJob {
            fn throttle_cost(&self) -> Option<u64> {
                Some(3)
            }
        }

        let past = Utc::now().timestamp_micros() - 3_600_000_000;
        let envelope = JobEnvelope::new_cron(
            "default".to_string(),
            "cron-job-1".to_string(),
            &CronJob {},
            past,
            true,
        )
        .unwrap()
        .0;
        assert_eq!(envelope.meta.throttle_cost, Some(3));

        let drift_micros = Utc::now().timestamp_micros() - envelope.meta.scheduled_at;
        assert!(drift_micros >= 0);
        assert!(drift_micros < 1_000_000);
    }

    #[test]
    fn cron_lookahead_must_fit_the_original_deadline() {
        #[derive(Serialize)]
        struct Cron;
        impl Job for Cron {
            fn expires_after(&self) -> Option<std::time::Duration> {
                Some(std::time::Duration::from_secs(10))
            }
        }
        let build = |at| JobEnvelope::new_cron("queue".into(), "id".into(), &Cron, at, true);
        let now = Utc::now().timestamp_micros();
        assert!(matches!(
            build(now + 30_000_000),
            Err(OxanaError::InvalidDeadline)
        ));
        let meta = build(now + 1_000_000).unwrap().0.meta;
        let deadline = meta.created_at + 10_000_000;
        assert_eq!(meta.deadline_at, Some(deadline));
        assert!(!meta.expired_at(deadline - 1));
        assert!(meta.expired_at(deadline));
    }

    #[test]
    fn cron_envelope_rejects_replace_conflict() {
        #[derive(Serialize)]
        struct ReplaceCronJob {}

        impl Job for ReplaceCronJob {
            fn on_conflict(&self) -> JobConflictStrategy {
                JobConflictStrategy::Replace
            }
        }

        let error = JobEnvelope::new_cron(
            "default".to_string(),
            "CronJob-123".to_string(),
            &ReplaceCronJob {},
            Utc::now().timestamp_micros(),
            true,
        )
        .expect_err("replace conflict should be rejected for cron jobs");

        assert!(
            error
                .to_string()
                .contains("cron jobs do not support `on_conflict = Replace`; use `Skip`")
        );
    }

    #[test]
    fn test_serde_backward_compatibility() {
        let json = r#"{
            "id": "test",
            "retries": 0,
            "unique": false,
            "on_conflict": null,
            "created_at": 1000000,
            "scheduled_at": 1000000,
            "state": null,
            "resurrect": true
        }"#;

        let meta: JobMeta =
            serde_json::from_str(json).expect("should deserialize without started_at");
        assert!(meta.started_at.is_none());
        assert!(meta.error.is_none());
        assert!(meta.deadline_at.is_none());
    }
}
