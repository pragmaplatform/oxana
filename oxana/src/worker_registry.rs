use std::collections::HashMap;
use std::str::FromStr;

use crate::error::OxanaError;
use crate::job_envelope::JobEnvelope;
use crate::worker::{BoundBatchJob, BoundJob, BoxedProcessable, FromContext, Job, Worker};
use crate::{CronConfig, QueueConfig, WorkerBatchConfig};

type JobFactory<DT> =
    fn(serde_json::Value, &crate::Ctx<DT>) -> Result<BoxedProcessable, OxanaError>;
type JobBatchFactory<DT> =
    fn(Vec<serde_json::Value>, &crate::Ctx<DT>) -> Result<BatchBuild, OxanaError>;
pub(crate) type JobEnvelopeFactory =
    fn(String, serde_json::Value) -> Result<JobEnvelope, OxanaError>;
pub(crate) type CronEnvelopeFactory =
    fn(String, String, Option<i64>, bool) -> Result<(JobEnvelope, bool), OxanaError>;

#[derive(Clone)]
pub(crate) struct OnDemandJobRegistration {
    pub args_template: serde_json::Value,
    pub enqueue_factory: JobEnvelopeFactory,
}

pub struct BatchBuild {
    pub job: Option<BoxedProcessable>,
    pub invalid: Vec<InvalidBatchJob>,
}

pub struct InvalidBatchJob {
    pub index: usize,
    pub error: String,
}

#[derive(Clone)]
pub struct WorkerRegistry<DT> {
    jobs: HashMap<String, WorkerFactories<DT>>,
    aliases: HashMap<String, String>,
    pub schedules: HashMap<String, CronJob>,
    pub on_demand_jobs: HashMap<String, OnDemandJobRegistration>,
}

/// Typed registration for [`crate::RuntimeBuilder::worker_with`].
/// Use [`crate::RuntimeBuilder::worker`] to register a worker directly.
pub struct WorkerConfig<DT> {
    name: String,
    legacy_names: Vec<String>,
    factories: WorkerFactories<DT>,
    on_demand: Option<OnDemandJobRegistration>,
    cron: Option<Box<(QueueConfig, CronJob)>>,
}

impl<DT: 'static> WorkerConfig<DT> {
    /// Derives the factories and scheduling policy from a worker and its job.
    ///
    /// # Panics
    ///
    /// Cron workers require a valid schedule, a static queue, and a job that
    /// can deserialize from an empty JSON object.
    pub fn new<W>() -> Self
    where
        W: Worker + FromContext<DT> + 'static,
        W::Job: Job + serde::de::DeserializeOwned,
    {
        let name = W::Job::name().to_owned();
        let resurrect = W::Job::should_resurrect();
        let cron = W::cron().map(|CronConfig { schedule, queue }| {
            let queue_key = queue.static_key().expect(
                "Cron workers must use static queues. Dynamic queues are not supported for cron workers.",
            );
            assert!(
                serde_json::from_value::<W::Job>(serde_json::json!({})).is_ok(),
                "{name}: Cron job args must be deserializable from empty JSON `{{}}`. \
                 Use `#[serde(default)]` on all fields or define the args struct with no fields."
            );
            let schedule = cron::Schedule::from_str(&schedule)
                .unwrap_or_else(|_| panic!("{name}: Invalid cron schedule: {schedule}"));
            let cron = CronJob {
                schedule,
                queue_key,
                resurrect,
                envelope_factory: cron_envelope_factory::<W::Job>,
            };
            Box::new((queue, cron))
        });
        let legacy_names = [std::any::type_name::<W>(), std::any::type_name::<W::Job>()]
            .into_iter()
            .chain(W::Job::aliases().iter().copied())
            .filter(|alias| *alias != name)
            .map(str::to_owned)
            .collect();
        Self {
            name,
            legacy_names,
            factories: WorkerFactories {
                resurrect,
                factory: job_factory::<W, DT>,
                batch_factory: job_batch_factory::<W, DT>,
                batch_config: W::batch_config(),
            },
            on_demand: W::Job::on_demand_args_template().map(|args_template| {
                OnDemandJobRegistration {
                    args_template,
                    enqueue_factory: job_envelope_factory::<W::Job>,
                }
            }),
            cron,
        }
    }

    /// Also accept queued jobs stored with a previous name.
    pub fn legacy_name(mut self, name: impl Into<String>) -> Self {
        self.legacy_names.push(name.into());
        self
    }

    #[cfg(test)]
    pub(crate) fn with_test_batch_factory(
        mut self,
        size: usize,
        factory: JobBatchFactory<DT>,
    ) -> Self {
        self.factories.batch_factory = factory;
        self.factories.batch_config = Some(WorkerBatchConfig::new(
            size,
            std::time::Duration::from_millis(100),
        ));
        self
    }
}

#[derive(Debug, Clone)]
pub struct CronJob {
    pub schedule: cron::Schedule,
    pub queue_key: String,
    pub resurrect: bool,
    pub envelope_factory: CronEnvelopeFactory,
}

impl CronJob {
    pub(crate) fn envelope(
        &self,
        name: &str,
        scheduled_at: i64,
    ) -> Result<(JobEnvelope, bool), OxanaError> {
        (self.envelope_factory)(
            self.queue_key.clone(),
            format!("{name}-{scheduled_at}"),
            Some(scheduled_at),
            self.resurrect,
        )
    }
}

fn job_factory<W, DT>(
    value: serde_json::Value,
    ctx: &crate::Ctx<DT>,
) -> Result<BoxedProcessable, OxanaError>
where
    W: Worker + FromContext<DT> + 'static,
    W::Job: Job + serde::de::DeserializeOwned,
    DT: 'static,
{
    let job: W::Job = serde_json::from_value(value)?;
    let worker = W::from_context(ctx);
    Ok(Box::new(BoundJob { worker, job }))
}

pub(crate) fn job_batch_factory<W, DT>(
    values: Vec<serde_json::Value>,
    ctx: &crate::Ctx<DT>,
) -> Result<BatchBuild, OxanaError>
where
    W: Worker + FromContext<DT> + 'static,
    W::Job: Job + serde::de::DeserializeOwned,
    DT: 'static,
{
    let mut jobs = Vec::with_capacity(values.len());
    let mut invalid = Vec::new();

    for (index, value) in values.into_iter().enumerate() {
        match serde_json::from_value(value) {
            Ok(job) => jobs.push(job),
            Err(error) => invalid.push(InvalidBatchJob {
                index,
                error: error.to_string(),
            }),
        }
    }

    if jobs.is_empty() {
        return Ok(BatchBuild { job: None, invalid });
    }

    let worker = W::from_context(ctx);
    Ok(BatchBuild {
        job: Some(Box::new(BoundBatchJob { worker, jobs })),
        invalid,
    })
}

fn job_envelope_factory<A>(
    queue: String,
    value: serde_json::Value,
) -> Result<JobEnvelope, OxanaError>
where
    A: Job + serde::de::DeserializeOwned + Send + 'static,
{
    let job: A = serde_json::from_value(value)?;
    JobEnvelope::new(queue, job)
}

fn cron_envelope_factory<A>(
    queue: String,
    occurrence_id: String,
    scheduled_at: Option<i64>,
    resurrect: bool,
) -> Result<(JobEnvelope, bool), OxanaError>
where
    A: Job + serde::de::DeserializeOwned + Send + 'static,
{
    let job: A = serde_json::from_value(serde_json::json!({})).map_err(|error| {
        OxanaError::JobFactoryError(format!("Failed to build job {}: {error}", A::name()))
    })?;
    if let Some(at) = scheduled_at {
        return JobEnvelope::new_cron(queue, occurrence_id, &job, at, resurrect);
    }
    // A manual run has its own identity, even when scheduled runs are unique.
    let mut meta = crate::JobMeta::for_enqueue(occurrence_id.clone(), &job, None)?;
    meta.resurrect = resurrect;
    Ok((
        JobEnvelope {
            id: occurrence_id,
            queue,
            job: crate::JobData {
                name: A::name().into(),
                args: serde_json::json!({}),
            },
            meta,
        },
        false,
    ))
}

#[derive(Clone)]
struct WorkerFactories<DT> {
    resurrect: bool,
    factory: JobFactory<DT>,
    batch_factory: JobBatchFactory<DT>,
    batch_config: Option<WorkerBatchConfig>,
}

impl<DT> WorkerRegistry<DT> {
    pub fn new() -> Self {
        Self {
            jobs: HashMap::new(),
            aliases: HashMap::new(),
            schedules: HashMap::new(),
            on_demand_jobs: HashMap::new(),
        }
    }

    pub fn register_worker_with(&mut self, config: WorkerConfig<DT>) -> Option<QueueConfig> {
        let name = config.name;
        let legacy_names = config.legacy_names;
        if let Some(alias_target) = self.aliases.remove(&name) {
            tracing::warn!(
                alias = name,
                target = alias_target,
                "Removing legacy worker alias because it collides with a registered job name"
            );
        }

        if let Some(on_demand) = config.on_demand {
            self.on_demand_jobs.insert(name.clone(), on_demand);
        } else {
            self.on_demand_jobs.remove(&name);
        }

        if self.jobs.insert(name.clone(), config.factories).is_some() {
            tracing::warn!(
                job = name,
                "Overwriting existing worker registration for job name"
            );
        }
        for legacy_name in legacy_names {
            self.register_legacy_name(&name, legacy_name);
        }
        if let Some(registration) = config.cron {
            let (queue, cron) = *registration;
            self.schedules.insert(name, cron);
            Some(queue)
        } else {
            self.schedules.remove(&name);
            None
        }
    }

    pub(crate) fn all_jobs_resurrect(&self) -> bool {
        self.jobs.values().all(|job| job.resurrect)
    }

    pub fn worker_names(&self) -> Vec<&str> {
        self.jobs.keys().map(|s| s.as_str()).collect()
    }

    pub(crate) fn batch_config(&self, name: &str) -> Option<WorkerBatchConfig> {
        self.factories_for(name)
            .and_then(|factories| factories.batch_config.clone())
    }

    pub fn build(
        &self,
        name: &str,
        json: serde_json::Value,
        ctx: &crate::Ctx<DT>,
    ) -> Result<BoxedProcessable, OxanaError> {
        let factory = self
            .factories_for(name)
            .ok_or_else(|| OxanaError::GenericError(format!("Job type {name} not registered")))?;
        match (factory.factory)(json, ctx) {
            Ok(job) => Ok(job),
            Err(e) => Err(OxanaError::JobFactoryError(format!(
                "Failed to build job {name}: {e}"
            ))),
        }
    }

    pub(crate) fn build_batch(
        &self,
        name: &str,
        json: Vec<serde_json::Value>,
        ctx: &crate::Ctx<DT>,
    ) -> Result<BatchBuild, OxanaError> {
        let factories = self
            .factories_for(name)
            .ok_or_else(|| OxanaError::GenericError(format!("Job type {name} not registered")))?;
        match (factories.batch_factory)(json, ctx) {
            Ok(job) => Ok(job),
            Err(e) => Err(OxanaError::JobFactoryError(format!(
                "Failed to build job batch {name}: {e}"
            ))),
        }
    }

    fn register_legacy_name(&mut self, canonical_name: &str, legacy_name: String) {
        if legacy_name == canonical_name {
            return;
        }

        if self.jobs.contains_key(&legacy_name) {
            tracing::warn!(
                alias = legacy_name,
                target = canonical_name,
                "Skipping legacy worker alias because it collides with a registered job name"
            );
            return;
        }

        match self.aliases.get(&legacy_name) {
            Some(existing_target) if existing_target == canonical_name => {}
            Some(existing_target) => {
                tracing::warn!(
                    alias = legacy_name,
                    target = canonical_name,
                    existing_target = existing_target,
                    "Skipping legacy worker alias because it already points to another job"
                );
            }
            None => {
                self.aliases.insert(legacy_name, canonical_name.to_owned());
            }
        }
    }

    fn factories_for(&self, name: &str) -> Option<&WorkerFactories<DT>> {
        let canonical_name = self.resolve_name(name);
        self.jobs.get(canonical_name)
    }

    fn resolve_name<'a>(&'a self, name: &'a str) -> &'a str {
        if self.jobs.contains_key(name) {
            name
        } else {
            self.aliases.get(name).map_or(name, String::as_str)
        }
    }
}

impl<DT> Default for WorkerRegistry<DT> {
    fn default() -> Self {
        Self::new()
    }
}
