# Migrating from Oxana 2 to 3

Set the version of `oxana` in your `Cargo.toml` to `"3.0.0-beta.7"` and keep your existing features. Update `oxana-web`, `oxana-mcp`, and any direct `oxana-macros` dependency to the same version. Cargo requires an explicit prerelease version to opt in to the beta.

Upgrading from 2.8 or earlier? Check the [2.9 compatibility notes](CHANGELOG.md#290---2026-12-18) first. Empty unthrottled queues poll every second instead of every 10 seconds by default, increasing idle Redis traffic. Drain or statically register dynamic queues whose names don’t match `prefix#instance` or the legacy `prefix-instance` format.

## Worker definitions

Keep your job types, persisted names, queues, and `storage.runtime(app)` call. Replace `#[derive(oxana::Worker)]` and the worker options on the struct with one `#[oxana::worker(...)]` attribute on the inherent impl.

```rust
struct SendEmailWorker {
    state: oxana::Ctx<AppContext>,
}

#[oxana::worker(context = AppContext, ctx = state, max_retries = 3)]
impl SendEmailWorker {
    async fn process(&self, job: SendEmailJob) -> Result<(), AppError> {
        self.state.mailer.send(job.user_id).await
    }
}
```

- Omit `ctx = state` for the default field name `ctx`. The handle dereferences to the application state. Cloning the handle shares the state, so `AppContext` no longer needs `Clone`. Use `Ctx::from_arc` to share an existing allocation.
- Stateless workers can use `struct W;` or `struct W {}` without `context`. For custom construction, set `from_context = false` and implement `FromContext<AppContext>` with `fn from_context(ctx: &oxana::Ctx<AppContext>) -> Self`.
- Add a trailing `&oxana::JobContext` to `process` only when needed. In `process_batch`, use each `BatchItem.ctx` for that job’s state and cancellation.
- The macro infers the job and error types. The runtime ignores successful values. For a dynamic timeout use `timeout = Self::timeout` with `fn timeout(&self) -> Option<std::time::Duration>`.
- Remove `async_trait` from manual `Worker` impls. Keep the trait's job context argument and return a `Send` future.

If `app` is an `Arc<AppContext>`, build the runtime with `storage.runtime_with_ctx(oxana::Ctx::from_arc(app.clone()))`. The workers receive `Ctx<AppContext>` and share the original allocation. For an owned `AppContext`, keep using `storage.runtime(app)`.

## One job type per worker

Change `impl Worker<J> for W` to `impl Worker for W` and add `type Job = J;`. The worker macro infers this type from the handler. For a batch parameter hidden behind a type alias, specify `job = J` in the attribute. A public worker exposes its job type, so make the job equally visible or narrow the worker's visibility. If one worker handled several payload types, give each payload its own worker.

In generic code, use `W::Job` or constrain the type with `W: Worker<Job = J>`. Drop the job argument from `.worker::<W, J>()` and `WorkerConfig::new::<W, J>()`. Registration requires `W::Job` to implement `oxana::Job` and `serde::de::DeserializeOwned`.

Rename manual `run_batch` implementations to `process_batch`. Macro handlers already use this name. Calling the handler directly preserves its success value. The runtime calls the trait method and discards that value.

### Result aliases that reference the worker's job

The macro infers the error type for ordinary result aliases. If a `process` or `process_batch` return type depends on `<Self as oxana::Worker>::Job`, inference can cause a trait resolution cycle (E0275). Set `error` explicitly to break the cycle.

```rust
type Outcome<W> = std::io::Result<<W as oxana::Worker>::Job>;

struct EchoWorker;

#[oxana::worker(error = std::io::Error, registry = None)]
impl EchoWorker {
    async fn process(&self, job: SendEmailJob) -> Outcome<Self> {
        Ok(job)
    }
}
```

## Runtime settings

Remove `.shutdown_on_ctrl_c()` to keep the default listener. It handles SIGINT and SIGTERM on Unix and Ctrl+C on Windows. To listen only for Ctrl+C, use `.shutdown_on(tokio::signal::ctrl_c())`. A custom shutdown future replaces the default listener.

| Previous method | New method | When the dispatcher waits |
| --- | --- | --- |
| `dequeue_timeout` | `idle_poll_interval` | After polling an empty unthrottled queue |
| `dispatcher_idle_sleep` | `redis_error_backoff` | After a tolerated Redis failure |

As in Oxana 2.9, both settings default to one second and require a nonzero duration. The high-throughput preset sets the idle poll interval to 100 ms.

### Environment settings

Existing `Storage::from_env()` and `build_from_env()` calls still read only Redis URLs. Invalid Unicode in `REDIS_STATS_URL` now returns a configuration error. To opt in to additional settings, use `Storage::builder().with_env()?.build_from_env()?` and `storage.runtime(ctx).with_env()?`. Update producers and consumers together before changing `OXANA_STORAGE_NAMESPACE`.

`run()` now rejects `dead_process_threshold <= heartbeat_interval`. Set the threshold comfortably above the heartbeat interval for every worker in the namespace. Config overlays publish the threshold to shared monitoring only after successful startup validation.

If application code already restricts queues, place mandatory typed exclusions after `with_config` and `with_env`. An overlay supplying either inclusion list replaces all earlier inclusions. The two exclusion lists follow the same rule independently. See the [configuration reference](https://github.com/pragmaplatform/oxana/blob/main/oxana/README.md#environment-and-file-configuration).

## Queue configuration and groups

Manual `QueueGroup` implementations must define `NAME`. Use a separate marker struct when your queue has `#[oxana(...)]` attributes, since the two derives accept different options. Derived groups use the snake_case struct name. Use `#[oxana(name = "background")]` to keep deployment names stable across renames.

`QueueConfig` now stores group membership privately. Replace struct literals and struct updates with `QueueConfig::as_static(key)` or `QueueConfig::as_dynamic(prefix)` and chain your existing settings. When destructuring, add `..` as in `let QueueConfig { kind, concurrency, .. } = config;`. Both constructors default to fixed concurrency of one and no throttle. Queue derives and existing constructor calls need no changes.

Groups are optional. For example, a manual queue can join a group without enabling macros.

```rust
struct Background;
impl oxana::QueueGroup for Background {
    const NAME: &'static str = "background";
}

let reports = oxana::QueueConfig::as_static("reports")
    .concurrency(4)
    .group::<Background>();
let runtime = storage.runtime(app).queue_with(reports).only_group::<Background>();
```

When replacing a registration with `queue_with`, include its groups on the new configuration. To change only the concurrency of a typed queue, use `queue_with_concurrency::<Q>(4)` to retain its groups. Group selection does not change Redis keys or queued payloads.

## Queue keys

Change manual `Queue::key(&self)` implementations to return `Result<String, oxana::OxanaError>`. Wrap the existing key in `Ok(...)` and propagate serialization errors with `?`. Callers now use `queue.key()?`. Static queues can use the default implementation. Derived dynamic queues return `OxanaError::JsonError` on serialization failure. Successful keys keep their existing Redis encoding.

For monitoring, pass a typed queue or its exact key without the Redis namespace, for example `storage.enqueued_count("tenant#42").await?`. This also works for `latency_ms`, `list_queue_jobs`, `queue_config`, `reset_queue_config`, and `wipe_queue`. Use `storage.queue_configs(&["tenant#42", "tenant#43"]).await?` for multiple keys. An empty slice needs a type, such as `&[] as &[&str]`. A string lookup of `queue_config` returns the stored values. A typed lookup still applies the configured concurrency. When changing state or concurrency by key, supply the matching `QueueConfig` to `set_queue_state_by_key` or `set_queue_concurrency_by_key`.

## Enqueue results

Use `storage.enqueue(queue, job).await?.into_id()` to keep the previous ID-only behavior. The same change applies to `enqueue_in`, `enqueue_at`, and `enqueue_envelope`. Replace `try_enqueue()` with a match on the outcome.

```rust
use oxana::EnqueueOutcome;

match storage.enqueue(queue, job).await? {
    EnqueueOutcome::Enqueued(id) => println!("Inserted {id}"),
    EnqueueOutcome::Replaced(id) => println!("Replaced {id}"),
    EnqueueOutcome::Skipped(id) => println!("Skipped enqueue of {id}"),
}
```

A claimed unique job yields `Skipped` even with `Replace`. The result always carries the requested ID, even when the existing job is stored under an alias. Serialization and storage errors still return `Err`. For `enqueue_list`, each input has its own outcome in input order, including repeated IDs. To collect just the IDs, use `outcomes.into_iter().map(EnqueueOutcome::into_id).collect::<Vec<_>>()`.

## Delays and throttling

Use `std::time::Duration` in Rust code. Persisted job timestamps and Redis keys keep their existing formats.

| Before | Now |
| --- | --- |
| `storage.enqueue_in(queue, job, 5)` | `storage.enqueue_in(queue, job, Duration::from_secs(5))` |
| `retry_delay = 5` | `retry_delay_secs = 5` or `retry_delay_ms = 5000` |
| `fn retry_delay(&self, job: &Job, retries: u32) -> u64` | `fn retry_delay(&self, job: &Job, retries: u32) -> Duration` |
| `QueueThrottle { window_ms: 500, limit: 3 }` | `QueueThrottle { window: Duration::from_millis(500), limit: 3 }` |

Choose one retry option. Bare integers in `retry_delay` are compile errors. Keep `retry_delay = Self::delay` for a function returning `Duration`. The runtime's `retry_delay_override` receives the default `Duration` and returns `Option<Duration>`. Use `None` to keep the default and `Some(Duration::ZERO)` for an immediate retry. Queue attributes still specify milliseconds with `#[oxana(throttle(window_ms = 500, limit = 3))]`.

## Worker and storage errors

Replace bounds on `IntoWorkerError` with `Into<oxana::BoxError> + Send + Sync + 'static`. The alias `oxana::BoxError` is now `Box<dyn std::error::Error + Send + Sync + 'static>`, so `?` propagates a boxed error directly.

Handlers can return `anyhow::Result<()>`. If you use `Terminal`, `Snooze`, or concrete error downcasts, enable the `anyhow` feature on Oxana and let Oxana convert the handler's `anyhow::Error`. This preserves the underlying error type and drops the backtrace captured by anyhow. Converting to a boxed error yourself before returning bypasses this support.

Match `OxanaError::Redis(source)` for command failures and `OxanaError::Pool(source)` for pool configuration, creation, and acquisition failures. Both expose the underlying error through `std::error::Error::source`.

## Job state

Remove `.await` from `get()`. Within an attempt the snapshot stays fixed, even after a successful update.

```rust
let initial = ctx.state.get::<u64>()?;
ctx.state.update(42_u64).await?;
let current = ctx.state.load::<u64>().await?;
assert_eq!(current, Some(42));
assert_eq!(ctx.state.get::<u64>()?, initial);
```

Use `ctx.state.progress().await?` for live `JobProgress`. Both live reads return `None` when the job or its state is missing.

To unit test a handler, pass `&ctx` to `process` or put a separate context in each `BatchItem`. You can seed the state to simulate a retry.

```rust
let mut meta = oxana::JobMeta::new("one".into(), 0);
meta.state = Some(3.into());
let ctx = oxana::JobContext::for_test(meta);
ctx.state.update(4_u64).await?;
assert_eq!(ctx.state.get::<u64>()?, Some(3));
assert_eq!(ctx.state.load::<u64>().await?, Some(4));
```

Use `JobState::for_test(&meta)` when the test only needs state. Each constructor creates independent in-memory state. Clones share live updates. These tests run without Redis or a cancellation heartbeat.

## Registration and metadata

Use `.worker::<SendEmailWorker>()` for ordinary registration. Workers automatically accept the current Rust type names of both the worker and the job. If you move a job to another module or change its persisted name, list the old names on the job.

```rust
#[derive(serde::Serialize, serde::Deserialize, oxana::Job)]
#[oxana(name = "email.send", aliases("old::SendEmailJob", "mail.send"))]
struct SendEmailJob {
    user_id: u64,
}
```

Manual `Job` implementations can override `aliases()`. Canonical names take precedence over aliases during worker lookup. Keep aliases until old jobs have drained, including scheduled jobs, retries, and dead jobs you may revive. Revival checks only the stored ID, so reviving `old/42` while `new/42` is active can run the job twice.

For unique jobs, producers check the canonical name and every explicit `Job::aliases()` entry with the same unique key. Automatic type names and `WorkerConfig::legacy_name` only affect worker lookup. With `aliases("old")`, a request for `new/42` returns `Skipped("new/42")` if `old/42` exists and the strategy is `Skip`. The old job keeps its ID. `Replace` consolidates all ready, scheduled, and retrying matches into `new/42`. If a worker has claimed any match, the whole replacement is skipped.

Only declare aliases that belong to this job. Producers can enqueue without a worker registry, so `Replace` can remove a pending job even if the registry rejects the alias because of a name collision. During a rolling upgrade, an old producer that doesn't know the new name can still enqueue a duplicate.

Oxana joins names and unique keys with a literal `/`. If keys can contain `/`, avoid names where one starts with another followed by `/`. For example, with name `a` and alias `a/b`, replacing key `c` also targets `a/b/c`, the canonical ID for key `b/c`.

To look up, cancel, or delete a skipped job that still uses `old/42`, pass that stored ID. Calling `delete_unique_job` with the new job value targets only `new/42`.

Replace manual `WorkerConfig` literals and factory pointers with a typed config when you need an alias for a specific registration.

```rust
let worker = oxana::WorkerConfig::new::<SendEmailWorker>()
    .legacy_name("old_module::SendEmailWorker");
let runtime = storage.runtime(app).worker_with(worker);
```

Both registration paths derive batch, on-demand, and cron behavior from the worker and job. Remove any `Worker::to_config` implementation. For manual cron workers, replace `cron_schedule()` and `cron_queue_config()` with one method on the `Worker` impl.

```rust
fn cron() -> Option<oxana::CronConfig> {
    Some(oxana::CronConfig::new::<ReportQueue>("*/5 * * * * *"))
}
```

The `cron(schedule = "...", queue = ReportQueue)` syntax is unchanged. Registration still requires a valid schedule, a static queue, and a job that deserializes from `{}`.

**Check the queue key and concurrency** if `ReportQueue` defines its own inherent `to_config()` method. The cron macro previously called that method. It now uses `<ReportQueue as oxana::Queue>::to_config()`, just like `.queue::<ReportQueue>()`. If the configurations differ, cron jobs can silently move to another queue or run with different concurrency.

Put shared settings on the `Queue` derive or trait implementation. If cron jobs need their own settings, define a separate static queue type and select it with `cron(schedule = "*/5 * * * * *", queue = CronReportQueue)`.

You can remove a direct `serde_json` dependency if you added it solely for the on-demand job or dynamic queue derives.

When destructuring `RunStats`, `DrainStats`, monitoring statistics, `JobContext`, or `JobMeta`, add `..` to the pattern. For manual envelopes, start with `JobMeta::new(id, created_at_micros)` and set any custom fields.

# Upgrading from Oxanus 1.1.1

The following sections cover the migration to Oxana 2.0. Worker examples use the 3.0 beta API above.

Oxana 2.0 makes `Storage` a focused enqueueing and monitoring handle, and moves worker setup into a typed runtime built with `storage.runtime(ctx)`. It also changes persisted job identity from worker type names to job type names.

## Before You Upgrade

Plan the Redis migration first. In Oxanus 1.1.1, queued job envelopes were registered by `Job::worker_name()`, usually the worker type name. In Oxana 2.0, new envelopes are registered by `Job::name()`, which defaults to the job type name.

For consumer compatibility, the 2.0 runtime also registers each worker's type name as a temporary legacy alias for its job type. That lets existing enqueued, scheduled, retry, and dead jobs named `FooWorker` deserialize into `FooJob` and run through `FooWorker` after the upgrade.

This alias is read-side only. New jobs are still written with job-type identity, and unique job IDs are still prefixed with the new job type name. A unique 1.1.1 job named `FooWorker/id` and a unique 2.0 job named `FooJob/id` can therefore coexist during the migration window.

Recommended options:

- Stop 1.1.1 producers and workers before starting 2.0 if duplicate unique jobs would be harmful.
- Let the 2.0 runtime consume old worker-named jobs through the legacy aliases, or drain queues first if you want a cleaner cutover.
- Use a new Oxana namespace or Redis database for the 2.0 deployment.

## 1. Update Crate Names And Imports

Oxanus 1.1.1 used the `oxanus`, `oxanus-macros`, and `oxanus-web` crates. Rename them to Oxana:

```toml
# Before
oxanus = "1"
oxanus-web = "1"

# After
oxana = "2"
oxana-web = "2"
```

Update Rust paths and macro attributes the same way:

```rust
// Before
#[oxanus(key = "emails")]

// After
#[oxana(key = "emails")]
```

Also rename public types and modules:

- `oxanus::OxanusError` -> `oxana::OxanaError`
- `oxanus_web::OxanusWebState` -> `oxana_web::OxanaWebState`
- `oxanus::...` imports and paths -> `oxana::...`

## 2. Replace Config With RuntimeBuilder

In Oxanus 1.1.1, `Config` carried worker registrations, queue registrations, shutdown settings, the global worker error type, and a storage handle.

In Oxana 2.0:

- `Storage` handles enqueueing, scheduling, metrics, and queue monitoring.
- `RuntimeBuilder<C>` handles context, worker/queue registration, runtime settings, running, draining, and catalogs.
- `ContextValue::new(...)` is no longer part of the public setup path. Pass your raw app context to `storage.runtime(ctx)`.

Before:

```rust
#[derive(oxanus::Registry)]
struct ComponentRegistry(oxanus::ComponentRegistry<AppContext, AppError>);

let ctx = oxanus::ContextValue::new(AppContext { db, mailer });
let storage = oxanus::Storage::builder().build_from_env()?;

let config = ComponentRegistry::build_config(&storage)
    .with_graceful_shutdown(tokio::signal::ctrl_c())
    .exit_when_processed(1);

storage.enqueue(EmailQueue, SendEmailJob { user_id }).await?;
oxanus::run(config, ctx).await?;
```

After:

```rust
#[derive(oxana::Registry)]
struct ComponentRegistry(oxana::ComponentRegistry<AppContext>);

let storage = oxana::Storage::from_env()?;

let runtime = storage
    .runtime(AppContext { db, mailer })
    .register::<ComponentRegistry>()
    .exit_when_processed(1);

storage.enqueue(EmailQueue, SendEmailJob { user_id }).await?;
runtime.run().await?;
```

Manual registration moves the same way:

```rust
// Before
let config = oxanus::Config::<AppContext, AppError>::new(&storage)
    .register_queue::<EmailQueue>()
    .register_worker::<SendEmailWorker, SendEmailJob>();

// After
let runtime = storage
    .runtime(AppContext { db, mailer })
    .queue::<EmailQueue>()
    .worker::<SendEmailWorker>();
```

For the 3.0 beta, follow [Registration and metadata](#registration-and-metadata) above.

## 3. Move Runtime Settings

Configuration methods that used to live on `Config` now live on the runtime builder:

| Oxanus 1.1.1 | Oxana 2.0 |
| --- | --- |
| `with_graceful_shutdown(fut)` | `shutdown_on(fut)` |
| `with_graceful_shutdown(tokio::signal::ctrl_c())` | Use the default shutdown listener |
| `with_retry_delay_override(...)` | `retry_delay_override(...)` |
| `exit_when_processed(n)` | `exit_when_processed(n)` |
| `has_registered_queue` / `has_registered_worker` / `has_registered_worker_type` / `has_registered_cron_worker` / `has_registered_cron_worker_type` | inspect `runtime.catalog()` (`queues`, `workers`, `cron_workers`) |

Oxana 2.0 also exposes runtime tuning on the same builder:

```rust
let runtime = storage
    .runtime(ctx)
    .register::<ComponentRegistry>()
    .heartbeat_interval(std::time::Duration::from_millis(500))
    .dead_process_threshold(std::time::Duration::from_secs(5))
    .retry_poll_interval(std::time::Duration::from_millis(300))
    .schedule_poll_interval(std::time::Duration::from_millis(300))
    .shutdown_timeout(std::time::Duration::from_secs(180));
```

Available runtime knobs include `heartbeat_interval`, `dead_process_threshold`,
`resurrect_scan_interval`, `redis_failure_tolerance`, `retry_poll_interval`,
`schedule_poll_interval`, `cron_initial_offset`, `cron_lookahead`,
`cron_tick_interval`, `idle_poll_interval`, `redis_error_backoff`,
`throttled_queue_fallback_wait`, and `shutdown_timeout`.

The retry-delay override now receives a type-erased worker error:

```rust
let runtime = storage.runtime(ctx).retry_delay_override(
    |error: &(dyn std::error::Error + Send + Sync), retries, default_delay| {
        if error.downcast_ref::<RateLimitError>().is_some() {
            Some(std::time::Duration::from_secs(60))
        } else if retries > 3 {
            Some(default_delay.saturating_mul(2))
        } else {
            None
        }
    },
);
```

## 4. Update Registry And Error Typing

The component registry is now typed only by app context:

```rust
// Before
#[derive(oxanus::Registry)]
struct ComponentRegistry(oxanus::ComponentRegistry<AppContext, AppError>);

// After
#[derive(oxana::Registry)]
struct ComponentRegistry(oxana::ComponentRegistry<AppContext>);
```

Each handler chooses its own error type, for example `Result<(), oxana::BoxError>` or `std::io::Result<()>`.

## 5. Move Job Metadata From Workers To Jobs

In Oxanus 1.1.1, `#[derive(oxanus::Worker)]` generated both the worker impl and the job impl. Enqueue-time metadata such as `unique_id`, `on_conflict`, `resurrect`, and `throttle_cost` lived on the worker derive.

In Oxana 2.0, job payloads derive or implement `oxana::Job` directly. Move enqueue-time metadata to the job type. The runtime maps each job type to a worker through registration.

Before:

```rust
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct SendEmailJob {
    user_id: i64,
}

#[derive(oxanus::Worker)]
#[oxanus(unique_id = "send_email:{user_id}", on_conflict = Replace)]
struct SendEmailWorker;
```

After:

```rust
#[derive(Debug, serde::Serialize, serde::Deserialize, oxana::Job)]
#[oxana(unique_id = "send_email:{user_id}", on_conflict = Replace)]
struct SendEmailJob {
    user_id: i64,
}

let runtime = storage
    .runtime(ctx)
    .worker::<SendEmailWorker>();
```

Manual `Job` implementations should remove `worker_name()`:

```rust
// Before
impl oxanus::Job for SendEmailJob {
    fn worker_name() -> &'static str {
        std::any::type_name::<SendEmailWorker>()
    }

    fn unique_id(&self) -> Option<String> {
        Some(format!("send_email:{}", self.user_id))
    }
}

// After
impl oxana::Job for SendEmailJob {
    fn unique_id(&self) -> Option<String> {
        Some(format!("send_email:{}", self.user_id))
    }
}
```

Move these 1.1.1 worker attributes to `#[derive(oxana::Job)]`, using the new `oxana` attribute spelling:

- `#[oxana(unique_id = "...")]`
- `#[oxana(on_conflict = Skip)]` or `#[oxana(on_conflict = Replace)]`
- `#[oxana(resurrect = false)]`
- `#[oxana(throttle_cost = 2)]`

Oxana 2.0 also adds these job attributes:

- `#[oxana(resume = false)]`
- `#[oxana(on_demand)]`

Put execution settings on the worker impl, for example `#[oxana::worker(max_retries = 3, retry_delay_secs = 5)]`. Use `job = SendEmailJob` if a batch alias hides the job type.

## 6. Update Worker Process Signatures

Oxana 2.0 owns job values during execution. If your handler still borrows the job, take it by value instead.

```rust
// Before
impl SendEmailWorker {
    async fn process(
        &self,
        _job: &SendEmailJob,
        _ctx: &oxanus::JobContext,
    ) -> Result<(), AppError> {
        Ok(())
    }
}

// After
#[oxana::worker(context = AppContext, ctx = state)]
impl SendEmailWorker {
    async fn process(&self, _job: SendEmailJob) -> Result<(), AppError> {
        Ok(())
    }
}
```

For batch workers, implement `process_batch`:

```rust
struct ImportUsersWorker;

#[oxana::worker(batch_size = 100, batch_timeout_ms = 500)]
impl ImportUsersWorker {
    async fn process_batch(
        &self,
        jobs: Vec<oxana::BatchItem<ImportUsersJob>>,
    ) -> Result<(), AppError> {
        for oxana::BatchItem { job: _job, ctx: _ctx } in jobs {
            // Process each job in the batch.
        }

        Ok(())
    }
}
```

Manual workers implement `process` for single jobs or `process_batch` for batches. This example handles one job at a time.

```rust
impl oxana::FromContext<AppContext> for SendEmailWorker {
    fn from_context(ctx: &oxana::Ctx<AppContext>) -> Self {
        Self { state: ctx.clone() }
    }
}

impl oxana::Worker for SendEmailWorker {
    type Job = SendEmailJob;
    type Error = AppError;

    async fn process(
        &self,
        _job: Self::Job,
        _ctx: &oxana::JobContext,
    ) -> Result<(), Self::Error> {
        Ok(())
    }
}
```

Job payload types no longer need `Sync`; they still need `Send`, `Serialize`, and `DeserializeOwned` when registered for execution.

## 7. Update Queue Derives And Manual Queues

Static queues no longer need `serde::Serialize`:

```rust
// Before
#[derive(serde::Serialize, oxanus::Queue)]
#[oxanus(key = "emails", concurrency = 4)]
struct EmailQueue;

// After
#[derive(oxana::Queue)]
#[oxana(key = "emails", concurrency = 4)]
struct EmailQueue;
```

Dynamic queues still need serializable fields so Oxana can build a stable runtime key:

```rust
#[derive(serde::Serialize, oxana::Queue)]
#[oxana(prefix = "tenant", concurrency = Dynamic(2))]
struct TenantQueue {
    tenant_id: String,
}
```

Manual dynamic queues must implement `key()`:

```rust
impl oxana::Queue for TenantQueue {
    fn key(&self) -> Result<String, oxana::OxanaError> {
        Ok(format!("tenant#{}", self.tenant_id))
    }

    fn to_config() -> oxana::QueueConfig {
        oxana::QueueConfig::as_dynamic("tenant").dynamic_concurrency(2)
    }
}
```

If you construct `QueueConfig` manually, update `concurrency: usize` to `QueueConcurrency::Fixed(n)` or use `QueueConfig::concurrency(n)`. Use `QueueConfig::dynamic_concurrency(n)` only for queues whose concurrency can be changed at runtime. Code that pattern-matches `QueueKind::Dynamic { sleep_period, .. }` should use `QueueKind::Dynamic { discovery_interval, .. }`.

Manual static queues can use the default `key()` as long as `to_config()` returns a static queue config.

## 8. Update Drain, Catalog, And Web Dashboard Setup

Drain now runs through a runtime:

```rust
// Before
let stats = oxanus::drain(&config, ctx, EmailQueue).await?;

// After
let stats = runtime.drain(EmailQueue).await?;
```

Catalogs also come from the runtime:

```rust
// Before
let catalog = config.catalog();

// After
let catalog = runtime.catalog();
```

For `oxana-web`, build the catalog before consuming the runtime with `run()`:

```rust
// Before
let config = ComponentRegistry::build_config(&storage)
    .with_graceful_shutdown(tokio::signal::ctrl_c());

let oxanus_state = oxanus_web::OxanusWebState::new(
    config.storage.clone(),
    config.catalog(),
    "/oxanus".to_string(),
);

let oxanus_router = oxanus_web::router(oxanus_state);
let app = your_app_router().nest("/oxanus", oxanus_router);
```

```rust
// After
let storage = oxana::Storage::from_env()?;
let runtime = storage
    .runtime(ctx)
    .register::<ComponentRegistry>();

let catalog = runtime.catalog();
let oxana_state = oxana_web::OxanaWebState::new(
    storage.clone(),
    catalog,
    "/oxana".to_string(),
);

let oxana_router = oxana_web::router(oxana_state);
let app = your_app_router().nest("/oxana", oxana_router);

tokio::spawn(async move {
    if let Err(error) = runtime.run().await {
        tracing::error!(%error, "Oxana runtime stopped");
    }
});
```

Metrics and dashboard labels are keyed by job identity in Oxana 2.0. If you used worker type names to query metrics, update those callers to use the registered job name.

## 9. Update Progress State

`JobProgress` no longer exposes a separate `processed` field. Structured progress is cursor/total based:

```rust
ctx.state.update_progress((cursor, total)).await?;
ctx.state
    .update_progress((cursor, total, Some("importing users".to_string())))
    .await?;
```

If your application displayed `processed`, derive it from your cursor semantics or store that value in custom job state.

## 10. Storage Builder Notes

The existing builder still works:

```rust
let storage = oxana::Storage::builder().build_from_env()?;
```

Oxana 2.0 also adds shorter constructors:

```rust
let storage = oxana::Storage::from_env()?;
let storage = oxana::Storage::from_url("redis://127.0.0.1/0")?;
```

`build_from_env_var(...)` now returns `OxanaError::ConfigError` when the environment variable is missing instead of panicking.

## Checklist

- Let the Oxana 2.0 runtime consume old worker-named Redis jobs through legacy aliases, or drain/clear/re-enqueue them for a cleaner cutover.
- Avoid overlapping Oxanus 1.1.1 and Oxana 2.0 producers for unique jobs unless duplicate unique IDs are acceptable during the migration window.
- Rename any remaining Oxanus crate paths, imports, and macro attributes to Oxana.
- Replace `ContextValue::new(ctx)`, `Config`, and `oxanus::run(config, ctx)` with `storage.runtime(ctx)` and `runtime.run()`.
- Change `ComponentRegistry<AppContext, AppError>` to `ComponentRegistry<AppContext>`.
- Move queue and worker registration to the runtime builder.
- Use typed worker registration and update any manually constructed `QueueConfig` values.
- Add `#[derive(oxana::Job)]` or a manual `oxana::Job` impl for every job payload.
- Move 1.1.1 worker-level `unique_id`, `on_conflict`, `resurrect`, and `throttle_cost` attributes to the job type.
- Remove manual `Job::worker_name()` implementations.
- Fix any new `'static` bound errors on enqueued or registered job payload types.
- Ensure worker handlers take owned job values.
- Remove `Serialize` derives from static queues when they are no longer needed.
- Move drain, catalog, and web dashboard integration to the runtime API.
- Replace any `JobProgress::processed` usage with cursor/total progress.
- Replace removed `JobMeta` convenience accessors (`created_at_millis`, `scheduled_at_millis`, `scheduled_at_secs`, `latency_secs`, `started_at_secs`, `started_at_millis`) with the surviving `*_micros`/`latency_millis` methods or your own conversion, and delete any match arms for the removed (never-raised) `OxanaError::JobPanicked` variant.
- Add a wildcard arm to any exhaustive `match` on `OxanaError` — the enum is now `#[non_exhaustive]`.
