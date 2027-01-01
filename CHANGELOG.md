# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

## [3.0.0-beta.8] - 2027-01-01

### Changed

- Unthrottled workers can now claim multiple jobs and fetch their payloads in one Redis script, preserving FIFO claim order. Success and expiry acknowledgments search the processing list from the oldest end. Upgrading from beta.7 requires no code changes, settings changes, or Redis migration. For the new script, Redis ACLs must allow `TYPE` and `HMGET` plus `LRANGE`, `LPUSH`, and `LTRIM` on Redis 7+ or `LMOVE` on Redis 6.2. Keep script execution and loading enabled. Single claims still use `LMOVE`.
- A disconnect before the complete bulk reply arrives now leaves the claim outcome uncertain even during payload transfer. The runtime stops so another worker can recover the claims. In beta.7, once IDs arrived, a failed payload read could be retried separately. Runtimes registering any job with `resurrect = false` retain that two-step path for all queues. Recovery uses the stored flag, which can differ from current registrations. With `resurrect = false`, even unstarted claims can be discarded after a disconnect, shutdown, or crash. Use `prefetch_limit(1)` to limit exposure.
- Update the oxana.run quick start for Oxana 3.0.0-beta.8 and refresh the individual and batch job benchmarks on the site and in the README.

## [3.0.0-beta.7] - 2027-01-01

### Changed

- Success and expiry acknowledgments skip per-job cancellation commands when the Redis cancellation hash is absent. Workers still register each job before the handler runs, so the first cancellation check sees requests already observed by a heartbeat. Only a waiter or a matching request allocates a cancellation token. Upgrading from beta.6 requires no code changes, configuration changes, or Redis migration.
- Update the oxana.run quick start for Oxana 3.0.0-beta.7 and refresh both Redis benchmarks on the site and in the README.

## [3.0.0-beta.6] - 2027-01-01

### Changed

- Drained dynamic queues now retire after a 30-second idle grace period by default. Polling continues during this period, which starts when discovery finds no ready jobs and no outstanding local work. When work returns after retirement, rediscovery can take a full `discovery_interval` (500 ms by default) plus Redis scan and setup time. Static queues are unchanged.
- Set `dynamic_queue_idle_grace` once for all dynamic queues in a runtime. Use `0s` to retire on the first eligible discovery pass. Upgrading from beta.5 requires no code changes, configuration changes, or Redis migration. Upgrade all workers that read shared settings before adding the file key or `OXANA_RUNTIME_DYNAMIC_QUEUE_IDLE_GRACE`. Older workers reject unknown settings.

## [3.0.0-beta.5] - 2027-01-01

### Changed

- Single-job workers on the same queue can now batch eligible Redis writes when they overlap. Starts and success acknowledgments are batched separately. In the [local high-throughput benchmarks for #243](https://github.com/pragmaplatform/oxana/pull/243), median no-op throughput changed by −6.1% at concurrency 2, +30.4% at 5, and +225.5% at 100. Handlers still receive one job per call. Batch workers and queues with fixed concurrency of one are unchanged. Upgrading from beta.4 requires no code changes, configuration changes, or Redis data migration.

## [3.0.0-beta.4] - 2026-12-30

### Added

- Set a job’s latest start with `#[oxana(expires_after_ms = 300_000)]` or `#[oxana(deadline = Self::deadline)]`. Retries and snoozes retain the deadline. Expirations appear in queue stats and `oxana_jobs_expired_total`. Upgrade workers before enabling deadlines.
- Batch workers can return [`BatchResults`](oxana/examples/batch_results.rs) to acknowledge, retry, end, or snooze individual jobs in input order. Existing whole-batch handlers keep their behavior.
- Test job producers without Redis using `oxana::Enqueue` and `oxana::testing::EnqueueRecorder`. Inspect typed payloads, counts, queue keys and scheduled times.

### Changed

- `CronWorkerInfo` now carries a private job factory so manual dashboard runs honor deadlines. This breaks struct literals. Register the worker with `storage.runtime(()).worker::<MyWorker>()` and use the entry from `runtime.catalog().cron_workers` instead. Each manual run still gets a fresh ID, including for unique job types.

## [3.0.0-beta.3] - 2026-12-30

### Added

- Show the history of enqueued job counts on each queue's detail page. The selected time window stays in place as you page through jobs.

## [3.0.0-beta.2] - 2026-12-23

### Changed

- Check explicit `Job::aliases()` for unique job conflicts. `Replace` consolidates pending matches under the canonical ID unless any match is claimed. `Skipped` reports the requested ID even when only an alias exists.

## [3.0.0-beta.1] - 2026-12-22

This first 3.0 beta changes how you define workers, register jobs, and handle enqueue results. See the [migration guide](MIGRATION.md) for the upgrade from Oxana 2 to 3.

### Breaking changes

- Remove `RuntimeBuilder::shutdown_on_ctrl_c()`. The default listener handles both SIGTERM and SIGINT on Unix and Ctrl+C on Windows. Rename `dequeue_timeout` to `idle_poll_interval` and `dispatcher_idle_sleep` to `redis_error_backoff`.
- Reject a dead-process threshold at or below the heartbeat interval when starting a runtime. Reject invalid Unicode in `REDIS_STATS_URL`.
- Construct `QueueConfig` with `as_static` or `as_dynamic`. The new private group membership field prevents struct literals.
- Change `Queue::key()` to return `Result<String, OxanaError>`. Dynamic queue serialization failures now propagate to callers. Existing Redis keys keep their encoding.
- Return `EnqueueOutcome::Enqueued(id)`, `Replaced(id)`, or `Skipped(id)` from enqueue operations. Bulk calls report one outcome per input in order. Replace `try_enqueue()` with `enqueue()` and use `.into_id()` when only the ID matters.
- Replace the worker derive with `#[oxana::worker]` on the inherent impl. Single-job handlers accept an optional `&JobContext`. Batch handlers use `BatchItem.ctx`. Both support result aliases, non-unit success values and per-attempt limits with `timeout = Self::timeout`.
- Share application state through `oxana::Ctx<T>` without requiring `T: Clone`. Use `ctx = <field>` to rename the default `ctx` field or `from_context = false` to supply a custom constructor.
- Replace `Worker<J>` with `Worker` and an associated `type Job = J;`. Register workers with `.worker::<W>()`. Rename the manual `run_batch` hook to `process_batch` and combine `cron_schedule` and `cron_queue_config` into `cron() -> Option<CronConfig>`.
- Manual worker constructors now borrow `&Ctx<T>`. Remove `#[async_trait]` from manual `Worker` implementations and return `Send` futures.
- Use `Duration` for `Storage::enqueue_in`, `Worker::retry_delay`, both delay values in `retry_delay_override`, and `QueueThrottle::window`. Replace integer `retry_delay` attributes with `retry_delay_secs` or `retry_delay_ms`. Function paths still use `retry_delay`.
- Make `BoxError` an alias for `Box<dyn std::error::Error + Send + Sync + 'static>` and replace `IntoWorkerError` with `Into<BoxError>`.
- Make `JobState::get()` synchronous. It reads the snapshot from the start of the attempt.
- Replace public `WorkerConfig` fields, `WorkerConfigKind`, and raw factory exports with `WorkerConfig::new::<W>()` and typed registration. Cron registrations carry their job's envelope factory.
- Make run, drain and monitoring statistics, `JobMeta`, and `JobContext` non-exhaustive. Group Redis and connection pool failures under `OxanaError::Redis` and `OxanaError::Pool`, preserving the underlying error as the source.

### Added

- Load partial `RuntimeConfig` and `StorageConfig` settings from Serde or opt in to `OXANA_RUNTIME_*` and `OXANA_STORAGE_*` on the builders. Supports custom prefixes, named queue and group filters, and durations with units. Log selected queues at startup.
- Select queues by typed group with `only_group::<G>()` and `except_group::<G>()`. Derive `QueueGroup` on a marker struct and use `#[oxana(groups(G))]` or `QueueConfig::group::<G>()` to assign queues.
- Derived group names default to snake_case and accept `#[oxana(name = "mail")]`. Manual `QueueGroup` implementations define `const NAME: &'static str`.
- Pass an exact `&str` queue key to `enqueued_count`, `latency_ms`, `list_queue_jobs`, `queue_config`, `reset_queue_config`, and `wipe_queue`. `queue_configs` accepts slices of borrowed or owned keys. Dashboard controls can use `set_queue_state_by_key` and `set_queue_concurrency_by_key` with the registered queue configuration.
- Read current job state from Redis with `JobState::load().await`. The `progress()` method uses this live read.
- Workers can return `anyhow::Result`. Enable Oxana's optional `anyhow` feature to preserve downcasting for `Terminal` and `Snooze` when Oxana boxes the error. This conversion discards the backtrace captured by anyhow.
- Pass an existing `Ctx<T>` to `Storage::runtime_with_ctx` to share an application's `Arc<T>` with workers.
- Workers accept the Rust job type name even when the job has a custom name. Use `#[oxana(aliases("old::Job", "previous.name"))]` to accept other persisted names.
- Test handlers without Redis using `JobContext::for_test` and `JobState::for_test`.

### Fixed

- On-demand job and dynamic queue derives no longer require a direct dependency on `serde_json`.
- Worker error inference handles borrowed result aliases with elided lifetimes and `&'_ self`. Hook validation recognizes raw identifiers such as `Self::r#retry_delay`.

## [2.9.2] - 2026-12-20

### Added

- Set per-attempt execution timeouts for jobs and batches.
- Request cooperative cancellation of claimed jobs with `Storage::cancel_job`.

## [2.9.1] - 2026-12-19

### Added

- Support `#[oxana(name = "...")]` on derived jobs.

## [2.9.0] - 2026-12-18

Oxana 2.9.0 picks up jobs faster on idle queues, adds opt-in prefetching and improves job recovery, cron scheduling and throttling.

### Changed

- Empty unthrottled queues now poll every second instead of every 10 seconds. With the default pool, idle Redis traffic rises from about 0.3 to 3 commands per second per queue per process. Use `.dequeue_timeout(Duration::from_secs(10))` to restore the previous delay.
- `RuntimeBuilder::high_throughput()` polls every 100 ms and fetches up to 32 jobs at once on unthrottled queues. Use `.prefetch_limit(n)` to tune fetch size separately. The default remains one job per fetch.
- `oxana-web` now always uses the dark theme and ignores saved theme preferences.

### Fixed

- Protect claimed jobs from expiration and replacement. `try_enqueue` returns `None` for an already claimed unique job, even with `Replace`. Retries and revivals preserve saved progress.
- Isolate claims per runtime and recheck worker heartbeats before recovery. Release completed tasks under sustained load and report background panics and shutdown listener errors to the caller.
- Suppress duplicate cron occurrences across schedulers and keep workers running when a finite schedule ends. Dispatchers now reserve throttle capacity atomically, including the cost of cron jobs.
- Reject stale dashboard deletes and preserve both settings when users pause a queue and change its concurrency at the same time.

### Compatibility

- Before upgrading, drain or statically register dynamic queues outside `prefix#instance` and legacy `prefix-instance`. Exact static registrations take precedence.
- Workers running 2.8 and 2.9 can coexist during a rolling upgrade. Existing Redis keys and job payloads need no migration. Oxana adds a recovery counter and temporary cron markers. Upgrade all producers, schedulers and dispatchers for consistent claim protection, cron deduplication and rate limits.
- Prefetching can increase memory use and concentrate bursts on one process. Deleting a fetched job may not stop it from running. After shutdown or a crash, unstarted jobs may await recovery or be discarded with `resurrect = false`.

## [2.8.0] - 2026-12-13

Oxana 2.8.0 is a minor release that adds a redesigned dashboard and theme controls. The public Rust API and host configuration are unchanged.

### Changed

- Redesign the `oxana-web` dashboard with responsive tables, job details, interactive charts, and a new Oxana logo in the header and favicon. Styles, fonts, charts, and logos ship with the crate and load under the dashboard’s base path without a CDN.
- Replace the header’s Refresh button with a theme selector. The previously dark-only dashboard now follows the system color scheme by default. Choose Light or Dark to save a preference in this browser, or System to clear it and follow live system changes.
- Keep stacked bars proportional to job totals and mark tiny segments below the baseline. Show the crossed-out concurrency default beside the active override, with a tooltip explaining both values. Improve keyboard and screen reader feedback.

### Fixed

- Fix queue links and actions for keys containing reserved URL characters. Dashboard links, redirects, and assets now work at the root and under mount paths with or without a trailing slash.

### Compatibility

- Dashboard colors require a browser that supports the CSS `light-dark()` function. Use the browser’s reload control to refresh the dashboard.
- Line chart axes now display times in the browser’s local time zone instead of UTC.

## [2.7.0] - 2026-12-13

Oxana 2.7.0 is a minor release because the optional Prometheus integration has a breaking API change. There are no breaking API changes with the default features.

### Breaking changes

- The optional `prometheus` feature updates `prometheus-client` from 0.25.2 to 0.26.0. If your crate uses `PrometheusMetrics::registry()` or Oxana's public label types with `prometheus-client`, update that dependency to 0.26. The upstream debug panic for counter names ending in `_total` does not affect Oxana, which uses gauges only.

### Changed

- Update the exact `sentry-core` and `sentry-panic` dev-dependency pins from 0.49.5 to 0.49.6.
- Update `rmcp` and `rmcp-macros` from 3.8.0 to 3.12.1.
- Update `uuid` from 1.29.0 to 1.29.3.
- Update `syn` from 3.0.9 to 3.0.10, `trybuild` (dev) from 1.0.122 to 1.0.126, and `rand` (dev) from 0.10.3 to 0.10.4.
- Refresh 35 other locked dependency versions, mostly patch updates, and add 15 transitive package entries. Compatible minor updates include `cc`, `http`, and `hyper`.
- Batch Redis writes for ordinary jobs. Enqueuing 100 jobs on one queue now takes 2 Redis commands instead of 200. Median time fell 42.0% in nine paired runs of release builds against local Redis.
- Batch metrics reads and skip unused queue-length history. In the same benchmark, median time fell 18.9% for 60 minutes of worker metrics, 24.6% for all queue stats and 40.5% for stats filtered to 250 queues.

### Fixed

- Reuse one Redis connection to list queued, retry and scheduled jobs so nonempty pages work with a single-connection pool. Listing 25 queued jobs took 13.9% less time in the local benchmark with the default pool.

### Compatibility

- `Storage::job_metrics_for` now reads worker counters with `HMGET`. Redis ACLs must allow `HMGET` as well as `HGET`, including for dedicated stats credentials.
- `Storage::stats`, `Storage::stats_queues` and `Storage::stats_queues_for` now use only the first historical queue length in the rate window. Malformed intermediate queue lengths no longer raise an error.

## [2.6.0] - 2026-11-24

### Added

- Add `Terminal` and `Snooze` worker errors. `Terminal(reason)` moves the job to the dead queue on the current run regardless of `max_retries`; `Snooze(duration)` reschedules the same job after `duration` without incrementing its retry count or reporting a failure. Both are detected anywhere in the returned error's source chain. Other errors keep following `max_retries` and `retry_delay`.

## [2.5.0] - 2026-10-29

### Added

- Add `StorageBuilder::claimed_connection_retries` and `PoolRetryConfig` to override the claimed-job acquisition window and backoff, or disable acquisition retries. Defaults retain the timeout-derived budget and 100 ms to one-second backoff. Heartbeats and ordinary pool access are unaffected.

### Changed

- Update workspace dependencies to their latest stable releases, including Syn 3, Darling 0.24, Sentry 0.49.5, rmcp 3.8, Tokio 1.54, and UUID 1.29.
- Require Rust 1.89 or newer across all workspace crates for compatibility with the updated dependencies.

### Fixed

- Bound claimed-job connection acquisition from the first attempt, including pools with unset timeouts. The configured or derived retry window now limits the entire checkout rather than starting after the first failure.
- Apply configured Redis connection and response timeouts during setup instead of after connection creation, so Redis's default 500 ms response deadline cannot override a longer pool creation timeout. Requires deadpool-redis 0.23.1 or later.

## [2.4.1] - 2026-10-28

### Fixed

- Retry transient Redis connection-acquisition failures before claimed-job start, success, retry, and dead-letter transitions. The retry budget starts after the first failure and is two seconds or twice the longest configured pool timeout, whichever is greater; unset timeouts do not extend it. Keep claims and permits while waiting, without replaying commands whose replies may have been lost. Exhausted retries still initiate shutdown and recovery; recovered jobs may run more than once.
- Stop finalizing a failed or panicked batch after the first storage transition error, retaining remaining claims for recovery without accumulating a separate connection retry window for every job during shutdown.

## [2.4.0] - 2026-10-20

### Added

- Add `Storage::try_enqueue` for immediate single-job enqueue with `Result<Option<JobId>, OxanaError>`: `Some(id)` for inserts and replacements, `None` for skipped unique duplicates, and `Err` for failures. Existing enqueue APIs keep returning the job ID for skipped duplicates.
- Add `StorageBuilder::dead_job_limit` to configure dead-job retention across all queues in a namespace. The default remains 1,000 payloads; `None` retains jobs until explicitly revived or removed. Consumers sharing a namespace must use the same setting.
- Add `RuntimeBuilder::disable_shutdown_timeout` to wait indefinitely for graceful shutdown while keeping heartbeats alive during worker draining. The default remains 180 seconds; a later `shutdown_timeout` call enables the timeout again.

### Fixed

- Keep jobs recoverable after Redis claim or preparation errors before execution. Retry transient payload reads for up to five seconds; uncertain claims and unrecoverable preparation errors trigger graceful shutdown so a peer or replacement runtime can recover retained claims.
- Preserve failed jobs during retry and dead-queue transitions by saving their destination before releasing the processing claim. Stop the runtime on transition errors so retained claims can recover.
- Atomically promote scheduled and retry jobs and recover dead-worker claims, using snapshot checks to prevent stale or concurrent moves. Missing or malformed payloads no longer block unrelated jobs.
- Acknowledge successful jobs atomically and shut down on acknowledgment errors so retained claims can recover instead of remaining stuck behind a live heartbeat. Execution remains at least once.
- Honor configured dead-job retention when draining queues, including unlimited retention.
- Atomically insert or replace unique jobs for immediate and scheduled enqueue, including bulk writes in chunks of up to 100 jobs, preventing concurrent producers from duplicating jobs or leaving stale queue entries. Existing-job skips can be decided before the writes, and bulk calls are not all-or-nothing.
- Preserve millisecond precision in throttle expiry, including windows shorter than one second.
- Treat shutdown durations that overflow the deadline, including `Duration::MAX`, as unlimited instead of panicking at shutdown.

## [2.3.0] - 2026-09-25

### Breaking changes

- Built-in worker panic telemetry now requires the opt-in `sentry-panic = ["sentry"]` feature, outside the default feature set. Ordinary `sentry` reports returned errors only and suppresses worker panic-hook events. Add `sentry-panic` to restore the reporting behavior from 2.2.0 and earlier. This default behavior change ships in the 2.3.0 minor release.
- Panic catching, failure storage, retries, batch handling, worker survival, and custom `failure_reporter` callbacks are unchanged. Applications still own their global Sentry panic hook; Oxana installs no hook. Custom reporters retain precedence in every configuration.

### Fixed

- Preserve worker scope and breadcrumbs in fallback panic events when `sentry-panic` is enabled without an application-installed hook.

### Migration

- Update FirstLook separately after publication: retain regular `sentry`, omit `sentry-panic`, update its lockfile, remove `discard_panic_events` and its filter test, keep the application's Sentry `panic` feature disabled, and preserve its service-error event builder. Audit additive Cargo features across Oxana, the dashboard, and MCP. Oxana now covers panic-event suppression in its feature-matrix tests.

## [2.2.0] - 2026-09-24

### Added

- Add `RuntimeBuilder::sentry_error_event_builder` to customize Sentry events for returned worker errors while preserving worker scope, job and retry metadata, and built-in panic reporting. A configured `failure_reporter` takes precedence.

### Changed

- `JobMeta` gains an optional `on_demand` field. Existing serialized jobs remain compatible; code constructing `JobMeta` literals must supply the new field.
- Include `oxana-mcp` in automated crate publishing.

### Fixed

- Mark jobs enqueued through the on-demand catalog with `on_demand: Some(true)` and preserve the marker across serialization and retries.

## [2.1.10] - 2026-09-21

### Added

- Add `oxana-mcp`, a bearer-authenticated, read-only MCP server for monitoring Oxana jobs and queues.
- Add `Storage::dashboard_stats()` to retrieve statistics without historical queue-rate metrics.

### Changed

- Speed up dashboard statistics with batched Redis reads, and skip unused queue-rate history on the dashboard, Busy page, and Prometheus metrics endpoint.

## [2.1.9] - 2026-09-16

### Changed

- Add a "View job" link to the dashboard's cron enqueue confirmation and keep the notification visible instead of automatically dismissing it.

## [2.1.8] - 2026-09-14

### Added

- Add quick name filters to the dashboard's Queues, Cron, and On-Demand pages, keeping matching group headings visible.
- Add inline JSON validation and a Format JSON button to on-demand job forms, preserving large numeric IDs when formatting.

### Fixed

- Keep the current page after deleting or reviving dashboard jobs, return deletions from Busy to Busy, and show the last populated queue page when deletion empties the final page.
- Preserve submitted arguments and queue selection when on-demand job validation fails, with an inline error and the form kept open.
- Enforce one shutdown deadline across all queues and background tasks. At expiry, cancel and join remaining workers, including batch jobs, while retaining interrupted jobs for resurrection. Keep heartbeats alive during graceful draining and stop them after execution stops. Preserve the initiating runtime error; an ordinary shutdown signal that exceeds the deadline returns `OxanaError::ShutdownTimeout`.

## [2.1.7] - 2026-09-14

### Fixed

- Never sweep a process that is alive and heartbeating. A sweep read the process set before scanning for processing lists, and the scan grows with the keyspace: a replica that registered and claimed a job while it ran was missing from that earlier read and taken for dead, so its job went back on the queue and ran a second time, concurrently. The process set is now read after the scan, and the runtime registers before it claims, so a processing list never exists without its process record.
- Register each `RuntimeBuilder::drain` call with its own process identity and heartbeat so worker sweeps cannot resurrect jobs that are still running. Finishing a drain preserves other runtimes' records, and cancelling a drain stops its heartbeat so abandoned jobs can be recovered.

## [2.1.6] - 2026-09-14

### Fixed

- Resurrect the jobs of a process that died and restarted in place with the same hostname and pid, as a container restarted by its orchestrator does. The restarted process used to heartbeat under the dead process's identity, so its in-flight jobs were never resurrected while it ran.

### Changed

- `Process` gains an `instance_id` generated when the storage is created, and `Process::id()` becomes `hostname-pid-instance_id`. Records written by earlier releases, which carry no `instance_id`, keep their `hostname-pid` identity, so a rolling upgrade still resurrects their jobs. The new public field is source-breaking for code that builds a `Process` literal; `Process` is otherwise an output type. The Prometheus process labels stay `hostname` and `pid`, so a restart creates no new series.

## [2.1.5] - 2026-09-10

### Changed

- Share dashboard chart, pagination, and progress rendering.
- Simplify Redis background polling, worker execution outcomes, batch concurrency permit ownership, and queue statistics aggregation.

### Fixed

- Preserve future scheduled jobs during cleanup and give them the full retention window after they become due.

## [2.1.4] - 2026-08-31

### Added

- Add `RuntimeBuilder::only_queue` and `RuntimeBuilder::except_queue` for selecting which registered queues a runtime processes, including dynamic subqueues and cron jobs.
- Add `RuntimeBuilder::failure_reporter` with typed worker errors and execution metadata including serialized job arguments, and enrich isolated default Sentry events.

### Fixed

- Preserve worker panic stacktraces when using Sentry's panic integration while deferring events until reporter selection.

## [2.1.3] - 2026-08-13

### Added

- Store worker errors using `Debug` formatting by default so captured backtraces appear on retry, dead, and drained jobs, and add `RuntimeBuilder::error_formatter` for applications that need a custom representation.

## [2.1.2] - 2026-08-11

### Added

- Add `Storage::delete_unique_job` for deleting unique jobs by job ID or job value.

### Fixed

- Remove deleted jobs from pending, scheduled, retry, and processing queues so they can be re-enqueued cleanly.
- Allow deleting jobs with corrupt payloads while cleaning up their queue memberships.

## [2.1.1] - 2026-08-06

### Changed

- Prepare a fresh workload for each benchmark sample, stabilize the benchmark environment, and allow CI enough time to finish benchmarks.
- Support local and cloud Conductor workspaces in the setup and archive scripts.

### Fixed

- Stop dispatchers from acquiring new jobs after graceful shutdown begins.

## [2.1.0] - 2026-07-30

### Added

- Allow cron jobs to define a `unique_id` with the `Skip` conflict strategy, preventing overlapping occurrences of the same cron job. The unsafe `Replace` strategy is rejected at compile time for cron jobs.

## [2.0.1] - 2026-07-18

### Changed

- Update workspace dependencies to their latest compatible releases, including Askama and Askama Web 0.16 for the dashboard.
- Unify single-job and batch execution paths while preserving single-job logging and behavior.
- Make metric flushing data-driven and simplify Prometheus metric registration.

### Fixed

- Order dashboard queues by enqueued count by default so the busiest queues appear first, with deterministic queue-key tie-breaking.

## [2.0.0] - 2026-06-27

**Breaking release.** See [MIGRATION.md](MIGRATION.md) for the 1.x -> 2.x upgrade guide.

### Major Changes

- Rename the project and crates from Oxanus to Oxana. Use `oxana`, `oxana-macros`, `oxana-web`, and `#[oxana(...)]` in manifests, imports, derive attributes, examples, and dashboard integrations.
- Replace the `Config`-first setup flow with a typed runtime API. `Storage` now focuses on enqueueing, scheduling, metrics, and monitoring; `storage.runtime(ctx)` handles queue and worker registration, runtime settings, `run()`, `drain(queue)`, and `catalog()`.
- Move persisted job identity and enqueue-time metadata onto the job type. Runtime registrations now map job types to workers, while unique IDs, conflict handling, resurrection, retry-state resume, throttle cost, and on-demand exposure are defined by `Job`.
- Keep a migration path for existing Redis data by registering legacy worker-name aliases, so 2.x runtimes can consume queued, scheduled, retry, and dead jobs written by 1.x workers.
- Route workers through a batch-capable execution path. Workers now receive owned job values, manual implementations provide `process` or `run_batch`, and job payloads no longer need to implement `Sync`.
- Simplify queue definitions. Static queues no longer need `Serialize`, dynamic queues use an explicit `discovery_interval`, and manual dynamic queues must provide their own `key()`.
- Simplify structured progress to cursor/total state. `JobProgress` no longer exposes a separate `processed` field, and progress helpers use `(cursor, total)` or `(cursor, total, note)`.
- Remove deprecated or unused public surface, including legacy `JobMeta` timestamp helpers, `JobMetricsTotals::execution_seconds`, `JobProgressIterator::current_index`, and the never-raised `OxanaError::JobPanicked` variant. `OxanaError` is now `#[non_exhaustive]`.

### New Features

- Add batch workers with `#[oxana(batch_size = ..., batch_timeout_ms = ...)]`, derived `process_batch`, `BatchItem`, and `WorkerBatchConfig`.
- Add `Storage::enqueue_list` for enqueueing multiple jobs to the same queue in one call while preserving unique-job conflict behavior.
- Add on-demand dashboard jobs with `#[oxana(on_demand)]`, editable JSON argument templates, and manual enqueueing from the web UI.
- Add job execution metrics through `Storage::job_metrics`, `Storage::job_metrics_for`, execution-time histograms, and new `/metrics` dashboard pages.
- Add queue length history, per-queue processing rates, growth rates, effective drain rates, ETA estimates, and sortable queue/metrics dashboard tables.
- Add 24-hour metrics windows with retention and chart downsampling for longer dashboard views.
- Add structured progress APIs with `ctx.state.update_progress(...)`, `ctx.state.progress()`, `ctx.state.iter_with_progress(...)`, `JobProgressIterator`, and progress bars/ETAs in the dashboard.
- Add runtime queue controls with persisted queue state and dynamic concurrency overrides: `QueueConfig::dynamic_concurrency(...)`, `Storage::set_queue_concurrency`, `Storage::set_queue_state`, `pause_queue`, `unpause_queue`, and `reset_queue_config`, plus dashboard controls for supported queues.
- Add bulk operational actions for recovering jobs: retry all pending retries, revive all dead jobs, wipe the dead queue, enqueue cron jobs immediately, and re-enqueue jobs from dashboard job lists.
- Add runtime tuning setters for worker heartbeat, resurrection/failover thresholds, Redis failure tolerance, retry/schedule/cron polling, dequeue and dispatcher backoff, throttled queue fallback wait, and shutdown timeout.
- Add storage builder conveniences, including `Storage::from_env`, `Storage::from_url`, `build_from_redis_urls`, `build_from_pools`, and `REDIS_STATS_URL` for storing counters and metrics separately from the primary job store.
- Improve Redis-side scalability by using cursor-based scans for queue discovery, batching result counter writes, and snapshotting active queue lengths during worker refreshes.

## [1.1.1]

### Fixed

- Clamp scheduled jobs to the current time when a past timestamp is provided.

## [1.1.0]

### Added

- Scheduled jobs example

### Changed

- Update dependencies, including `deadpool-redis` to 0.23, and adjust Redis connection response timeout handling for blocking commands

### Fixed

- Store `scheduled_at` in job metadata when scheduling jobs with `enqueue_at`

## [1.0.5]

### Added

- Per-queue stats API: `stats_queues()` and `stats_queues_for(patterns)` for fetching queue-level statistics independently

## [1.0.4]

### Added

- BSD support for shutdown signal handling ([#41](https://github.com/pragmaplatform/oxana/issues/41))

## [1.0.3]

### Added

- Global retry delay override in Config

## [1.0.2]

### Improved

- Use LINDEX instead of LRANGE for single-element list access

## [1.0.1]

### Fixed

- Fix duplicate job scheduling across concurrent instances

## [1.0.0]

### Added

- Public release

## [0.10.0]

**Breaking release.** Historical release notes for the 0.9 -> 0.10 job/worker split.

### Added

- **Job/Worker separation**: job data (`Job` trait) is now separate from processing logic (`Worker<Args>` trait)
- `FromContext` trait for injecting app state into workers (auto-derived for unit and single-field structs)
- `JobContext` replaces generic `Context<T>`
- `ContextValue::new(x)` replaces `Context::value(x)`
- `#[oxana(job = Type)]` attribute with `{Name}Job` convention default (strips `Worker` suffix)

### Changed

- `#[derive(oxana::Worker)]` now generates both `Job` and `Worker<Args>` impls
- `config.register_worker::<W, J>()` replaces `config.register_worker::<W>()`
- `storage.enqueue(queue, job)` now takes the job struct, not the worker struct
- Cron `queue` attribute is now required at compile time (was runtime panic)
- `job_envelope::Job` struct renamed to `JobData`
- `Processable`/`BoxedProcessable` removed from public API

### Removed

- `Context<T>` generic context wrapper
- `register_cron_worker` (use `register_worker` with cron attributes)
- `test_helper.rs` (replaced by inline test utilities)

## [0.9.7]

### Added

- Add stat cards to queues tab

### Fixed

- Retry cron job enqueue on transient Redis failure
- Handle transient Redis errors without full shutdown

## [0.9.6]

### Fixed

- Show stats tiles on dynamic sub-queue detail pages

## [0.9.5]

### Added

- Make queue name clickable in job cards linking to queue detail page
- Show dynamic child queues in Active Queues sections on dashboard and busy pages

## [0.9.4]

### Added

- Queue stats tiles to queue detail page
- Add latency tile to overview dashboard

## [0.9.3]

### Added

- Truncate long errors and add Copy Error Info button in web dashboard

### Fixed

- Fix panic instrumentation: trace was missing `success` value instead of recording `false`

## [0.9.2]

### Added

- Web UI dashboard (`oxana-web` crate) for monitoring jobs, queues, and cron
- Revive button to dead jobs dashboard
- Link enqueued stat box to queues tab in web dashboard

### Changed

- Eliminate redundant Redis fetch in job execution hot path
- Deduplicate relative time filter and pre-compute concurrency map

## [0.9.1]

### Fixed

- Fix queue latency calculation by falling back to `created_at` when `scheduled_at` is zero

## [0.9.0]

### Added

- Throttling: support custom cost per job
- Throttling: skip Redis calls when throttle cost is zero
- Store error message on dead and retried jobs
- `JobMeta`: don't serialize None fields

### Changed

- Relax sentry version requirement
- Update dependencies

## [0.8.20]

### Added

- Conductor workspace setup and archive scripts

## [0.8.19]

### Added

- Failed count to global stats

### Changed

- Tweak dead trimming

## [0.8.18]

### Fixed

- Fix resurrect orphaning (with regression test)

## [0.8.17]

### Added

- Track `started_at` for a job

## [0.8.16]

### Added

- Expose `delete_job`
- Error when updating state of non-existing job

## [0.8.15]

### Added

- Add resurrect flag

## [0.8.14]

### Changed

- Rename catalog function

## [0.8.13]

### Added

- Include queues in catalog

## [0.8.12]

### Added

- Workers catalog

## [0.8.11]

### Added

- `list_scheduled` function

## [0.8.10]

### Fixed

- Fix `list_dead` and `list_retries`

## [0.8.9]

### Added

- `list_dead` and `list_retries` functions

## [0.8.8]

### Added

- Export `JobEnvelope`

## [0.8.7]

### Added

- `list_queue_jobs` and `wipe_queue` functions

## [0.8.6]

### Added

- Export stats types

## [0.8.4]

### Added

- `JobMeta`: add `created_at`/`scheduled_at` functions returning datetime

### Changed

- Revert back to deadpool-redis 0.22

## [0.8.2]

### Added

- Export `JobState` and `JobMeta`

### Changed

- Update dependencies

## [0.8.1]

### Added

- Prometheus metrics

### Fixed

- Fix reported latency

## [0.8.0]

### Added

- Worker derive macro
- Queue derive macro
- Component registry with macros
- Allow unique id to be `None`
- Allow register cron worker with schedule override
- `has_registered_cron_worker` function
- `max_retries` support custom function

### Changed

- Change Cron worker API and update examples
- Namespace `unique_id` with job name
- Restore `register_cron_worker` API
- Update dependencies

## [0.7.0]

### Added

- Report process' `started_at`

## [0.6.3]

### Changed

- Update dependencies

## [0.6.2]

### Changed

- Upgrade dependencies (Redis to 1.0)

## [0.6.0]

### Changed

- Rework storage builder

## [0.5.2]

### Added

- Implement on-conflict strategy for unique jobs

## [0.5.1]

### Changed

- Enqueue immediately with `enqueue_at` when time is lower than now

## [0.5.0]

### Added

- Expose `enqueue_at` in public interface

### Fixed

- Fix cron/unique jobs not being retried

## [0.4.0]

### Added

- Optimize connection management
- Optimize `enqueue_scheduled` with pipeline

### Changed

- Switch time types from `u64` to `i64`
- Improve tracing
- Change age to latency and add `scheduled_at`

### Fixed

- Fix cleanup timestamp check

## [0.3.x]

### Added

- Implement shutdown timeout
- Add cron job validation
- Firehose (optional, disabled by default)
- Tracing instrument feature
- Multi-crate workspace structure (`oxana` + `oxana-api`)
- Latency max to global stats
- Global stats enhancements
- Process reporting and stats expansion
- Basic instrumentation
- Resumable jobs via job state
- `from_env_var` for storage builder
- `latency_ms` to storage
- Record basic global stats for all queues
- Add drain

### Changed

- Improve error handling
- Improve storage builder
- Reliability improvements
- Rework stats with grouping of dynamic queues

### Fixed

- Fix handling of critical failure
- Fix double in dynamic queue key
- Account for job not existing anymore when retrying
- Fix performance regression
- Fix key prefixes
- Fix windows compatibility
- Fix macos compatibility

## [0.2.0]

### Added

- Support for cron jobs
- Namespace storage support
- Redis pool (deadpool-redis)
- Dynamic queues support
- Sentry integration (minimal)
- Graceful panic handling
- Dead queue trimming

### Changed

- Rename `WorkerContext` to `Context`
- Clean up public API
- Accept any future as shutdown signal

## [0.1.0]

### Added

- Initial release
- Job processing with Redis backend
- Scheduling and retrying
- Throttling
- Unique jobs
- Job expiration
- Resilient jobs
- Graceful shutdown
- Dynamic queues
- Concurrency control per queue
